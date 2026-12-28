import {
  ActivityFailure,
  CancellationScope,
  isCancellation,
  log,
  proxyActivities,
} from "@temporalio/workflow";
import { nextWave } from "../lib/swarm/dagSchedule";
import { executionPolicy } from "../lib/swarm/executionMode";
import type { CompletedTask, TokenUsage } from "../lib/swarm/phases";
import { approximateTokens } from "../lib/swarm/tokenBudget";
import type { SwarmTask } from "../lib/swarm/types";
import type * as activities from "./activities";
import type { SwarmWorkflowInput } from "./types";

// Model calls: slow and costly. A dead worker is noticed within the heartbeat
// timeout, and the phase it was running is handed to the next live worker.
const { planRun, executeTask, validateTask, synthesizeRun } = proxyActivities<typeof activities>({
  startToCloseTimeout: "5 minutes",
  heartbeatTimeout: "10 seconds",
  retry: { maximumAttempts: 3, initialInterval: "1 second" },
});

// Bookkeeping: quick Redis writes, so they can retry harder.
const { completeTask, failTask, fallBackToWorkerOutputs, completeRun, failRun } =
  proxyActivities<typeof activities>({
    startToCloseTimeout: "1 minute",
    heartbeatTimeout: "10 seconds",
    retry: { maximumAttempts: 10, initialInterval: "1 second", maximumInterval: "10 seconds" },
  });

/**
 * Runs the task DAG. This function must stay deterministic: after a crash a new
 * worker replays it from history to rebuild `completed` and `remaining`, and
 * every Activity that already finished returns its recorded result instead of
 * running again. No env reads, network, or Redis in here.
 */
export async function swarmatticeSwarmWorkflow(input: SwarmWorkflowInput) {
  const run = { runId: input.runId, ownerId: input.ownerId };
  try {
    await runDag(input);
  } catch (error) {
    const message = isCancellation(error)
      ? "The run was cancelled."
      : "The swarm stopped because an internal dependency failed.";
    // nonCancellable: a cancelled run still has to be marked as finished, or
    // the browser would wait on it forever.
    await CancellationScope.nonCancellable(() => failRun(run, message));
    throw error;
  }
}

async function runDag({ goal, context, mode, runId, ownerId }: SwarmWorkflowInput) {
  const run = { runId, ownerId };
  const { maxRevisions } = executionPolicy(mode);
  const startedAt = Date.now(); // Temporal's sandbox makes this replay-safe.
  let tokensIn = approximateTokens(goal) + approximateTokens(context ?? "");
  let tokensOut = 0;
  const count = (usage: TokenUsage) => {
    tokensIn += usage.tokensIn;
    tokensOut += usage.tokensOut;
  };

  const plan = await planRun({ goal, context, mode, runId, ownerId });
  tokensOut += approximateTokens(JSON.stringify(plan));

  const completed = new Map<string, CompletedTask>();
  const remaining = new Map(plan.tasks.map((task) => [task.id, task]));

  const runTask = async (task: SwarmTask): Promise<CompletedTask> => {
    const agentId = `agent-${task.id}`;
    const deps = task.dependsOn.flatMap((id) => completed.get(id) ?? []);
    try {
      let result = await executeTask(run, { goal, task, deps, mode });
      count(result);

      for (let attempt = 0; attempt <= maxRevisions; attempt++) {
        const review = await validateTask(run, { task, output: result.output, mode });
        count(review);
        if (review.verdict.approved || attempt === maxRevisions) break;
        result = await executeTask(run, {
          goal, task, deps, mode,
          feedback: review.verdict.feedback,
          webResearch: result.webResearch,
        });
        count(result);
      }

      const done = { task, agentId, output: result.output };
      await completeTask(run, done);
      return done;
    } catch (error) {
      // Only an Activity that ran out of retries is degraded to a placeholder.
      if (isCancellation(error) || !(error instanceof ActivityFailure)) throw error;
      log.warn("Task ran out of retries", { taskId: task.id });
      await failTask(run, agentId);
      return { task, agentId, output: "(this subtask failed)" };
    }
  };

  while (remaining.size > 0) {
    const wave = nextWave([...remaining.values()], new Set(completed.keys()));
    if (wave.length === 0) {
      log.warn("Plan has an unsatisfiable dependency; continuing with the finished tasks");
      break;
    }
    for (const task of wave) remaining.delete(task.id);
    for (const done of await Promise.all(wave.map(runTask))) completed.set(done.task.id, done);
  }
  if (completed.size === 0) throw new Error("The plan has no runnable tasks.");

  const synthesis = { goal, plan, completed: [...completed.values()], mode };
  let final: string;
  try {
    const result = await synthesizeRun(run, synthesis);
    count(result);
    final = result.final;
  } catch (error) {
    if (isCancellation(error) || !(error instanceof ActivityFailure)) throw error;
    final = await fallBackToWorkerOutputs(run, { completed: synthesis.completed, mode });
  }

  await completeRun(run, { final, tokensIn, tokensOut, ms: Date.now() - startedAt });
}
