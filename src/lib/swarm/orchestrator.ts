import { EventBus } from "./bus";
import { plan } from "./planner";
import { nextWave } from "./dagSchedule";
import type { SwarmMode, SwarmPlan } from "./types";
import { executionPolicy } from "./executionMode";
import { approximateTokens } from "./tokenBudget";
import {
  agentIdFor,
  emitTaskDone,
  emitTaskFailed,
  synthesisCorpus,
  synthesizePhase,
  validatePhase,
  workerPhase,
  type CompletedTask,
  type TokenUsage,
} from "./phases";

/**
 * Drives a full swarm run in this process, emitting events onto the bus. Tasks
 * whose dependencies are all satisfied run concurrently; each is gated by the
 * validator with mode-aware self-correction. A synthesizer fuses the outputs
 * into the final answer.
 *
 * This is direct mode only: if the process dies, the run dies with it. Temporal
 * mode drives the same phases from src/temporal/workflows.ts, one Activity per
 * phase, so keep the two loops in step.
 *
 * `signal` is the HTTP request's cancellation signal.
 */
export async function runSwarm(
  goal: string,
  bus: EventBus,
  signal?: AbortSignal,
  attachmentContext?: string,
  mode: SwarmMode = "auto",
) {
  const { maxRevisions } = executionPolicy(mode);
  const t0 = Date.now();
  let tokensOut = 0;
  let tokensIn = approximateTokens(goal) + approximateTokens(attachmentContext ?? "");
  const count = (usage: TokenUsage) => {
    tokensIn += usage.tokensIn;
    tokensOut += usage.tokensOut;
  };

  bus.emit({ kind: "run.start", goal, at: t0 });

  let plannedPlan: SwarmPlan;
  try {
    plannedPlan = await plan(goal, bus, signal, attachmentContext, mode);
  } catch (e) {
    console.error("Planner failed", e);
    bus.emit({ kind: "error", message: "The planner could not produce a safe execution plan." });
    await bus.close("failed");
    return;
  }
  tokensOut += approximateTokens(JSON.stringify(plannedPlan));

  // completed is the shared blackboard: once a task finishes, its output is
  // stored here so downstream tasks can consume it as context.
  const completed = new Map<string, CompletedTask>();

  // remaining is the scheduler's worklist: tasks are removed from this map once
  // they are selected for an execution wave.
  const remaining = new Map(plannedPlan.tasks.map((t) => [t.id, t]));

  // Execute the DAG in waves of independent tasks.
  while (remaining.size > 0) {
    if (signal?.aborted) {
      bus.emit({ kind: "error", message: "Run cancelled: client disconnected." });
      await bus.close("failed");
      return;
    }
    const wave = nextWave([...remaining.values()], new Set(completed.keys()));
    if (wave.length === 0) {
      // If tasks remain but none are ready, the graph has an impossible
      // dependency shape: a cycle, missing dependency, or invalid task id.
      bus.emit({ kind: "error", message: "Plan has an unsatisfiable dependency cycle." });
      break;
    }
    wave.forEach((t) => remaining.delete(t.id));

    // Run all currently-ready tasks concurrently. This is where the swarm gets
    // latency benefits over a simple serial task list.
    await Promise.all(
      wave.map(async (task) => {
        const agentId = agentIdFor(task);
        const deps = task.dependsOn.flatMap((id) => completed.get(id) ?? []);
        try {
          let result = await workerPhase({ goal, task, deps, mode }, bus, signal);
          count(result);

          // Validation depth is part of the selected execution policy: low
          // performs one gate, auto can revise once, and max can revise twice.
          for (let attempt = 0; attempt <= maxRevisions; attempt++) {
            const review = await validatePhase({ task, output: result.output, mode }, bus, signal);
            count(review);
            if (review.verdict.approved || attempt === maxRevisions) break;

            // Feedback-based self-correction: the same worker reruns with the
            // validator's concrete feedback appended to its prompt.
            result = await workerPhase(
              {
                goal, task, deps, mode,
                feedback: review.verdict.feedback,
                webResearch: result.webResearch,
              },
              bus,
              signal,
            );
            count(result);
          }

          const done = { task, agentId, output: result.output };
          emitTaskDone(done, bus);
          completed.set(task.id, done);
        } catch (e) {
          console.error(`Agent ${agentId} failed`, e);
          emitTaskFailed(agentId, bus);
          // Record an empty result so dependents can still proceed.
          // Product tradeoff: this favors completing the run over strict quality.
          // A production system should mark this as degraded/untrusted.
          completed.set(task.id, { task, agentId, output: "(this subtask failed)" });
        }
      }),
    );
  }

  if (signal?.aborted) {
    bus.emit({ kind: "error", message: "Run cancelled: client disconnected." });
    await bus.close("failed");
    return;
  }

  // Synthesis pass.
  const synthesis = { goal, plan: plannedPlan, completed: [...completed.values()], mode };
  let final: string;
  try {
    const result = await synthesizePhase(synthesis, bus, signal);
    count(result);
    final = result.final;
  } catch (e) {
    console.error("Synthesizer failed", e);
    bus.emit({ kind: "error", agentId: "synthesizer", message: "Synthesis failed; showing the worker outputs instead." });
    final = synthesisCorpus(synthesis); // fall back to raw worker outputs
  }

  bus.emit({ kind: "run.done", final, tokensIn, tokensOut, ms: Date.now() - t0 });
  await bus.close("completed");
}
