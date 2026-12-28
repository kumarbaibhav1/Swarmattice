import type { EventBus } from "./bus";
import { executionPolicy } from "./executionMode";
import { runText } from "./run";
import {
  approximateTokens,
  boundContext,
  boundContextSections,
  contextBudgetFor,
} from "./tokenBudget";
import type { SwarmMode, SwarmPlan, SwarmTask } from "./types";
import { validate, type Verdict } from "./validator";
import { runWorker } from "./worker";
import { searchWeb, type WebResearch } from "../research/firecrawl";

/**
 * The individual steps of a swarm run. Direct mode calls them in-process and
 * Temporal mode wraps each one in its own Activity, so both paths share the
 * same prompts, budgets, and events.
 *
 * Every input and output here must stay JSON-serializable: in Temporal mode
 * they are written to workflow history, which is what a new worker resumes from.
 */
export interface CompletedTask {
  task: SwarmTask;
  agentId: string;
  output: string;
}

export interface TokenUsage {
  tokensIn: number;
  tokensOut: number;
}

export interface WorkerPhaseInput {
  goal: string;
  task: SwarmTask;
  deps: CompletedTask[];
  mode: SwarmMode;
  /** Present on a revision: the validator's reasons for rejecting the last output. */
  feedback?: string;
  /** Present on a revision, so the web search is not paid for twice. */
  webResearch?: WebResearch;
}

export interface WorkerPhaseResult extends TokenUsage {
  output: string;
  webResearch?: WebResearch;
}

export const agentIdFor = (task: SwarmTask) => `agent-${task.id}`;

export async function workerPhase(
  input: WorkerPhaseInput,
  bus: EventBus,
  signal?: AbortSignal,
): Promise<WorkerPhaseResult> {
  const { goal, task, deps, mode, feedback } = input;
  const agentId = agentIdFor(task);
  const budget = contextBudgetFor(mode);

  if (feedback) {
    bus.emit({ kind: "message", from: "validator", to: agentId, label: "revise" });
  } else {
    // The UI clears an agent's output on spawn, so a retried attempt replaces
    // the interrupted one's half-streamed text instead of appending to it.
    bus.emit({
      kind: "agent.spawn",
      id: agentId,
      agentType: task.type,
      taskId: task.id,
      title: task.title,
      dependsOn: task.dependsOn,
    });
    for (const dep of deps) {
      bus.emit({ kind: "message", from: dep.agentId, to: agentId, label: "context" });
    }
  }

  const depContext = deps.map((dep) => ({ title: dep.task.title, output: dep.output }));
  const boundedDependencies = boundContextSections(
    depContext.map((dep) => ({ heading: `### ${dep.title}`, body: dep.output })),
    budget.dependencyChars,
  );
  const webResearch =
    input.webResearch ??
    (task.type === "researcher"
      ? await searchWeb(`${goal}\n\n${task.title}\n${task.brief}`, signal)
      : undefined);

  const output = await runWorker(
    agentId, task, depContext, bus, feedback, signal, mode, webResearch,
  );
  return {
    output,
    webResearch,
    tokensIn:
      approximateTokens(task.brief) +
      approximateTokens(boundedDependencies) +
      approximateTokens(webResearch?.context ?? "") +
      approximateTokens(boundContext(feedback ?? "", budget.revisionChars)),
    tokensOut: approximateTokens(output),
  };
}

export async function validatePhase(
  input: { task: SwarmTask; output: string; mode: SwarmMode },
  bus: EventBus,
  signal?: AbortSignal,
): Promise<TokenUsage & { verdict: Verdict }> {
  const { task, output, mode } = input;
  const agentId = agentIdFor(task);
  bus.emit({ kind: "agent.status", id: agentId, status: "validating" });
  bus.emit({ kind: "message", from: agentId, to: "validator", label: "review" });
  const verdict = await validate(task, output, signal, mode);
  bus.emit({
    kind: "validate.result",
    id: agentId,
    taskId: task.id,
    approved: verdict.approved,
    score: verdict.score,
    feedback: verdict.feedback,
  });
  return {
    verdict,
    tokensIn:
      approximateTokens(task.brief) +
      approximateTokens(boundContext(output, contextBudgetFor(mode).validationChars)),
    tokensOut: approximateTokens(JSON.stringify(verdict)),
  };
}

export function emitTaskDone(done: CompletedTask, bus: EventBus) {
  bus.emit({ kind: "agent.status", id: done.agentId, status: "done" });
  bus.emit({ kind: "task.done", taskId: done.task.id, agentId: done.agentId, output: done.output });
}

export function emitTaskFailed(agentId: string, bus: EventBus) {
  bus.emit({ kind: "agent.status", id: agentId, status: "failed" });
  bus.emit({ kind: "error", agentId, message: "This specialist could not complete its task." });
}

export interface SynthesisInput {
  goal: string;
  plan: SwarmPlan;
  completed: CompletedTask[];
  mode: SwarmMode;
}

/** The raw worker outputs, used as the synthesis prompt and as its fallback. */
export function synthesisCorpus({ completed, mode }: Pick<SynthesisInput, "completed" | "mode">) {
  return boundContextSections(
    completed.map((done) => ({ heading: `## ${done.task.title}`, body: done.output })),
    contextBudgetFor(mode).synthesisChars,
  );
}

export async function synthesizePhase(
  input: SynthesisInput,
  bus: EventBus,
  signal?: AbortSignal,
): Promise<TokenUsage & { final: string }> {
  const { goal, plan, completed, mode } = input;
  const synthId = "synthesizer";
  bus.emit({
    kind: "agent.spawn",
    id: synthId,
    agentType: "synthesizer",
    taskId: "synthesis",
    title: "Final synthesis",
    dependsOn: completed.map((done) => done.task.id),
  });
  for (const done of completed) {
    bus.emit({ kind: "message", from: done.agentId, to: synthId, label: "result" });
  }
  bus.emit({ kind: "agent.status", id: synthId, status: "streaming" });

  const corpus = synthesisCorpus(input);
  const { text } = await runText("synthesizer", {
    system: [
      "You are the Synthesizer agent. Fuse the swarm's worker outputs into one cohesive, " +
        "polished final deliverable that fully answers the original goal. Resolve overlaps, " +
        "keep the best detail, and structure it cleanly in markdown. Do not mention the agents.",
      executionPolicy(mode).synthesisDirective,
    ]
      .filter(Boolean)
      .join("\n\n"),
    prompt: `Original goal:\n${goal}\n\nHow to fuse:\n${plan.synthesisBrief}\n\nWorker outputs:\n${corpus}`,
    onDelta: (delta) => bus.emit({ kind: "agent.token", id: synthId, delta }),
    signal,
  });
  bus.emit({ kind: "agent.status", id: synthId, status: "done" });
  return {
    final: text,
    tokensIn:
      approximateTokens(goal) +
      approximateTokens(plan.synthesisBrief) +
      approximateTokens(corpus),
    tokensOut: approximateTokens(text),
  };
}
