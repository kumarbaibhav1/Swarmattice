import { cancellationSignal, heartbeat } from "@temporalio/activity";
import { EventBus } from "../lib/swarm/bus";
import {
  emitTaskDone,
  emitTaskFailed,
  synthesisCorpus,
  synthesizePhase,
  validatePhase,
  workerPhase,
  type CompletedTask,
  type SynthesisInput,
  type WorkerPhaseInput,
} from "../lib/swarm/phases";
import { plan } from "../lib/swarm/planner";
import { finishRunSession, getRunSession } from "../lib/swarm/session";
import type { SwarmMode, SwarmTask } from "../lib/swarm/types";
import { HEARTBEAT_INTERVAL_MS } from "./constants";
import type { RunRef, SwarmWorkflowInput } from "./types";

/**
 * Network and AI work belongs in Activities, never directly in the Workflow.
 * The Workflow is replayed deterministically; these are normal Node.js
 * functions that may call OpenRouter, Redis, and Kafka.
 *
 * Each phase is its own Activity. Temporal records a finished Activity's result
 * in workflow history, so after a crash a new worker reads those results back
 * and reruns only the phases that were still in flight.
 */
async function runPhase<T>(
  run: RunRef,
  work: (bus: EventBus, signal: AbortSignal) => Promise<T>,
): Promise<T> {
  const signal = cancellationSignal();
  const bus = new EventBus(run.runId, run.ownerId, { durableSequence: true });
  const pulse = setInterval(() => heartbeat(), HEARTBEAT_INTERVAL_MS);

  try {
    const result = await work(bus, signal);
    // The planner and validator answer with a fallback when every model fails,
    // and an aborted call looks the same to them. Never record that fallback as
    // a real result: let Temporal cancel or retry the phase instead.
    signal.throwIfAborted();
    // Finish only once the phase's events are safely in Redis.
    await bus.flush();
    return result;
  } catch (error) {
    if (signal.aborted) throw signal.reason;
    throw error;
  } finally {
    clearInterval(pulse);
  }
}

export async function planRun(input: SwarmWorkflowInput) {
  return runPhase(input, async (bus, signal) => {
    bus.emit({ kind: "run.start", goal: input.goal, at: Date.now() });
    return plan(input.goal, bus, signal, input.context, input.mode);
  });
}

export async function executeTask(run: RunRef, input: WorkerPhaseInput) {
  return runPhase(run, (bus, signal) => workerPhase(input, bus, signal));
}

export async function validateTask(
  run: RunRef,
  input: { task: SwarmTask; output: string; mode: SwarmMode },
) {
  return runPhase(run, (bus, signal) => validatePhase(input, bus, signal));
}

export async function completeTask(run: RunRef, done: CompletedTask) {
  return runPhase(run, async (bus) => emitTaskDone(done, bus));
}

/** Called once, after Temporal has used up a task's retries. */
export async function failTask(run: RunRef, agentId: string) {
  return runPhase(run, async (bus) => emitTaskFailed(agentId, bus));
}

export async function synthesizeRun(run: RunRef, input: SynthesisInput) {
  return runPhase(run, (bus, signal) => synthesizePhase(input, bus, signal));
}

/** Called once, after synthesis has used up its retries. */
export async function fallBackToWorkerOutputs(
  run: RunRef,
  input: Pick<SynthesisInput, "completed" | "mode">,
) {
  return runPhase(run, async (bus) => {
    bus.emit({
      kind: "error",
      agentId: "synthesizer",
      message: "Synthesis failed; showing the worker outputs instead.",
    });
    return synthesisCorpus(input);
  });
}

/** Safe to retry: persisting run.done closes the run, so a second one is dropped. */
export async function completeRun(
  run: RunRef,
  result: { final: string; tokensIn: number; tokensOut: number; ms: number },
) {
  return runPhase(run, async (bus) => bus.emit({ kind: "run.done", ...result }));
}

export async function failRun(run: RunRef, message: string) {
  const session = await getRunSession(run.runId);
  if (session && session.status !== "running") return;
  await runPhase(run, async (bus) => bus.emit({ kind: "error", message }));
  await finishRunSession(run.runId, "failed");
}
