import type { SwarmMode } from "../lib/swarm/types";

/** Identifies the run an Activity is emitting events for. */
export interface RunRef {
  runId: string;
  ownerId: string;
}

export interface SwarmWorkflowInput extends RunRef {
  goal: string;
  context?: string;
  mode: SwarmMode;
}
