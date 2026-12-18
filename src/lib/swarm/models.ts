import { createOpenRouter } from "@openrouter/ai-sdk-provider";

export type Role = "planner" | "validator" | "worker" | "synthesizer" | "vision";

const openrouter = createOpenRouter({ apiKey: process.env.OPENROUTER_API_KEY });
export const model = (id: string) => openrouter(id);

// Preferred paid model — auto-used the moment the OpenRouter key has credit.
const CLAUDE = process.env.SWARMATTICE_CLAUDE_MODEL ?? "anthropic/claude-sonnet-4.5";

// Free fallback pools. Order = preference; the executor walks the list on
// rate-limit / unavailability so a single 429 never kills a run. OpenRouter
// retires `:free` variants without notice: last verified live 2026-12-18
// (glm-5.3, nemotron-3.5-super-vl, flint-v1.1 and nemotron-3-nano-omni answered;
// gemma-4 was rate-limited upstream, so it is kept last as a fallback).
const FREE_STRUCTURED = [
  "z-ai/glm-5.3:free",
  "nvidia/nemotron-3.5-super-vl:free",
  "recursive/flint-v1.1:free",
  "google/gemma-4-31b-it:free",
];
const FREE_CHAT = [
  "z-ai/glm-5.3:free",
  "nvidia/nemotron-3.5-super-vl:free",
  "recursive/flint-v1.1:free",
  "google/gemma-4-31b-it:free",
];
const FREE_VISION = [
  "nvidia/nemotron-3.5-super-vl:free",
  "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning:free",
  "google/gemma-4-31b-it:free",
];

const ENV_OVERRIDE: Record<Role, string | undefined> = {
  planner: process.env.SWARMATTICE_PLANNER_MODEL,
  validator: process.env.SWARMATTICE_VALIDATOR_MODEL,
  worker: process.env.SWARMATTICE_WORKER_MODEL,
  synthesizer: process.env.SWARMATTICE_SYNTH_MODEL,
  vision: process.env.SWARMATTICE_VISION_MODEL,
};

// Cached probe: does this key have paid access? A SUCCESSFUL result (true or
// false) is cached for the process lifetime. A probe FAILURE (network error,
// bad response) is not cached, so a transient blip doesn't permanently pin
// this process to the free-only chain for its entire lifetime.
let paidProbe: Promise<boolean> | null = null;
function hasPaidAccess(): Promise<boolean> {
  if (process.env.SWARMATTICE_FORCE_PAID === "1") return Promise.resolve(true);
  if (process.env.SWARMATTICE_FORCE_FREE === "1") return Promise.resolve(false);
  if (!paidProbe) {
    paidProbe = fetch("https://openrouter.ai/api/v1/key", {
      headers: { Authorization: `Bearer ${process.env.OPENROUTER_API_KEY}` },
    })
      .then((r) => r.json())
      .then((j) => j?.data?.is_free_tier === false)
      .catch((error) => {
        paidProbe = null; // let the next call retry instead of caching a failure
        console.error("Paid-access probe failed; treating as free tier for this call", error);
        return false;
      });
  }
  return paidProbe;
}

/** Ordered list of model ids to try for a role. Claude first when the key is paid. */
export async function chainFor(role: Role): Promise<string[]> {
  const paid = await hasPaidAccess();
  const pool = role === "vision"
    ? FREE_VISION
    : role === "worker" || role === "synthesizer"
      ? FREE_CHAT
      : FREE_STRUCTURED;
  // Workers stay free even on a paid key (cost control); other roles prefer Claude.
  const head = [ENV_OVERRIDE[role], paid && role !== "worker" ? CLAUDE : undefined].filter(
    Boolean,
  ) as string[];
  return [...new Set([...head, ...pool])];
}
