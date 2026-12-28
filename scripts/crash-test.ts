/**
 * Proves crash recovery for real: starts a worker process, SIGKILLs it in the
 * middle of a task, starts another, and checks that only the interrupted task
 * was repeated. Needs Redis and Temporal (`pnpm infra:up`), but no API key:
 * model calls are answered by crash-test-llm.mjs.
 *
 *   pnpm test:crash
 */
import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { loadEnvConfig } from "@next/env";

loadEnvConfig(process.cwd());
process.env.REDIS_URL ??= "redis://localhost:6379";
process.env.KAFKA_BROKERS ??= "localhost:9092";
process.env.KAFKA_RETRY_COUNT ??= "1";
process.env.OPENROUTER_API_KEY = "crash-test";
process.env.SWARMATTICE_FORCE_FREE = "1";
// A private queue, so a normal worker you left running cannot pick this up.
process.env.TEMPORAL_TASK_QUEUE = `crash-test-${randomUUID()}`;
process.env.CRASH_TEST_LOG = join(mkdtempSync(join(tmpdir(), "crash-test-")), "calls.log");

const started = Date.now();
const say = (text: string) =>
  console.log(`[${((Date.now() - started) / 1000).toFixed(1).padStart(5)}s] ${text}`);

let worker: ChildProcess | undefined;

function startWorker() {
  // `node --import tsx` rather than `tsx`, which would put a wrapper process
  // between us and the worker: SIGKILL must hit the worker itself.
  worker = spawn(
    process.execPath,
    ["--import", "tsx", "--import", "./scripts/crash-test-llm.mjs", "src/temporal/worker.ts"],
    { stdio: ["ignore", "ignore", process.env.CRASH_TEST_VERBOSE ? "inherit" : "ignore"] },
  );
  return worker;
}

async function until<T>(what: string, check: () => Promise<T | undefined | false>, ms = 60_000) {
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    const value = await check();
    if (value) return value;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error(`Timed out waiting for: ${what}`);
}

async function main() {
  const { startSwarmWorkflow, getTemporalClient } = await import("../src/lib/temporal/client");
  const { createRunSession, getRunEvents, getRunSession } = await import("../src/lib/swarm/session");
  const { disconnectRedis } = await import("../src/lib/swarm/redis");

  const run = { runId: randomUUID(), ownerId: "crash-test" };
  await createRunSession(run.runId, run.ownerId, "crash test");
  const handle = await startSwarmWorkflow({ ...run, goal: "Crash test", mode: "max" });
  const events = async () => (await getRunEvents(run.runId, 10_000)).map((e) => e.event);

  const first = startWorker();
  say(`worker 1 started (pid ${first.pid})`);
  await until("t1 finished while t2 is streaming", async () => {
    const seen = await events();
    return (
      seen.some((e) => e.kind === "task.done" && e.taskId === "t1") &&
      seen.some((e) => e.kind === "agent.token" && e.id === "agent-t2")
    );
  });
  assert(!(await events()).some((e) => e.kind === "task.done" && e.taskId === "t2"));
  first.kill("SIGKILL");
  const killedAt = Date.now();
  say("t1 is done and t2 is mid-stream: SIGKILL worker 1");

  say(`worker 2 started (pid ${startWorker().pid})`);
  await until("t2 to be picked up again", async () =>
    (await events()).filter((e) => e.kind === "agent.spawn" && e.taskId === "t2").length === 2);
  say(`t2 picked up again, ${((Date.now() - killedAt) / 1000).toFixed(1)}s after the kill`);

  await handle.result();
  say("workflow completed");

  const calls = readFileSync(process.env.CRASH_TEST_LOG!, "utf8").trim().split("\n");
  const count = (name: string) => calls.filter((call) => call === name).length;
  assert.equal(count("plan"), 1, "the planner must not run again");
  assert.equal(count("execute:t1"), 1, "a finished task must not run again");
  assert.equal(count("execute:t2"), 2, "the interrupted task must run again");
  assert.equal(count("execute:t3"), 1);
  assert.equal(count("execute:t4"), 1);
  assert.equal(count("synthesize"), 1);

  const envelopes = await getRunEvents(run.runId, 10_000);
  assert.deepEqual(
    envelopes.map((e) => e.sequence),
    envelopes.map((_, index) => index + 1),
    "event sequences must have no gaps or repeats",
  );
  assert.equal(envelopes.filter((e) => e.event.kind === "run.done").length, 1);
  assert.equal(envelopes.at(-1)?.event.kind, "run.done");
  assert.equal((await getRunSession(run.runId))?.status, "completed");

  const history = await handle.fetchHistory();
  const retried = (history.events ?? []).filter(
    (e) => (e.activityTaskStartedEventAttributes?.attempt ?? 1) > 1,
  );
  assert.equal(retried.length, 1, "exactly one Activity should be on attempt 2");

  say(`PASS: model calls were ${calls.join(", ")}`);
  await disconnectRedis();
  await (await getTemporalClient()).connection.close();
}

main()
  .catch((error) => {
    console.error("FAIL", error);
    process.exitCode = 1;
  })
  .finally(() => {
    worker?.kill("SIGKILL");
    setTimeout(() => process.exit(), 500).unref();
  });
