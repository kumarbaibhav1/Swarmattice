import { loadEnvConfig } from "@next/env";
import { temporalConnectionOptions } from "./connectionOptions";
import { DEFAULT_TEMPORAL_TASK_QUEUE, HEARTBEAT_INTERVAL_MS } from "./constants";

async function main() {
  loadEnvConfig(process.cwd());
  const [{ NativeConnection, Worker }, activities] = await Promise.all([
    import("@temporalio/worker"),
    import("./activities"),
  ]);
  const connectionOptions = temporalConnectionOptions();
  const { address } = connectionOptions;
  const connection = await NativeConnection.connect(connectionOptions);
  const worker = await Worker.create({
    connection,
    namespace: process.env.TEMPORAL_NAMESPACE ?? "default",
    taskQueue: process.env.TEMPORAL_TASK_QUEUE ?? DEFAULT_TEMPORAL_TASK_QUEUE,
    workflowsPath: require.resolve("./workflows"),
    activities,
    // The SDK batches heartbeats by default; send them at the rate we emit them.
    maxHeartbeatThrottleInterval: HEARTBEAT_INTERVAL_MS,
  });

  console.log(`Swarmattice Temporal worker polling ${address}`);
  await worker.run();
}

main().catch((error) => {
  console.error("Temporal worker failed", error);
  process.exitCode = 1;
});
