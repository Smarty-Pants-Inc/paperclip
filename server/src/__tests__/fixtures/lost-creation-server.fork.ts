// Fork: a server of its own process, so that a test can end it and start the next one. It asks for sandboxes and runs the
// cleanup pass of the product. The provider's worker runs under it, and a test can take that worker away.
import { join } from "node:path";
import { createDb, type Db } from "@paperclipai/db";
import type { Environment, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { environmentRuntimeService } from "../../services/environment-runtime.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { createPluginWorkerManager } from "../../services/plugin-worker-manager.js";

export type LostCreationServerRequest =
  | { ask: "create"; companyId: string; agentId: string; runId: string; environment: Environment }
  | { ask: "sweep" }
  | { ask: "worker"; running: boolean }
  | { ask: "mark"; mark: string };

const db = createDb(process.env.DATABASE_URL!) as unknown as Db;
const pluginId = process.env.LOST_CREATION_PLUGIN_ID!;
const manifest = JSON.parse(process.env.LOST_CREATION_MANIFEST!) as PaperclipPluginManifestV1;
const manager = createPluginWorkerManager();
const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
const heartbeat = heartbeatService(db, { environmentRuntime: runtime, pluginWorkerManager: manager });

const startWorker = () => manager.startWorker(pluginId, {
  entrypointPath: join(import.meta.dirname, manifest.entrypoints.worker!), manifest, config: {},
  execArgv: ["--import", import.meta.resolve("tsx")], instanceInfo: { instanceId: pluginId, hostVersion: "1.0.0" },
  apiVersion: 1, hostHandlers: {}, env: { LOST_CREATION_PROVIDER_DIR: process.env.LOST_CREATION_PROVIDER_DIR! },
});

async function answer(request: LostCreationServerRequest): Promise<unknown> {
  if (request.ask === "sweep") return heartbeat.sweepPendingCleanupLeases();
  // The log is written in order, so everything logged before this line is before it for the reader too.
  if (request.ask === "mark") return void process.stdout.write(`${request.mark}\n`);
  if (request.ask === "worker") {
    if (request.running !== manager.isRunning(pluginId)) await (request.running ? startWorker() : manager.stopWorker(pluginId));
    return;
  }
  return runtime.acquireRunLease({ companyId: request.companyId, agentId: request.agentId, issueId: null,
    heartbeatRunId: request.runId, environment: request.environment, persistedExecutionWorkspace: null })
    .then(() => "answered", error => String(error?.message ?? error));
}

process.on("message", ({ id, request }: { id: number; request: LostCreationServerRequest }) => {
  void answer(request).then(value => process.send!({ id, value }), error => process.send!({ id, error: String(error?.stack ?? error) }));
});
process.on("disconnect", () => process.exit(0));
await startWorker();
process.send!({ ready: true });
