// test-budget:allow-standalone-db: the API and controller are separate processes sharing real leases.
// Fork suite. Two environments of one server: one is named in PAPERCLIP_RUNNER_REMOTE_BINARY_PATH_BY_ENVIRONMENT.
// Its tasks start the program the map names, and the other's start the server's own setting. Real API, controller,
// Postgres, SSH host and Runner programs; what is read is the program file each task's machine was given.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { beforeAll, describe, vi } from "vitest";
import { agents, createDb, environments, issues } from "@paperclipai/db";
import { buildSshEnvLabFixtureConfig, shellQuote, stopSshEnvLabFixture } from "@paperclipai/adapter-utils/ssh";
import { aiConnectionService } from "../services/ai-connections.js";
import { collectEnvironmentSecretRefs, normalizeEnvironmentConfigForPersistence } from "../services/environment-config.js";
import { secretService } from "../services/secrets.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { maintenanceTest } from "./helpers/maintenance/routes-test-harness.js";
import { createMaintenanceS3Boundary } from "./helpers/maintenance/s3-boundary.js";
import { startMaintenanceServer, withMaintenanceProvider } from "./helpers/maintenance/server-harness.js";
import { bins, prepareMaintenanceRuntimeAcrossWorkers, startHost } from "./helpers/stopped-ssh-workspace-scenarios.js";

const sha256 = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex");

/** The digests of the Runner programs under a task's directory on its machine. */
async function programsIn(cwd: string) {
  const entries = await readdir(join(cwd, ".paperclip-runtime"), { withFileTypes: true, recursive: true });
  const programs = entries.filter(entry => entry.isFile() && entry.name === "paperclip-runnerd");
  return [...new Set(await Promise.all(programs.map(async entry => sha256(await readFile(join(entry.parentPath, entry.name))))))];
}

describe("a Runner program per environment (fork)", () => {
  beforeAll(prepareMaintenanceRuntimeAcrossWorkers, 150_000);
  maintenanceTest("a task starts the program its environment names; another environment keeps the server's", async ({ databaseUrl, expect }) => {
    if (!bins) throw new Error("Build paperclip-runnerd and fake-codex-app-server before the native SSH suite");
    const { home: root, cleanup } = createIsolatedTestHome();
    const db = createDb(databaseUrl, { maxConnections: 3 });
    const runtimeSecrets = { PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"),
      PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: randomUUID(),
      PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID() };
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", runtimeSecrets.PAPERCLIP_SECRETS_MASTER_KEY);
    vi.stubEnv("PAPERCLIP_HOME", join(root, "setup"));
    let host: Awaited<ReturnType<typeof startHost>> | undefined;
    let api: Awaited<ReturnType<typeof startMaintenanceServer>> | undefined, controller: typeof api;
    const runs = () => db.$client`select r.id, r.status, r.error_code, i.title as task, r.runner_profile_json#>>'{remoteWorkspace,remoteCwd}' as cwd,
      exists(select 1 from heartbeat_run_events e where e.run_id = r.id and e.event_type = 'turn.accepted') as accepted
      from heartbeat_runs r join issues i on i.id = r.issue_id order by i.title, r.created_at`;
    const storage = createMaintenanceS3Boundary();
    try {
      host = await startHost(root);
      const config = await buildSshEnvLabFixtureConfig(host);
      const command = join(root, "provider");
      await writeFile(command, `#!/bin/sh
if [ "$1" = --version ]; then echo 'codex-cli 0.999.0'; exit 0; fi
exec ${shellQuote(join(bins, "fake-codex-app-server"))} --state-file-in-codex-home --durable-turn-ids --hold-turn "$@"
`, { mode: 0o700 });
      // Two working programs that differ only in the bytes after the executable's end.
      const program = await readFile(join(bins, "paperclip-runnerd"));
      const own = Buffer.concat([program, Buffer.from("own")]), all = Buffer.concat([program, Buffer.from("all")]);
      await writeFile(join(root, "runnerd-own"), own, { mode: 0o700 });
      await writeFile(join(root, "runnerd-all"), all, { mode: 0o700 });
      const mapped = randomUUID(), other = randomUUID();
      await withMaintenanceProvider(storage.server, async endpoint => {
        const preload = join(root, "environment.cjs");
        await writeFile(preload, `Object.assign(process.env,${JSON.stringify({
          PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test", PAPERCLIP_STORAGE_S3_REGION: "us-east-1",
          PAPERCLIP_STORAGE_S3_ENDPOINT: endpoint, PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true", AWS_EC2_METADATA_DISABLED: "true",
          AWS_ACCESS_KEY_ID: "maintenance-fixture", AWS_SECRET_ACCESS_KEY: "maintenance-fixture",
          PAPERCLIP_SECRETS_MASTER_KEY: runtimeSecrets.PAPERCLIP_SECRETS_MASTER_KEY, PAPERCLIP_RUNNER_REMOTE_CODEX_PATH: command,
          PAPERCLIP_RUNNER_REMOTE_BINARY_PATH: join(root, "runnerd-all"),
          PAPERCLIP_RUNNER_REMOTE_BINARY_PATH_BY_ENVIRONMENT: JSON.stringify({ [mapped]: join(root, "runnerd-own") }),
        })});`, { mode: 0o600 });
        const common = { childPreload: pathToFileURL(preload), runtimeSecrets };
        try {
          api = await startMaintenanceServer(databaseUrl, { ...common, serverRole: "api" });
          const { id: companyId } = await api.api<{ id: string }>("POST", "/companies", { name: "Two programs" });
          const synthetic = randomUUID();
          const account = await aiConnectionService(db).save(companyId, "local-board", { provider: "openai", method: "api_key",
            ownership: "personal", name: "Loopback", apiKey: synthetic, agentIds: [], allAgents: true }, synthetic);
          const tasks: string[] = [];
          for (const [index, environmentId] of [mapped, other].entries()) {
            const name = environmentId === mapped ? "mapped" : "other";
            const stored = await normalizeEnvironmentConfigForPersistence({ db, companyId, environmentName: name, driver: "ssh",
              secretProvider: "local_encrypted", config: { ...config, useHostAuth: false } });
            await db.insert(environments).values({ id: environmentId, driver: "ssh", name, config: stored });
            await secretService(db).replaceSecretRefsForInstanceTarget({ targetType: "environment", targetId: environmentId },
              await collectEnvironmentSecretRefs({ db, environment: { id: environmentId, driver: "ssh", config: stored } }));
            const [agent] = await db.insert(agents).values({ companyId, name: `Writer ${name}`, adapterType: "paperclip_runner", role: "engineer",
              status: "idle", lifecycleState: "ready", defaultEnvironmentId: environmentId,
              adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" },
              runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "delegated", connectionId: account.connectionId,
                grantId: account.grantId }, heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
            const [issue] = await db.insert(issues).values({ companyId, title: name, identifier: `TWO-${index + 1}`, issueNumber: index + 1,
              status: "in_progress", workMode: "standard", assigneeAgentId: agent!.id, responsibleUserId: "local-board",
              workspaceSelection: { version: 1, source: "explicit", selection: { kind: "task_directory" } } }).returning();
            tasks.push(issue!.id);
          }
          controller = await startMaintenanceServer(databaseUrl, { ...common, serverRole: "controller" });
          for (const id of tasks) await api.api("POST", `/issues/${id}/comments`, { body: "Write one line." });
          await expect.poll(runs, { timeout: 90_000 }).toMatchObject([
            { task: "mapped", accepted: true, error_code: null }, { task: "other", accepted: true, error_code: null }]);
          const [first, second] = await runs();
          expect({ mapped: await programsIn(first!.cwd), other: await programsIn(second!.cwd) })
            .toEqual({ mapped: [sha256(own)], other: [sha256(all)] });
        } finally {
          try { for (const run of await runs()) if (run.status === "running") await api?.api("POST", `/heartbeat-runs/${run.id}/cancel`, {}); }
          finally { try { await controller?.stop(); } finally { await api?.stop(); } }
        }
      });
    } finally {
      vi.unstubAllEnvs();
      await db.$client.end();
      if (host) await stopSshEnvLabFixture(host);
      cleanup();
    }
  }, 210_000);
});
