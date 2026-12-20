import { execFileSync } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { beforeAll, describe, vi } from "vitest";
import { agents, createDb, environments, issues } from "@paperclipai/db";
import { buildSshEnvLabFixtureConfig, shellQuote, startSshEnvLabFixture, stopSshEnvLabFixture } from "@paperclipai/adapter-utils/ssh";
import { aiConnectionService } from "../services/ai-connections.js";
import { collectEnvironmentSecretRefs, normalizeEnvironmentConfigForPersistence } from "../services/environment-config.js";
import { secretService } from "../services/secrets.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { maintenanceTest } from "./helpers/maintenance/routes-test-harness.js";
import { prepareMaintenanceRuntime } from "./helpers/maintenance/runtime-build.js";
import { createMaintenanceS3Boundary } from "./helpers/maintenance/s3-boundary.js";
import { startMaintenanceServer, withMaintenanceProvider } from "./helpers/maintenance/server-harness.js";

const target = resolve(import.meta.dirname, "../../../packages/paperclip-runner/runner/target");
const bins = ["release", "debug"].map(mode => join(target, mode)).find(dir =>
  existsSync(join(dir, "paperclip-runnerd")) && existsSync(join(dir, "fake-codex-app-server")));

// The dedicated SSH machine must see all its processes, not the CI host's other users.
async function startHost(root: string) {
  const home = join(root, "ssh-home");
  await mkdir(home);
  // A caller already running the entire suite under bwrap --unshare-pid need not nest user namespaces.
  const isolated = (await readFile("/proc/1/comm", "utf8")).trim() === "bwrap";
  const prefix = isolated ? [] : ["bwrap", "--die-with-parent", "--unshare-pid", "--ro-bind", "/", "/", "--dev", "/dev",
    "--proc", "/proc", "--bind", root, root, "--"];
  if (!isolated) execFileSync("bwrap", [...prefix.slice(1), "true"], { stdio: "inherit" });
  const args = [...prefix, "/usr/sbin/sshd", "-o", "PermitUserRC=no", "-o",
    `SetEnv=HOME=${home} PATH=${dirname(process.execPath)}:/usr/local/bin:/usr/bin:/bin`];
  await writeFile(join(root, "sshd"), `#!/bin/sh\nexec ${args.map(shellQuote).join(" ")} "$@"\n`, { mode: 0o700 });
  const path = process.env.PATH;
  try {
    process.env.PATH = `${root}:${path}`;
    return await startSshEnvLabFixture({ statePath: join(root, "host", "state.json") });
  } finally { process.env.PATH = path; }
}

// test-budget:allow-standalone-db: the API and controller are separate processes sharing real leases.
describe("a person stops a native writer on SSH", () => {
  beforeAll(prepareMaintenanceRuntime, 150_000);
  maintenanceTest("saves the files once and runs the next comment without replaying the stopped turn", async ({ databaseUrl, expect }) => {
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
    const agentId = randomUUID(), issueId = randomUUID();
    const runs = () => db.$client`select r.id, r.status, r.error_code, r.runner_profile_json#>>'{remoteWorkspace,state}' as workspace,
      r.runner_profile_json#>>'{remoteWorkspace,remoteCwd}' as cwd, l.status as lease,
      exists(select 1 from heartbeat_run_events e where e.run_id = r.id and e.event_type = 'turn.accepted') as accepted
      from heartbeat_runs r left join environment_leases l on l.heartbeat_run_id = r.id
      where r.agent_id = ${agentId} and r.issue_id = ${issueId} order by r.created_at`;
    const stop = (id: string) => api!.api("POST", `/heartbeat-runs/${id}/cancel`, {});
    const comment = (body: string) => api!.api("POST", `/issues/${issueId}/comments`, { body });
    const storage = createMaintenanceS3Boundary();
    try {
      host = await startHost(root);
      const config = await buildSshEnvLabFixtureConfig(host);
      const command = join(root, "provider");
      await writeFile(command, `#!/bin/sh
if [ "$1" = --version ]; then echo 'codex-cli 0.999.0'; exit 0; fi
exec ${shellQuote(join(bins, "fake-codex-app-server"))} --state-file-in-codex-home --durable-turn-ids --hold-turn "$@"
`, { mode: 0o700 });
      await withMaintenanceProvider(storage.server, async endpoint => {
        const preload = join(root, "environment.cjs");
        await writeFile(preload, `Object.assign(process.env,${JSON.stringify({
          PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test", PAPERCLIP_STORAGE_S3_REGION: "us-east-1",
          PAPERCLIP_STORAGE_S3_ENDPOINT: endpoint, PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
          PAPERCLIP_SECRETS_MASTER_KEY: runtimeSecrets.PAPERCLIP_SECRETS_MASTER_KEY, AWS_EC2_METADATA_DISABLED: "true",
          AWS_ACCESS_KEY_ID: "maintenance-fixture", AWS_SECRET_ACCESS_KEY: "maintenance-fixture",
          PAPERCLIP_RUNNER_REMOTE_BINARY_PATH: join(bins, "paperclip-runnerd"), PAPERCLIP_RUNNER_REMOTE_CODEX_PATH: command,
        })});`, { mode: 0o600 });
        const common = { childPreload: pathToFileURL(preload), runtimeSecrets };
        try {
          api = await startMaintenanceServer(databaseUrl, { ...common, serverRole: "api" });
          const { id: companyId } = await api.api<{ id: string }>("POST", "/companies", { name: "Stop and continue" });
          const synthetic = randomUUID();
          const account = await aiConnectionService(db).save(companyId, "local-board", { provider: "openai", method: "api_key",
            ownership: "personal", name: "Loopback", apiKey: synthetic, agentIds: [], allAgents: true }, synthetic);
          const stored = await normalizeEnvironmentConfigForPersistence({ db, companyId, environmentName: "Loopback", driver: "ssh",
            secretProvider: "local_encrypted", config: { ...config, useHostAuth: false } });
          const [env] = await db.insert(environments).values({ driver: "ssh", name: "Loopback", config: stored }).returning();
          await secretService(db).replaceSecretRefsForInstanceTarget({ targetType: "environment", targetId: env!.id },
            await collectEnvironmentSecretRefs({ db, environment: { id: env!.id, driver: "ssh", config: stored } }));
          await db.insert(agents).values({ companyId, id: agentId, name: "Writer", adapterType: "paperclip_runner", role: "engineer",
            status: "idle", lifecycleState: "ready", defaultEnvironmentId: env!.id,
            adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" },
            runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "delegated", connectionId: account.connectionId,
              grantId: account.grantId }, heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } });
          await db.insert(issues).values({ companyId, id: issueId, title: "Write a note", identifier: "STO-1", issueNumber: 1,
            status: "in_progress", workMode: "standard", assigneeAgentId: agentId, responsibleUserId: "local-board",
            workspaceSelection: { version: 1, source: "explicit", selection: { kind: "task_directory" } } });
          controller = await startMaintenanceServer(databaseUrl, { ...common, serverRole: "controller" });
          await comment("Write one line.");
          await expect.poll(runs, { timeout: 60_000 }).toMatchObject([{ accepted: true, workspace: "prepared" }]);
          const [first] = await runs();
          expect(first!.cwd.startsWith(`${root}/`)).toBe(true);
          const note = randomUUID();
          await writeFile(join(first!.cwd, "note.txt"), note);
          await stop(first!.id);
          await expect.poll(runs, { timeout: 45_000 }).toMatchObject([{ status: "cancelled", lease: "expired" }]);
          await stop(first!.id);
          await comment("Read the note.");
          await expect.poll(runs, { timeout: 30_000 }).toMatchObject([
            { id: first!.id, status: "cancelled", workspace: "saved" }, { accepted: true },
          ]);
          const [, next] = await runs();
          expect(await readFile(join(next!.cwd, "note.txt"), "utf8")).toBe(note);
          const saves = await db.$client`select id from workspace_operations where heartbeat_run_id = ${first!.id}
            and phase = 'remote_workspace_snapshot' and status = 'succeeded' and metadata->>'boundary' = 'final'`;
          expect(saves).toHaveLength(1);
          expect(storage.snapshot().errors).toEqual([]);
        } finally {
          try { for (const r of await runs()) if (r.status === "running") await stop(r.id); }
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
