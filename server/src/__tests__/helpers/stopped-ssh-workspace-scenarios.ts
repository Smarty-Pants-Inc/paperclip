import { execFileSync } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import type { IncomingMessage, ServerResponse } from "node:http";
import { mkdir, mkdtemp, readdir, readFile, readlink, rename, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { pathToFileURL } from "node:url";
import { beforeAll, describe, vi } from "vitest";
import { agents, createDb, environments, issues } from "@paperclipai/db";
import { buildSshEnvLabFixtureConfig, runSshCommand, shellQuote, startSshEnvLabFixture, stopSshEnvLabFixture } from "@paperclipai/adapter-utils/ssh";
import { aiConnectionService } from "../../services/ai-connections.js";
import { collectEnvironmentSecretRefs, normalizeEnvironmentConfigForPersistence } from "../../services/environment-config.js";
import { secretService } from "../../services/secrets.js";
import { nativeWorkspaceFinalizationLockKey } from "../../services/native-runtime/native-workspace-finalization-ownership.js";
import { restoreRemoteWorkspaceArchive } from "../../services/remote-workspace-snapshot-archive.js";
import { getWorkspaceSnapshot, loadWorkspaceSnapshotArchive } from "../../services/remote-workspace-snapshot-storage.js";
import { getStorageService } from "../../storage/index.js";
import { createIsolatedTestHome } from "./isolated-test-home.js";
import { maintenanceTest } from "./maintenance/routes-test-harness.js";
import { prepareMaintenanceRuntime } from "./maintenance/runtime-build.js";
import { createMaintenanceS3Boundary } from "./maintenance/s3-boundary.js";
import { startMaintenanceServer, withMaintenanceProvider } from "./maintenance/server-harness.js";

const repoRoot = resolve(import.meta.dirname, "../../../..");
const target = join(repoRoot, "packages/paperclip-runner/runner/target");
export const bins = ["release", "debug"].map(mode => join(target, mode)).find(dir =>
  existsSync(join(dir, "paperclip-runnerd")) && existsSync(join(dir, "fake-codex-app-server")));

// Every saved path with its content digest, link target or kind. Runner state is never saved.
async function files(root: string, relative = ""): Promise<Record<string, string>> {
  const found: Record<string, string> = {};
  for (const entry of await readdir(join(root, relative), { withFileTypes: true })) {
    const path = relative ? `${relative}/${entry.name}` : entry.name;
    if (path === ".paperclip-runtime") continue;
    if (entry.isDirectory()) Object.assign(found, { [`${path}/`]: "directory" }, await files(root, path));
    else if (entry.isFile()) found[path] = createHash("sha256").update(await readFile(join(root, path))).digest("hex");
    else found[path] = entry.isSymbolicLink() ? `link ${await readlink(join(root, path))}` : "other";
  }
  return found;
}

// The dedicated SSH machine must see all its processes, not the CI host's other users.
export async function startHost(root: string) {
  const home = join(root, "ssh-home");
  await mkdir(home);
  // A caller already running the entire suite under bwrap --unshare-pid need not nest user namespaces.
  const isolated = (await readFile("/proc/1/comm", "utf8")).trim() === "bwrap";
  const prefix = isolated ? [] : ["bwrap", "--die-with-parent", "--unshare-pid", "--ro-bind", "/", "/", "--dev", "/dev",
    "--proc", "/proc", "--bind", root, root, "--"];
  if (!isolated) execFileSync("bwrap", [...prefix.slice(1), "true"], { stdio: "inherit" });
  // The SSH host's /tmp is read-only. Give snapshot capture private scratch outside the task directory.
  const args = [...prefix, "/usr/sbin/sshd", "-o", "PermitUserRC=no", "-o",
    `SetEnv=HOME=${home} TMPDIR=${home} PATH=${dirname(process.execPath)}:/usr/local/bin:/usr/bin:/bin`];
  await writeFile(join(root, "sshd"), `#!/bin/sh\nexec ${args.map(shellQuote).join(" ")} "$@"\n`, { mode: 0o700 });
  const path = process.env.PATH;
  try {
    process.env.PATH = `${root}:${path}`;
    return await startSshEnvLabFixture({ statePath: join(root, "host", "state.json") });
  } finally { process.env.PATH = path; }
}

export const STOPPED_SSH_SCENARIOS = ["quiet", "detached child", "lost lease", "lost owner", "unreachable", "repair refused",
  "unverified history", "busy finalizer", "board repair", "interrupted finalizer", "outside loop", "write during save",
  "rejected upload retry", "unchanged retry", "unchanged quiet"] as const;
export type StoppedSshScenario = typeof STOPPED_SSH_SCENARIOS[number];

async function buildOwnerIsAlive(lock: string) {
  const [owner] = await readdir(lock).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return []; // Released since the failed rename.
    throw error;
  });
  if (!owner) return false;
  if (!/^[1-9]\d*$/.test(owner)) throw new Error(`Invalid maintenance build lock: ${lock}`);
  try {
    process.kill(Number(owner), 0);
    return true;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ESRCH") throw error;
    // Remove only the dead PID's entry. Another waiter may already own the lock.
    await rm(join(lock, owner), { force: true });
    return false;
  }
}

// Vitest forks share the build outputs, but not prepareMaintenanceRuntime's promise.
export async function prepareMaintenanceRuntimeAcrossWorkers() {
  const key = createHash("sha256").update(repoRoot).digest("hex").slice(0, 12);
  const stem = join(tmpdir(), `paperclip-runner-test-build-${key}`);
  const lock = `${stem}.lock`;
  const built = `${stem}.built-${process.ppid}`;
  const deadline = Date.now() + 140_000;
  const candidate = await mkdtemp(`${stem}.worker-`);
  try {
    // Publish a nonempty directory atomically: no crash window between locking
    // and recording the owner. POSIX rename cannot replace a nonempty lock.
    await writeFile(join(candidate, String(process.pid)), String(process.pid));
    for (;;) {
      try {
        await rename(candidate, lock);
        break;
      } catch (error) {
        if (!["EEXIST", "ENOTEMPTY"].includes((error as NodeJS.ErrnoException).code ?? "")) throw error;
      }
      if (Date.now() >= deadline) throw new Error(`Timed out waiting for the maintenance build: ${lock}`);
      if (await buildOwnerIsAlive(lock)) await delay(500);
    }
    try {
      if (existsSync(built)) return;
      await prepareMaintenanceRuntime();
      await writeFile(built, String(process.pid));
    } finally {
      await rename(lock, candidate);
    }
  } finally {
    await rm(candidate, { recursive: true, force: true });
  }
}

// Each test file runs a few scenarios, so that no file exceeds the per-file time budget.
// test-budget:allow-standalone-db: the API and controller are separate processes sharing real leases.
export function describeStoppedSshWorkspace(scenarios: readonly StoppedSshScenario[]) {
describe("a person stops a native writer on SSH", () => {
  beforeAll(prepareMaintenanceRuntimeAcrossWorkers, 150_000);
  for (const scenario of scenarios)
  maintenanceTest(`Stop then a new comment: ${scenario}`, async ({ databaseUrl, expect }) => {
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
    const comment = (body: string) => api!.api<{ id: string }>("POST", `/issues/${issueId}/comments`, { body });
    const storage = createMaintenanceS3Boundary();
    try {
      host = await startHost(root);
      const config = await buildSshEnvLabFixtureConfig(host);
      const command = join(root, "provider");
      await writeFile(command, `#!/bin/sh
if [ "$1" = --version ]; then echo 'codex-cli 0.999.0'; exit 0; fi
exec ${shellQuote(join(bins, "fake-codex-app-server"))} --state-file-in-codex-home --durable-turn-ids --hold-turn \
  --request-log ${shellQuote(join(root, "provider-requests.jsonl"))} "$@"
`, { mode: 0o700 });
      await withMaintenanceProvider(storage.server, async endpoint => {
        const preload = join(root, "environment.cjs");
        const storageEnvironment = {
          PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test", PAPERCLIP_STORAGE_S3_REGION: "us-east-1",
          PAPERCLIP_STORAGE_S3_ENDPOINT: endpoint, PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true", AWS_EC2_METADATA_DISABLED: "true",
          AWS_ACCESS_KEY_ID: "maintenance-fixture", AWS_SECRET_ACCESS_KEY: "maintenance-fixture",
        };
        await writeFile(preload, `Object.assign(process.env,${JSON.stringify({ ...storageEnvironment,
          PAPERCLIP_SECRETS_MASTER_KEY: runtimeSecrets.PAPERCLIP_SECRETS_MASTER_KEY,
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
          try {
            await expect.poll(runs, { timeout: 60_000 }).toMatchObject([{ accepted: true, workspace: "prepared" }]);
          } catch (error) {
            console.error("SSH first turn not accepted", (await runs()).map(({ status, error_code, workspace }) =>
              ({ status, errorCode: error_code, workspace })));
            throw error;
          }
          const [first] = await runs();
          expect(first!.cwd.startsWith(`${root}/`)).toBe(true);
          const note = randomUUID();
          // The unchanged cases leave the files as the last save had them.
          const writesNote = scenario !== "unchanged retry" && scenario !== "unchanged quiet";
          const quiet = scenario === "quiet" || scenario === "unchanged quiet";
          if (writesNote) await writeFile(join(first!.cwd, "note.txt"), note);
          if (scenario === "detached child") {
            // A tool which will keep writing independently of the Runner, until the test releases it.
            const child = `const fs=require('node:fs'); const fd=fs.openSync('extra','a');
              setInterval(()=>{if(!fs.existsSync('write')){fs.writeFileSync('gone','');process.exit()}
              fs.writeSync(fd,'x')},100);`;
            await writeFile(join(first!.cwd, "write"), "");
            const launch = `require('node:child_process').spawn(process.execPath,['-e',${JSON.stringify(child)}],
              {detached:true,stdio:'ignore'}).unref()`;
            await runSshCommand(config, `cd ${shellQuote(first!.cwd)} && node -e ${shellQuote(launch)}`);
            await expect.poll(() => existsSync(join(first!.cwd, "extra"))).toBe(true);
          }
          if (scenario === "outside loop") {
            // A loop left by an earlier session. Its cwd is outside the task directory, and it opens,
            // appends to and closes a task file between any two samples.
            await runSshCommand(config, `cd / && setsid -f sh -c 'i=0; while [ "$i" -lt 150 ]; do date >> "$1/log"; sleep 1; i=$((i+1)); done' loop ${
              shellQuote(first!.cwd)} </dev/null >/dev/null 2>&1`);
            await expect.poll(() => existsSync(join(first!.cwd, "log"))).toBe(true);
          }
          const holdUpload = scenario === "write during save" || scenario === "rejected upload retry";
          if (holdUpload) {
            await db.$client.unsafe(`create function hold_upload() returns trigger language plpgsql as $$ begin
              perform pg_advisory_xact_lock(4109, 2); return new; end $$;
              create trigger hold_upload after update of status on execution_workspace_snapshots
                for each row when (new.status='uploaded') execute function hold_upload()`);
          }
          const retried = scenario === "rejected upload retry" || scenario === "unchanged retry";
          let headHeld = false, releaseHead = () => {};
          if (scenario === "unchanged retry") {
            // Without the per-tree capture cache, the first save makes a full capture of its own, which
            // matches the last save. Hold its check of the last save's stored copy: that runs after the
            // capture and before the second check.
            await rm(join(first!.cwd, ".paperclip-runtime", "workspace-capture-cache"), { recursive: true, force: true });
            const [last] = await db.$client`select object_key from execution_workspace_snapshots
              where source_run_id=${first!.id} and parent_snapshot_id is null and status='committed'`;
            const released = new Promise<void>(resolve => { releaseHead = () => resolve(); });
            const [handler] = storage.server.listeners("request") as Array<(req: IncomingMessage, res: ServerResponse) => void>;
            storage.server.removeAllListeners("request");
            storage.server.on("request", (req: IncomingMessage, res: ServerResponse) => {
              if (!headHeld && req.method === "HEAD"
                && decodeURIComponent(new URL(req.url ?? "/", "http://s3").pathname).endsWith(`/${last!.object_key}`)) {
                headHeld = true;
                void released.then(() => handler!(req, res));
              } else handler!(req, res);
            });
          }
          if (retried) {
            // The repair write fails once, after the first save was rejected.
            await db.$client.unsafe(`create sequence repair_refusals;
              create function refuse_repair_once() returns trigger language plpgsql as $$ begin
                if nextval('repair_refusals') = 1 then raise exception 'fixture repair write refused once'; end if;
                return new; end $$;
              create trigger refuse_repair_once before insert on issue_recovery_actions for each row
                when (new.evidence ? 'sshWorkspaceRepair') execute function refuse_repair_once()`);
          }
          const stoppedFiles = quiet ? await files(first!.cwd) : undefined;
          if (scenario === "lost lease" || scenario === "lost owner") {
            // Cross the fence after the upload but before publication, not at admission.
            await db.$client.unsafe(`create function change_owner() returns trigger language plpgsql as $$ begin
              ${scenario === "lost lease" ? `update environment_leases set expires_at=now() where heartbeat_run_id=new.source_run_id;`
                : `update heartbeat_runs set runner_profile_json=jsonb_set(runner_profile_json,
                  '{nativeWorkspaceFinalizationOwner,token}', '"changed"') where id=new.source_run_id;`}
              return new; end $$;
              create trigger change_owner after update of status on execution_workspace_snapshots
                for each row when (new.status='uploaded') execute function change_owner()`);
          }
          if (scenario === "unverified history" || scenario === "repair refused" || scenario === "board repair") {
            // No receipt exists for this identity: never infer a history seal from a suspended Runner.
            await db.$client`update heartbeat_runs set driver_kind='pi_rpc' where id=${first!.id}`;
          }
          if (scenario === "repair refused") {
            await db.$client.unsafe(`create function refuse_repair() returns trigger language plpgsql as $$ begin
              raise exception 'fixture repair write refused'; end $$;
              create trigger refuse_repair before insert on issue_recovery_actions for each row
                when (new.evidence ? 'sshWorkspaceRepair') execute function refuse_repair()`);
          }
          if (scenario === "unreachable") {
            // Refuse new SSH connections without removing the workspace or the running transport.
            await writeFile(host!.authorizedKeysPath, "");
          }
          const deferred = async () => [...await db.$client`select status, released_at is null as pending,
            metadata#>>'{releaseDeferral,reason}' as reason from environment_leases where heartbeat_run_id=${first!.id}`];
          if (scenario === "busy finalizer") {
            await db.$client.begin(async tx => {
              await tx`select pg_advisory_xact_lock(hashtextextended(${nativeWorkspaceFinalizationLockKey(companyId, first!.id)}, 0))`;
              await stop(first!.id);
              await expect.poll(async () => (await deferred())[0]?.reason, { timeout: 30_000 }).toBeTruthy();
              expect(await deferred()).toEqual([{ status: "active", pending: true, reason: "workspace_owner_active" }]);
            });
            return;
          }
          if (scenario === "interrupted finalizer") {
            // Stall the first final save after its durable owner committed. Kill only the
            // test controller, while the advisory lock and the receipt are both live.
            await db.$client.unsafe(`create function hold_final() returns trigger language plpgsql as $$ begin
              perform pg_advisory_xact_lock(4109, 1); return new; end $$;
              create trigger hold_final before insert on workspace_operations for each row
                when (new.phase='remote_workspace_snapshot' and new.metadata->>'boundary'='final') execute function hold_final()`);
            const previous = controller!;
            await db.$client.begin(async tx => {
              await tx`select pg_advisory_xact_lock(4109, 1)`;
              await stop(first!.id);
              await expect.poll(async () => [...await tx`select (runner_profile_json#>>'{nativeWorkspaceFinalizationOwner,pid}')::int as owner
                from heartbeat_runs where id=${first!.id} and status='cancelled' and exists
                (select 1 from pg_locks where pid in (select pid from pg_stat_activity where datname = current_database()) and locktype='advisory' and classid=4109 and objid=1 and not granted)`],
              { timeout: 30_000 }).toEqual([{ owner: previous.pid }]);
              process.kill(previous.pid!, "SIGKILL");
              // PostgreSQL can keep waiting on the test barrier after the client
              // is gone. Release it only after the controller itself has exited.
              await expect.poll(() => {
                try { process.kill(previous.pid!, 0); return false; }
                catch (error) { if ((error as NodeJS.ErrnoException).code === "ESRCH") return true; throw error; }
              }).toBe(true);
            });
            await previous.stop();
            controller = await startMaintenanceServer(databaseUrl, { ...common, serverRole: "controller" });
            expect(controller.pid).not.toBe(previous.pid);
            await expect.poll(async () => [...await db.$client`select evidence#>>'{sshWorkspaceRepair,reason}' as reason
              from issue_recovery_actions where source_issue_id=${issueId} and evidence ? 'sshWorkspaceRepair'`],
            { timeout: 30_000 }).toEqual([{ reason: "interrupted" }]);
            // The abandoned claim is retired, and nothing it started was published.
            expect([...await db.$client`select runner_profile_json ? 'nativeWorkspaceFinalizationOwner' as claimed
              from heartbeat_runs where id=${first!.id}`]).toEqual([{ claimed: false }]);
            expect([...await db.$client`select id from workspace_operations where heartbeat_run_id=${first!.id}
              and phase='remote_workspace_snapshot' and status='succeeded' and metadata->>'boundary'='final'`]).toEqual([]);
          } else if (holdUpload) {
            // Change the task files after the upload and before the second check.
            await db.$client.begin(async tx => {
              await tx`select pg_advisory_xact_lock(4109, 2)`;
              await stop(first!.id);
              await expect.poll(async () => [...await tx`select 1 as waiting from pg_locks
                where pid in (select pid from pg_stat_activity where datname = current_database()) and locktype='advisory' and classid=4109 and objid=2 and not granted`], { timeout: 60_000 }).toHaveLength(1);
              if (scenario === "write during save") await writeFile(join(first!.cwd, "late.txt"), note);
              else {
                await writeFile(join(first!.cwd, "write"), "");
                const child = `const fs=require('node:fs'); const fd=fs.openSync('extra','a');
                  setInterval(()=>{if(!fs.existsSync('write')){
                  fs.writeFileSync('gone','');process.exit()} fs.writeSync(fd,'x')},100);`;
                const launch = `require('node:child_process').spawn(process.execPath,['-e',${JSON.stringify(child)}],
                  {detached:true,stdio:'ignore'}).unref()`;
                await runSshCommand(config, `cd ${shellQuote(first!.cwd)} && node -e ${shellQuote(launch)}`);
                await expect.poll(() => existsSync(join(first!.cwd, "extra"))).toBe(true);
              }
            });
            if (scenario === "rejected upload retry") {
              // The rejection was not recorded. The writer then stops, and the release retries on its own.
              await expect.poll(async () => [...await db.$client`select is_called from repair_refusals`], { timeout: 30_000 })
                .toEqual([{ is_called: true }]);
              await expect.poll(deferred, { timeout: 30_000 }).toEqual([{ status: "active", pending: true, reason: "workspace_retention_busy" }]);
              await rm(join(first!.cwd, "write"));
              await expect.poll(() => existsSync(join(first!.cwd, "gone"))).toBe(true);
            }
          } else await stop(first!.id);
          if (scenario === "unchanged retry") {
            // The capture matched the last save. A late file arrives before the second check.
            await expect.poll(() => headHeld, { timeout: 60_000 }).toBe(true);
            await writeFile(join(first!.cwd, "late.txt"), note);
            releaseHead();
            // The second check rejects that save, and the repair write fails once. Nothing was uploaded.
            // The release then retries on its own, with the files now still.
            await expect.poll(async () => [...await db.$client`select is_called from repair_refusals`], { timeout: 30_000 })
              .toEqual([{ is_called: true }]);
            await expect.poll(deferred, { timeout: 30_000 }).toEqual([{ status: "active", pending: true, reason: "workspace_retention_busy" }]);
            expect([...await db.$client`select status from execution_workspace_snapshots where source_run_id=${first!.id}
              and parent_snapshot_id is not null`]).toEqual([{ status: "pending" }]);
          }
          if (scenario === "repair refused") {
            await expect.poll(deferred, { timeout: 30_000 }).toEqual([{ status: "active", pending: true, reason: "workspace_retention_busy" }]);
            expect(await readFile(join(first!.cwd, "note.txt"), "utf8")).toBe(note);
            return;
          }
          await expect.poll(runs, { timeout: retried ? 120_000 : 90_000 })
            .toMatchObject([{ status: "cancelled", lease: "expired" }]);
          if (scenario === "detached child") {
            // The repair is recorded and the lease released while the tool still writes. Then release it.
            await rm(join(first!.cwd, "write"));
            await expect.poll(() => existsSync(join(first!.cwd, "gone")), { timeout: 5_000 }).toBe(true);
          }
          if (stoppedFiles) {
            // The published save, restored into a fresh directory, holds exactly the stopped writer's files.
            const [saved] = await db.$client`select w.id, w.metadata#>>'{remoteWorkspace,snapshotId}' as snapshot,
              r.runner_profile_json#>>'{remoteWorkspace,state}' as state from execution_workspaces w, heartbeat_runs r
              where w.source_issue_id=${issueId} and r.id=${first!.id}`;
            expect(saved!.state).toBe("saved");
            for (const [key, value] of Object.entries(storageEnvironment)) vi.stubEnv(key, value);
            const reference = await getWorkspaceSnapshot(db, { companyId, workspaceId: saved!.id, snapshotId: saved!.snapshot });
            const archivePath = join(root, "published.pcws"), restored = join(root, "restored");
            await loadWorkspaceSnapshotArchive({ storage: getStorageService(), reference: reference!, targetPath: archivePath });
            await restoreRemoteWorkspaceArchive({ archivePath, targetDir: restored, expectedManifestDigest: reference!.manifestDigest });
            expect(await files(restored)).toEqual(stoppedFiles);
            if (writesNote) expect(stoppedFiles["note.txt"]).toBe(createHash("sha256").update(note).digest("hex"));
          }
          await stop(first!.id);
          // The task page shows a required repair, with no Retry, before the person writes again.
          const repairView = { workspaceRepairRequired: true, canRecordWorkspaceRepair: false, canRetry: false, canContinue: false };
          if (!quiet) expect((await api.api<{ executionBlocker?: unknown }>("GET", `/issues/${issueId}`)).executionBlocker)
            .toMatchObject({ ...repairView, savedMessageCount: 0 });
          const followUp = await comment("Read the note.");
          if (!quiet) {
            const repair = await db.$client`select id, owner_type, status, outcome, next_action, evidence#>>'{automaticRecovery,replay}' as replay,
              evidence#>>'{sshWorkspaceRepair,reason}' as reason
              from issue_recovery_actions where source_issue_id=${issueId} and evidence ? 'sshWorkspaceRepair'`;
            expect([...repair]).toMatchObject([{ owner_type: "board", status: "resolved", outcome: "blocked", replay: "blocked",
              next_action: expect.stringContaining("Your next message will wait") }]);
            const reason = { "outside loop": "ssh_writer_not_stopped", "write during save": "ssh_writer_not_stopped",
              "rejected upload retry": "earlier_save_unpublished", "unchanged retry": "earlier_save_unpublished" }[scenario as string];
            if (reason) expect(repair[0]!.reason).toBe(reason);
            if (scenario === "write during save" || scenario === "unchanged retry") {
              expect(await readFile(join(first!.cwd, "late.txt"), "utf8")).toBe(note);
            }
            if (scenario === "rejected upload retry") expect(existsSync(join(first!.cwd, "gone"))).toBe(true);
            if (scenario === "unverified history") expect(repair[0]!.next_action).toContain("Pi conversation seal not verified");
            const view = await api.api<{ executionBlocker?: { nextAction?: string } }>("GET", `/issues/${issueId}`);
            expect(view.executionBlocker?.nextAction).toContain("Your next message will wait");
            expect(view.executionBlocker).toMatchObject(repairView);
            await expect.poll(async () => [...await db.$client`select status,run_id from agent_wakeup_requests where agent_id=${agentId}
              and payload->>'commentId'=${followUp.id}`], { timeout: 5_000 }).toEqual([{ status: "deferred_issue_execution", run_id: null }]);
            expect(await runs()).toMatchObject([{ id: first!.id, status: "cancelled", workspace: "prepared" }]);
            if (writesNote) expect(await readFile(join(first!.cwd, "note.txt"), "utf8")).toBe(note);
            const [authority] = await db.$client`select metadata#>>'{remoteWorkspace,writerRunId}' as writer,
              metadata#>>'{remoteWorkspace,dirty}' as dirty from execution_workspaces where source_issue_id=${issueId}`;
            expect(authority).toEqual({ writer: first!.id, dirty: "true" });
            if (scenario === "board repair") {
              const resolveRepair = (workspaceRepairEvidence?: string) => api!.api("POST", `/issues/${issueId}/recovery-actions/resolve`, {
                actionId: repair[0]!.id, outcome: "restored", sourceIssueStatus: "todo", executionReconciliation: {
                  runId: first!.id, providerStopped: true, actionOutcome: "mixed",
                  outcomeEvidence: "Verified the prior actions without replaying the stopped run.", workspaceRepairEvidence,
                },
              });
              // Ordinary action reconciliation, even with a free-form note, is not
              // an instruction to set aside this workspace and its conversation.
              await expect(resolveRepair()).rejects.toThrow(/409.*SSH/);
              await expect(resolveRepair("I have reviewed the previous task and all its receipts.")).rejects.toThrow(/409.*SSH/);
              expect([...await db.$client`select evidence ? 'executionReconciliation' as reconciled,
                evidence ? 'continuationDelivery' as replayed, evidence#>>'{automaticRecovery,replay}' as replay
                from issue_recovery_actions where id=${repair[0]!.id}`]).toEqual([{ reconciled: false, replayed: false, replay: "blocked" }]);
              expect([...await db.$client`select status, run_id from agent_wakeup_requests where agent_id=${agentId}
                and payload->>'commentId'=${followUp.id}`]).toEqual([{ status: "deferred_issue_execution", run_id: null }]);
              expect(await runs()).toHaveLength(1);
              expect(await readFile(join(first!.cwd, "note.txt"), "utf8")).toBe(note);
            }
            if (scenario === "lost lease" || scenario === "lost owner" || holdUpload) {
              const uploads = await db.$client`select status from execution_workspace_snapshots where source_run_id=${first!.id}
                and parent_snapshot_id is not null`;
              expect([...uploads]).toEqual([{ status: "uploaded" }]);
            }
            if (scenario === "unchanged retry") {
              expect([...await db.$client`select status from execution_workspace_snapshots where source_run_id=${first!.id}
                and parent_snapshot_id is not null`]).toEqual([{ status: "pending" }]);
            }
            return;
          }
          await expect.poll(runs, { timeout: 30_000 }).toMatchObject([
            { id: first!.id, status: "cancelled", workspace: "saved" }, { accepted: true },
          ]);
          const [, next] = await runs();
          if (writesNote) expect(await readFile(join(next!.cwd, "note.txt"), "utf8")).toBe(note);
          if (scenario === "unchanged quiet") {
            // An unchanged stopped writer keeps the last save: nothing new is uploaded.
            expect([...await db.$client`select status from execution_workspace_snapshots where source_run_id=${first!.id}
              and parent_snapshot_id is not null`]).toEqual([{ status: "deleted" }]);
            expect([...await db.$client`select metadata->>'reusedSnapshotId' is not null as reused from workspace_operations
              where heartbeat_run_id=${first!.id} and phase='remote_workspace_snapshot' and metadata->>'boundary'='final'`])
              .toEqual([{ reused: true }]);
          }
          // The follow-up turn's latest request is the person's message, exactly.
          const requests = (await readFile(join(root, "provider-requests.jsonl"), "utf8")).split("\n").filter(Boolean)
            .map(line => JSON.parse(line) as { method?: string; params?: { input?: Array<{ type?: string; text?: string }> } });
          const turns = requests.filter(request => request.method === "turn/start").map(request => request.params?.input ?? []);
          expect(turns).toHaveLength(2);
          const texts = turns[1]!.filter(item => item.type === "text").map(item => item.text ?? "");
          expect(texts).toHaveLength(1);
          const opening = JSON.parse(texts[0]!) as { schema?: string; events?: string; task?: { prompt?: string } };
          if (opening.schema === "paperclip.native-continuation.v1") {
            // A resumed conversation receives its new messages as events, not a second opening prompt.
            const { messages } = JSON.parse(opening.events!) as { messages: Array<{ id: string; authorType: string; body: string }> };
            expect(messages.filter(message => message.id === followUp.id)).toHaveLength(1);
            expect(messages.at(-1)).toMatchObject({ id: followUp.id, authorType: "user", body: "Read the note." });
          } else {
            const latest = /Latest request from the user, message ([0-9a-f-]+):\n```text\n([\s\S]*?)\n```/.exec(opening.task?.prompt ?? "");
            expect(latest?.slice(1)).toEqual([followUp.id, "Read the note."]);
          }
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
}
