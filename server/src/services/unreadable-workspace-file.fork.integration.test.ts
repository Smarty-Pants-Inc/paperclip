import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, completionContracts, createDb, environmentLeases, environments, executionWorkspaces,
  heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, type EnvironmentLease } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { resolveEnvironmentExecutionTarget } from "./environment-execution-target.js";
import { classifyEnvironmentCapabilities, environmentRuntimeService, type EnvironmentDriverSyncInput } from "./environment-runtime.js";
import { ensureFreshContinuation } from "./fresh-continuation-fallback.js";
import { heartbeatService } from "./heartbeat.js";
import { finishWorkspaceSaveCheck, WORKSPACE_SAVE_CHECK_EVENT_TYPE } from "./native-runtime/native-workspace-save-check.js";
import { recordNativeFinalizationFailure } from "./native-runtime/native-run-finalizer.js";
import { remoteTerminationReceipt } from "./remote-execution-termination.js";
import { captureRemoteWorkspaceDirectory, remoteWorkspaceArchiveScript, restoreRemoteWorkspaceArchive } from "./remote-workspace-snapshot-archive.js";
import { stageInitialWorkspaceCapture } from "./remote-workspace-transport.js";
import { runAsRunAttemptOwner } from "./run-attempt-owner.js";
import { createRunSecretRedactionRegistry } from "./run-secret-redaction.js";
import { readSystemRecovery } from "./system-recovery-state.js";
import { requestTaskRetry } from "./task-retry.js";
import { readWorkspaceRecovery } from "./workspace-recovery-receipt.js";
import { recoverRetainedWorkspace } from "./workspace-recovery.js";

const exec = promisify(execFile);
let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let root: string;
const oldHome = process.env.PAPERCLIP_HOME;

beforeAll(async () => {
  root = await fs.mkdtemp(path.join(os.tmpdir(), "save-read-"));
  process.env.PAPERCLIP_HOME = path.join(root, "home");
  const probe = path.join(root, "probe");
  await fs.writeFile(probe, "test", { mode: 0 });
  await expect(fs.readFile(probe), "run as a user without permission overrides").rejects.toMatchObject({ code: "EACCES" });
  pg = await startEmbeddedPostgresTestDatabase("save-read-db-");
  db = createDb(pg.connectionString);
}, 120_000);

afterAll(async () => {
  await db?.$client.end();
  await pg?.cleanup();
  if (oldHome === undefined) delete process.env.PAPERCLIP_HOME;
  else process.env.PAPERCLIP_HOME = oldHome;
  if (root) {
    await exec("chmod", ["-R", "u+rwX", root]);
    await fs.rm(root, { recursive: true, force: true });
  }
});

async function workspace() {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
  const workspaceId = randomUUID(), providerLeaseId = randomUUID(), leaseId = randomUUID();
  const remote = path.join(root, runId, ".paperclip-workspaces", workspaceId);
  await fs.mkdir(remote, { recursive: true });
  await fs.writeFile(path.join(remote, "work.txt"), "finished work");
  await db.insert(companies).values({ id: companyId, name: "Workspace save", defaultResponsibleUserId: "board", issuePrefix: `R${companyId.slice(0, 6)}` });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "idle" });
  await db.insert(issues).values({ id: issueId, companyId, assigneeAgentId: agentId, status: "blocked", title: "Keep the work" });
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
    status: "running", startedAt: new Date(), runtimeMode: "native", contextSnapshot: { issueId }, runnerProfileJson: {
      adapterDispatch: { adapterType: "paperclip_runner" }, remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1",
        workspaceId, leaseId, providerLeaseId, remoteCwd: remote, epoch: 1, state: "prepared", snapshotId: null } } });
  const [environment] = await db.insert(environments).values({ name: runId, driver: "sandbox" }).returning();
  const location = { environmentId: environment!.id, leaseId, providerLeaseId, remoteCwd: remote };
  await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
    strategyType: "project_primary", name: "Workspace", cwd: remote, providerType: "cloud_sandbox", status: "active",
    metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 1, snapshotId: null,
      source: { kind: "empty" }, location, writerRunId: runId, dirty: true } } });
  await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, issueId));
  const [lease] = await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId,
    environmentId: environment!.id, executionWorkspaceId: workspaceId, provider: "daytona", providerLeaseId,
    leasePolicy: "reuse_by_environment", status: "active", metadata: { remoteCwd: remote, agentId, driver: "sandbox",
      pluginId: randomUUID(), sandboxProviderPlugin: true } }).returning();

  // Only the external sandbox is local. Use Paperclip's runtime, target, command runner and archive protocol.
  async function transfer({ operations }: EnvironmentDriverSyncInput) {
    return { operations: await Promise.all(operations.map(async ({ operationId, files }) => {
      let bytesTransferred = 0;
      for (const file of files) {
        await fs.cp(file.sourcePath, file.targetPath, { recursive: true });
        bytesTransferred += (await fs.stat(file.targetPath)).size;
      }
      return { operationId, filesTransferred: files.length, bytesTransferred };
    })) };
  }
  const commands: number[] = [];
  const environmentRuntime = environmentRuntimeService(db, { drivers: [{
    driver: "sandbox",
    async acquireRunLease() { throw new Error("unexpected allocation"); },
    async releaseRunLease() { throw new Error("unexpected release"); },
    async resumeRunLease() { return { providerLeaseId, metadata: { remoteCwd: remote } }; },
    async retryPendingSandboxTeardown() { return { providerLeaseId, state: "stopped" }; },
    supportsSync: () => true, syncIn: transfer, syncOut: transfer,
    async resolveCapabilities() {
      return classifyEnvironmentCapabilities({ verifiedMethods: ["environmentSyncIn", "environmentSyncOut"], declared: null, narrowing: null });
    },
    execute(input) {
      // Some providers pass the whole invocation as one quoted sh -c argument.
      const quote = (s: string) => "'" + s.replaceAll("'", "'\"'\"'") + "'";
      const env = Object.entries(input.env ?? {}).map(([key, value]) => key + "=" + quote(value ?? ""));
      commands.push(Buffer.byteLength(["cd", quote(input.cwd ?? ""), "&& env", ...env,
        ...[input.command, ...input.args ?? []].map(quote)].join(" ")));
      return new Promise((resolve, reject) => {
        const child = execFile(input.command, input.args ?? [], { cwd: input.cwd, env: { ...process.env, ...input.env },
          timeout: input.timeoutMs, maxBuffer: 16 * 1024 * 1024 }, (error, stdout, stderr) =>
          resolve({ exitCode: error ? typeof error.code === "number" ? error.code : 1 : 0,
            signal: error?.signal, timedOut: error?.killed ?? false, stdout, stderr }));
        child.stdin?.on("error", (error: NodeJS.ErrnoException) => { if (error.code !== "EPIPE") reject(error); });
        child.stdin?.end(input.stdin ?? "");
      });
    },
  }] });
  const target = await resolveEnvironmentExecutionTarget({ db, companyId, adapterType: "paperclip_runner", environment: environment!,
    leaseId, lease: lease as EnvironmentLease, leaseMetadata: lease!.metadata, environmentRuntime });
  if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner) throw new Error("no sandbox runner");
  const finish = (reportedWorkDisposition = "done") => finishWorkspaceSaveCheck({
    db, binding: { companyId, agentId, executionWorkspaceId: workspaceId }, runId, pluginTask: null,
    remoteTarget: target, runner: target.runner, result: { reportedWorkDisposition } }).then(() => "accepted");
  const events = () => db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId),
    eq(heartbeatRunEvents.eventType, WORKSPACE_SAVE_CHECK_EVENT_TYPE))).orderBy(asc(heartbeatRunEvents.seq));
  const close = async (name: string, mode = 0) => {
    const entry = path.join(remote, name);
    await fs.mkdir(path.dirname(entry), { recursive: true });
    await fs.writeFile(entry, "kept");
    await fs.chmod(entry, mode);
    return entry;
  };
  const stage = () => stageInitialWorkspaceCapture(target, remote, randomUUID());
  return { companyId, issueId, runId, agentId, workspaceId, providerLeaseId, lease: lease!, environmentRuntime, remote, finish, events, close, stage, commands };
}

describe("before finish", () => {
  it.each(["done", "blocked"])("names unreadable entries once for %s, even across dispositions; records only codes", async disposition => {
    const f = await workspace();
    const entry = await f.close("data/mine only.db", 0o200);
    await f.close("locked");
    const error = await f.finish(disposition).catch((e: Error) => e.message);
    expect(error).toContain("cannot read 2 entries");
    expect(error).toContain(`"data/mine only.db" (owner uid ${process.getuid!()}, rights 0200)`);
    expect(error).toContain('"locked"');
    expect(error).toMatch(/submit the same report again/i);
    await f.finish(disposition === "done" ? "blocked" : "done");
    await f.finish(disposition);
    const events = await f.events();
    expect(events.map(row => row.payload)).toMatchObject([true, false, false].map(handedBack =>
      ({ outcome: "refused", reason: "unreadable_file", handedBack })));
    expect(JSON.stringify(events)).not.toContain("mine only.db");
    expect((await fs.stat(entry)).mode & 0o777).toBe(0o200);
  });

  it("masks registered values before quoting a file name and passes after repair", async () => {
    const f = await workspace();
    const marker = `synthetic-${randomUUID()}`;
    await createRunSecretRedactionRegistry(db).register(f.companyId, f.runId, marker);
    const entry = await f.close(`data/${marker}.db`);
    const shaped = randomUUID();
    const tokenFile = await f.close(`token=${shaped}`);
    const error = await f.finish().catch((e: Error) => e.message);
    expect(error).toContain("data/");
    expect(error).not.toContain(marker);
    expect(error).not.toContain(shaped);
    expect(error).toMatch(/REDACTED/i);
    await fs.rename(entry, path.join(root, randomUUID()));
    await fs.rename(tokenFile, path.join(root, randomUUID()));
    await f.finish();
    expect((await f.events()).at(-1)?.payload).toMatchObject({ outcome: "passed" });
  });

  it("keeps room for the helper even when a provider uses one shell argument", async () => {
    const f = await workspace();
    await f.stage();
    expect(f.commands.length).toBeGreaterThan(0);
    const bytes = Math.max(...f.commands);
    console.log("largest quoted staging command (bytes)", bytes);
    // Leave another 40k of the 120k budget for unbundled emit (comments, indentation) and the provider's wrapper.
    expect(bytes).toBeLessThan(80_000);
  });

  it("does not spend the file warning on an earlier blocked Git report", async () => {
    const f = await workspace();
    await exec("git", ["init", "-q"], { cwd: f.remote });
    const unfinished = path.join(f.remote, ".git/rebase-merge");
    await fs.mkdir(unfinished);
    await f.close("later.txt");
    await expect(f.finish("blocked")).rejects.toThrow(/Git operation is unfinished/);
    await fs.rmdir(unfinished);
    await expect(f.finish("blocked")).rejects.toThrow('"later.txt"');
    await f.finish("blocked");
    expect((await f.events()).map(e => e.payload)).toMatchObject([
      { reason: "git_operation_in_progress", handedBack: true },
      { reason: "unreadable_file", handedBack: true }, { reason: "unreadable_file", handedBack: false },
    ]);
  });

  it.each([380, 600])("keeps a short name after twenty longer ones of length %i", async length => {
    const f = await workspace();
    for (let i = 0; i < 20; i++) await f.close(("a".repeat(200) + "/").repeat(3).slice(0, length) + i);
    await f.close("z.txt");
    const error = await f.finish().catch((e: Error) => e.message);
    expect(error).toContain('"z.txt"');
    expect(error).toContain("cannot read 21 entries");
    expect(error).toContain("more not named");
    expect(error.length).toBeLessThanOrEqual(1024);
  });

  it("withholds every path but still gives one repair when the masking registry cannot be read", async () => {
    const f = await workspace();
    await f.close("private-marker.txt");
    await f.close("other-marker.txt");
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId, paperclipSecretRedactions: "damaged" } })
      .where(eq(heartbeatRuns.id, f.runId));
    const error = await f.finish("blocked").catch((e: Error) => e.message);
    expect(error).toContain("cannot read 2 entries");
    expect(error).toContain("2 not named");
    expect(error).toContain("submit the same report again");
    await f.finish();
    const events = await f.events();
    expect(events.map(e => e.payload)).toMatchObject([{ handedBack: true }, { handedBack: false }]);
    expect(JSON.stringify([error, events])).not.toMatch(/marker|owner uid/);
  });

  it("lets a takeover lock the run while a refused report waits for its coordinator", async () => {
    const f = await workspace();
    await f.close("locked");
    const bootId = randomUUID();
    await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: f.runId,
      phase: "observed", attempt: 1, controllerBootId: bootId, controllerGeneration: 3 });
    let report: Promise<string> | undefined;
    try {
      await db.transaction(async tx => {
        await tx.execute(sql`select 1 from native_run_finalizations where run_id = ${f.runId} for update`);
        report = runAsRunAttemptOwner({ authorityRunId: f.runId, bootId, generation: 3 },
          () => f.finish("blocked").catch((e: Error) => e.message));
        await vi.waitFor(async () => {
          const waiting = await tx.execute(sql`select 1 from pg_locks
            where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))`);
          expect(waiting.length).toBeGreaterThan(0);
        }, { timeout: 15_000 });
        // No deadlock timer or choice of a deadlock victim: the run must still be available.
        await tx.execute(sql`select 1 from heartbeat_runs where id = ${f.runId} for no key update nowait`);
      });
    } finally {
      await report;
    }
    expect(await report).toContain('"locked"');
  });

  it("hands back just one refusal when finish requests overlap", async () => {
    const f = await workspace();
    await f.close("closed");
    const reports = await Promise.allSettled([f.finish(), f.finish()]);
    expect(reports.filter(r => r.status === "rejected")).toHaveLength(1);
    expect((await f.events()).map(e => e.payload)).toMatchObject([{ handedBack: true }, { handedBack: false }]);
  });

  it.each([0, 0o300, 0o600])("names a directory it cannot list or traverse (%i)", async mode => {
    const f = await workspace();
    await f.close("locked/inside.txt");
    await fs.chmod(path.join(f.remote, "locked"), mode);
    const error = await f.finish().catch((e: Error) => e.message);
    expect(error).toContain('"locked"');
    expect(error).not.toContain("inside.txt");
    await f.finish();
  });

  it("accepts a listable empty directory without search permission, exclusions and a dangling link, like capture", async () => {
    const f = await workspace();
    await fs.mkdir(path.join(f.remote, "empty"), { mode: 0o400 });
    await f.close(".paperclip-runtime/ignored");
    await f.close("data/private", 0o600);
    await f.close("package.json", 0o600);
    await f.close("node_modules/ignored");
    await fs.symlink("missing", path.join(f.remote, "dangling"));
    const archivePath = path.join(root, randomUUID()), targetDir = path.join(root, randomUUID());
    const saved = await captureRemoteWorkspaceDirectory({ cwd: f.remote, archivePath });
    await restoreRemoteWorkspaceArchive({ archivePath, targetDir, expectedManifestDigest: saved.manifestDigest });
    expect(await fs.readlink(path.join(targetDir, "dangling"))).toBe("missing");
    expect((await fs.stat(path.join(targetDir, "empty"))).mode & 0o777).toBe(0o400);
    await f.finish();
    expect((await f.events())[0]?.payload).toMatchObject({ outcome: "passed" });
  });

  it("keeps the Git refusal first until fixed", async () => {
    const f = await workspace();
    const git = (...args: string[]) => exec("git", args, { cwd: f.remote });
    await git("init", "-q");
    const key = "remote.source.partialclonefilter";
    await git("config", "remote.source.url", "https://example.invalid/repo.git");
    await git("config", "remote.source.promisor", "true");
    await git("config", key, "sparse:oid=main:list");
    await f.close("locked");
    await expect(f.finish()).rejects.toThrow(/filter_not_supported/);
    await expect(f.finish()).rejects.toThrow(/filter_not_supported/);
    await git("config", "--unset-all", key);
    await expect(f.finish()).rejects.toThrow('"locked"');
    await f.finish();
  });

  it.each([[23, 20], [23, 90], [1, 1201]])("keeps count and repair ahead of whole names (%i entries of size %i)", async (count, length) => {
    const f = await workspace();
    for (let i = 0; i < count; i++) await f.close(`data/closed-${i}-`.padEnd(length, "x").replace(/.{200}/g, part => part + "/"));
    const error = await f.finish().catch((e: Error) => e.message);
    expect(error).toContain(`cannot read ${count} entr`);
    expect(error).toMatch(/submit the same report again/i);
    expect(error).toMatch(/not named here/);
    expect(String(error).length).toBeLessThanOrEqual(1024);
    if (count > 1) expect(error).toMatch(/"data\/closed-\d+-x+" \(owner/);
    await f.finish();
  });
});

describe("the save after the turn", () => {
  async function captureFailure(f: Awaited<ReturnType<typeof workspace>>, output: string) {
    const script = path.join(root, `${f.runId}.cjs`);
    await fs.writeFile(script, remoteWorkspaceArchiveScript());
    return exec(process.execPath, [script, "capture", f.remote, output])
      .then(() => "unexpected success", (error: { stderr: string }) => error.stderr);
  }

  it.each(["info/exclude", "index", "config", "HEAD", "object"])("names Git's %s once and rests after one capture", async name => {
    const f = await workspace();
    const git = (...args: string[]) => exec("git", args, { cwd: f.remote });
    await git("init", "-q");
    await git("add", "work.txt");
    const hash = (await git("rev-parse", ":work.txt")).stdout.trim();
    const relative = ".git/" + (name === "object" ? "objects/" + hash.slice(0, 2) + "/" + hash.slice(2) : name);
    const source = path.join(f.remote, relative);
    if (name === "info/exclude") {
      await fs.mkdir(path.dirname(source), { recursive: true });
      await fs.writeFile(source, "ignored\n");
    }
    await fs.chmod(source, 0);
    const refusal = await f.finish().catch((e: Error) => e.message);
    expect.soft(refusal).toContain(JSON.stringify(relative));
    expect.soft(await f.finish().catch((e: Error) => e.message)).toBe("accepted");
    const cause = await captureFailure(f, path.join(root, randomUUID()));
    expect.soft(cause).toBe("remote_workspace_archive_unreadable_file");
    await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: f.runId, phase: "observed", attempt: 1 });
    const result = await recordNativeFinalizationFailure({ db, runId: f.runId, projectRunStatus: true, failureScope: "workspace",
      error: new Error("native_workspace_sync_out_failed"), failureCause: cause });
    expect(result.phase).toBe("terminal_failure");
    expect(JSON.stringify(await f.events())).not.toContain(relative);
  });

  it.each(["file", "directory", "output"] as const)("classifies a refused %s at its first real capture", async kind => {
    const f = await workspace();
    await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: f.runId, phase: "observed", attempt: 1 });
    const output = path.join(root, randomUUID());
    await fs.mkdir(output, { mode: kind === "output" ? 0o500 : 0o700 });
    if (kind === "file") await f.close("closed.txt");
    if (kind === "directory") await fs.mkdir(path.join(f.remote, "closed"), { mode: 0 });
    const capture = await captureFailure(f, path.join(output, "test.pcws"));
    expect(capture).toMatch(/^remote_workspace_archive_/);
    expect(capture).not.toContain("closed");
    if (kind === "output") expect(capture).toBe("remote_workspace_archive_fs_eacces");
    const result = await recordNativeFinalizationFailure({ db, runId: f.runId, projectRunStatus: true, failureScope: "workspace",
      error: new Error("native_workspace_sync_out_failed"), failureCause: capture });
    expect(result.phase).toBe(kind === "output" ? "retryable_failure" : "terminal_failure");
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    if (kind !== "output") expect(run!.error).toMatch(/not allowed to read/);
    expect(JSON.stringify(run)).not.toContain("closed.txt");
  }, 60_000);

  it.each(["still closed", "repaired"] as const)("rests without retrying until Retry: %s", async state => {
    const f = await workspace();
    const { runId, companyId, issueId, workspaceId, providerLeaseId, lease, environmentRuntime } = f;
    const contractId = randomUUID(), resultId = randomUUID();
    const entry = await f.close("private.db");
    console.log("retained workspace", state, runId);
    // Seed a stopped sandbox and an accepted result, just before retained-file recovery.
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success",
      metadata: { ...lease.metadata, remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId, state: "stopped" }) } })
      .where(eq(environmentLeases.id, lease.id));
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "low", completionAuthority: "agent_claim_policy",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { revision: CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim.contractRevision,
        objective: "Keep the work", criteria: [{ id: "objective", requirement: "Keep the work" }] },
      canonicalSha256: "contract", createdByActorType: "system", createdByActorId: "test" });
    await db.update(heartbeatRuns).set({ completionContractId: contractId, completionContractSha256: "contract", resultJson: {} })
      .where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ status: "in_progress", executionRunId: runId, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
      schemaStatus: "accepted", serverFingerprint: "result", canonicalSha256: "result",
      resultJson: { terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, result: CONTROL_PLANE_CONFORMANCE_RESULT } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, resultId, phase: "observed", attempt: 1 });
    const failureCause = await captureFailure(f, path.join(root, `${runId}.pcws`));
    await recordNativeFinalizationFailure({ db, runId, projectRunStatus: true, failureScope: "workspace",
      error: new Error("native_workspace_sync_out_failed"), failureCause });
    const action = async () => (await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.sourceIssueId, issueId), eq(issueRecoveryActions.status, "active"))))[0]!;
    const first = await action();
    const rests = { state: "exhausted", attempts: 1, nextAttemptAt: null, failure: { retryClass: "user_action_required",
      cause: { label: "unreadable_file" } } };
    const input = { db, companyId, issueId, runId, actionId: first.id, environmentRuntime };
    expect(readSystemRecovery(first.evidence), "the finalizer must not leave an automatic save for the recovery worker").toMatchObject(rests);
    expect(first.nextAction).toMatch(/not allowed to read.*Retry/);
    expect(JSON.stringify(first)).not.toContain("private.db");
    await recoverRetainedWorkspace(input);
    expect((await action()).evidence).toEqual(first.evidence);
    expect((await fs.stat(entry)).mode & 0o777).toBe(0);
    const proceed = () => ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" });
    expect(await proceed()).toMatchObject({ kind: "person_owned", reason: "retry_needed" });
    if (state === "repaired") await fs.chmod(entry, 0o600);
    const receipt = await requestTaskRetry({ db, companyId, issueId, actorId: "local-board", actorSource: "local_implicit",
      observedRunId: runId, idempotencyKey: randomUUID() });
    expect(receipt.accepted).toBe(true);
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    for (const hold of holds) await recoverRetainedWorkspace({ ...input, actionId: hold.id });
    if (state === "repaired") {
      expect(readWorkspaceRecovery((await action()).evidence)?.status).toBe("recovered");
    } else {
      expect(readSystemRecovery((await action()).evidence)).toMatchObject(rests);
      await heartbeatService(db).resumeTaskRetry(companyId, receipt.requestId!);
      expect(await proceed()).toMatchObject({ kind: expect.stringMatching(/^(?:already_)?continued$/) });
      const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId));
      expect(readRemoteWorkspaceAuthority(workspace!.metadata)).toMatchObject({ dirty: false, writerRunId: null });
      expect(workspace!.metadata?.remoteWorkspaceAbandonedEpochs).toMatchObject([{ runId, location: { providerLeaseId } }]);
      expect((await fs.stat(entry)).mode & 0o777).toBe(0);
      expect(await fs.readFile(path.join(f.remote, "work.txt"), "utf8")).toBe("finished work");
      expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]?.executionRunId).toBeNull();
    }
    expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId)))).toHaveLength(1);
  }, 90_000);
});
