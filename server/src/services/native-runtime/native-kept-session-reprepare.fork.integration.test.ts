/**
 * Case A: a kept per-turn session (Pi) is re-prepared on a second controller after its box was
 * stopped and kept. On disk the controller root has the new run's authority epoch from the
 * re-prepare; the intact failover backup still holds the predecessor's suspended Runner state
 * (the identity file dated 13:48:34Z) with its manifest (15:26:19Z) matching the DB row.
 * The unmodified migration treated the predecessor's suspended backup identity as an
 * indeterminate authority and refused with runner_state_identity_mismatch: authority_indeterminate.
 *
 * How a run gets here: its first preparation's Runner never answered within the start bound, the run retried itself,
 * and because its sandbox had been resumed from its archive the retry's claim is `resume_dead_runner`. The first
 * Runner may still be alive on the sandbox, so accepting the save must first stop it.
 *
 * Real embedded Postgres and real migration checks on real files; the sandbox's commands run in a real shell in the
 * sandbox directory, against a real process that stands for the first preparation's Runner. The backup is intact and
 * belongs to a terminal predecessor of the same session scope; missing, unequal or foreign
 * backups still fail closed.
 */
import { spawn, spawnSync, type ChildProcess } from "node:child_process";
import { randomUUID as uuid, randomBytes, createHash } from "node:crypto";
import { existsSync, readdirSync, readFileSync, rmSync, utimesSync, writeFileSync } from "node:fs";
import { mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents, companies, completionContracts, createDb, environmentLeases, environments, heartbeatRuns, issues,
  nativeHarnessBackups, type Db,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import * as ex from "./native-session-executor.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { DurablePrpControlPlane, parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { nativeHarnessBackupManifestSha256 } from "./native-retired-backup-source.js";

process.env.PAPERCLIP_SECRETS_MASTER_KEY ??= randomBytes(32).toString("hex");
process.env.PAPERCLIP_CROSS_PROCESS_WORK ??= "true";

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("kept session re-prepared on a second controller (real PG)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  let scratch: string;
  beforeAll(async () => {
    scratch = await mkdtemp(join(tmpdir(), "kept-session-"));
    database = await startEmbeddedPostgresTestDatabase("kept-session-");
    db = createDb(database.connectionString);
  }, 60_000);
  const boxRunners: ChildProcess[] = [];
  afterAll(async () => {
    for (const child of boxRunners) if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await db?.$client.end(); await database?.cleanup();
  });

  type Scenario = "intact" | "missing" | "unequal" | "foreign" | "current_run_lease" | "foreign_scope" | "live_predecessor" | "newer_run" | "queued_earlier_started_later" | "queued_never_started"
    | "claimed" | "claimed_runner_gone" | "claimed_own_identity" | "claim_of_another_run" | "own_turn" | "own_turn_unclaimed" | "own_connection"
    | "runner_unverifiable" | "no_command_channel";

  async function runScenario(scenario: Scenario) {
    // Each scenario gets fresh controller state, as the second controller had.
    process.env.PAPERCLIP_RUNNER_STATE_DIR = join(scratch, `controller-${scenario}-${uuid()}`);
    const provider = "pi_rpc", driverKind = "pi_rpc", model = "example/test";
    const companyId = uuid(), agentId = uuid(), environmentId = uuid();
    await db.insert(companies).values({ id: companyId, name: `TEST ${scenario}`, issuePrefix: `K${uuid().slice(0, 7).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({ id: agentId, companyId, name: "Test", status: "active", lifecycleState: "ready",
      adapterType: "paperclip_runner", adapterConfig: { provider, model } });
    await db.insert(environments).values({ id: environmentId, name: `Test ${scenario}`, driver: "sandbox" });
    const issueId = uuid(), a = uuid(), b = uuid(), leaseA = uuid(), leaseB = uuid();
    const box = `test-${uuid()}`;
    const providerSessionId = uuid(), normalizedSessionId = uuid(), runnerInstanceId = uuid();
    const remoteCwd = join(scratch, `sandbox-${issueId}`); await mkdir(remoteCwd, { recursive: true });
    const [issue] = await db.insert(issues).values({ id: issueId, companyId, title: "Test continuation", assigneeAgentId: agentId,
      status: "in_progress", workMode: "standard" }).returning();
    const t = Date.now(), at = (n: number) => new Date(t + n * 1000);
    const make = async (id: string) => {
      const first = id === a;
      const [run] = await db.insert(heartbeatRuns).values({ id, companyId, agentId, nativeIssueId: issueId, nativeSessionId: normalizedSessionId,
        runnerInstanceId, runtimeMode: "native", status: "running", issueId, contextSnapshot: { issueId }, invocationSource: "on_demand",
        triggerDetail: "manual", createdAt: first ? at(-1200) : at(-100), startedAt: first ? at(-1190) : at(-99) }).returning();
      await prepareNativeHeartbeatRun({ db, run, issue, environmentLeaseId: id });
      const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
      return parseNativeExecutionInput({ schema: "paperclip.native-execution-input.v1",
        binding: { companyId, agentId, issueId, runId: id, executionWorkspaceId: id }, provider: { kind: provider, model },
        task: { identifier: issueId, title: issue.title, description: null, prompt: first ? "First" : "Second", workMode: "standard" },
        workspace: { cwd: remoteCwd, repoUrl: null, repoRef: null, branchName: null },
        session: { normalizedSessionId, driverKind, protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
        completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
          contract: { ...contract.contractJson, revision: String(contract.revision) } },
        interactionResponses: [], credentialBindings: [] });
    };
    const previous = await make(a), execution = await make(b);
    const root = ex.scopedRunnerdStateRoot(execution);
    expect(root).toBe(ex.scopedRunnerdStateRoot(previous));

    const checkpoint = (runId: string) => ({ schema: "paperclip.native-session-checkpoint.v1", backendKind: "runner", driverKind,
      sessionId: providerSessionId, providerSessionId, workingDirectory: remoteCwd, activeTurnId: null, pendingRuntimeRequests: [],
      identity: { companyId, issueId, agentId, runId, sessionId: normalizedSessionId },
      ...(runId === b ? { providerRecoveryPolicy: "allow_replacement_after_resume_failure" } : {}) });
    const profile = (prev: boolean) => ({ provider, nativePreparationFencingVersion: 1, nativeExecutionInput: prev ? previous : execution,
      sessionCheckpoint: checkpoint(prev ? a : b), environmentLeaseId: prev ? a : b,
      ...(prev ? {} : { remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId: uuid(), epoch: 3, leaseId: leaseB,
        providerLeaseId: box, remoteCwd, state: "saved", snapshotId: uuid() }, inheritedProcessIdentityRunId: a }) });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: at(-1100), nativePhase: "committed", driverKind,
      sessionIdAfter: providerSessionId, runnerProfileJson: profile(true) }).where(eq(heartbeatRuns.id, a));
    // A predecessor still running, or a later run of the same session that ended after its save: the save is not the
    // session's last word, so resuming from it could lose that later run's turns.
    if (scenario === "live_predecessor") {
      await db.update(heartbeatRuns).set({ status: "running", finishedAt: null, nativePhase: null }).where(eq(heartbeatRuns.id, a));
    }
    // Another run of the session: created and started after the predecessor; or queued before it and claimed after it;
    // or created after it and never started (it holds no turns, so the save is still the session's last word).
    if (scenario === "newer_run" || scenario === "queued_earlier_started_later" || scenario === "queued_never_started") {
      const started = scenario !== "queued_never_started";
      await db.insert(heartbeatRuns).values({ id: uuid(), companyId, agentId, nativeIssueId: issueId, nativeSessionId: normalizedSessionId,
        runnerInstanceId, runtimeMode: "native", status: started ? "failed" : "queued", issueId, contextSnapshot: { issueId },
        invocationSource: "on_demand", triggerDetail: "manual",
        createdAt: scenario === "queued_earlier_started_later" ? at(-1300) : at(-600),
        startedAt: started ? at(-590) : null, finishedAt: started ? at(-500) : null, sessionIdBefore: providerSessionId });
    }
    await db.update(heartbeatRuns).set({ driverKind, sessionIdBefore: providerSessionId, runnerProfileJson: profile(false) })
      .where(eq(heartbeatRuns.id, b));
    await db.update(issues).set({ executionRunId: b }).where(eq(issues.id, issueId));
    for (const first of [true, false]) {
      await db.insert(environmentLeases).values({ id: first ? leaseA : leaseB, heartbeatRunId: first ? a : b, companyId, environmentId,
        executionWorkspaceId: null, issueId, provider: "boat", providerLeaseId: box,
        acquiredAt: first ? at(-1190) : at(-95), metadata: { remoteCwd, driver: "sandbox", agentId },
        leasePolicy: first ? "ephemeral" : "reuse_by_environment", status: first ? "expired" : "active",
        cleanupStatus: first ? "success" : null, releasedAt: first ? at(-100) : null });
    }

    // The recorded failure's layout: the new authority epoch from the re-prepare (16:30:11Z) on
    // this controller, the intact failover backup holding A's suspended Runner identity (13:48:34Z),
    // its manifest completed at 15:26:19Z.
    const identityB = { runnerInstanceId, normalizedSessionId, runId: b, environmentLeaseId: leaseB, turnId: `turn-${b}`, itemId: `item-${b}` };
    const identityA = { ...identityB, runId: a, environmentLeaseId: leaseA, turnId: `turn-${a}`, itemId: `item-${a}` };
    const backupRoot = join(root, "failover-backups", "current");
    const providerState = { schema: "paperclip.runner.codex-provider-state.v1", threadId: providerSessionId, config: { provider, driver: driverKind },
      lifecycle: "session_open", activeProviderTurnId: null, ambiguousTurnStartPending: false, pendingEvents: [], queuedEvents: [],
      toolBridge: { pending: {}, turnClosed: true }, completedProviderTurnId: uuid(), completedTurnAuthoritative: true };
    let runnerStateIdentity: Record<string, string> = scenario === "foreign"
      ? { ...identityA, normalizedSessionId: uuid() }
      : scenario === "current_run_lease" ? { ...identityB, environmentLeaseId: leaseA }
      : scenario === "foreign_scope" ? { ...identityA, environmentLeaseId: uuid() }
      : identityA;
    const runnerState = { ...runnerStateIdentity, schema: "paperclip.runner.durable.state.v1", lifecycle: "suspended",
      nextSourceSeq: 17, ackedSourceSeq: 16, generation: 1, processedCommands: {}, outbox: [], pendingTerminalDelivery: null, pendingProviderCleanup: null };
    const sole = async (file: string, value: unknown) => {
      await mkdir(dirname(file), { recursive: true, mode: 0o700 });
      await writeFile(file, JSON.stringify(value), { flag: "wx", mode: 0o600 });
    };
    await sole(join(backupRoot, "runner", "runner-state.json"), runnerState);
    await sole(join(backupRoot, "runner", "codex-provider-state.json"), providerState);
    const sessionDir = join(backupRoot, "runner", "pi-sessions", createHash("sha256").update(normalizedSessionId).digest("hex"));
    await mkdir(sessionDir, { recursive: true, mode: 0o700 });
    await writeFile(join(sessionDir, "session.jsonl"), `${JSON.stringify({ type: "session", id: providerSessionId })}\n`
      + `${JSON.stringify({ type: "message", id: uuid(), role: "user" })}\n`, { flag: "wx", mode: 0o600 });
    const identityFile = join(backupRoot, "runner", "runner-state.json");
    const identityFileTime = new Date("2026-12-21T13:48:34Z");
    utimesSync(identityFile, identityFileTime, identityFileTime);
    const providerSessionIdentity = ex.providerSessionIdentityFromDurableProviderState({ execution: previous, providerState });
    const manifest = await ex.buildNativeHarnessBackupManifestStreamed({ execution: previous,
      runnerInstanceId, sourceProviderLeaseId: box, providerSessionIdentity, backupRoot,
      completedAt: "2026-12-21T15:26:19.000Z" });
    const manifestPath = join(backupRoot, "manifest.json");
    await sole(manifestPath, manifest);
    const manifestTime = new Date("2026-12-21T15:26:19Z");
    utimesSync(manifestPath, manifestTime, manifestTime);
    const manifestSha256 = nativeHarnessBackupManifestSha256(readFileSync(manifestPath));
    const publicationId = uuid();
    await db.insert(nativeHarnessBackups).values({ id: publicationId, companyId, issueId, scopeDigest: basename(root),
      runId: a, status: "current", reference: {}, manifestSha256 });

    // New authority epoch written by the re-prepare on the second controller (16:30:11Z).
    const core = new DurablePrpControlPlane({ stateDirectory: join(root, "control-plane"), expectedRunnerVersion: "0.3.0",
      expectedRunnerDigest: `sha256:${createHash("sha256").update("probe").digest("hex")}`, identity: identityB });
    try {
      core.persistRunAttachTemplate({ provider: { provider, command: "test" }, authorizedTools: {} });
      await core.flushCheckpoint();
    } finally { await core.stop(); }
    const controlPath = join(root, "control-plane", "control-plane-state.json");
    const epochTime = new Date("2026-12-21T16:30:11Z");
    utimesSync(controlPath, epochTime, epochTime);

    if (scenario === "foreign_scope") {
      // The prior run's persisted execution names another workspace scope; the backup itself is intact.
      await db.update(heartbeatRuns).set({ runnerProfileJson: { ...profile(true), nativeExecutionInput: {
        ...previous, workspace: { ...previous.workspace, cwd: join(remoteCwd, "other") } } } })
        .where(eq(heartbeatRuns.id, a));
    }
    if (scenario === "missing") rmSync(join(backupRoot, "manifest.json"));
    if (scenario === "unequal") {
      // Same length class of damage: one saved file differs from the manifest's digest.
      writeFileSync(join(backupRoot, "runner", "codex-provider-state.json"),
        JSON.stringify({ ...providerState, completedProviderTurnId: uuid() }));
    }
    if (scenario.startsWith("own_")) {
      const control = JSON.parse(readFileSync(controlPath, "utf8")) as Record<string, unknown>;
      if (scenario === "own_connection") control.connectionCount = 1;
      else control.commands = [{ schema: "paperclip.prp.command.v1", commandId: "command_prp_00000001", controllerSeq: 1, type: "turn.start",
        issuedAt: new Date().toISOString(), payload: { text: "Second" }, status: "completed", result: null }];
      writeFileSync(controlPath, JSON.stringify(control));
    }

    // The sandbox: its Runner state, the identity marker the Runner writes, and the first preparation's Runner itself.
    const boxRunnerDir = join(remoteCwd, ".paperclip-runtime", "paperclip-runner", "sessions",
      createHash("sha256").update(normalizedSessionId).digest("hex"), "runner");
    await sole(join(boxRunnerDir, "runner-state.json"), { ...runnerState,
      ...(scenario === "claimed_own_identity" ? { ...identityB, lifecycle: "connecting" } : identityA) });
    // The process check matches a live Runner by its `--runner-id` argument.
    const boxRunner = spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)", "--", "--runner-id", runnerInstanceId], { stdio: "ignore" });
    boxRunners.push(boxRunner);
    const exited = new Promise<void>(done => boxRunner.once("exit", () => done()));
    const stat = readFileSync(`/proc/${boxRunner.pid}/stat`, "utf8");
    const ticks = stat.slice(stat.lastIndexOf(") ") + 2).trim().split(/\s+/)[19];
    const bootId = readFileSync("/proc/sys/kernel/random/boot_id", "utf8").trim();
    if (scenario !== "runner_unverifiable") {
      await writeFile(join(boxRunnerDir, "runner-process.identity"), [`nonce${uuid().replaceAll("-", "")}`, String(boxRunner.pid),
        new Date().toISOString(), runnerInstanceId, `linux:${bootId}:${ticks}`].join("\n") + "\n", { mode: 0o600 });
    }
    if (scenario === "claimed_runner_gone") { boxRunner.kill("SIGKILL"); await exited; }
    const runner = { execute: async ({ command, args = [], timeoutMs }: { command: string; args?: string[]; timeoutMs?: number }) => {
      const startedAt = new Date().toISOString();
      const result = spawnSync(command, args, { cwd: remoteCwd, timeout: timeoutMs, encoding: "utf8" });
      // Let this process reap a Runner the shell just signalled, as the sandbox's init does.
      await new Promise(done => setImmediate(done));
      return { pid: result.pid, startedAt, exitCode: result.status, signal: result.signal, timedOut: false,
        stdout: result.stdout ?? "", stderr: result.stderr ?? "" };
    } };
    const claimed = !["intact", "queued_never_started", "own_turn_unclaimed"].includes(scenario);
    const claim = claimed ? { kind: "resume_dead_runner", runId: scenario === "claim_of_another_run" ? a : b, leaseOwner: "test",
      controllerGeneration: 2, providerAttempt: 2, restartKind: "hard", recoveryRequestId: null } : undefined;
    const controlBefore = readFileSync(controlPath);
    const manifestBefore = existsSync(manifestPath) ? readFileSync(manifestPath) : null;
    let error: string | null = null, errorName: string | null = null, passed = false;
    try {
      await ex.migrateRunnerdStateRootForExecution({
        db, execution, allowVerifiedBackup: true, allowLocalRecovery: false, codeModeEnabled: false,
        ...(claim ? { restartRecovery: claim as never } : {}),
        runnerExecutionTarget: { kind: "remote", transport: "sandbox", environmentId, leaseId: leaseB, remoteCwd, providerKey: "boat",
          ...(scenario === "no_command_channel" ? {} : { runner }),
          sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: box } } as never,
      });
      passed = true;
    } catch (failure) { error = String((failure as Error).message).split("\n")[0]!; errorName = (failure as Error).name; }
    // Every accepted save must leave the sandbox with no Runner of this session.
    const alive = () => boxRunner.exitCode === null && boxRunner.signalCode === null;
    if (passed) await vi.waitFor(() => { if (alive()) throw new Error("the first Runner is still running"); }, { timeout: 5_000 }).catch(() => undefined);
    const boxRunnerAlive = alive();
    const quarantine = join(dirname(root), "quarantine");
    const copies = existsSync(quarantine) ? readdirSync(quarantine).filter(item => item.startsWith(`${basename(root)}.identity_indeterminate.`)) : [];
    const survivingRoot = existsSync(controlPath) ? root : copies.length ? join(quarantine, copies[0]!) : root;
    const survivingControl = join(survivingRoot, "control-plane", "control-plane-state.json");
    const survivingManifest = join(survivingRoot, "failover-backups", "current", "manifest.json");
    const survivingIdentity = join(survivingRoot, "failover-backups", "current", "runner", "runner-state.json");
    return { error, errorName, passed, boxRunnerAlive, quarantined: copies.length > 0,
      controlUnchanged: existsSync(survivingControl) && readFileSync(survivingControl).equals(controlBefore),
      manifestUnchanged: manifestBefore === null ? !existsSync(survivingManifest) : existsSync(survivingManifest) && readFileSync(survivingManifest).equals(manifestBefore),
      backupStillThere: existsSync(survivingIdentity), backupState: existsSync(survivingIdentity) ? JSON.parse(readFileSync(survivingIdentity, "utf8")) as Record<string, unknown> : null };
  }

  it("re-prepares the kept session from the intact predecessor backup without quarantining", async () => {
    const o = await runScenario("intact");
    expect(o).toMatchObject({ error: null, passed: true, quarantined: false, controlUnchanged: true, manifestUnchanged: true,
      backupStillThere: true });
    expect(o.backupState).toMatchObject({ lifecycle: "suspended" });
  }, 120_000);

  it.each(["claimed", "claimed_runner_gone", "claimed_own_identity"] as const)(
    "accepts the save for the run's own hard retry and leaves no Runner on the sandbox (%s)", async scenario => {
      const o = await runScenario(scenario);
      expect(o).toMatchObject({ error: null, passed: true, quarantined: false, controlUnchanged: true, manifestUnchanged: true,
        backupStillThere: true, boxRunnerAlive: false });
      expect(o.backupState).toMatchObject({ lifecycle: "suspended" });
    }, 120_000);

  it.each(["own_turn", "own_turn_unclaimed", "own_connection", "claim_of_another_run", "runner_unverifiable", "no_command_channel"] as const)(
    "still fails closed and stops nothing when this run may have worked or a second writer cannot be ruled out (%s)", async scenario => {
      const o = await runScenario(scenario);
      expect(o).toMatchObject({ error: "runner_state_identity_mismatch: authority_indeterminate", passed: false, quarantined: true,
        boxRunnerAlive: true });
    }, 120_000);

  it("still accepts the save when a later run of the session never started", async () => {
    const o = await runScenario("queued_never_started");
    expect(o).toMatchObject({ error: null, passed: true, quarantined: false });
  }, 120_000);

  it.each(["missing", "unequal", "foreign", "current_run_lease", "foreign_scope", "live_predecessor", "newer_run",
    "queued_earlier_started_later"] as const)(
    "still fails closed when the backup is not an intact predecessor save (%s)", async scenario => {
      const o = await runScenario(scenario);
      expect(o.error).toBe("runner_state_identity_mismatch: authority_indeterminate");
      expect(o.passed).toBe(false);
      expect(o.quarantined).toBe(true);
    }, 120_000);
});
