/**
 * A follow-up run B fails before its Runner ever authenticates, on its own box, with a
 * four-part controller checkpoint (header, cursor, the run-attach template and one command)
 * whose only pending command is run.attach. Its previous
 * owner retired B's Runner and a successor recorded that Runner's exit (process_exit).
 * Restart recovery then claims B as reattach_remote_runner carrying that retirement.
 * The executor's leaveRetiredRunner turns the claim into resume_dead_runner. Before the fix,
 * state migration compared the verified suspended Runner record (A's, the last completed run)
 * with B and refused: runner_state_identity_mismatch: authority_indeterminate.
 *
 * Real embedded Postgres; the real claim (claimNativeRestartRecoveries) and the real
 * executor (executePaperclipNativeSession). A probe stops each run as soon as migration
 * has passed (onExecutionLeaseAcquired), before any Runner launch, so the later host
 * preparation and the Runner's run.attach are not exercised here.
 *
 * The first case asserts that this proven-exited reattachment passes migration, with B's
 * journal unchanged. The controls pin the boundary; the refusal cases show that each
 * missing condition keeps today's refusal. Host preparation's read of the rotation archive
 * and the launch fence's recheck are not reached here.
 *
 * The replacement case lets one run continue past migration into the real backend, on a
 * stand-in box whose shell commands run on this host. Its resume fails before any Runner
 * starts. With B's resume checkpoint allowing replacement after a failed resume (an
 * ordinary follow-up's policy), the run must still fail with the session kept: nothing
 * archived or moved, B's one pending attachment intact.
 */
import { randomUUID as uuid, createHash, randomBytes } from "node:crypto";
import { spawnSync } from "node:child_process";
import { createServer, type Server } from "node:http";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { copyFile, mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, budgetReservations, companies, completionContracts, createDb, environmentLeases, environments,
  heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations, type Db,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import * as ex from "./native-session-executor.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { claimNativeRestartRecoveries, currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { insertMigratedNativeRunnerCheckpoint, loadNativeRunnerCheckpoint, nativeRunnerNeverAuthenticated, registerNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { NATIVE_RUNNER_RETIREMENT_SCHEMA } from "./native-runner-retirement.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { registerLocalRuntimeApiServer } from "../../runtime-api.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { NATIVE_PROVIDER_DURABLE_EVENT_TYPES } from "./native-retired-backup-source.js";
import {
  defaultCapabilityRunnerdBinary, DurablePrpControlPlane, parseNativeExecutionInput, PROVIDER_PACK_COMPATIBILITY, readRunnerdArtifactBinding,
} from "../../vendor/paperclip-runner/index.js";
import { nativeSha256 } from "./canonical.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";

process.env.PAPERCLIP_SECRETS_MASTER_KEY ??= randomBytes(32).toString("hex");
process.env.PAPERCLIP_CROSS_PROCESS_WORK ??= "true";

type Case = {
  /** Whose run the verified suspended Runner record in the failover backup names. */
  backupOwner: "A" | "B";
  /** The retired Runner's exit was recorded by a successor (process_exit). */
  stopProven: boolean;
  /** A person pressed Stop before the claim. */
  personStop: boolean;
  /** B's launch never reached the box, so the retirement remembers no incarnation; the exit names the box's marker. */
  noIncarnation?: boolean;
  /**
   * Instead of the executor, open the run's backend under the receipt migration grants and ask it to replace the
   * session, as the runtime does when a resume fails: the kept session must not be replaced.
   */
  replace?: boolean;
  /** One condition of the proof made false after the claim, before the executor runs. */
  breaks?: "stopMark" | "providerWork" | "newerRun" | "staleCurrentBackup" | "sandboxRestartEvidence" | "replacedBox" | "noPiHistory" | "markerConflict";
};

type Observation = {
  claimKind: string | null;
  claimReason?: string;
  retiredCommandMatches: boolean;
  historyCommandMatches: boolean;
  ownCheckpointParts: number;
  ownCheckpointPartNames: string[];
  /** The product's own never-authenticated proof (it needs four or more parts). */
  productProvesNeverAuthenticated: boolean;
  /** B's controller journal as migration found it (live root or its quarantined copy). */
  journal: { owner: string; connections: unknown; acked: unknown; committed: number | null; commands: string[] } | null;
  /**
   * The launch fence's journal check after migration passed: B's journal reopened in a real core, registered with the
   * real checkpoint writer, with one unused ticket refresh. The same check on the local file (now only the projection),
   * and on the live state with a connection.
   */
  dispatch: { live: boolean; localFile: boolean; connected: boolean; unusedTickets: number } | null;
  /** The replacement asked for under the receipt: its error, and what it moved on the box and in the controller root. */
  replacement?: { error: string | null; boxSessionKept: boolean; boxArchives: string[]; localArchives: string[];
    canonicalJournal: { owner: string; connections: unknown; committed: unknown; commands: string[] } | null; journalUnchanged: boolean;
    backupKept: boolean };
  passedMigration: boolean;
  error: string | null;
  errorName: string | null;
  witness: string[];
  quarantined: boolean;
  logs: string[];
  after: { runStatus: string; runErrorCode: string | null; phase: string | null; failureCode: string | null };
};

const out = (tag: string, value: unknown) => console.log("OBS", tag, JSON.stringify(value));
const PROBE = "probe_stop_after_migration";

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("reattach of a proven-exited retired Runner (real PG)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  let scratch: string;
  // The run's tool authority needs this process's runtime API listener; the replacement case builds the backend.
  let runtimeApi: Server | undefined;
  beforeAll(async () => {
    runtimeApi = createServer((_request, response) => { response.statusCode = 503; response.end(); });
    await new Promise<void>(resolve => runtimeApi!.listen(0, "127.0.0.1", resolve));
    registerLocalRuntimeApiServer(runtimeApi);
    scratch = await mkdtemp(join(tmpdir(), "retired-attach-"));
    process.env.PAPERCLIP_RUNNER_STATE_DIR ??= join(scratch, "controller");
    database = await startEmbeddedPostgresTestDatabase("retired-attach-");
    db = createDb(database.connectionString);
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end(); await database?.cleanup();
    await new Promise<void>(resolve => runtimeApi ? runtimeApi.close(() => resolve()) : resolve());
  });

  async function runCase(name: string, c: Case): Promise<Observation> {
    const provider = "pi_rpc", driverKind = "pi_rpc", model = "example/test";
    const companyId = uuid(), agentId = uuid(), environmentId = uuid();
    await db.insert(companies).values({ id: companyId, name: `TEST ${name}`, issuePrefix: `R${name.slice(0, 3).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({ id: agentId, companyId, name: "Test", status: "active", lifecycleState: "ready",
      adapterType: "paperclip_runner", adapterConfig: { provider, model } });
    await db.insert(environments).values({ id: environmentId, name: `Test ${name}`, driver: "sandbox" });
    const issueId = uuid(), a = uuid(), b = uuid(), leaseA = uuid(), leaseB = uuid();
    const boxA = `test-${uuid()}`, boxB = `test-${uuid()}`;
    const providerSessionId = uuid(), normalizedSessionId = uuid(), runnerInstanceId = uuid();
    const remoteCwd = join(scratch, issueId); await mkdir(remoteCwd, { recursive: true });
    const [issue] = await db.insert(issues).values({ id: issueId, companyId, title: "Test continuation", assigneeAgentId: agentId,
      status: "in_progress", workMode: "standard" }).returning();
    const t = Date.now(), at = (n: number) => new Date(t + n * 1000);
    const processFields = { processPid: 4711, processGroupId: 4711, processStartedAt: at(-482) };
    const make = async (id: string) => {
      const first = id === a;
      const [run] = await db.insert(heartbeatRuns).values({ id, companyId, agentId, nativeIssueId: issueId, nativeSessionId: normalizedSessionId,
        runnerInstanceId, runtimeMode: "native", status: "running", issueId, contextSnapshot: { issueId }, invocationSource: "on_demand",
        triggerDetail: "manual", createdAt: first ? at(-500) : at(-100), startedAt: first ? at(-490) : at(-99), ...processFields }).returning();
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

    // Run rows as the recorded field failure left them before the claim: A committed, B failed retryable on its own box.
    // The provider checkpoint, as admission rebinds it to each run of the session. B's is the resume checkpoint its
    // admission selected from A's, with an ordinary follow-up's recovery policy.
    const checkpoint = (runId: string) => ({ schema: "paperclip.native-session-checkpoint.v1", backendKind: "runner", driverKind,
      sessionId: providerSessionId, providerSessionId, workingDirectory: remoteCwd, activeTurnId: null, pendingRuntimeRequests: [],
      identity: { companyId, issueId, agentId, runId, sessionId: normalizedSessionId },
      ...(runId === b ? { providerRecoveryPolicy: "allow_replacement_after_resume_failure" } : {}) });
    const location = { schema: "paperclip.remote-workspace-run.v1", workspaceId: uuid(), epoch: 3, leaseId: leaseB, providerLeaseId: boxB,
      remoteCwd, state: "saved", snapshotId: uuid() };
    const profile = (prev: boolean) => ({ provider, nativePreparationFencingVersion: 1, nativeExecutionInput: prev ? previous : execution,
      sessionCheckpoint: checkpoint(prev ? a : b), environmentLeaseId: prev ? a : b,
      ...(prev ? {} : { remoteWorkspace: location, inheritedProcessIdentityRunId: a }) });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: at(-460), nativePhase: "committed", driverKind,
      sessionIdAfter: providerSessionId, runnerProfileJson: profile(true) }).where(eq(heartbeatRuns.id, a));
    await db.update(heartbeatRuns).set({ driverKind, sessionIdBefore: providerSessionId, runnerProfileJson: profile(false),
      ...(c.personStop ? {} : { status: "failed", finishedAt: at(-41) }) }).where(eq(heartbeatRuns.id, b));
    await db.update(issues).set({ executionRunId: b }).where(eq(issues.id, issueId));
    for (const [id, runId, providerLeaseId] of [[leaseA, a, boxA], [leaseB, b, boxB]] as const) {
      await db.insert(environmentLeases).values({ id, heartbeatRunId: runId, companyId, environmentId, issueId, leasePolicy: "ephemeral",
        provider: "boat", providerLeaseId, status: runId === a ? "expired" : "active", cleanupStatus: runId === a ? "success" : null,
        releasedAt: runId === a ? at(-450) : null, acquiredAt: runId === a ? at(-490) : at(-95), metadata: { remoteCwd, driver: "sandbox", agentId } });
    }

    // The controller root: A's verified failover backup (or the B-bound control's), and B's own controller journal.
    const identity = { runnerInstanceId, normalizedSessionId, runId: b, environmentLeaseId: b, turnId: `turn-${b}`, itemId: `item-${b}` };
    const backupRoot = join(root, "failover-backups", "current");
    const providerState = { schema: "paperclip.runner.codex-provider-state.v1", threadId: providerSessionId, config: { provider, driver: driverKind },
      lifecycle: "session_open", activeProviderTurnId: null, ambiguousTurnStartPending: false, pendingEvents: [], queuedEvents: [],
      toolBridge: { pending: {}, turnClosed: true }, completedProviderTurnId: uuid(), completedTurnAuthoritative: true };
    const runnerState = { ...identity, runId: c.backupOwner === "A" ? a : b, schema: "paperclip.runner.durable.state.v1", lifecycle: "suspended",
      nextSourceSeq: 17, ackedSourceSeq: 16, generation: 1, processedCommands: {}, outbox: [], pendingTerminalDelivery: null, pendingProviderCleanup: null };
    const sole = async (file: string, value: unknown) => {
      await mkdir(dirname(file), { recursive: true, mode: 0o700 });
      await writeFile(file, JSON.stringify(value), { flag: "wx", mode: 0o600 });
    };
    await sole(join(backupRoot, "runner", "runner-state.json"), runnerState);
    await sole(join(backupRoot, "runner", "codex-provider-state.json"), providerState);
    // A's process identity marker, saved with its Runner state and restored with the backup.
    const nonce = randomBytes(8).toString("hex");
    await writeFile(join(backupRoot, "runner", "runner-process.identity"),
      `${nonce}\n5150\n${at(-482).toISOString()}\n${runnerInstanceId}\n\n`, { flag: "wx", mode: 0o600 });
    // A's Pi history: a session header naming the provider session, and one entry.
    if (c.breaks !== "noPiHistory") {
      const sessionDir = join(backupRoot, "runner", "pi-sessions", createHash("sha256").update(normalizedSessionId).digest("hex"));
      await mkdir(sessionDir, { recursive: true, mode: 0o700 });
      await writeFile(join(sessionDir, "session.jsonl"), `${JSON.stringify({ type: "session", id: providerSessionId })}\n`
        + `${JSON.stringify({ type: "message", id: uuid(), role: "user" })}\n`, { flag: "wx", mode: 0o600 });
    }
    const providerSessionIdentity = ex.providerSessionIdentityFromDurableProviderState({ execution: previous, providerState });
    const manifest = await ex.buildNativeHarnessBackupManifestStreamed({ execution: previous, runnerInstanceId, sourceProviderLeaseId: boxA,
      providerSessionIdentity, backupRoot, completedAt: at(-455).toISOString() });
    await sole(join(backupRoot, "manifest.json"), manifest);
    expect((await ex.verifyNativeHarnessBackupStreamed({ root, execution, runnerInstanceId }))?.root).toBe(backupRoot);

    // B's controller journal: only run.attach pending, no connection, ack or committed event.
    const core = new DurablePrpControlPlane({ stateDirectory: join(root, "control-plane"), expectedRunnerVersion: "0.3.0",
      expectedRunnerDigest: `sha256:${createHash("sha256").update("probe").digest("hex")}`, identity });
    let saved: unknown;
    try {
      core.setCheckpointPersistence(async value => { saved = value; });
      const template = { provider: { provider, command: "test" }, authorizedTools: {} };
      core.persistRunAttachTemplate(template);
      core.queueCommand("run.attach", template);
      await core.flushCheckpoint();
    } finally { await core.stop(); }
    expect(saved).toBeTruthy();
    const binding = { companyId, issueId, runId: b };
    await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, binding, saved as never));
    await appendHeartbeatRunEvent(db, { companyId, runId: b, agentId, eventType: PROCESS_START_REQUESTED, stream: "system", level: "info" });
    const neverAuthenticated = await nativeRunnerNeverAuthenticated(db, binding, identity);

    // B's coordinator after its first attempt: the previous owner retired B's Runner; a successor recorded its exit.
    const controller = await currentNativeControllerIdentity();
    const hostHash = (await currentControllerProcess()).hostHash;
    const commandId = uuid(), previousBoot = uuid(), previousOwner = `${previousBoot}:1:${uuid()}`;
    const retirement = {
      retiredAt: at(-45).toISOString(), schema: NATIVE_RUNNER_RETIREMENT_SCHEMA, disposition: "retire", commandId, runnerInstanceId,
      incarnation: c.noIncarnation ? null : { nonce, pid: 5150, processStartFingerprint: null, markerPath: join(remoteCwd, "runner-process.identity") },
      controllerBootId: previousBoot, controllerGeneration: 1, leaseOwner: previousOwner,
      ...(c.stopProven ? { stoppedAt: at(-44).toISOString(), stopEvidence: c.breaks === "sandboxRestartEvidence"
        ? { kind: "sandbox_restarted", restartKey: `restart-${nonce}` }
        : { kind: "process_exit", observed: "not_running", nonce: c.breaks === "markerConflict" ? `other${nonce}` : nonce, pid: 5150 },
        stoppedBy: { controllerBootId: previousBoot, controllerGeneration: 1, leaseOwner: previousOwner } } : {}),
    };
    const sourceFailureCode = "native_session_interrupted";
    const failureDetail = await ex.nativeProviderRecoveryEvidence({ db, runId: b, sourceFailureCode, executionTargetKind: "remote" });
    const disposition = ex.nativeSessionFailureDisposition(1, at(-40), sourceFailureCode);
    await db.insert(nativeRunFinalizations).values({ runId: b, companyId, issueId, attempt: 1, controllerGeneration: 1,
      controllerHostHash: hostHash, controllerBootId: previousBoot, runnerRetirement: retirement,
      ...(c.personStop
        ? { phase: "observed", leaseOwner: previousOwner, leaseExpiresAt: at(-30), failureDetail }
        : { ...disposition, failureDetail }) });
    if (c.personStop) {
      // A person's Stop, recorded as the cancel route records it: the native intent, its audit row and the run's held budget.
      const requestId = uuid(), auditId = uuid();
      await db.insert(activityLog).values({ id: auditId, companyId, actorType: "user", actorId: "test-person", action: "native.cancellation_intent_recorded",
        entityType: "heartbeat_run", entityId: b, agentId, runId: b, details: {} });
      await db.update(heartbeatRuns).set({ resultJson: { nativeCancellation: { schema: "paperclip.native-cancellation.v1", scope: "run",
        reasonCode: "cancellation_run_only", runId: b, companyId, issueId, intentId: `native-cancellation:${requestId}`, intentAuditId: auditId,
        dispatchState: "pending", dispatched: false, effects: ["release_run_resources"] } } }).where(eq(heartbeatRuns.id, b));
      await db.insert(budgetReservations).values({ companyId, runId: b, agentId, amountCents: "1", state: "held" });
    }

    // The real restart-recovery claim.
    const dispositions = await claimNativeRestartRecoveries({ db, controller, restartKind: "hard", runIds: [b] });
    const claim = dispositions.find(d => d.runId === b) as Record<string, any> | undefined;
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, b));
    const history = Array.isArray(coordinator?.recoveryHistory) ? coordinator!.recoveryHistory.at(-1) as Record<string, unknown> : undefined;
    const parts = await db.$client.unsafe(`select part from native_runner_checkpoints where company_id=$1 and run_id=$2 order by part`,
      [companyId, b]);

    // A condition of the proof made false at migration time (the claim itself is unchanged).
    if (c.breaks === "stopMark") {
      const [current] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, b));
      await db.update(heartbeatRuns).set({ resultJson: { ...(current?.resultJson ?? {}),
        personStop: { requestedAt: at(-20).toISOString(), userId: "test-person", confirmedAt: at(-19).toISOString() } } })
        .where(eq(heartbeatRuns.id, b));
    } else if (c.breaks === "providerWork") {
      await appendHeartbeatRunEvent(db, { companyId, runId: b, agentId, eventType: [...NATIVE_PROVIDER_DURABLE_EVENT_TYPES][0]!,
        stream: "system", level: "info" });
    } else if (c.breaks === "newerRun") {
      await db.insert(heartbeatRuns).values({ id: uuid(), companyId, agentId, nativeIssueId: issueId, nativeSessionId: normalizedSessionId,
        runnerInstanceId, runtimeMode: "native", status: "failed", issueId, contextSnapshot: { issueId }, invocationSource: "on_demand",
        triggerDetail: "manual", createdAt: at(-80), startedAt: at(-79), finishedAt: at(-70) });
    } else if (c.breaks === "staleCurrentBackup") {
      await db.insert(nativeHarnessBackups).values({ companyId, issueId, runId: a, scopeDigest: basename(root),
        manifestSha256: `sha256:${"0".repeat(64)}`, status: "current", reference: {} });
    }

    // For the replacement case: B's box as its first attempt left it, the session root holding A's suspended state in
    // a rotation archive. Its key is not the one A's control identity gives, so host preparation cannot prove the source
    // and the resume fails before any Runner starts; the run must then fail with the kept session, never replace it.
    const sessionRoot = join(remoteCwd, ".paperclip-runtime", "paperclip-runner", "sessions",
      createHash("sha256").update(normalizedSessionId).digest("hex"));
    // B's canonical journal, as the checkpoint rows hold it.
    const canonicalJournal = async () => {
      const saved = await loadNativeRunnerCheckpoint(db, { companyId, issueId, runId: b });
      if (!saved) return null;
      const dir = await mkdtemp(join(scratch, "canonical-"));
      saved.restoreSessionDirectory(dir);
      const state = JSON.parse(readFileSync(join(dir, "control-plane", "control-plane-state.json"), "utf8")) as Record<string, any>;
      return { owner: state.identity?.runId === b ? "B" : "other", connections: state.connectionCount ?? null,
        committed: Array.isArray(state.committedEvents) ? state.committedEvents.length : null,
        commands: (state.commands ?? []).map((cmd: Record<string, unknown>) => `${String(cmd.type)}:${String(cmd.status)}`) };
    };
    let journalBefore: Awaited<ReturnType<typeof canonicalJournal>> = null;
    const boxCommands: string[] = [];
    const box = c.replace ? { runner: { execute: async ({ command, args = [], timeoutMs }: { command: string; args?: string[]; timeoutMs?: number }) => {
      // A stand-in for the box's command channel: shell commands run on this host, in the box directory.
      const startedAt = new Date().toISOString();
      boxCommands.push(`${command} ${args.find(arg => arg.startsWith("paperclip-")) ?? args[0] ?? ""}`.trim());
      if (command !== "sh" && !command.startsWith(`${remoteCwd}/`)) {
        return { pid: 0, startedAt, exitCode: 127, signal: null, timedOut: false, stdout: "", stderr: "not in box" };
      }
      const result = spawnSync(command, args, { cwd: remoteCwd, timeout: timeoutMs, encoding: "utf8" });
      return { pid: result.pid, startedAt, exitCode: result.status, signal: result.signal, timedOut: false,
        stdout: result.stdout ?? "", stderr: result.stderr ?? "" };
    } }, effectiveCapabilities: { runnerWebSocketIngress: true } } : {};
    let artifacts = {};
    if (c.replace) {
      // The box keeps its Runner and a provider pack bound to this session, so preparation stages nothing new.
      const runtime = join(remoteCwd, ".paperclip-runtime", "paperclip-runner"), pack = join(runtime, "provider-pack");
      const binary = defaultCapabilityRunnerdBinary(), artifact = readRunnerdArtifactBinding(binary);
      const digest = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
      await mkdir(join(pack, "dist"), { recursive: true });
      await mkdir(join(runtime, "bin"), { recursive: true });
      await copyFile(binary, join(runtime, "bin", "paperclip-runnerd"));
      await copyFile(process.execPath, join(pack, "node"));
      await writeFile(join(pack, "production-lock"), "test\n");
      const payload = { target: { platform: process.platform, architecture: process.arch }, pins: { nodeMinimum: "20.0.0" },
        compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc }, pi_rpc: { resources: { path: "dist" } },
        distDigest: `sha256:${digest("")}`, artifacts: { nodeCommand: { path: "node", sha256: `sha256:${digest(await readFile(process.execPath))}` },
          productionLock: { path: "production-lock", sha256: `sha256:${digest("test\n")}` } } };
      const packManifest = { schema: "paperclip-runner/remote-provider-pack/v1", payload, digest: `sha256:${digest(canonicalProviderPackJson(payload))}` };
      await writeFile(join(pack, "provider-pack.json"), JSON.stringify(packManifest));
      await writeFile(join(root, "provider-pack-authority.json"), JSON.stringify({ schema: "paperclip.remote-provider-pack-authority.v1",
        manifest: packManifest, runnerArtifact: artifact, binding: { companyId, agentId, workspaceId: b, sessionId: normalizedSessionId,
          runnerInstanceId, environmentLeaseId: b, remoteCwd, providerDigest: nativeSha256(execution.provider) } }), { mode: 0o600 });
      artifacts = { runnerRemoteBinaryPath: binary, runnerRemoteProviderPackPath: pack, runnerIngressAuthorized: true };
      await mkdir(join(sessionRoot, "runner"), { recursive: true, mode: 0o700 });
      await mkdir(join(sessionRoot, "authority-epochs", "epoch-0123456789abcdef01234567"), { recursive: true, mode: 0o700 });
      await writeFile(join(sessionRoot, "authority-epochs", "epoch-0123456789abcdef01234567", "runner-state.json"),
        JSON.stringify(runnerState), { mode: 0o600 });
      journalBefore = await canonicalJournal();
    }

    const logs: string[] = [];
    let passedMigration = false, error: string | null = null, errorName: string | null = null, witness: string[] = [];
    if (claim?.kind === "reattach_remote_runner") {
      try {
        await ex.executePaperclipNativeSession({ db, execution, runnerInstanceId, useRunnerd: true, leaseOwner: claim.leaseOwner,
          restartRecovery: claim as never, ...artifacts,
          runnerExecutionTarget: { kind: "remote", transport: "sandbox", environmentId, leaseId: leaseB, remoteCwd, providerKey: "boat",
            sandboxLeaseAcquisition: { outcome: c.breaks === "replacedBox" ? "replacement" : "resumed", providerLeaseId: boxB }, ...box } as never,
          onLog: async (_stream, chunk) => { if (chunk.includes("[paperclip-runner]")) logs.push(chunk.trim()); },
          onExecutionLeaseAcquired: async () => { passedMigration = true; if (!c.replace) throw new Error(PROBE); } });
      } catch (err) {
        const e = err as Error;
        error = String(e.message).split("\n")[0]!.slice(0, 160);
        errorName = e.name;
        witness = String(e.stack).split("\n").filter(line => /native-session-executor/.test(line))
          .map(line => line.trim().replace(/\(.*\/native-session-executor/, "(native-session-executor")).slice(0, 4);
      }
    }
    const quarantine = join(dirname(root), "quarantine");
    const copies = existsSync(quarantine) ? readdirSync(quarantine).filter(item => item.startsWith(`${basename(root)}.identity_indeterminate.`)) : [];
    const quarantined = copies.length > 0;
    const journalFile = join(copies.length ? join(quarantine, copies[0]!) : root, "control-plane", "control-plane-state.json");
    const journalState = existsSync(journalFile) ? JSON.parse(readFileSync(journalFile, "utf8")) as Record<string, any> : null;
    const journal = journalState ? {
      owner: journalState.identity?.runId === b ? "B" : journalState.identity?.runId === a ? "A" : "other",
      connections: journalState.connectionCount ?? null, acked: journalState.ackedSourceSeq ?? null,
      committed: Array.isArray(journalState.committedEvents) ? journalState.committedEvents.length : null,
      commands: Array.isArray(journalState.commands)
        ? journalState.commands.map((cmd: Record<string, unknown>) => `${String(cmd.type)}:${String(cmd.status)}`) : [],
    } : null;
    let dispatch: Observation["dispatch"] = null;
    const holds = (ex as { unsentAttachLiveJournalHolds?: typeof ex.unsentAttachLiveJournalHolds }).unsentAttachLiveJournalHolds;
    if (passedMigration && holds && journalState && !c.replace) {
      const attach = ex.soleUnsentRunAttachOf(journalState);
      const live = new DurablePrpControlPlane({ stateDirectory: join(root, "control-plane"), expectedRunnerVersion: "0.3.0",
        expectedRunnerDigest: `sha256:${createHash("sha256").update("probe").digest("hex")}`, identity });
      try {
        await registerNativeRunnerCheckpoint({ db, binding, bootId: controller.bootId, authority: live });
        live.issueBootstrapTicket();
        // Under external persistence the state read is the published snapshot: publish the refresh first, as launch does.
        await live.flushCheckpoint();
        const state = live.store.state as unknown as Record<string, unknown>;
        const tickets = Object.values((state.tickets ?? {}) as Record<string, { usedAt?: unknown }>);
        const localFile = JSON.parse(readFileSync(join(root, "control-plane", "control-plane-state.json"), "utf8"));
        dispatch = attach ? { live: holds(state, identity, attach), localFile: holds(localFile, identity, attach),
          connected: holds({ ...state, connectionCount: 1 }, identity, attach),
          unusedTickets: tickets.filter(ticket => ticket.usedAt == null).length } : null;
      } finally { await live.stop(); }
    }
    const journalAfter = c.replace ? await canonicalJournal() : null;
    const replacement: Observation["replacement"] = c.replace ? { error, boxSessionKept: existsSync(join(sessionRoot, "authority-epochs")),
      boxArchives: existsSync(dirname(sessionRoot)) ? readdirSync(dirname(sessionRoot)).filter(entry => entry.includes(".continuity-break-")) : [],
      localArchives: existsSync(join(root, "continuity-breaks")) ? readdirSync(join(root, "continuity-breaks")) : [],
      canonicalJournal: journalAfter, journalUnchanged: JSON.stringify(journalAfter) === JSON.stringify(journalBefore), backupKept: existsSync(join(backupRoot, "manifest.json")) } : undefined;
    if (c.replace) out(`${name}.box`, boxCommands);
    const [runAfter] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, b));
    const [coordAfter] = await db.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.runId, b),
      eq(nativeRunFinalizations.companyId, companyId)));
    const observation: Observation = {
      claimKind: claim?.kind ?? null, claimReason: claim?.reason,
      retiredCommandMatches: claim?.retiredRunner?.commandId === commandId,
      historyCommandMatches: history?.retiredRunnerCommandId === commandId,
      ownCheckpointParts: parts.length, ownCheckpointPartNames: parts.map(row => String(row.part)),
      productProvesNeverAuthenticated: neverAuthenticated, journal,
      passedMigration, error, errorName, witness, quarantined, logs,
      dispatch, ...(replacement ? { replacement } : {}),
      after: { runStatus: runAfter!.status, runErrorCode: runAfter!.errorCode ?? null, phase: coordAfter?.phase ?? null,
        failureCode: coordAfter?.failureCode ?? null },
    };
    out(name, observation);
    return observation;
  }

  it("RED: a reattach claim whose retired Runner exit is proven passes migration like the B-bound control", async () => {
    const o = await runCase("red", { backupOwner: "A", stopProven: true, personStop: false });
    // The recorded route: the real claim, with the matching retirement and its process_exit.
    expect(o.claimKind).toBe("reattach_remote_runner");
    expect(o.retiredCommandMatches).toBe(true);
    expect(o.historyCommandMatches).toBe(true);
    // B never authenticated: its journal holds one pending run.attach and no connection, ack or committed event.
    // Its checkpoint has four parts, one of them the run-attach template. The product's own never-authenticated proof
    // cannot see that: beside the template it needs four or more parts.
    expect(o.ownCheckpointParts).toBe(4);
    expect(o.ownCheckpointPartNames).toContain("run-attach-template");
    expect(o.productProvesNeverAuthenticated).toBe(false);
    expect(o.journal).toMatchObject({ owner: "B", committed: 0, commands: ["run.attach:pending"] });
    expect(o.logs.some(line => line.includes("retired runner exit already recorded (process_exit)"))).toBe(true);
    // Before the fix, migration refused with authority_indeterminate and quarantined B's root.
    expect({ error: o.error, quarantined: o.quarantined, passedMigration: o.passedMigration })
      .toEqual({ error: PROBE, quarantined: false, passedMigration: true });
    // B's pending attachment is left as it was, for B's own Runner to receive once.
    expect(o.logs.some(line => line.includes("resumes its unsent attachment to the settled predecessor's session"))).toBe(true);
    // Once registered, the local file is only the projection: the launch fence must read the live core, which holds
    // B's one pending attachment with an unused refreshed ticket, and refuses a connection.
    expect(o.dispatch).toEqual({ live: true, localFile: false, connected: false, unusedTickets: 1 });
  }, 120_000);

  it("RED: the same, when B's launch never reached the box and the exit names the restored marker", async () => {
    const o = await runCase("unremembered", { backupOwner: "A", stopProven: true, personStop: false, noIncarnation: true });
    expect(o.claimKind).toBe("reattach_remote_runner");
    expect(o.retiredCommandMatches).toBe(true);
    expect(o.journal).toMatchObject({ owner: "B", committed: 0, commands: ["run.attach:pending"] });
    expect(o.logs.some(line => line.includes("retired runner exit already recorded (process_exit)"))).toBe(true);
    expect({ error: o.error, quarantined: o.quarantined, passedMigration: o.passedMigration })
      .toEqual({ error: PROBE, quarantined: false, passedMigration: true });
    expect(o.logs.some(line => line.includes("resumes its unsent attachment to the settled predecessor's session"))).toBe(true);
    expect(o.dispatch).toEqual({ live: true, localFile: false, connected: false, unusedTickets: 1 });
  }, 120_000);

  it("control (a): the same claim with a B-bound verified Runner record passes migration", async () => {
    const o = await runCase("bbound", { backupOwner: "B", stopProven: true, personStop: false });
    expect(o.claimKind).toBe("reattach_remote_runner");
    expect(o.retiredCommandMatches).toBe(true);
    expect(o.logs.some(line => line.includes("retired runner exit already recorded (process_exit)"))).toBe(true);
    expect({ error: o.error, quarantined: o.quarantined, passedMigration: o.passedMigration })
      .toEqual({ error: PROBE, quarantined: false, passedMigration: true });
  }, 120_000);

  it("control (b): without a recorded stop the claim waits for the retired Runner, before any migration", async () => {
    const o = await runCase("nostop", { backupOwner: "A", stopProven: false, personStop: false });
    expect(o.claimKind).toBe("reattach_remote_runner");
    expect(o.retiredCommandMatches).toBe(true);
    expect(o.errorName).toBe("NativeRetiredRunnerStopPendingError");
    expect(o.passedMigration).toBe(false);
    expect(o.quarantined).toBe(false);
  }, 120_000);

  it("control (c): a person's Stop settles the Stop under the claim, with no migration", async () => {
    const o = await runCase("stop", { backupOwner: "A", stopProven: true, personStop: true });
    expect(o.claimKind).toBe("reattach_remote_runner");
    expect(o.errorName).toBe("NativeCancellationPendingRecoveryError");
    expect(o.passedMigration).toBe(false);
    expect(o.quarantined).toBe(false);
  }, 120_000);

  it("RED: a resume that fails before the unsent attach is sent never replaces the kept session", async () => {
    const o = await runCase("noreplace", { backupOwner: "A", stopProven: true, personStop: false, replace: true });
    expect(o.claimKind).toBe("reattach_remote_runner");
    expect(o.retiredCommandMatches).toBe(true);
    expect({ quarantined: o.quarantined, passedMigration: o.passedMigration }).toEqual({ quarantined: false, passedMigration: true });
    // The resume fails before any Runner starts on the box. The run fails retryable with the session kept: no new
    // conversation, nothing archived or moved on the box or in the controller root, B's one pending attachment intact.
    expect(o.error).toMatch(/^native_session_recovery_failed: /);
    expect(o.replacement).toMatchObject({ boxSessionKept: true, boxArchives: [], localArchives: [], journalUnchanged: true,
      canonicalJournal: { owner: "B", connections: 0, committed: 0, commands: ["run.attach:pending"] }, backupKept: true });
    expect(o.after).toMatchObject({ runStatus: "failed", phase: "retryable_failure" });
  }, 120_000);

  // Case names give each company a distinct issue prefix.
  const refusals = { stopMark: "personmark", providerWork: "providerwork", newerRun: "newerrun", staleCurrentBackup: "currentbackup",
    sandboxRestartEvidence: "restartevidence", replacedBox: "replacedbox", noPiHistory: "nohistory", markerConflict: "markerconflict" } as const;
  for (const breaks of Object.keys(refusals) as Array<keyof typeof refusals>) {
    it(`refusal (${breaks}): without that condition the same claim keeps today's refusal`, async () => {
      const o = await runCase(refusals[breaks], { backupOwner: "A", stopProven: true, personStop: false, breaks,
        noIncarnation: breaks === "markerConflict" });
      expect(o.claimKind).toBe("reattach_remote_runner");
      expect(o.retiredCommandMatches).toBe(true);
      expect(o.logs.some(line => line.includes("resumes its unsent attachment"))).toBe(false);
      expect({ error: o.error, passedMigration: o.passedMigration })
        .toEqual({ error: "runner_state_identity_mismatch: authority_indeterminate", passedMigration: false });
    }, 120_000);
  }
});
