/**
 * A follow-up run B fails before its Runner ever authenticates, on its own box, with a
 * controller checkpoint whose only pending command is run.attach. Its previous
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
 * missing condition keeps today's refusal. The comparison cases also run host preparation's
 * directory check on two local trees. They do not launch a remote Runner.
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
import { copyFile, cp, mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { runChildProcess } from "../../adapters/utils.js";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog, agents, budgetReservations, companies, completionContracts, createDb, environmentLeases, environments,
  heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations, type Db,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import * as ex from "./native-session-executor.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { claimNativeRestartRecoveries, currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { insertMigratedNativeRunnerCheckpoint, loadNativeRunnerCheckpoint, nativeRunnerNeverAuthenticated, registerNativeRunnerCheckpoint, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { NATIVE_RUNNER_RETIREMENT_SCHEMA } from "./native-runner-retirement.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { registerLocalRuntimeApiServer } from "../../runtime-api.js";
import { createReusableLeaseHandoff, lockLeaseAllocation } from "../environment-lease-handoff.js";
import { environmentService } from "../environments.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { heartbeatService } from "../heartbeat.js";
import { renewNativeSessionExecutionLease } from "./native-execution-lease.js";
import { PROCESS_IDENTITY_RECORDED, PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { nativeHarnessBackupManifestSha256, NATIVE_PROVIDER_DURABLE_EVENT_TYPES } from "./native-retired-backup-source.js";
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
  compareSave?: "legacy" | "current";
  reusable?: "sameRun" | "handoff";
  leaseChange?: "moved" | "otherHolder" | "differentBox" | "otherPolicy";
  publisher?: "A" | "B" | "third";
  race?: "cleanup" | "active" | "bound";
  stopRace?: "cleanup" | "cancel" | "rollback";
  ticketRace?: "allocation" | "recheck" | "missing";
  publicationConflict?: "digest" | "processIdentity" | "handoff" | "turn" | "exit" | "sourceBox" | "task" | "workReceipt";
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
  replace?: boolean | "launchedThenExited" | "identityStalls";
  /** The box's Runner closed after the save was made, and that close kept the save: only its own journal holds the close's commands. */
  boxClosed?: "close" | "otherWork";
  /** One condition of the proof made false after the claim, before the executor runs. */
  breaks?: "stopMark" | "providerWork" | "newerRun" | "staleCurrentBackup" | "sandboxRestartEvidence" | "replacedBox" | "noPiHistory" | "markerConflict";
};

type Observation = {
  claimKind: string | null;
  claimReason?: string;
  retiredCommandMatches: boolean;
  historyCommandMatches: boolean;
  ownCheckpointParts: number;
  /** The bootstrap proof needs at least four parts besides the separately stored attach template. */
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
  replacement?: { error: string | null; launches: number; boxSessionKept: boolean; boxArchives: string[]; localArchives: string[];
    canonicalJournal: { owner: string; connections: unknown; committed: unknown; commands: string[] } | null; journalUnchanged: boolean;
    backupKept: boolean };
  /**
   * identityStalls: while the controller's read of the launched Runner's identity marker is stalled on the box, a
   * person's Stop of B and B's execution-lease renewal, each with how long it took and how it ended.
   */
  stalled?: { seen: boolean; stop: { ms: number; outcome: string }; renewal: { ms: number; outcome: string };
    recorded: { ms: number; outcome: string };
    /** Statements waiting on a lock 2 s into those two, as Postgres reports them. */
    lockWaits: string[] };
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
    const boxA = `test-${uuid()}`, boxB = c.reusable === "handoff" ? boxA : `test-${uuid()}`;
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
    const bindingFor = (first: boolean) => ({ id: first ? leaseA : leaseB, heartbeatRunId: first ? a : b, companyId, environmentId,
      executionWorkspaceId: null, issueId, provider: "boat", providerLeaseId: first ? boxA : boxB,
      acquiredAt: first ? at(-490) : at(-95), metadata: { remoteCwd, driver: "sandbox", agentId } });
    const handoff = c.reusable === "handoff" ? createReusableLeaseHandoff(bindingFor(true), bindingFor(false)) : null;
    for (const first of [true, false]) {
      const lease = bindingFor(first);
      await db.insert(environmentLeases).values({ ...lease,
        leasePolicy: handoff || (!first && c.reusable) ? "reuse_by_environment" : "ephemeral",
        status: first ? "expired" : "active", cleanupStatus: first ? "success" : null, releasedAt: first ? at(handoff ? -95 : -450) : null,
        metadata: { ...lease.metadata, ...(handoff ? first ? { reusableLeaseSuccessor: handoff } : {
          reusableLeasePredecessor: handoff, sandboxLeaseAcquisition: { outcome: "resumed" },
        } : {}) } });
    }

    // The controller root: A's verified failover backup (or the B-bound control's), and B's own controller journal.
    const identity = { runnerInstanceId, normalizedSessionId, runId: b, environmentLeaseId: b, turnId: `turn-${b}`, itemId: `item-${b}` };
    const backupRoot = join(root, "failover-backups", "current");
    const providerState = { schema: "paperclip.runner.codex-provider-state.v1", threadId: providerSessionId, config: { provider, driver: driverKind },
      lifecycle: "session_open", activeProviderTurnId: null, ambiguousTurnStartPending: false, pendingEvents: [], queuedEvents: [],
      toolBridge: { pending: {}, turnClosed: true }, completedProviderTurnId: uuid(), completedTurnAuthoritative: true };
    const runnerState = { ...identity, runId: c.backupOwner === "A" ? a : b, schema: "paperclip.runner.durable.state.v1", lifecycle: "suspended",
      nextSourceSeq: 17, ackedSourceSeq: 16, generation: 1, processedCommands: {}, outbox: [], pendingTerminalDelivery: null, pendingProviderCleanup: null,
      ...(c.boxClosed ? { lastControllerCommandSeq: 4, compactedThroughControllerSeq: 0, processedCommandFingerprints: {}, reconnectCount: 0, diagnostics: [] } : {}) };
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
    const sessionHash = createHash("sha256").update(normalizedSessionId).digest("hex");
    const piHome = join("pi-sessions", sessionHash, "pi-home");
    const modelRoute = join(piHome, "agent", "models.json");
    if (c.compareSave === "legacy") await sole(join(backupRoot, "runner", modelRoute), { model: "first" });
    const providerSessionIdentity = ex.providerSessionIdentityFromDurableProviderState({ execution: previous, providerState });
    const manifest = await ex.buildNativeHarnessBackupManifestStreamed({ execution: previous, runnerInstanceId,
      sourceProviderLeaseId: c.publicationConflict === "sourceBox" ? `other-${uuid()}` : boxA,
      providerSessionIdentity, backupRoot, completedAt: at(-455).toISOString() });
    await sole(join(backupRoot, "manifest.json"), manifest);
    const publicationId = uuid();
    if (c.publisher) {
      // Publishing the bytes and owning the suspended state inside them are distinct.
      const manifestSha256 = nativeHarnessBackupManifestSha256(readFileSync(join(backupRoot, "manifest.json")));
      await db.insert(nativeHarnessBackups).values({ id: publicationId, companyId,
        issueId: c.publicationConflict === "task" ? uuid() : issueId, scopeDigest: basename(root),
        runId: c.publisher === "A" ? a : c.publisher === "B" ? b : uuid(), status: "current", reference: {},
        manifestSha256: c.publicationConflict === "digest" ? `sha256:${"0".repeat(64)}` : manifestSha256 });
    }
    const verify = () => ex.verifyNativeHarnessBackupStreamed({ root, execution, runnerInstanceId });
    const verified = await verify();
    expect(verified?.root).toBe(backupRoot);
    if (c.compareSave) {
      // The suspended Runner file moved into the rotation archive. Pi regenerates the model route on launch.
      const runner = join(backupRoot, "runner"), remoteDirectory = join(remoteCwd, "resumed");
      await cp(runner, remoteDirectory, { recursive: true, filter: path => path !== join(runner, "runner-state.json") });
      await mkdir(dirname(join(remoteDirectory, modelRoute)), { recursive: true });
      await writeFile(join(remoteDirectory, modelRoute), JSON.stringify({ model: "next" }));
      const digest = (rel: string) => createHash("sha256").update(readFileSync(join(runner, rel))).digest("hex");
      const providerFile = "codex-provider-state.json";
      const cut = { providerFile, provider: digest(providerFile), sessionHash, history: digest(join("pi-sessions", sessionHash, "session.jsonl")) };
      const matches = () => ex.retiredAttachDirectoryMatches({
        directory: ex.resolveNativeHarnessPersistenceProfile(execution).directories[0]!, backupRoot: verified!.root,
        remoteDirectory, cut, runner: { execute: ({ command, args }) => runChildProcess(b, command, args ?? [], {
          cwd: remoteCwd, env: {}, timeoutSec: 10, graceSec: 1, onLog: async () => {},
        }) },
      });
      expect(await matches()).toBe(true);
      // No basename wildcard: even a second models.json under a different path is still unexpected state.
      await sole(join(remoteDirectory, piHome, "agent", "nested", "models.json"), { model: "other" });
      expect(await matches()).toBe(false);
      expect(await verify()).toEqual(verified);
      if (c.compareSave === "legacy") {
        // The original manifest still covers the excluded file. Only a separate damaged copy may fail verification.
        const damaged = join(remoteCwd, "damaged-copy");
        await cp(backupRoot, damaged, { recursive: true });
        await writeFile(join(damaged, "runner", modelRoute), "{}");
        expect(await ex.verifyNativeHarnessBackupStreamed({ root, execution, runnerInstanceId }, [damaged])).toBeNull();
      }
    }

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
        : { kind: "process_exit", observed: c.publicationConflict === "exit" ? "stopped" : "not_running",
          nonce: c.breaks === "markerConflict" ? `other${nonce}` : nonce, pid: 5150 },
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
    const parts = await db.$client.unsafe(`select count(*)::int as n from native_runner_checkpoints
      where company_id=$1 and run_id=$2 and part <> 'run-attach-template'`, [companyId, b]);

    // A condition of the proof made false at migration time (the claim itself is unchanged).
    if (c.publicationConflict === "workReceipt") {
      await db.update(heartbeatRuns).set({ resultJson: { executionRecovery: { providerWorkStarted: true } } })
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, b)));
    } else if (c.publicationConflict === "processIdentity" || c.publicationConflict === "turn") {
      await appendHeartbeatRunEvent(db, { companyId, runId: b, agentId, stream: "system", level: "info",
        eventType: c.publicationConflict === "processIdentity" ? PROCESS_IDENTITY_RECORDED : "turn.accepted" });
    } else if (c.publicationConflict === "handoff") {
      await db.update(environmentLeases).set({ metadata: bindingFor(false).metadata })
        .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, leaseB)));
    }
    if (c.leaseChange === "otherHolder") {
      await db.insert(environmentLeases).values({ ...bindingFor(true), id: uuid(), providerLeaseId: boxB,
        status: "active", leasePolicy: "reuse_by_environment" });
    } else if (c.leaseChange) {
      await db.update(environmentLeases).set(c.leaseChange === "moved" ? { heartbeatRunId: a }
        : c.leaseChange === "differentBox" ? { providerLeaseId: `other-${uuid()}` } : { leasePolicy: "retain_on_failure" })
        .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, leaseB)));
    }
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
    // For the launched case: the Runner the launch starts is a stand-in that exits before it authenticates.
    const stoppedRunner = join(remoteCwd, ".paperclip-runtime", "runner-exits-before-authenticating");
    let launches = 0;
    // The box's file transfers, as plain copies between the box directory and the controller.
    const copyFiles = async (operations: Array<{ operationId: string; files: Array<{ sourcePath: string; targetPath: string }> }>) => ({
      operations: await Promise.all(operations.map(async operation => {
        let bytesTransferred = 0;
        for (const file of operation.files) {
          await mkdir(dirname(file.targetPath), { recursive: true });
          await copyFile(file.sourcePath, file.targetPath);
          bytesTransferred += readFileSync(file.targetPath).length;
        }
        return { operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred };
      })),
    });
    // identityStalls is the launched case with the controller's first read of the Runner's identity marker held on the box.
    const launched = c.replace === "launchedThenExited" || c.replace === "identityStalls";
    const deferred = () => { let resolve!: () => void; const promise = new Promise<void>(done => { resolve = done; }); return { promise, resolve }; };
    const identityStall = { seen: deferred(), release: deferred(), held: false };
    const box = c.replace ? { runner: { execute: async ({ command, args = [], timeoutMs }: { command: string; args?: string[]; timeoutMs?: number }) => {
      // A stand-in for the box's command channel: shell commands run on this host, in the box directory.
      const startedAt = new Date().toISOString();
      boxCommands.push(`${command} ${args.find(arg => arg.startsWith("paperclip-")) ?? args[0] ?? ""}`.trim());
      if (command !== "sh" && !command.startsWith(`${remoteCwd}/`)) {
        return { pid: 0, startedAt, exitCode: 127, signal: null, timedOut: false, stdout: "", stderr: "not in box" };
      }
      // The real launch script and child fence run unchanged; only the Runner binary it finally execs is swapped.
      const launch = args[2] === "paperclip-runner-launch";
      if (launch) launches++;
      if (c.replace === "identityStalls" && args[2] === "paperclip-runner-process-identity" && !identityStall.held) {
        identityStall.held = true;
        identityStall.seen.resolve();
        await identityStall.release.promise;
      }
      const argv = launch && launched ? args.map((arg, index) => index === 8 ? stoppedRunner : arg) : args;
      const result = spawnSync(command, argv, { cwd: remoteCwd, timeout: timeoutMs, encoding: "utf8" });
      return { pid: result.pid, startedAt, exitCode: result.status, signal: result.signal, timedOut: false,
        stdout: result.stdout ?? "", stderr: result.stderr ?? "" };
    }, ...(launched ? { syncIn: copyFiles, syncOut: copyFiles } : {}) },
    effectiveCapabilities: { runnerWebSocketIngress: true,
      ...(launched ? { nativeSyncIn: true, nativeSyncOut: true } : {}) },
    ...(launched ? { async getRunnerIngressEndpoint({ path }: { path: string }) {
      return { kind: "authenticated_websocket", websocketUrl: `wss://example.invalid${path}`, generation: uuid(),
        secretHeaders: [], refresh: async () => { throw new Error("unexpected connection"); }, close: async () => {} };
    } } : {}) } : {};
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
      if (launched) {
        // Host preparation proves this box: the saved files as the backup holds them, and A's suspended state in the one
        // rotation archive under the key A's control identity gives. The launch then runs. A's controller checkpoint is
        // as A's completed run left it (same Runner, session and lease); host preparation reads its identity for the key.
        const predecessorCore = new DurablePrpControlPlane({ stateDirectory: await mkdtemp(join(scratch, "predecessor-core-")),
          expectedRunnerVersion: "0.3.0", expectedRunnerDigest: `sha256:${createHash("sha256").update("probe").digest("hex")}`,
          identity: { ...identity, runId: a, turnId: `turn-${a}`, itemId: `item-${a}` } });
        let predecessorSaved: unknown;
        try {
          predecessorCore.setCheckpointPersistence(async value => { predecessorSaved = value; });
          await predecessorCore.flushCheckpoint();
        } finally { await predecessorCore.stop(); }
        await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId, issueId, runId: a }, predecessorSaved as never));
        const saved = await loadNativeRunnerCheckpoint(db, { companyId, issueId, runId: a });
        const restored = await mkdtemp(join(scratch, "predecessor-"));
        saved!.restoreSessionDirectory(restored);
        const control = JSON.parse(readFileSync(join(restored, "control-plane", "control-plane-state.json"), "utf8")) as Record<string, unknown>;
        const key = createHash("sha256").update(JSON.stringify(control.identity)).digest("hex").slice(0, 24);
        await cp(join(backupRoot, "runner"), join(sessionRoot, "runner"), { recursive: true,
          filter: path => path !== join(backupRoot, "runner", "runner-state.json") });
        await mkdir(join(sessionRoot, "authority-epochs", `epoch-${key}`), { recursive: true, mode: 0o700 });
        await copyFile(join(backupRoot, "runner", "runner-state.json"), join(sessionRoot, "authority-epochs", `epoch-${key}`, "runner-state.json"));
        if (c.boxClosed) {
          const commands = ["runner.drain", "runner.suspend"].map((commandType, index) => ({ commandId: uuid(), commandType, controllerSeq: 5 + index, status: "completed", result: { status: "completed" } }));
          await writeFile(join(sessionRoot, "authority-epochs", `epoch-${key}`, "runner-state.json"), JSON.stringify({ ...runnerState,
            lastControllerCommandSeq: 6, processedCommands: Object.fromEntries(commands.map(command => [command.commandId, command])),
            processedCommandFingerprints: Object.fromEntries(commands.map(command => [command.commandId, "0".repeat(64)])),
            ...(c.boxClosed === "otherWork" ? { nextSourceSeq: 18 } : {}) }));
        }
        await writeFile(stoppedRunner, "#!/bin/sh\nexit 1\n", { mode: 0o755 });
      } else {
        await mkdir(join(sessionRoot, "runner"), { recursive: true, mode: 0o700 });
        await mkdir(join(sessionRoot, "authority-epochs", "epoch-0123456789abcdef01234567"), { recursive: true, mode: 0o700 });
        await writeFile(join(sessionRoot, "authority-epochs", "epoch-0123456789abcdef01234567", "runner-state.json"),
          JSON.stringify(runnerState), { mode: 0o600 });
      }
      journalBefore = await canonicalJournal();
    }

    const logs: string[] = [];
    let stalledObservation: Observation["stalled"];
    let passedMigration = false, error: string | null = null, errorName: string | null = null, witness: string[] = [];
    let proof: Parameters<typeof ex.withRetiredAttachLaunch>[0]["receipt"] | undefined;
    if (c.race || c.stopRace || c.ticketRace) {
      expect(claim?.kind).toBe("reattach_remote_runner");
      // The same conversion as leaveRetiredRunner, after the recorded exit. Use
      // migration's actual receipt at the launch fence, with a registered core.
      await restoreNativeRunnerCheckpoint(db, binding, root);
      await ex.migrateRunnerdStateRootForExecution({ db, execution, allowVerifiedBackup: true, allowLocalRecovery: false,
        convertedRetiredRunner: claim!.retiredRunner, restartRecovery: { ...claim, kind: "resume_dead_runner" } as never,
        runnerExecutionTarget: { kind: "remote", transport: "sandbox", environmentId, leaseId: leaseB, remoteCwd, providerKey: "boat",
          sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: boxB } } as never,
        onUnsentAttachProven: receipt => { proof = receipt; } });
      expect(proof).toBeDefined();
      passedMigration = true;
    } else if (claim?.kind === "reattach_remote_runner") {
      let running: Promise<unknown> | undefined;
      try {
        running = ex.executePaperclipNativeSession({ db, execution, runnerInstanceId, useRunnerd: true, leaseOwner: claim.leaseOwner,
          restartRecovery: claim as never, ...artifacts,
          runnerExecutionTarget: { kind: "remote", transport: "sandbox", environmentId, leaseId: leaseB, remoteCwd, providerKey: "boat",
            sandboxLeaseAcquisition: { outcome: c.breaks === "replacedBox" ? "replacement" : "resumed", providerLeaseId: boxB }, ...box } as never,
          onLog: async (_stream, chunk) => { if (chunk.includes("[paperclip-runner]")) logs.push(chunk.trim()); },
          onExecutionLeaseAcquired: async () => { passedMigration = true; if (!c.replace) throw new Error(PROBE); } });
        if (c.replace === "identityStalls") try {
          // While the identity read is held: a person's Stop of B (run control) and B's lease renewal, each given 5 s.
          const seen = await Promise.race([identityStall.seen.promise.then(() => true), running.then(() => false, () => false)]);
          const timed = async (operation: () => Promise<unknown>, budgetMs = 5_000) => {
            const started = performance.now();
            const outcome = await Promise.race([
              operation().then(() => "ok", (failure: unknown) => `error: ${String((failure as Error)?.message ?? failure).split("\n")[0]!.slice(0, 120)}`),
              new Promise<string>(resolve => setTimeout(() => resolve(`pending after ${budgetMs} ms`), budgetMs)),
            ]);
            return { ms: Math.round(performance.now() - started), outcome };
          };
          // The person's Stop as written on B's run, polled until it appears (bounded).
          const stopRecorded = async () => {
            for (const until = Date.now() + 5_000; Date.now() < until; await new Promise(resolve => setTimeout(resolve, 100))) {
              const [row] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, b));
              const result = (row?.resultJson ?? {}) as Record<string, unknown>;
              if (["nativeCancellation", "personStop", "cancellation", "executionCancellation"].some(key => result[key] != null)) return;
            }
            throw new Error("no Stop recorded on B");
          };
          const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, b));
          const controllerNow = await currentNativeControllerIdentity();
          const lockWaits = seen ? new Promise<string[]>(resolve => setTimeout(() => {
            void db.$client.unsafe(`select left(regexp_replace(query, '\\s+', ' ', 'g'), 90) as query from pg_stat_activity
              where datname = current_database() and wait_event_type = 'Lock' order by query`)
              .then(rows => resolve(rows.map(row => String(row.query))), () => resolve([]));
          }, 2_000)) : Promise.resolve([]);
          // Stop's request is given B's lease (60 s); its record on the run and the renewal, 5 s each.
          const [stop, renewal, recorded] = seen ? await Promise.all([
            timed(() => heartbeatService(db, { runtimeEnv: {} }).cancelRun(b, "Stopped from the board", { errorCode: "cancelled",
              expectedStatus: "running", resultJson: { cancelledByActorType: "user", cancelledByUserId: "test-person" } }), 60_000),
            timed(() => renewNativeSessionExecutionLease({ db, runId: b, companyId, issueId, leaseOwner: owner!.leaseOwner!,
              attempt: owner!.attempt, controller: controllerNow })),
            timed(stopRecorded),
          ]) : [{ ms: 0, outcome: "not reached" }, { ms: 0, outcome: "not reached" }, { ms: 0, outcome: "not reached" }];
          stalledObservation = { seen, stop, renewal, recorded, lockWaits: await lockWaits };
        } finally { identityStall.release.resolve(); }
        await running;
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
        live.issueBootstrapTicket(c.ticketRace ? 1_000 : 60_000);
        // Under external persistence the state read is the published snapshot: publish the refresh first, as launch does.
        await live.flushCheckpoint();
        const state = live.store.state as unknown as Record<string, unknown>;
        const tickets = Object.values((state.tickets ?? {}) as Record<string, { usedAt?: unknown; expiresAtUnixMs: number }>);
        const ticketExpiresAt = tickets[0]!.expiresAtUnixMs;
        const ticketDeadline = ticketExpiresAt - (c.ticketRace ? 250 : 20_000);
        const localFile = JSON.parse(readFileSync(join(root, "control-plane", "control-plane-state.json"), "utf8"));
        if (attach && c.publisher === "B" && c.backupOwner === "A") {
          expect(holds({ ...state, ackedSourceSeq: 1 }, identity, attach)).toBe(false);
          expect(holds({ ...state, tickets: { used: { usedAt: at(0).toISOString() } } }, identity, attach)).toBe(false);
          expect(holds({ ...state, commands: [] }, identity, attach)).toBe(false);
        }
        if (c.ticketRace === "missing" && proof) {
          const fence = { db, execution, root, receipt: proof, ticketDeadline: null, currentJournal: () => live.store.state as unknown as Record<string, unknown> };
          let starts = 0;
          await expect(ex.withRetiredAttachLaunch(fence, async () => { starts++; })).rejects.toThrow("retired_attachment_ticket_missing");
          expect(starts).toBe(0);
        } else if (c.ticketRace && proof) {
          // The transport captured the first ticket. A later unused one must not extend that dispatch.
          live.issueBootstrapTicket(60_000);
          await live.flushCheckpoint();
          const fence = { db, execution, root, receipt: proof, ticketDeadline, currentJournal: () => live.store.state as unknown as Record<string, unknown> };
          let starts = 0;
          const rollback = new Error("fixture writer rolls back");
          let outcome: Promise<unknown> | undefined;
          await db.transaction(async writer => {
            if (c.ticketRace === "allocation") await lockLeaseAllocation(writer, { companyId, provider: "boat", providerLeaseId: boxB });
            else await writer.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, b)).for("update");
            const pid = (await writer.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`))[0]!.pid;
            let refused = false;
            outcome = ex.withRetiredAttachLaunch(fence, async () => { starts++; }).catch((error: unknown) => { refused = true; return error; });
            await expect.poll(async () => (await db.execute(sql`select pid from pg_stat_activity where datname = current_database()
              and ${pid} = any(pg_blocking_pids(pid))`)).length).toBe(1);
            await expect.poll(() => refused || Date.now() >= ticketExpiresAt, { timeout: 5_000 }).toBe(true);
            throw rollback;
          }).catch(error => { if (error !== rollback) throw error; });
          const refusal = await outcome;
          expect(starts).toBe(0);
          expect(refusal).toMatchObject({ message: expect.stringContaining(c.ticketRace === "allocation"
            ? "retired_attachment_allocation_timeout" : "retired_attachment_ticket_expired") });
        }
        if (c.stopRace && proof) {
          const fence = { db, execution, root, receipt: proof, ticketDeadline, currentJournal: () => live.store.state as unknown as Record<string, unknown> };
          const rollback = new Error("fixture writer rolls back");
          const blocked = (pid: number) => db.execute<{ pid: number }>(sql`select pid from pg_stat_activity
            where datname = current_database() and ${pid} = any(pg_blocking_pids(pid))`);
          let starts = 0;
          const { cleanup, launch } = await db.transaction(async stop => {
            // Stop locks the task before B. The cleanup, holding the allocation, waits at its task FK.
            await stop.execute(sql`set local deadlock_timeout = '10s'`);
            await stop.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("update");
            const pid = (await stop.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`))[0]!.pid;
            const cleanup = db.transaction(async writer => {
              await environmentService(writer as unknown as Db).insertPendingCleanupLease({ companyId, environmentId,
                provider: "boat", providerLeaseId: boxB, issueId, failureReason: "orphan" });
              if (c.stopRace !== "cleanup") throw rollback;
            }).catch((error: unknown) => error);
            await expect.poll(async () => (await blocked(pid)).length).toBe(1);
            const writerPid = (await blocked(pid))[0]!.pid;
            const launch = ex.withRetiredAttachLaunch(fence, async () => { starts++; }).catch((error: unknown) => error);
            // Waiting for this writer while still holding B FOR SHARE would close the three-way cycle.
            await expect.poll(async () => (await blocked(writerPid)).length).toBe(1);
            await stop.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, b)).for("update");
            if (c.stopRace === "cancel") await stop.update(heartbeatRuns).set({ status: "cancelled" }).where(eq(heartbeatRuns.id, b));
            return { cleanup, launch };
          });
          const [written, launched] = await Promise.all([cleanup, launch]);
          if (written && written !== rollback) throw written;
          expect(written).toBe(c.stopRace === "cleanup" ? undefined : rollback);
          if (c.stopRace === "rollback") expect(launched).toBeUndefined();
          else expect(launched).toMatchObject({ message: expect.stringContaining("retired_attachment_source_changed") });
          expect(starts).toBe(c.stopRace === "rollback" ? 1 : 0);
        }
        if (c.race && proof) {
          const fence = { db, execution, root, receipt: proof, ticketDeadline, currentJournal: () => live.store.state as unknown as Record<string, unknown> };
          const allocation = { companyId, environmentId, provider: "boat", providerLeaseId: boxB };
          let inserting: Promise<void> | undefined;
          let committed = false;
          try {
            await ex.withRetiredAttachLaunch(fence, async () => {
              // The holder scan just passed. A different allocation can still be recorded.
              await environmentService(db).insertPendingCleanupLease({ ...allocation, providerLeaseId: `other-${boxB}`, failureReason: "orphan" });
              let writerPid: number | undefined;
              inserting = db.transaction(async tx => {
                const [peer] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
                writerPid = peer!.pid;
                const service = environmentService(tx as unknown as Db);
                if (c.race === "cleanup") await service.insertPendingCleanupLease({ ...allocation, failureReason: "orphan" });
                else await service.acquireLease({ ...allocation, assertCompanyBinding: c.race === "bound" });
              }).then(() => { committed = true; });
              await vi.waitFor(async () => {
                expect(writerPid).toBeDefined();
                const [wait] = await db.execute(sql`select 1 from pg_locks where pid = ${writerPid} and locktype = 'advisory'
                  and not granted and cardinality(pg_blocking_pids(pid)) > 0`);
                expect(committed || !!wait).toBe(true);
              }, { timeout: 10_000 });
              expect(committed, "a second holder committed inside the launch fence").toBe(false);
            });
          } finally {
            await inserting;
          }
          expect(committed).toBe(true);
          // In the reverse order the existing holder must stop a new launch.
          let started = false;
          await expect(ex.withRetiredAttachLaunch(fence, async () => { started = true; })).rejects.toThrow("retired_attachment_source_changed");
          expect(started).toBe(false);
        }
        dispatch = attach ? { live: holds(state, identity, attach), localFile: holds(localFile, identity, attach),
          connected: holds({ ...state, connectionCount: 1 }, identity, attach),
          unusedTickets: tickets.filter(ticket => ticket.usedAt == null).length } : null;
      } finally { await live.stop(); }
    }
    const journalAfter = c.replace ? await canonicalJournal() : null;
    const replacement: Observation["replacement"] = c.replace ? { error, launches, boxSessionKept: existsSync(join(sessionRoot, "authority-epochs")),
      boxArchives: existsSync(dirname(sessionRoot)) ? readdirSync(dirname(sessionRoot)).filter(entry => entry.includes(".continuity-break-")) : [],
      localArchives: existsSync(join(root, "continuity-breaks")) ? readdirSync(join(root, "continuity-breaks")) : [],
      canonicalJournal: journalAfter, journalUnchanged: JSON.stringify(journalAfter) === JSON.stringify(journalBefore), backupKept: existsSync(join(backupRoot, "manifest.json")) } : undefined;
    if (c.replace) out(`${name}.box`, boxCommands);
    const [runAfter] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, b));
    const [coordAfter] = await db.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.runId, b),
      eq(nativeRunFinalizations.companyId, companyId)));
    const grants = await db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId),
      eq(activityLog.runId, b), eq(activityLog.action, "native.retired_attach_publication_verified")));
    if (passedMigration && c.publisher === "B" && c.backupOwner === "A") {
      expect(grants).toMatchObject([{ actorType: "system", actorId: "native-restart-recovery", agentId,
        details: { predecessorRunId: a, publicationId, leaseId: leaseB, handoffId: handoff!.handoffId,
          controllerBootId: controller.bootId, retirementCommandId: commandId } }]);
    } else expect(grants).toHaveLength(0);
    const observation: Observation = {
      claimKind: claim?.kind ?? null, claimReason: claim?.reason,
      retiredCommandMatches: claim?.retiredRunner?.commandId === commandId,
      historyCommandMatches: history?.retiredRunnerCommandId === commandId,
      ownCheckpointParts: Number(parts[0]?.n ?? 0), productProvesNeverAuthenticated: neverAuthenticated, journal,
      passedMigration, error, errorName, witness, quarantined, logs,
      dispatch, ...(replacement ? { replacement } : {}), ...(stalledObservation ? { stalled: stalledObservation } : {}),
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
    // Like nativeRunnerNeverAuthenticated, count the header, cursor and command, not the separate attach template.
    expect(o.ownCheckpointParts).toBe(3);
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

  it.each(["sameRun", "handoff"] as const)("resumes B's unsent attachment on its own reusable lease (%s)", async reusable => {
    // Same-run changes only B's policy. Handoff also puts both runs on the same allocation:
    // A's old lease expired as B took it, and no B process identity was recorded.
    const o = await runCase(reusable, { backupOwner: "A", stopProven: true, personStop: false, reusable,
      noIncarnation: reusable === "handoff" });
    expect(o.claimKind).toBe("reattach_remote_runner");
    expect(o.retiredCommandMatches && o.historyCommandMatches).toBe(true);
    expect(o.logs.some(line => line.includes("retired runner exit already recorded (process_exit)"))).toBe(true);
    expect(o.journal).toMatchObject({ owner: "B", connections: 0, acked: 0, committed: 0, commands: ["run.attach:pending"] });
    expect({ error: o.error, quarantined: o.quarantined, passedMigration: o.passedMigration })
      .toEqual({ error: PROBE, quarantined: false, passedMigration: true });
    expect(o.dispatch).toEqual({ live: true, localFile: false, connected: false, unusedTickets: 1 });
  }, 120_000);

  it.each(["moved", "otherHolder", "differentBox", "otherPolicy"] as const)("refuses a changed reusable lease (%s)", async leaseChange => {
    const o = await runCase(leaseChange === "otherPolicy" ? "policy" : leaseChange, {
      backupOwner: "A", stopProven: true, personStop: false, reusable: "handoff", noIncarnation: true, leaseChange,
    });
    expect(o.claimKind).toBe("reattach_remote_runner");
    expect(o.passedMigration).toBe(false);
    expect(o.error).toBe("runner_state_identity_mismatch: authority_indeterminate");
  }, 120_000);

  it.each(["allocation", "recheck", "missing"] as const)("refuses a stale or missing launch ticket (%s)", async ticketRace => {
    const o = await runCase(`t${ticketRace}`, { backupOwner: "A", stopProven: true, personStop: false, reusable: "handoff",
      noIncarnation: true, publisher: "B", ticketRace });
    expect(o.passedMigration).toBe(true);
  }, 60_000);

  it.each(["cleanup", "cancel", "rollback"] as const)("launch and same-task cleanup cannot deadlock Stop (%s)", async stopRace => {
    const o = await runCase(`c${stopRace}`, { backupOwner: "A", stopProven: true, personStop: false, reusable: "handoff",
      noIncarnation: true, publisher: "B", stopRace });
    expect(o.dispatch?.live).toBe(true);
    if (stopRace === "cancel") expect(o.after.runStatus).toBe("cancelled");
  }, 60_000);

  it.each(["cleanup", "active", "bound"] as const)("holds the allocation through launch against a concurrent %s insert", async race => {
    const o = await runCase(`r${race}`, { backupOwner: "A", stopProven: true, personStop: false, reusable: "handoff",
      noIncarnation: true, publisher: "B", race });
    expect(o.dispatch?.live).toBe(true);
  }, 60_000);

  it.each(["A", "B"] as const)("a verified suspended A save published by %s on the same handoff", async publisher => {
    // Same box, same matching manifest and A-owned suspended record; vary only the publisher.
    const o = await runCase(publisher === "A" ? "apub" : "bpub", {
      backupOwner: "A", stopProven: true, personStop: false, reusable: "handoff", noIncarnation: true, publisher,
    });
    expect(o.claimKind).toBe("reattach_remote_runner");
    expect(o.retiredCommandMatches && o.historyCommandMatches).toBe(true);
    expect(o.journal).toMatchObject({ owner: "B", connections: 0, acked: 0, committed: 0, commands: ["run.attach:pending"] });
    expect({ error: o.error, quarantined: o.quarantined, passedMigration: o.passedMigration })
      .toEqual({ error: PROBE, quarantined: false, passedMigration: true });
    expect(o.dispatch).toEqual({ live: true, localFile: false, connected: false, unusedTickets: 1 });
  }, 120_000);

  it.each(["third", "digest", "processIdentity", "handoff", "incarnation", "turn", "exit", "sourceBox", "task", "workReceipt"] as const)(
    "refuses a conflicting publication or ownership fact (%s)", async conflict => {
      const o = await runCase(`p${conflict}`, { backupOwner: "A", stopProven: true, personStop: false,
        reusable: "handoff", noIncarnation: conflict !== "incarnation", publisher: conflict === "third" ? "third" : "B",
        publicationConflict: conflict === "third" || conflict === "incarnation" ? undefined : conflict });
      expect(o.claimKind).toBe("reattach_remote_runner");
      expect(o.passedMigration).toBe(false);
      expect(o.error).toBe("runner_state_identity_mismatch: authority_indeterminate");
    }, 120_000);

  it.each(["stopMark", "markerConflict", "providerWork", "newerRun", "replacedBox", "otherHolder"] as const)(
    "a matching publication by B cannot bypass %s", async fault => {
      const o = await runCase(`x${fault}`, { backupOwner: "A", stopProven: true, personStop: false,
        reusable: "handoff", noIncarnation: true, publisher: "B",
        ...(fault === "otherHolder" ? { leaseChange: fault } : { breaks: fault }) });
      expect(o.claimKind).toBe("reattach_remote_runner");
      expect(o.passedMigration).toBe(false);
      expect(o.error).toBe("runner_state_identity_mismatch: authority_indeterminate");
    }, 120_000);

  it("does not use the predecessor-publication exception for a B-bound Runner record", async () => {
    const o = await runCase("bstate", { backupOwner: "B", stopProven: true, personStop: false, reusable: "handoff",
      noIncarnation: true, publisher: "B" });
    expect(o.logs.some(line => line.includes("resumes its unsent attachment"))).toBe(false);
  }, 120_000);

  it.each(["legacy", "current"] as const)("matches a verified %s Pi save across a launch-time model change", async compareSave => {
    const o = await runCase(compareSave === "legacy" ? "oldsave" : "pisave", {
      backupOwner: "A", stopProven: true, personStop: false, compareSave,
    });
    expect(o.passedMigration).toBe(true);
    expect(o.error).toBe(PROBE);
    expect(o.dispatch?.live).toBe(true);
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

  it("RED: a launch whose Runner exits before it authenticates never replaces the kept session", async () => {
    const o = await runCase("launchexit", { backupOwner: "A", stopProven: true, personStop: false, replace: "launchedThenExited" });
    expect(o.claimKind).toBe("reattach_remote_runner");
    expect({ quarantined: o.quarantined, passedMigration: o.passedMigration }).toEqual({ quarantined: false, passedMigration: true });
    // Host preparation proved the box and the receipt's launch ran: the identity marker was written. The Runner then
    // exited before it authenticated, so the attachment was never sent. The run fails retryable with the session kept.
    expect(o.replacement).toMatchObject({ launches: 1, boxSessionKept: true, boxArchives: [], localArchives: [],
      canonicalJournal: { owner: "B", connections: 0, committed: 0, commands: ["run.attach:pending"] }, backupKept: true });
    expect(o.error).toMatch(/^native_session_recovery_failed: /);
    expect(o.after).toMatchObject({ runStatus: "failed", phase: "retryable_failure" });
  }, 240_000);

  it.each([["close", 1], ["otherWork", 0]] as const)("starts from a box closed after its save only when nothing but that close differs (%s)", async (boxClosed, launches) => {
    const o = await runCase(boxClosed === "close" ? "jclosed" : "jwork", { backupOwner: "A", stopProven: true, personStop: false, replace: "launchedThenExited", boxClosed });
    expect({ quarantined: o.quarantined, passedMigration: o.passedMigration }).toEqual({ quarantined: false, passedMigration: true });
    expect(o.replacement).toMatchObject({ launches, boxSessionKept: true, localArchives: [], backupKept: true,
      canonicalJournal: { owner: "B", connections: 0, committed: 0, commands: ["run.attach:pending"] } });
    expect(o.after).toMatchObject({ runStatus: "failed", phase: "retryable_failure" });
  }, 240_000);

  it("RED: a person's Stop and the lease renewal do not wait for a stalled identity read of the launched Runner", async () => {
    const o = await runCase("identitystall", { backupOwner: "A", stopProven: true, personStop: false, replace: "identityStalls" });
    expect(o.claimKind).toBe("reattach_remote_runner");
    expect({ quarantined: o.quarantined, passedMigration: o.passedMigration }).toEqual({ quarantined: false, passedMigration: true });
    // The receipt's launch ran and the controller is waiting on the box for the Runner's identity. That wait holds no
    // lock a person's Stop or B's own lease renewal needs: both finish well inside B's lease.
    expect(o.stalled?.seen, "the identity read was reached and held").toBe(true);
    // A person's Stop is recorded on B at once while the read is held, and its request answers inside B's lease: done,
    // or the honest answer any Stop of a still-starting native session gives (recorded; it stops when it opens).
    expect(o.stalled?.recorded, "the person's Stop recorded on B's run").toMatchObject({ outcome: "ok" });
    expect(o.stalled?.recorded.ms).toBeLessThan(5_000);
    expect(o.stalled?.stop.outcome, "a person's Stop of B").toMatch(/^(ok|error: Stop is recorded; the native session is still starting)/);
    expect(o.stalled?.stop.ms).toBeLessThan(60_000);
    expect(o.stalled?.renewal, "B's execution-lease renewal").toMatchObject({ outcome: "ok" });
    expect(o.stalled?.renewal.ms).toBeLessThan(5_000);
    // Released, the run settles without replacing the kept session.
    expect(o.replacement).toMatchObject({ launches: 1, boxSessionKept: true, boxArchives: [], localArchives: [], backupKept: true });
  }, 240_000);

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
