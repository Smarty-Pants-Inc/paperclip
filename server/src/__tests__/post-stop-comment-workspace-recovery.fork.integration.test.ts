// Fork suite. A person stops a Pi run while it is still starting: no provider turn ran, and the Stop was
// fenced before anything was dispatched to the provider. The run's remote workspace could not be handed on
// unchanged, so the system keeps its files under a hold that is already resolved (no replay) and the task is
// blocked while that save runs. The same person then writes a new message. Once the save is verified, that
// message must start a run. A message while the save is still unverified waits, and the stopped input is
// never replayed.
// Real PostgreSQL. Entries: the task's comment, Retry and card routes; the durable save of a stopped native
// writer; the system adoption of that save; the recovery worker's completion callback; the deferred-request passes.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import type { IncomingMessage, ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { and, asc, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, authUsers, budgetPolicies, companies, companyMemberships, createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, costEvents, environmentLeases, environments, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments,
  issueRecoveryActions, issues, nativeRunFinalizations, workspaceOperations } from "@paperclipai/db";
import { remoteWorkspaceAuthoritySchema, remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { waitForReal } from "./helpers/deferred-execution-receipt-harness.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createMaintenanceS3Boundary } from "./helpers/maintenance/s3-boundary.js";
import { truncateTablesWithDeadlockRetry } from "./helpers/truncate-with-deadlock-retry.js";
import { errorHandler } from "../middleware/index.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { persistActivity } from "../services/activity-log.js";
import { prepareConversationTurn } from "../services/agent-conversations.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { deliverReconciledExecutions } from "../services/execution-recovery-resolution.js";
import { ensureFreshContinuation } from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
import { issueService } from "../services/issues.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { preserveCancelledNativeWorkspaces } from "../services/native-runtime/native-failed-workspace-recovery.js";
import { getRunLogStore } from "../services/run-log-store.js";
import { MAX_LOG_REPAIRS, savedStopMessageMayStart } from "../services/saved-stop-message.js";
import { adoptSystemRecovery, updateSystemRecovery } from "../services/system-recovery.js";
import { readSystemRecovery, reserveSystemRecoveryAttempt } from "../services/system-recovery-state.js";

const AUTHORITY_SCHEMA = remoteWorkspaceAuthoritySchema.shape.schema.value;
const RUN_REFERENCE_SCHEMA = remoteWorkspaceRunReferenceSchema.shape.schema.value;
const CAUSE = "native_continuation_requires_reconciliation";
const PERSON = "post-stop-person", OTHER = "post-stop-other-person";

describe("a person's message after a startup Stop starts a run once the task's remote workspace is saved (fork)", () => {
  let db: ReturnType<typeof createDb>;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let runLogs: string | undefined;
  // Object storage behind the real client, for logs that a native run left there. While it is away it refuses every request.
  const storage = { ...createMaintenanceS3Boundary(), away: false, asked: 0 };
  beforeAll(async () => {
    const [serve] = storage.server.listeners("request") as Array<(req: IncomingMessage, res: ServerResponse) => void>;
    storage.server.removeAllListeners("request").on("request", (req, res) => {
      if (!storage.away) return serve!(req, res);
      storage.asked++;
      res.writeHead(403, { "content-type": "application/xml" }).end("<Error><Code>AccessDenied</Code></Error>");
    });
    await new Promise<void>(resolve => storage.server.listen(0, "127.0.0.1", resolve));
    for (const [name, value] of Object.entries({ PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
      PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test", PAPERCLIP_STORAGE_S3_ENDPOINT: `http://127.0.0.1:${(storage.server.address() as AddressInfo).port}`,
      AWS_ACCESS_KEY_ID: "owned-fixture", AWS_SECRET_ACCESS_KEY: "owned-fixture", AWS_SESSION_TOKEN: undefined })) vi.stubEnv(name, value);
    // Run logs of this suite go to a temporary directory (the local log store reads it once, on first use).
    runLogs = await mkdtemp(path.join(tmpdir(), "post-stop-run-logs-"));
    process.env.RUN_LOG_BASE_PATH = runLogs;
    database = await startEmbeddedPostgresTestDatabase("post-stop-comment-");
    db = createDb(database.connectionString);
    // Runs are created and stay queued: there is no Runner here. A queued run is the start this suite checks.
    closeProcessRunAdmission();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => {
    storage.away = false;
    await heartbeatService(db).drainActiveRunExecutions();
    // The server can still be reading for a page when a case ends.
    await truncateTablesWithDeadlockRetry(db, "truncate companies cascade");
  });
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
    if (runLogs) await rm(runLogs, { recursive: true, force: true });
    storage.server.closeAllConnections();
    await new Promise(resolve => storage.server.close(resolve));
    vi.unstubAllEnvs();
    expect(storage.snapshot().errors).toEqual([]);
  });

  function app(userId: string) {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId }; next(); });
    server.use("/api", agentRoutes(db));
    server.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    server.use(errorHandler);
    return request(server);
  }

  /**
   * A per-turn Pi writer on a remote sandbox, stopped by a person while it was starting. Seeded rows are the
   * ones the native executor and its Runner write on that path (no Runner runs here): the run's Stop record,
   * its coordinator, the prepared remote workspace it holds and its setup's workspace operation.
   */
  async function stoppedPiStartup(options: { chat?: boolean; personBlocked?: Record<string, unknown>; beforeBlock?: (f: Stopped) => Promise<void> } = {}): Promise<Stopped> {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const workspaceId = randomUUID(), leaseId = randomUUID(), snapshotId = randomUUID();
    const providerLeaseId = `bx_${runId.slice(0, 8)}`;
    const remoteCwd = `/home/user/paperclip-workspace/.paperclip-workspaces/${workspaceId}-1-${leaseId}`;
    for (const [id, name] of [[PERSON, "Task owner"], [OTHER, "Second reviewer"]]) await db.insert(authUsers).values({
      id, name, email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companies).values({ id: companyId, name: "Reports", issuePrefix: `P${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: PERSON, requireBoardApprovalForNewAgents: false });
    for (const principalId of [PERSON, OTHER]) await db.insert(companyMemberships).values({ companyId, principalId,
      principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", adapterType: "paperclip_runner", status: "idle",
      runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } });
    const [environment] = await db.insert(environments).values({ name: `sandbox-${runId}`, driver: "sandbox" }).returning();
    await db.insert(issues).values({ id: issueId, companyId, title: "Monthly report", status: "in_progress", assigneeAgentId: agentId,
      ...(options.chat ? { responsibleUserId: PERSON, conversationAgentId: agentId, conversationUserId: PERSON, conversationState: "active" as const } : {}) });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "git_worktree", name: "Task workspace", providerType: "cloud_sandbox",
      metadata: { remoteWorkspace: { schema: AUTHORITY_SCHEMA, epoch: 7, dirty: true, source: { kind: "empty" },
        location: { environmentId: environment!.id, leaseId, providerLeaseId, remoteCwd }, snapshotId, writerRunId: runId } } });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, issueId));
    // The message the stopped run was started for.
    const sentAt = new Date(Date.now() - 20_000);
    const [input] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: PERSON,
      body: "Check April too.", createdAt: sentAt, updatedAt: sentAt }).returning();
    const startedAt = new Date(sentAt.getTime() + 300), pressedAt = new Date(startedAt.getTime() + 2_700);
    const finishedAt = new Date(pressedAt.getTime() + 300);
    const at = (offset: number) => new Date(pressedAt.getTime() + offset).toISOString();
    // The executor's record of a person's Stop that it fenced before any provider turn: acknowledged, not dispatched.
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, status: "cancelled",
      runtimeMode: "native", invocationSource: "automation", triggerDetail: "system", errorCode: "cancelled",
      createdAt: startedAt, startedAt, finishedAt,
      contextSnapshot: { issueId, taskId: issueId, commentId: input!.id, wakeReason: "issue_commented", wakeCommentIds: [input!.id] },
      runnerProfileJson: { mode: "native", nativeExecutionInput: { provider: { kind: "pi_rpc" } },
        remoteWorkspace: { schema: RUN_REFERENCE_SCHEMA, workspaceId, leaseId, providerLeaseId, remoteCwd, epoch: 7,
          state: "prepared", snapshotId } },
      resultJson: {
        stopReason: "cancelled", cancelledByActorType: "user", cancelledByUserId: PERSON,
        cancellation: { reason: "Cancelled by a user", source: "operator", expected: true,
          initiator: { id: PERSON, type: "user" }, recordedAt: at(177) },
        personStop: { userId: PERSON, returned: [input!.id], requestedAt: pressedAt.toISOString(),
          returnedSentAt: { [input!.id]: sentAt.toISOString() } },
        startupCancellation: { errorCode: "cancelled", requestedAt: at(180), beforeNativeSelection: false },
        executionCancellation: { state: "requested", requestedAt: at(170) },
        nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId, companyId, issueId, scope: "run",
          reasonCode: "cancellation_run_only", effects: ["release_run_resources"], intentId: `native-cancellation:${randomUUID()}`,
          intentAuditId: randomUUID(), acknowledgementAuditId: randomUUID(), decisionId: null, dispatchState: "acknowledged",
          dispatched: false, beforeProviderTurn: true, recordedAt: at(200), acknowledgedAt: at(310) },
      } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure", attempt: 0,
      controllerGeneration: 0, recoveryState: "blocked", failureCode: CAUSE });
    const [lease] = await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId,
      executionWorkspaceId: workspaceId, environmentId: environment!.id, provider: "sandbox-test", providerLeaseId,
      status: "active", leasePolicy: "retain_on_failure", metadata: { remoteCwd, agentId } }).returning();
    // Its setup refreshed the workspace configuration, so its files cannot be handed on unchanged.
    await db.insert(workspaceOperations).values({ companyId, executionWorkspaceId: workspaceId, heartbeatRunId: runId, issueId,
      phase: "workspace_config_freshness", status: "succeeded", startedAt, finishedAt: startedAt });

    // The durable save of stopped writers: a resolved no-replay hold for this run's files.
    await preserveCancelledNativeWorkspaces(db);
    const [hold] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.fingerprint, `native-workspace:${runId}`)));
    expect(hold).toMatchObject({ status: "resolved", outcome: "blocked", evidence: { automaticRecovery: { replay: "blocked" } } });
    await options.beforeBlock?.({ companyId, agentId, issueId, runId, holdId: hold!.id } as Stopped);
    let blocked: Pick<typeof issues.$inferSelect, "statusVersion"> | null | undefined;
    if (options.personBlocked) {
      // A person blocked the task first. The terminal failure path then leaves that block alone, and the hold gets no receipt.
      await app(PERSON).patch(`/api/issues/${issueId}`).send(options.personBlocked).expect(200);
      [blocked] = await db.select().from(issues).where(eq(issues.id, issueId));
    } else {
      // The executor's terminal failure path: the task is blocked under that hold, with its status receipt.
      blocked = await issueService(db).update(issueId, { status: "blocked" });
      await db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence,
        nativeFailureBlock: { runId, statusVersion: blocked!.statusVersion } } }).where(eq(issueRecoveryActions.id, hold!.id));
      await persistActivity(db, { companyId, actorType: "system", actorId: "execution-recovery", action: "issue.updated",
        entityType: "issue", entityId: issueId, runId,
        details: { status: "blocked", previousStatus: "in_progress", reason: CAUSE, unblockOwner: "board" } });
    }
    // The recovery worker adopts the save.
    const source = { companyId, issueId, runId, actionId: hold!.id };
    await adoptSystemRecovery(db, source);
    return { companyId, agentId, issueId, runId, leaseId, workspaceId, holdId: hold!.id, source, inputId: input!.id,
      chat: options.chat === true, blockVersion: blocked!.statusVersion, pressedAt, run: (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!, lease: lease! };
  }
  type Stopped = { companyId: string; agentId: string; issueId: string; runId: string; leaseId: string; workspaceId: string; holdId: string;
    source: { companyId: string; issueId: string; runId: string; actionId: string }; inputId: string; chat: boolean; blockVersion: number; pressedAt: Date;
    run: typeof heartbeatRuns.$inferSelect; lease: typeof environmentLeases.$inferSelect };

  const taskOf = async (f: Stopped) => (await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!;
  const holdOf = async (f: Stopped) => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.holdId)))[0]!;
  const wakesOf = (f: Stopped) => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`)).orderBy(asc(agentWakeupRequests.requestedAt));
  /** Every run of the task after the stopped one. */
  const laterRuns = (f: Stopped) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
    ne(heartbeatRuns.id, f.runId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`))
    .orderBy(asc(heartbeatRuns.createdAt));
  const commentRuns = async (f: Stopped, commentId: string) => (await laterRuns(f)).filter(run =>
    run.contextSnapshot?.wakeCommentId === commentId || run.contextSnapshot?.commentId === commentId
    || (Array.isArray(run.contextSnapshot?.wakeCommentIds) && run.contextSnapshot.wakeCommentIds.includes(commentId)));

  async function comment(f: Stopped, userId: string, body: string) {
    const response = await app(userId).post(`/api/issues/${f.issueId}/comments`)
      .send({ body, ...(f.chat ? { clientRequestId: randomUUID() } : {}) }).expect(201);
    const commentId = response.body.id as string;
    // The route saves the person's request after its response; wait for that row, with one deadline.
    await waitForReal(async () => expect((await wakesOf(f)).some(row => row.payload?.commentId === commentId
      || (Array.isArray(row.payload?.queuedCommentIds) && row.payload.queuedCommentIds.includes(commentId)))).toBe(true),
      { timeout: 10_000 });
    return commentId;
  }

  /**
   * The recovery worker's verified save (workspace-recovery.ts): the attempt, the copy-back operation it
   * records, the finalize operation and the complete state, written through the same state functions; then
   * its completion callback. The physical sandbox copy itself is not run here.
   */
  async function completeSave(f: Stopped, beforeCallback?: () => Promise<unknown>, callsBack = true) {
    let state = readSystemRecovery((await holdOf(f)).evidence)!;
    const reserved = reserveSystemRecoveryAttempt(state)!;
    expect(await updateSystemRecovery(db, f.source, state, reserved)).toBe(true);
    state = reserved;
    const [copied] = await db.insert(workspaceOperations).values({ companyId: f.companyId, issueId: f.issueId,
      heartbeatRunId: f.runId, executionWorkspaceId: f.workspaceId, phase: "workspace_recovery", status: "succeeded",
      finishedAt: new Date(), metadata: { recoveryActionId: f.holdId, leaseId: f.leaseId, snapshotId: randomUUID(),
        storage: "remote_workspace", epoch: 7 } }).returning();
    const saved = { ...state, revision: state.revision + 1, phase: "preserve_files" as const,
      preservationOperationIds: [copied!.id] };
    expect(await updateSystemRecovery(db, f.source, state, saved)).toBe(true);
    const complete = { ...saved, revision: saved.revision + 1, phase: "reconcile_effects" as const, state: "complete" as const,
      nextAttemptAt: null };
    await db.insert(workspaceOperations).values({ companyId: f.companyId, issueId: f.issueId, heartbeatRunId: f.runId,
      phase: "workspace_finalize", status: "succeeded", finishedAt: new Date(),
      metadata: { owningService: "workspace_recovery", preservationOperationIds: complete.preservationOperationIds } });
    expect(await updateSystemRecovery(db, f.source, saved, complete)).toBe(true);
    await persistActivity(db, { companyId: f.companyId, actorType: "system", actorId: "workspace-recovery",
      action: "issue.workspace_recovered", entityType: "issue", entityId: f.issueId, runId: f.runId,
      details: { recoveryActionId: f.holdId, summary: "Saved work recovered." } });
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
    await beforeCallback?.();
    if (callsBack) await callback(f);
  }

  /** What the recovery worker calls for the source run once its save settles (recoverRunAction's onRecovered). */
  async function callback(f: Stopped) {
    const heartbeat = heartbeatService(db);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    await heartbeat.resumeRemoteStopComments(run!);
    await heartbeat.drainActiveRunExecutions();
  }

  /** The periodic passes over saved requests, as the server schedules them. */
  async function passes(f: Stopped) {
    const heartbeat = heartbeatService(db);
    const onError = (error: unknown) => { throw error; };
    for (let i = 0; i < 2; i++) {
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, onError });
      await heartbeat.resumeExecutionWaitComments({ companyId: f.companyId, onError });
      await heartbeat.drainActiveRunExecutions();
    }
  }

  /** The passes ten minutes later. For five minutes they leave a message alone that waits with the reason of the save itself. */
  async function passesLater(f: Stopped) {
    vi.useFakeTimers({ toFake: ["Date"], now: Date.now() + 10 * 60_000 });
    await passes(f).finally(() => vi.useRealTimers());
  }

  /** The Stop, the stopped run's record, its input and the person's later messages, read back through the routes. */
  async function expectRecordsKept(f: Stopped, messages: Record<string, string> = {}) {
    const read = await app(PERSON).get(`/api/heartbeat-runs/${f.runId}`).expect(200);
    expect(read.body).toMatchObject({ id: f.runId, status: "cancelled", errorCode: "cancelled" });
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run).toMatchObject({ status: "cancelled", errorCode: "cancelled", startedAt: f.run.startedAt, finishedAt: f.run.finishedAt,
      runnerProfileJson: f.run.runnerProfileJson });
    for (const key of ["personStop", "startupCancellation", "nativeCancellation", "executionCancellation", "cancellation"])
      expect(run!.resultJson?.[key]).toEqual(f.run.resultJson?.[key]);
    const listed = (await app(PERSON).get(`/api/issues/${f.issueId}/comments`).expect(200)).body as Array<{ id: string; body: string }>;
    for (const [id, body] of Object.entries({ [f.inputId]: "Check April too.", ...messages }))
      expect(listed.find(row => row.id === id)?.body).toBe(body);
    // The stopped input is never started again.
    expect(await commentRuns(f, f.inputId)).toEqual([]);
  }

  async function savedWhileRepairing(f: Stopped, userId = PERSON) {
    expect(await taskOf(f)).toMatchObject({ status: "blocked" });
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toMatchObject({ workspaceRepairRequired: true });
    const commentId = await comment(f, userId, "Only April, please.");
    // The route saved the message behind the hold and did not reopen the task.
    expect(await taskOf(f)).toMatchObject({ status: "blocked" });
    const [wake] = (await wakesOf(f)).filter(row => row.payload?.commentId === commentId);
    expect(wake).toMatchObject({ status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
      payload: { executionWait: { recoveryActionId: f.holdId } } });
    expect(await laterRuns(f)).toEqual([]);
    return { commentId, wakeId: wake!.id };
  }

  const BLOCK = { status: "blocked", unblockDescriptor: { owner: "board", action: "Check the saved files first." } } as const;

  it("the person's message saved during the save starts a run once the save is verified", async () => {
    const f = await stoppedPiStartup();
    const { commentId, wakeId } = await savedWhileRepairing(f);

    await completeSave(f);
    await passes(f);

    await expectRecordsKept(f, { [commentId]: "Only April, please." });
    const started = await commentRuns(f, commentId);
    expect(started.map(run => run.status)).toEqual(["queued"]);
    // The saved request itself starts it, bound to the saved decision that dispatch checks again: no second copy.
    expect(started[0]!).toMatchObject({ wakeupRequestId: wakeId, contextSnapshot: { savedPersonDecision: { wakeId,
      kind: "comment", sourceRunId: f.runId, status: "todo" } } });
    expect(await wakesOf(f)).toEqual([expect.objectContaining({ id: wakeId, status: "queued", runId: started[0]!.id })]);
    // The block the hold owned is lifted for this message, and the lift is recorded.
    expect(await taskOf(f)).toMatchObject({ status: "todo" });
    const [lift] = await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.entityId, f.issueId), sql`${activityLog.details}->>'reason' = 'saved_message_after_workspace_save'`));
    expect(lift).toMatchObject({ actorType: "system", details: { status: "todo", previousStatus: "blocked", requestId: wakeId } });
    // The save hold still refuses replay of the stopped work.
    expect(await holdOf(f)).toMatchObject({ status: "resolved", outcome: "blocked",
      evidence: { automaticRecovery: { replay: "blocked" } } });
  });

  // An earlier server verified the save and left the message where it was: with the wait of the save, or with the general one that its own
  // callback wrote. Nothing calls back for that save again, so only the periodic passes of the updated server look at the message. With the
  // first wait they leave it alone for five minutes: so long the stopped run may still be put away. That time is over here.
  for (const chat of [false, true]) for (const reason of ["workspace_repair_required", "execution_recovery"]) for (const later of [null, BLOCK, { status: "backlog" }]) {
    it(`${chat ? "in a chat" : "on a task"}, a message that already waits with ${reason} when the server is updated ${later ? `waits on when the person then chose ${later.status}, and starts` : "starts"} once the ${chat ? "chat" : "task"} is open`, async () => {
      const f = await stoppedPiStartup({ chat });
      const { commentId, wakeId } = await savedWhileRepairing(f);
      if (later) await decide(f, later);
      await completeSave(f, undefined, false);
      await db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{executionWait,reason}', to_jsonb(${reason}::text))` })
        .where(eq(agentWakeupRequests.id, wakeId));
      await passesLater(f);
      if (later) {
        expect(await laterRuns(f)).toEqual([]);
        expect(await taskOf(f)).toMatchObject(later);
        await decide(f, { status: "in_progress" });
        await passes(f);
      }
      expect((await laterRuns(f)).filter(run => run.status === "queued").flatMap(run => run.contextSnapshot?.wakeCommentIds)).toEqual([commentId]);
      await expectRecordsKept(f, { [commentId]: "Only April, please." });
    });
  }

  it("another person's message saved during the save gets its own run once the save is verified", async () => {
    const f = await stoppedPiStartup();
    const { commentId } = await savedWhileRepairing(f, OTHER);

    await completeSave(f);
    await passes(f);

    await expectRecordsKept(f, { [commentId]: "Only April, please." });
    expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["queued"]);
  });

  it("a person's block set after the message keeps the message saved once the save is verified", async () => {
    const f = await stoppedPiStartup();
    const { commentId, wakeId } = await savedWhileRepairing(f);
    // A person blocks the task again, after the message and before the save completes.
    await app(PERSON).patch(`/api/issues/${f.issueId}`).send({ status: "blocked",
      unblockDescriptor: { owner: "board", action: "Check the saved files first." } }).expect(200);

    await completeSave(f);
    await passes(f);

    // That block is newer than the message: the message stays saved and starts no run.
    expect(await commentRuns(f, commentId)).toEqual([]);
    expect(await laterRuns(f)).toEqual([]);
    expect(await taskOf(f)).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board" } });
    expect((await wakesOf(f)).find(row => row.id === wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null,
      payload: { executionWait: { recoveryActionId: f.holdId } } });
    await expectRecordsKept(f, { [commentId]: "Only April, please." });
  });

  it("a person's block that lands after the release and before admission keeps the message saved", async () => {
    const f = await stoppedPiStartup();
    const { commentId, wakeId } = await savedWhileRepairing(f);
    // The only point between the release and admission's task lock is the release's own record. The
    // route cannot be called there without a fixed wait, so a trigger writes what the route writes for
    // a board block (status and unblock action); the status-version trigger bumps the version.
    const fn = `post_stop_block_${randomUUID().replaceAll("-", "")}`;
    await db.execute(sql.raw(`create function ${fn}() returns trigger language plpgsql as $$ begin
      if new.details->>'reason' = 'saved_message_after_workspace_save' then
        update issues set status = 'blocked',
          unblock_descriptor = '{"owner":"board","action":"Check the saved files first."}'::jsonb
          where id::text = new.entity_id;
      end if;
      return new; end $$`));
    await db.execute(sql.raw(`create trigger ${fn} after insert on activity_log for each row execute function ${fn}()`));
    try {
      await completeSave(f);
      await passes(f);
    } finally {
      await db.execute(sql.raw(`drop trigger if exists ${fn} on activity_log`));
      await db.execute(sql.raw(`drop function if exists ${fn}()`));
    }

    expect(await commentRuns(f, commentId)).toEqual([]);
    expect(await laterRuns(f)).toEqual([]);
    expect((await wakesOf(f)).find(row => row.id === wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null,
      payload: { executionWait: { reason: "execution_recovery", recoveryActionId: f.holdId } } });
    // The release lifted the stopped run's block and recorded it; the person's block landed after it.
    const [lift] = await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.entityId, f.issueId), sql`${activityLog.details}->>'reason' = 'saved_message_after_workspace_save'`));
    expect(lift).toMatchObject({ details: { status: "todo", previousStatus: "blocked", requestId: wakeId } });
    expect(await taskOf(f)).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board" } });
    await expectRecordsKept(f, { [commentId]: "Only April, please." });
  });

  for (const status of ["cancelled", "done", "backlog"] as const) {
    it(`a person's change to ${status} after the message keeps the message saved once the save is verified`, async () => {
      const f = await stoppedPiStartup();
      const { commentId, wakeId } = await savedWhileRepairing(f);
      // The person's newer decision, through the task API, after the message and before the save completes.
      await app(PERSON).patch(`/api/issues/${f.issueId}`).send({ status }).expect(200);

      await completeSave(f);
      await passes(f);

      expect(await commentRuns(f, commentId)).toEqual([]);
      expect(await laterRuns(f)).toEqual([]);
      expect(await taskOf(f)).toMatchObject({ status });
      expect((await wakesOf(f)).find(row => row.id === wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null,
        payload: { executionWait: { recoveryActionId: f.holdId } } });
      await expectRecordsKept(f, { [commentId]: "Only April, please." });
    });
  }

  it("a person's block after the run is queued makes dispatch drop the run, and nothing starts", async () => {
    const f = await stoppedPiStartup();
    const { commentId } = await savedWhileRepairing(f);
    await completeSave(f);
    await passes(f);
    const [queued] = await commentRuns(f, commentId);
    expect(queued).toMatchObject({ status: "queued", startedAt: null });

    // A person blocks the task after the run is queued and before it is dispatched.
    await app(PERSON).patch(`/api/issues/${f.issueId}`).send({ status: "blocked",
      unblockDescriptor: { owner: "board", action: "Check the saved files first." } }).expect(200);
    // The dispatch's own check of a queued run, as the dispatcher runs it before the run starts.
    expect(await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId: f.companyId, runId: queued!.id,
      expectedStatus: "queued", now: new Date() })).toMatchObject({ outcome: "cancelled" });
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, queued!.id)))[0])
      .toMatchObject({ status: "cancelled", startedAt: null });
    // Then the person cancels the task: still nothing starts.
    await app(PERSON).patch(`/api/issues/${f.issueId}`).send({ status: "cancelled" }).expect(200);
    await passes(f);
    expect((await laterRuns(f)).filter(run => run.status !== "cancelled" || run.startedAt)).toEqual([]);
    expect(await taskOf(f)).toMatchObject({ status: "cancelled" });
    await expectRecordsKept(f, { [commentId]: "Only April, please." });
  });

  it("the stopped run's record, events and log stay readable and unchanged, and its successor waits for the log to be final", async () => {
    const f = await stoppedPiStartup();
    // The stopped run's own trace as its executor wrote it: two events and a log whose byte count is not recorded yet.
    const at = f.run.finishedAt!;
    await db.insert(heartbeatRunEvents).values([1, 2].map(seq => ({ companyId: f.companyId, runId: f.runId, agentId: f.agentId,
      seq, eventType: "lifecycle", stream: "system", level: "info", createdAt: at,
      message: seq === 1 ? "run started" : "run cancelled before the first provider turn" })));
    const store = getRunLogStore();
    const handle = await store.begin({ companyId: f.companyId, agentId: f.agentId, runId: f.runId, newRun: true, previousStore: "local_file" });
    await store.append(handle, { stream: "system", chunk: "[paperclip] Stop received before the first turn.\n", ts: at.toISOString() });
    const summary = await store.finalize(handle);
    await db.update(heartbeatRuns).set({ logStore: handle.store, logRef: handle.logRef }).where(eq(heartbeatRuns.id, f.runId));
    const trace = async () => ({
      run: (await app(PERSON).get(`/api/heartbeat-runs/${f.runId}`).expect(200)).body as Record<string, unknown>,
      events: (await app(PERSON).get(`/api/heartbeat-runs/${f.runId}/events`).expect(200)).body as unknown,
      log: (await app(PERSON).get(`/api/heartbeat-runs/${f.runId}/log`).expect(200)).body as { content?: string },
    });
    const before = await trace();
    expect(before.log.content).toContain("Stop received before the first turn.");

    const { commentId } = await savedWhileRepairing(f);
    await completeSave(f);
    await passes(f);
    // The log is not final yet: no successor, and the message stays saved.
    expect(await commentRuns(f, commentId)).toEqual([]);

    // Run completion records the log's byte count and digest; the next callback admits the message.
    await db.update(heartbeatRuns).set({ logBytes: summary.bytes, logSha256: summary.sha256 ?? null })
      .where(eq(heartbeatRuns.id, f.runId));
    await callback(f);
    await passes(f);
    expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["queued"]);

    // The successor is queued; the stopped run's record, events and log read back as they were.
    const after = await trace();
    // Each earlier event reads back unchanged, one by one; any later event comes after them.
    const events = (body: unknown) => (Array.isArray(body) ? body : (body as { events?: unknown[] }).events ?? []) as
      Array<Record<string, unknown>>;
    expect(events(before.events)).toHaveLength(2);
    events(before.events).forEach((event, index) => expect(events(after.events)[index]).toEqual(event));
    expect(after.log).toEqual(before.log);
    for (const key of ["id", "status", "errorCode", "startedAt", "finishedAt", "logStore", "logRef"])
      expect(after.run[key]).toEqual(before.run[key]);
    await expectRecordsKept(f, { [commentId]: "Only April, please." });
  });

  for (const [label, second] of [["one author", PERSON], ["two authors", OTHER]] as const) {
    it(`two messages during the save (${label}) reach the next run in the order they were written`, async () => {
      const f = await stoppedPiStartup();
      const first = await savedWhileRepairing(f);
      const correction = await comment(f, second, "Actually, March and April.");

      await completeSave(f);
      await passes(f);

      const queued = (await laterRuns(f)).filter(run => run.status === "queued");
      expect(queued).toHaveLength(1);
      // The correction is the latest message; the earlier request is not moved after it.
      expect(queued[0]!.contextSnapshot).toMatchObject({ wakeCommentIds: [first.commentId, correction],
        wakeCommentId: correction, commentId: correction });
      await expectRecordsKept(f, { [first.commentId]: "Only April, please.", [correction]: "Actually, March and April." });
    });
  }

  it("a later run that owns the task when the save is verified: nothing is lifted, and the message stays saved", async () => {
    const f = await stoppedPiStartup();
    const { commentId, wakeId } = await savedWhileRepairing(f);
    // A later run of the agent holds the task's execution (the executor writes this run and the lock).
    const [owner] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, nativeIssueId: f.issueId,
      status: "running", runtimeMode: "native", invocationSource: "assignment", contextSnapshot: { issueId: f.issueId },
      startedAt: new Date() }).returning();
    await db.update(issues).set({ executionRunId: owner!.id }).where(eq(issues.id, f.issueId));

    await completeSave(f);

    expect(await taskOf(f)).toMatchObject({ status: "blocked" });
    expect(await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      sql`${activityLog.details}->>'reason' = 'saved_message_after_workspace_save'`))).toEqual([]);
    expect(await commentRuns(f, commentId)).toEqual([]);
    expect((await wakesOf(f)).find(row => row.id === wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null,
      payload: { executionWait: { recoveryActionId: f.holdId } } });
  });

  for (const [label, change] of [["block", { status: "blocked", unblockDescriptor: { owner: "board", action: "Check the saved files first." } }],
    ["finish", { status: "done" }]] as const) {
    it(`a later finished run's release does not start a message older than a person's ${label}`, async () => {
      const f = await stoppedPiStartup();
      const { commentId, wakeId } = await savedWhileRepairing(f);
      // A later run of the agent on this task has finished (the executor writes this run); the task's saved queue is
      // then released from it, not from the stopped run.
      const finished = new Date();
      const [later] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, nativeIssueId: f.issueId,
        status: "failed", runtimeMode: "native", invocationSource: "assignment", errorCode: "process_failed",
        contextSnapshot: { issueId: f.issueId }, createdAt: finished, startedAt: finished, finishedAt: finished }).returning();
      await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: later!.id,
        phase: "committed", attempt: 0, controllerGeneration: 0 });
      await app(PERSON).patch(`/api/issues/${f.issueId}`).send(change).expect(200);

      await completeSave(f);
      await passes(f);

      expect(await commentRuns(f, commentId)).toEqual([]);
      expect((await laterRuns(f)).filter(run => run.id !== later!.id)).toEqual([]);
      expect(await taskOf(f)).toMatchObject({ status: change.status });
      expect((await wakesOf(f)).find(row => row.id === wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    });
  }

  it("a person's block after the run is queued: once dispatch drops the run, later passes do not start the message", async () => {
    const f = await stoppedPiStartup();
    const { commentId, wakeId } = await savedWhileRepairing(f);
    await completeSave(f);
    await passes(f);
    const [queued] = await commentRuns(f, commentId);
    expect(queued).toMatchObject({ status: "queued", startedAt: null });
    await app(PERSON).patch(`/api/issues/${f.issueId}`).send({ status: "blocked",
      unblockDescriptor: { owner: "board", action: "Check the saved files first." } }).expect(200);
    expect(await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId: f.companyId, runId: queued!.id,
      expectedStatus: "queued", now: new Date() })).toMatchObject({ outcome: "cancelled" });

    // The periodic passes and the callback run again, as the server schedules them.
    await passes(f);
    await callback(f);
    await passes(f);

    expect((await laterRuns(f)).filter(run => run.id !== queued!.id)).toEqual([]);
    expect(await taskOf(f)).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board" } });
    expect((await wakesOf(f)).find(row => row.id === wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null,
      payload: { executionWait: { recoveryActionId: f.holdId } } });
    await expectRecordsKept(f, { [commentId]: "Only April, please." });
  });

  it("a stopped run whose native log cannot be made final yet keeps the message saved", async () => {
    const f = await stoppedPiStartup();
    // Its native log was opened in object storage and its byte count is not recorded; that storage is away.
    await openLog(f);
    storage.away = true;
    const { commentId, wakeId } = await savedWhileRepairing(f);

    await completeSave(f);
    await passes(f);

    expect(await commentRuns(f, commentId)).toEqual([]);
    expect((await wakesOf(f)).find(row => row.id === wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]).toMatchObject({ logBytes: null });
  });

  it("control: a message while the save is still unverified waits, even when the worker calls back", async () => {
    const f = await stoppedPiStartup();
    const { commentId, wakeId } = await savedWhileRepairing(f);

    await callback(f);
    await passes(f);

    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toMatchObject({ workspaceRepairRequired: true });
    expect(await commentRuns(f, commentId)).toEqual([]);
    expect(await laterRuns(f)).toEqual([]);
    expect(await taskOf(f)).toMatchObject({ status: "blocked" });
    expect((await wakesOf(f)).find(row => row.id === wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null,
      payload: { executionWait: { recoveryActionId: f.holdId } } });
    await expectRecordsKept(f, { [commentId]: "Only April, please." });
  });

  it("control: a Retry after the save is verified", async () => {
    const f = await stoppedPiStartup();
    await completeSave(f);
    await passes(f);
    const before = await laterRuns(f);
    const retry = await app(PERSON).post(`/api/issues/${f.issueId}/retry`)
      .send({ observedRunId: f.runId, idempotencyKey: randomUUID() });
    await passes(f);
    const after = await laterRuns(f);
    // Unchanged by this fix: the Retry is accepted and starts one run.
    expect({ status: retry.status, accepted: retry.body?.accepted, newRuns: after.length - before.length,
      task: (await taskOf(f)).status }).toEqual({ status: 202, accepted: true, newRuns: 1, task: "blocked" });
    await expectRecordsKept(f);
  });

  it("control: an answer to the agent's question card while the save runs", async () => {
    const f = await stoppedPiStartup();
    // The agent's earlier, finished run asked the question.
    const askedAt = new Date(f.run.startedAt!.getTime() - 60_000);
    const [asker] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, nativeIssueId: f.issueId,
      status: "succeeded", runtimeMode: "native", invocationSource: "assignment", contextSnapshot: { issueId: f.issueId },
      createdAt: askedAt, startedAt: askedAt, finishedAt: new Date(askedAt.getTime() + 5_000) }).returning();
    const card = await issueThreadInteractionService(db).create({ id: f.issueId, companyId: f.companyId }, {
      kind: "ask_user_questions", continuationPolicy: "wake_assignee", sourceRunId: asker!.id, addresseeUserId: PERSON,
      payload: { version: 1, questions: [{ id: "scope", prompt: "Which months?", selectionMode: "single", required: true,
        options: [{ id: "april", label: "April" }, { id: "all", label: "All" }] }] },
    }, { agentId: f.agentId, runId: asker!.id });
    const answered = await app(PERSON).post(`/api/issues/${f.issueId}/interactions/${card.id}/respond`)
      .send({ answers: [{ questionId: "scope", optionIds: ["april"] }] });
    await completeSave(f);
    await passes(f);
    const runs = (await laterRuns(f)).filter(run => run.id !== asker!.id);
    // Unchanged by this fix: the answer is saved and starts no run.
    expect({ status: answered.status, task: (await taskOf(f)).status, runs: runs.length })
      .toEqual({ status: 200, task: "blocked", runs: 0 });
    await expectRecordsKept(f);
  });

  const decide = (f: Stopped, change: Record<string, unknown>) => app(PERSON).patch(`/api/issues/${f.issueId}`).send(change).expect(200);
  const wakeOf = async (f: Stopped, wakeId: string) => (await wakesOf(f)).find(row => row.id === wakeId);
  const lifts = (f: Stopped) => db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
    sql`${activityLog.details}->>'reason' = 'saved_message_after_workspace_save'`));
  const dispatch = (f: Stopped, runId: string, expectedStatus: "queued" | "running" = "queued") => createPostgresRunDispatchAdapter(db)
    .cancelStaleQueuedRun({ companyId: f.companyId, runId, expectedStatus, now: new Date() });

  /** The stopped run's native log as its executor left it: opened in object storage, its byte count not recorded. */
  async function openLog(f: Stopped) {
    await db.update(heartbeatRuns).set({ logStore: "s3_segments", logRef: `${f.companyId}/${f.agentId}/${f.runId}` }).where(eq(heartbeatRuns.id, f.runId));
  }
  /** After a failed try the log's repair pauses, for up to ten minutes, and keeps that with the run (native-run-log-recovery.ts). Its pause is over. */
  const repairPauseEnds = (f: Stopped) => db.update(heartbeatRunEvents).set({ createdAt: sql`${heartbeatRunEvents.createdAt} - interval '11 minutes'` })
    .where(and(eq(heartbeatRunEvents.runId, f.runId), eq(heartbeatRunEvents.eventType, "run_log.repair_deferred")));
  const logIsFinal = async (f: Stopped) => (await db.select({ bytes: heartbeatRuns.logBytes }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!.bytes !== null;

  /** A later run of the agent on this task has finished (the executor writes this run). The passes then release the
   * task's saved queue from it. */
  async function laterFinishedRun(f: Stopped) {
    const finished = new Date();
    const [later] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, nativeIssueId: f.issueId,
      status: "failed", runtimeMode: "native", invocationSource: "assignment", errorCode: "process_failed",
      contextSnapshot: { issueId: f.issueId }, createdAt: finished, startedAt: finished, finishedAt: finished }).returning();
    await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: later!.id,
      phase: "committed", attempt: 0, controllerGeneration: 0 });
    return later!.id;
  }

  /** A person's Pause, with the stop the lifecycle driver then makes (agent-lifecycle-driver.ts); no driver runs here,
   * so its state on the agent is written. */
  async function pause(f: Stopped) {
    await app(PERSON).post(`/api/agents/${f.agentId}/pause`).send({}).expect(200);
    await db.update(agents).set({ lifecycleState: "pausing" }).where(eq(agents.id, f.agentId));
    await heartbeatService(db).agentInvocationStopBlocker([f.agentId], "Agent lifecycle stop requested", { preservePauseDeferred: true });
    await db.update(agents).set({ lifecycleState: "ready" }).where(eq(agents.id, f.agentId));
  }
  async function resume(f: Stopped) {
    await app(PERSON).post(`/api/agents/${f.agentId}/resume`).send({}).expect(200);
    await db.update(agents).set({ status: "idle", lifecycleState: "ready", pausedAt: null, pauseReason: null, lifecycleHolds: [] })
      .where(eq(agents.id, f.agentId));
    await heartbeatService(db).drainActiveRunExecutions();
    await passes(f);
  }

  /** The message's run as the dispatcher claims it (no Runner here), then the chat's own start and the run's checkout through
   * the product. */
  async function claimAndCheckOut(f: Stopped, run: typeof heartbeatRuns.$inferSelect, checkOut = true) {
    const now = new Date();
    await db.update(heartbeatRuns).set({ status: "running", startedAt: now }).where(eq(heartbeatRuns.id, run.id));
    await db.update(agentWakeupRequests).set({ status: "claimed", claimedAt: now }).where(eq(agentWakeupRequests.id, run.wakeupRequestId!));
    await db.update(issues).set({ executionRunId: run.id }).where(eq(issues.id, f.issueId));
    let [claimed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    if (f.chat) claimed = { ...claimed!, contextSnapshot: (await prepareConversationTurn(db, claimed!)).context };
    if (!checkOut) return claimed!;
    const saved = claimed!.contextSnapshot!.savedPersonDecision as { status: string; statusVersion: number; lastStatusDecisionId: string | null };
    await issueService(db).checkout(f.issueId, f.agentId, [saved.status], run.id, { companyId: f.companyId, continuationState: saved, savedRun: claimed });
    expect(await taskOf(f)).toMatchObject({ status: "in_progress", checkoutRunId: run.id });
    return claimed!;
  }

  async function queuedOnce(f: Stopped) {
    const saved = await savedWhileRepairing(f);
    await completeSave(f);
    await passes(f);
    const [run] = await commentRuns(f, saved.commentId);
    expect(run).toMatchObject({ status: "queued", wakeupRequestId: saved.wakeId });
    return { ...saved, run: run! };
  }

  /** Another hold of the task, which stands until it is resolved. */
  async function anotherHold(f: Stopped) {
    const holds = issueRecoveryActionService(db);
    const { id } = await holds.upsertSourceScoped({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
      cause: CAUSE, ownerType: "board", returnOwnerAgentId: f.agentId, fingerprint: randomUUID(), nextAction: "Review the stopped run.",
      evidence: { runId: f.runId } });
    return { id, resolve: () => holds.resolveActiveForIssue({ companyId: f.companyId, sourceIssueId: f.issueId, actionId: id, status: "resolved", outcome: "restored" }) };
  }

  /** The saved request waits on another hold of the task, which allowed its work to go on; this message is older than
   * the verified save too, so its time alone would match the stopped run's hold. */
  async function waitsOnAnotherHold(f: Stopped, wakeId: string) {
    const other = await anotherHold(f);
    await other.resolve();
    await db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{executionWait,recoveryActionId}', to_jsonb(${other.id}::text))` })
      .where(eq(agentWakeupRequests.id, wakeId));
  }

  for (const chat of [false, true]) for (const between of [true, false]) {
    it(`${chat ? "in a chat" : "on a task"}, a person presses Stop twice, and the message was written ${between ? "between the presses: it stays saved" : "after the second press: it starts"}`, async () => {
      const f = await stoppedPiStartup({ chat });
      const { commentId, wakeId } = await savedWhileRepairing(f);
      // The Stop route records each press on the run; its mark keeps the first one.
      const [sent] = await db.select({ at: issueComments.createdAt }).from(issueComments).where(eq(issueComments.id, commentId));
      const press = (at: number) => ({ pressId: randomUUID(), requestId: null, userId: PERSON, pressedAt: new Date(at).toISOString(), target: "startup", attemptId: null });
      await db.update(heartbeatRuns).set({ resultJson: { ...f.run.resultJson, personStopPresses: [press(f.pressedAt.getTime()),
        press(sent!.at.getTime() + (between ? 100 : -100))] } }).where(eq(heartbeatRuns.id, f.runId));
      await completeSave(f);
      await passes(f);
      expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(between ? [] : ["queued"]);
      if (between) expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    });
  }

  for (const chat of [false, true]) it(`${chat ? "in a chat" : "on a task"}, a person stops a later run too, after the message: it stays saved`, async () => {
    const f = await stoppedPiStartup({ chat });
    const { commentId, wakeId } = await savedWhileRepairing(f), at = new Date();
    const { stopReason, cancelledByActorType, cancelledByUserId, cancellation } = f.run.resultJson as Record<string, Record<string, unknown>>;
    const [later] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, nativeIssueId: f.issueId, status: "cancelled", errorCode: "cancelled",
      invocationSource: "on_demand", startedAt: at, finishedAt: at, contextSnapshot: { issueId: f.issueId, taskId: f.issueId },
      resultJson: { stopReason, cancelledByActorType, cancelledByUserId, cancellation: { ...cancellation, recordedAt: at.toISOString() } } }).returning();
    await completeSave(f);
    await passes(f);
    expect((await laterRuns(f)).map(run => run.id)).toEqual([later!.id]);
    expect(await commentRuns(f, commentId)).toEqual([]);
    expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
  });

  for (const chat of [false, true]) for (const opened of [false, true]) {
    it(`${chat ? "in a chat" : "on a task"}, another hold stands before the message starts${opened ? ", and the person has opened the task" : ""}: it waits for that one too`, async () => {
      const f = await stoppedPiStartup({ chat });
      const { commentId, wakeId } = await savedWhileRepairing(f);
      if (opened) await decide(f, { status: "in_progress" });
      await completeSave(f, undefined, false);
      const other = await anotherHold(f);
      await callback(f);
      await passes(f);
      expect(await laterRuns(f)).toEqual([]);
      expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
      await other.resolve();
      await passesLater(f);
      expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["queued"]);
    });
  }

  describe("a person's change that is only just being written when the save is verified", () => {
    /** Runs `act` while the history entry of the person's change waits to be written, and lets it go once `act` is done or waits
     * itself: a change that is saved together with its entry holds the task meanwhile. Nothing is written or changed here. */
    async function beforeItsEntry(f: Stopped, change: Record<string, unknown>, act: () => Promise<void>) {
      const fn = `hold_entry_${f.issueId.replaceAll("-", "")}`, key = 531_045;
      await db.execute(sql.raw(`create function ${fn}() returns trigger language plpgsql as $$ begin
        if new.actor_type = 'user' and new.entity_id = '${f.issueId}' and new.action = 'issue.updated' then perform pg_advisory_xact_lock(${key}); end if;
        return new; end $$`));
      await db.execute(sql.raw(`create trigger ${fn} before insert on activity_log for each row execute function ${fn}()`));
      const waiting = async (kind: string) => (await db.execute<{ n: number }>(sql`select count(*)::int n from pg_stat_activity
        where datname = current_database() and wait_event_type = 'Lock' and (wait_event = 'advisory') = ${kind === "advisory"}`))[0]!.n > 0;
      let sent: Promise<unknown> | undefined, acted: Promise<void> | undefined, settled = false;
      try {
        await db.transaction(async barrier => {
          await barrier.execute(sql`select pg_advisory_xact_lock(${key}::bigint)`);
          sent = decide(f, change).then(response => response);
          await waitForReal(async () => expect(await waiting("advisory")).toBe(true), { timeout: 15_000 });
          acted = act().finally(() => { settled = true; });
          await waitForReal(async () => expect(settled || await waiting("task")).toBe(true), { timeout: 15_000 });
        });
        await sent;
        await acted;
      } finally {
        await db.execute(sql.raw(`drop trigger if exists ${fn} on activity_log`));
        await db.execute(sql.raw(`drop function if exists ${fn}()`));
      }
    }

    for (const chat of [false, true]) for (const [name, change] of [["only a text", { unblockDescriptor: BLOCK.unblockDescriptor }], ["only a task to wait for", null],
      ["Blocked with a text", BLOCK], ["the backlog", { status: "backlog" }]] as const) {
      it(`${chat ? "in a chat" : "on a task"}, ${name}: the message waits, and starts once the task is open again`, async () => {
        const f = await stoppedPiStartup({ chat });
        const { commentId, wakeId } = await savedWhileRepairing(f), other = randomUUID();
        await db.insert(issues).values({ id: other, companyId: f.companyId, title: "April file", status: "todo" });
        await beforeItsEntry(f, change ?? { blockedByIssueIds: [other] }, async () => {
          await completeSave(f);
          await passes(f);
        });
        await callback(f);
        await passes(f);
        expect((await laterRuns(f)).filter(run => run.status !== "cancelled")).toEqual([]);
        expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
        const view = (await app(PERSON).get(`/api/issues/${f.issueId}`).expect(200)).body;
        expect(view).toMatchObject(change ? { status: "blocked", ...change } : { status: "blocked", blockedBy: [{ id: other }] });
        await decide(f, { status: "in_progress", ...(change ? {} : { blockedByIssueIds: [] }) });
        await passes(f);
        const runs = await laterRuns(f);
        expect(runs.filter(run => run.status === "queued").flatMap(run => run.contextSnapshot?.wakeCommentIds)).toEqual([commentId]);
      });
    }
  });

  describe("the message may start while the task is open or blocked only by the stopped run's hold", () => {
    it("a message written after the Stop and before the hold's block starts a run once the save is verified", async () => {
      let commentId = "";
      const f = await stoppedPiStartup({ beforeBlock: async early => { commentId = await comment(early, PERSON, "Only April, please."); } });
      expect(await taskOf(f)).toMatchObject({ status: "blocked" });
      await completeSave(f);
      await passes(f);
      expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["queued"]);
      expect(await taskOf(f)).toMatchObject({ status: "todo" });
      await expectRecordsKept(f, { [commentId]: "Only April, please." });
    });

    for (const status of ["todo", "in_progress", "in_review"] as const) {
      it(`a person's move to ${status} during the save, after the message: one run, with the message`, async () => {
        const f = await stoppedPiStartup();
        const { commentId, wakeId } = await savedWhileRepairing(f);
        await decide(f, { status });
        await completeSave(f);
        await passes(f);
        const started = await laterRuns(f);
        expect(started.map(run => run.status)).toEqual(["queued"]);
        expect(started[0]).toMatchObject({ wakeupRequestId: wakeId, contextSnapshot: { wakeCommentIds: [commentId],
          savedPersonDecision: { wakeId, status } } });
        // The person's status is kept, and there is no hold's block left to lift.
        expect(await taskOf(f)).toMatchObject({ status });
        expect(await lifts(f)).toEqual([]);
      });

      it(`a person's move to ${status} during the save, before the message: one run, with the message`, async () => {
        const f = await stoppedPiStartup();
        await decide(f, { status });
        const commentId = await comment(f, PERSON, "Only April, please.");
        expect(await laterRuns(f)).toEqual([]);
        await completeSave(f);
        await passes(f);
        expect((await laterRuns(f)).map(run => run.status)).toEqual(["queued"]);
        expect(await commentRuns(f, commentId)).toHaveLength(1);
        expect(await taskOf(f)).toMatchObject({ status });
      });
    }

    it("a second message, written after a person's move during the save, reaches the same run last", async () => {
      const f = await stoppedPiStartup();
      const first = await savedWhileRepairing(f);
      await decide(f, { status: "in_progress" });
      const second = await comment(f, PERSON, "Actually, March and April.");
      await completeSave(f);
      await passes(f);
      const started = await laterRuns(f);
      expect(started.map(run => run.status)).toEqual(["queued"]);
      expect(started[0]!.contextSnapshot).toMatchObject({ wakeCommentIds: [first.commentId, second], wakeCommentId: second });
    });

    it("a person's block, then their move to todo: one run for that move, and it carries the message", async () => {
      const f = await stoppedPiStartup();
      const { commentId } = await savedWhileRepairing(f);
      await decide(f, BLOCK);
      await completeSave(f);
      await passes(f);
      expect(await laterRuns(f)).toEqual([]);
      await decide(f, { status: "todo", unblockDescriptor: null });
      await heartbeatService(db).drainActiveRunExecutions();
      await waitForReal(async () => expect(await laterRuns(f)).toHaveLength(1), { timeout: 10_000 });
      await passes(f);
      const started = await laterRuns(f);
      expect(started.map(run => [run.status, run.contextSnapshot?.wakeReason])).toEqual([["queued", "issue_status_changed"]]);
      expect(await commentRuns(f, commentId)).toHaveLength(1);
    });

    it("the lift, its record and the run are one step: the run is bound to the lifted version", async () => {
      const f = await stoppedPiStartup();
      const { run, wakeId } = await queuedOnce(f);
      const task = await taskOf(f);
      expect(task).toMatchObject({ status: "todo", statusVersion: f.blockVersion + 1 });
      expect(run.contextSnapshot).toMatchObject({ savedPersonDecision: { wakeId, sourceRunId: f.runId, status: "todo", statusVersion: task.statusVersion } });
      expect(await lifts(f)).toHaveLength(1);
    });

    it("an admission that fails after the lift leaves the hold's block as it was, and the message starts later", async () => {
      const f = await stoppedPiStartup();
      const { commentId, wakeId } = await savedWhileRepairing(f);
      // The run's own insert is the last step of admission. A trigger refuses it: nothing else can fail there on demand.
      const fn = `post_stop_refuse_${randomUUID().replaceAll("-", "")}`;
      await db.execute(sql.raw(`create function ${fn}() returns trigger language plpgsql as $$ begin raise exception 'run insert refused'; end $$`));
      await db.execute(sql.raw(`create trigger ${fn} before insert on heartbeat_runs for each row execute function ${fn}()`));
      try {
        await completeSave(f).catch(() => undefined);
      } finally {
        await db.execute(sql.raw(`drop trigger if exists ${fn} on heartbeat_runs`));
        await db.execute(sql.raw(`drop function if exists ${fn}()`));
      }
      expect(await taskOf(f)).toMatchObject({ status: "blocked", statusVersion: f.blockVersion });
      expect(await lifts(f)).toEqual([]);
      expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
      await callback(f);
      await passes(f);
      expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["queued"]);
    });

    it("a start that finds its request gone after the lift inserts no run and leaves the hold's block as it was", async () => {
      const f = await stoppedPiStartup();
      const { commentId, wakeId } = await savedWhileRepairing(f);
      // Nothing can take the request between the lift and the run while admission holds the task, so a trigger does.
      const fn = `post_stop_gone_${randomUUID().replaceAll("-", "")}`;
      await db.execute(sql.raw(`create function ${fn}() returns trigger language plpgsql as $$ begin
        if new.details->>'reason' = 'saved_message_after_workspace_save' then
          update agent_wakeup_requests set status = 'cancelled' where id::text = new.details->>'requestId';
        end if;
        return new; end $$`));
      await db.execute(sql.raw(`create trigger ${fn} after insert on activity_log for each row execute function ${fn}()`));
      try {
        await completeSave(f);
      } finally {
        await db.execute(sql.raw(`drop trigger if exists ${fn} on activity_log`));
        await db.execute(sql.raw(`drop function if exists ${fn}()`));
      }
      expect(await laterRuns(f)).toEqual([]);
      await expectUntouched(f, wakeId);
      await passes(f);
      expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["queued"]);
      expect(await lifts(f)).toHaveLength(1);
    });

    /** Nothing of the start stays: the hold's own block at its own version, no lift, no record of one, the message saved. */
    async function expectUntouched(f: Stopped, wakeId: string) {
      expect(await taskOf(f)).toMatchObject({ status: "blocked", statusVersion: f.blockVersion });
      expect(await lifts(f)).toEqual([]);
      expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    }

    // Every gate of admission that this message can reach and that opens again. A gate is shut and opened by the state its
    // own feature writes. A paused task lets a person's message through, so it is not one of them.
    const heartbeat = { enabled: true, intervalSec: 0, wakeOnDemand: true };
    const setHeartbeat = (f: Stopped, change: Record<string, unknown>) =>
      db.update(agents).set({ runtimeConfig: { heartbeat: { ...heartbeat, ...change } } }).where(eq(agents.id, f.agentId));
    const spend = (f: Stopped) => db.insert(costEvents).values({ companyId: f.companyId, agentId: f.agentId, provider: "test", model: "test",
      biller: "test", billingType: "metered_api", costCents: 50, occurredAt: new Date() });
    // `row`: this gate writes a request row of its own for a refusal.
    type Gate = { chat?: boolean; says?: string; row?: true; shut: (f: Stopped) => Promise<unknown>; open: (f: Stopped) => Promise<unknown> };
    const gates: Record<string, Gate> = {
      "the daily run limit": { row: true, shut: f => setHeartbeat(f, { maxDailyRuns: 1 }), open: f => setHeartbeat(f, {}) },
      "the daily run limit, in a chat": { chat: true, row: true, says: "Agent reached its daily limit",
        shut: f => setHeartbeat(f, { maxDailyRuns: 1 }), open: f => setHeartbeat(f, {}) },
      "the daily cost limit": { row: true, shut: async f => { await spend(f); await setHeartbeat(f, { maxDailyCostCents: 10 }); }, open: f => setHeartbeat(f, {}) },
      "wakes on demand turned off": { shut: f => setHeartbeat(f, { wakeOnDemand: false }), open: f => setHeartbeat(f, {}) },
      "a used-up budget": { says: "Agent is paused because its budget hard-stop was reached.",
        shut: async f => { await spend(f); await db.insert(budgetPolicies).values({ companyId: f.companyId, scopeType: "agent", scopeId: f.agentId,
          metric: "billed_cents", windowKind: "calendar_month_utc", amount: 10, hardStopEnabled: true, isActive: true }); },
        open: f => db.update(budgetPolicies).set({ amount: 100_000 }).where(eq(budgetPolicies.companyId, f.companyId)) },
      "a paused agent": { says: "Agent is not invokable in its current state",
        shut: f => db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId)),
        open: f => db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId)) },
      "a paused company": { says: "Company is not active",
        shut: f => db.update(companies).set({ status: "paused" }).where(eq(companies.id, f.companyId)),
        open: f => db.update(companies).set({ status: "active" }).where(eq(companies.id, f.companyId)) },
      "a queued run of the task": {
        shut: f => db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, nativeIssueId: f.issueId, status: "queued",
          runtimeMode: "native", invocationSource: "assignment", contextSnapshot: { issueId: f.issueId } }),
        open: async f => {
          const [other] = await db.update(heartbeatRuns).set({ status: "failed", errorCode: "process_failed", finishedAt: new Date() })
            .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued"))).returning();
          await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: other!.id, phase: "committed", attempt: 0, controllerGeneration: 0 });
          await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
        } },
    };
    /** The recovery callback's own last call, from a pass that called it while the save still ran: the save is verified by now, and
     * the callback for the verified save has not yet written what the message waits on. */
    const earlyTry = async (f: Stopped, wakeId: string) => {
      const wake = (await wakeOf(f, wakeId))!;
      await heartbeatService(db).wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", payload: wake.payload!,
        contextSnapshot: wake.payload!._paperclipWakeContext as Record<string, unknown>, requestedByActorType: "user", requestedByActorId: PERSON,
        queuedCommentRequestId: wakeId, executionWaitRequestId: wakeId, idempotencyKey: `remote-stop-comment:${f.runId}:${wakeId}` });
    };
    for (const [name, gate] of Object.entries(gates)) for (const open of [false, true]) for (const early of gate.row ? [false, true] : [false]) {
      it(`${name}, on ${open ? "an open" : "the blocked"} task${early ? ", with a try before the callback" : ""}: the refusal is recorded once, trying again adds nothing, and one run starts once it is gone`, async () => {
        const f = await stoppedPiStartup({ chat: gate.chat });
        const { commentId, wakeId } = await savedWhileRepairing(f);
        if (open) await decide(f, { status: "in_progress" });
        const version = (await taskOf(f)).statusVersion;
        await gate.shut(f);
        // A gate may refuse by an error that names it. Nothing else may fail.
        const said = new Set<string>();
        const attempt = async (step: () => Promise<unknown>) => { try { await step(); } catch (error) { said.add((error as Error).message); } };
        const pass = async () => {
          await attempt(() => heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: f.companyId, onError: error => { said.add((error as Error).message); } }));
          await heartbeatService(db).drainActiveRunExecutions();
        };
        const rows = async () => ({ requests: (await wakesOf(f)).length, version: (await taskOf(f)).statusVersion,
          activity: (await db.select().from(activityLog).where(eq(activityLog.companyId, f.companyId))).length,
          comments: (await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).length });
        const refusals = async () => (await wakesOf(f)).filter(row => row.status === "skipped").length;
        await attempt(() => completeSave(f, early ? async () => {
          await attempt(() => earlyTry(f, wakeId));
          expect(await refusals()).toBe(1);
          const wait = (await wakeOf(f, wakeId))!.payload!.executionWait;
          expect(wait).toMatchObject({ refusalKept: true });
          expect(wait).not.toHaveProperty("awaitsStart");
        } : undefined));
        await pass();
        const first = await rows();
        expect(await refusals()).toBe(gate.row ? 1 : 0);
        await pass();
        await pass();
        expect(await rows()).toEqual(first);
        await attempt(() => callback(f));
        await attempt(() => callback(f));
        await pass();
        expect(await rows()).toEqual(first);
        expect(first.version).toBe(version);
        expect([...said]).toEqual(gate.says ? [gate.says] : []);
        expect(await commentRuns(f, commentId)).toEqual([]);
        expect(await lifts(f)).toEqual([]);
        expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });

        // The save is settled, so the recovery worker may never call back again: the passes alone send the message.
        await gate.open(f);
        await passes(f);
        expect((await commentRuns(f, commentId)).map(run => [run.status, run.wakeupRequestId])).toEqual([["queued", wakeId]]);
        expect(await lifts(f)).toHaveLength(open ? 0 : 1);
        await expectRecordsKept(f, { [commentId]: "Only April, please." });
      });
    }

    it("two saved messages held by a gate, and the person discards the first: the passes start the second once the gate opens", async () => {
      const f = await stoppedPiStartup();
      const first = await savedWhileRepairing(f);
      const second = await comment(f, OTHER, "And add May.");
      await setHeartbeat(f, { maxDailyRuns: 1 });
      await completeSave(f);
      await passes(f);
      const queue = (await app(PERSON).get(`/api/issues/${f.issueId}/queued-comments`).expect(200)).body as { queueId: string; revision: string };
      await app(PERSON).delete(`/api/issues/${f.issueId}/queued-comments/${first.commentId}`).send({ queueId: queue.queueId, revision: queue.revision }).expect(200);
      expect(await laterRuns(f)).toEqual([]);

      await setHeartbeat(f, {});
      await passes(f);
      expect((await laterRuns(f)).map(run => [run.status, run.contextSnapshot?.wakeCommentIds])).toEqual([["queued", [second]]]);
      expect(await lifts(f)).toHaveLength(1);
    });

    it("a later run that owns the task when the save is verified: once that run ends, the passes start the message", async () => {
      const f = await stoppedPiStartup();
      const { commentId, wakeId } = await savedWhileRepairing(f);
      // The later run as the executor writes it, with the task's execution lock.
      const [owner] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, nativeIssueId: f.issueId, status: "running",
        runtimeMode: "native", invocationSource: "assignment", contextSnapshot: { issueId: f.issueId }, startedAt: new Date() }).returning();
      await db.update(issues).set({ executionRunId: owner!.id }).where(eq(issues.id, f.issueId));
      await completeSave(f);
      await passes(f);
      await expectUntouched(f, wakeId);

      await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: owner!.id, phase: "committed", attempt: 0, controllerGeneration: 0 });
      await db.update(heartbeatRuns).set({ status: "failed", errorCode: "process_failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, owner!.id));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
      await passes(f);
      expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["queued"]);
      expect(await lifts(f)).toHaveLength(1);
    });

    for (const chat of [false, true]) it(`a gate that blocks the ${chat ? "chat" : "task"} itself (workspace settings that cannot run) says so once, and the passes do not try again`, async () => {
      const f = await stoppedPiStartup({ chat });
      const { commentId, wakeId } = await savedWhileRepairing(f);
      const settings = instanceSettingsService(db), { enableIsolatedWorkspaces } = await settings.getExperimental();
      await settings.updateExperimental({ enableIsolatedWorkspaces: true });
      try {
        // A worktree without a project, and the task's own workspace is gone.
        await db.update(issues).set({ executionWorkspaceSettings: { mode: "isolated_workspace", workspaceStrategy: { type: "git_worktree" } } })
          .where(eq(issues.id, f.issueId));
        await db.update(executionWorkspaces).set({ status: "archived" }).where(eq(executionWorkspaces.id, f.workspaceId));
        await completeSave(f);
        await passes(f);
        await callback(f);
        await passes(f);
      } finally {
        await settings.updateExperimental({ enableIsolatedWorkspaces });
      }
      const notices = await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId), eq(activityLog.action, "issue.workspace_preflight_blocked")));
      expect(notices).toHaveLength(1);
      expect((await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).filter(row => row.authorType !== "user")).toHaveLength(1);
      // The block is the gate's own now, no longer the hold's, so the message waits for a person.
      const task = await taskOf(f);
      expect(task.status).toBe("blocked");
      expect(task.statusVersion).toBeGreaterThan(f.blockVersion);
      expect(await commentRuns(f, commentId)).toEqual([]);
      expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
      if (!chat) return;
      // The settings can run again, and the person writes in the chat: the first message starts.
      await comment(f, PERSON, "Hello again?");
      await waitForReal(async () => expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["queued"]), { timeout: 10_000 });
    });

    // The hold's own block is a minute old, so nothing but its version tells it from the person's.
    for (const [name, change] of [["with a reason", BLOCK], ["with no reason", { status: "blocked" }]] as const) for (const order of ["before", "after"] as const) {
      it(`on a task, a person's block ${name}, over the hold's own and ${order} the message, ${order === "after" ? "is never lifted" : "gives way to the message once the save is verified"}`, async () => {
        const f = await stoppedPiStartup();
        const send = () => comment(f, PERSON, "Only April, please.");
        const first = order === "after" ? await send() : null;
        await db.update(issues).set({ blockedTransitionAt: sql`${issues.blockedTransitionAt} - interval '1 minute'` }).where(eq(issues.id, f.issueId));
        await db.update(activityLog).set({ createdAt: sql`${activityLog.createdAt} - interval '1 minute'` }).where(eq(activityLog.entityId, f.issueId));
        await decide(f, change);
        const block = await taskOf(f);
        const commentId = first ?? await send();
        await completeSave(f);
        await passes(f);
        await callback(f);
        if (order === "before") {
          // The message is the newer word. It reopens the task, as it would without the save.
          expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["queued"]);
          expect(await taskOf(f)).toMatchObject({ status: "todo", statusVersion: block.statusVersion + 1, unblockDescriptor: null });
          return expectRecordsKept(f, { [commentId]: "Only April, please." });
        }
        expect(await laterRuns(f)).toEqual([]);
        expect(await taskOf(f)).toMatchObject({ status: "blocked", statusVersion: block.statusVersion, unblockDescriptor: block.unblockDescriptor });
        expect(await lifts(f)).toEqual([]);
        await expectRecordsKept(f, { [commentId]: "Only April, please." });
      });
    }

    it("on a task, a person's block set before the stopped run's failure is recorded gives way to their newer message only, although the hold is the only one", async () => {
      const f = await stoppedPiStartup({ personBlocked: BLOCK });
      await completeSave(f);
      await passes(f);
      await callback(f);
      expect(await laterRuns(f)).toEqual([]);
      expect(await taskOf(f)).toMatchObject({ status: "blocked", statusVersion: f.blockVersion, unblockDescriptor: { owner: "board" } });
      expect(await lifts(f)).toEqual([]);
      const commentId = await comment(f, PERSON, "Only April, please.");
      await passes(f);
      expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["queued"]);
      await expectRecordsKept(f, { [commentId]: "Only April, please." });
    });

    for (const [name, change] of [["block", BLOCK], ["move to the backlog", { status: "backlog" }]] as const) it(`on a task, a person's ${name} during the save, and then a second message: both start once the save is verified, the older one first`, async () => {
      const f = await stoppedPiStartup();
      const { commentId } = await savedWhileRepairing(f);
      await decide(f, change);
      const second = await comment(f, PERSON, "Hello again?");
      await completeSave(f);
      await passes(f);
      const [run, ...more] = await laterRuns(f);
      expect(more).toEqual([]);
      expect(run).toMatchObject({ status: "queued", contextSnapshot: { wakeCommentIds: [commentId, second] } });
      expect(await taskOf(f)).toMatchObject({ status: "todo", unblockDescriptor: null });
    });

    // Such a block says itself when it ends.
    it("on a task, a person's block by another open task during the save, and then a second message: both wait until that task is done", async () => {
      const f = await stoppedPiStartup(), other = randomUUID();
      const { commentId } = await savedWhileRepairing(f);
      await db.insert(issues).values({ id: other, companyId: f.companyId, title: "April file", status: "todo" });
      await decide(f, { status: "blocked", blockedByIssueIds: [other] });
      const second = await comment(f, PERSON, "Hello again?");
      await completeSave(f);
      await passes(f);
      expect([await laterRuns(f), (await taskOf(f)).status]).toEqual([[], "blocked"]);
      await app(PERSON).patch(`/api/issues/${other}`).send({ status: "done" }).expect(200);
      await expect.poll(async () => { await passes(f); return (await laterRuns(f)).map(run => [run.status, run.contextSnapshot?.wakeCommentIds]); }, { timeout: 15_000 })
        .toEqual([["queued", [commentId, second]]]);
    });
  });

  describe("only the hold the message waits on, and only a person's message, is authority", () => {
    for (const paused of [false, true]) {
      it(`a message whose wait names another hold${paused ? ", under a Pause," : ""} does not start on the stopped run's hold`, async () => {
        const f = await stoppedPiStartup();
        const { commentId, wakeId } = await savedWhileRepairing(f);
        await waitsOnAnotherHold(f, wakeId);
        if (paused) await pause(f);
        await completeSave(f).catch(() => undefined);
        await passes(f);
        if (paused) await resume(f);
        await callback(f);
        expect(await taskOf(f)).toMatchObject({ status: "blocked", statusVersion: f.blockVersion });
        expect(await lifts(f)).toEqual([]);
        expect((await laterRuns(f)).filter(run => run.contextSnapshot?.savedPersonDecision)).toEqual([]);
        // A Resume sends such a message by the ordinary rules, without this hold; that path is not this suite's.
        if (paused) return;
        expect(await commentRuns(f, commentId)).toEqual([]);
        expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
      });
    }

    it("a hold that is being reopened while the message is admitted: admission waits for it, and starts nothing", async () => {
      const f = await stoppedPiStartup();
      const { commentId, wakeId } = await savedWhileRepairing(f);
      await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
      await completeSave(f).catch(() => undefined);
      await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
      expect(await laterRuns(f)).toEqual([]);

      const waiting = async () => (await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity
        where datname = current_database() and wait_event_type = 'Lock'`))[0]!.n;
      let settled = false;
      let admission: Promise<void> | undefined;
      await db.transaction(async tx => {
        await tx.update(issueRecoveryActions).set({ status: "active", outcome: null, resolvedAt: null }).where(eq(issueRecoveryActions.id, f.holdId));
        admission = callback(f).finally(() => { settled = true; });
        // Either admission waits for this change, or it already decided on the hold as it was.
        await waitForReal(async () => expect(settled || await waiting() > 0).toBe(true), { timeout: 10_000 });
      });
      await admission;
      expect(await commentRuns(f, commentId)).toEqual([]);
      expect(await lifts(f)).toEqual([]);
      expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    });

    it("a person's saved request for another reason does not start as their message, although it carries one", async () => {
      const f = await stoppedPiStartup();
      const { commentId, wakeId } = await savedWhileRepairing(f);
      // No route saves such a request today; the reason of the real one is rewritten.
      await db.update(agentWakeupRequests).set({ reason: "issue_status_changed",
        payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{_paperclipWakeContext,wakeReason}', '"issue_status_changed"')` })
        .where(eq(agentWakeupRequests.id, wakeId));
      await completeSave(f);
      await passes(f);
      expect(await commentRuns(f, commentId)).toEqual([]);
      expect(await taskOf(f)).toMatchObject({ status: "blocked", statusVersion: f.blockVersion });
      expect(await lifts(f)).toEqual([]);
    });
  });

  describe("once a run for the message was handed back, only new input from a person starts it again", () => {
    for (const [name, change, first] of [["block", BLOCK, null], ["cancel", { status: "cancelled" }, null], ["finish", { status: "done" }, null],
      ["backlog", { status: "backlog" }, null], ["todo", { status: "todo" }, "in_progress"], ["in_progress", { status: "in_progress" }, null],
      ["in_review", { status: "in_review" }, null]] as const) {
      it(`a person's ${name} after the run is queued: no path starts the message again`, async () => {
        const f = await stoppedPiStartup();
        const { commentId, wakeId } = await savedWhileRepairing(f);
        // A later move to todo needs a task that is not in todo when the run is queued.
        if (first) await decide(f, { status: first });
        await completeSave(f);
        await passes(f);
        const [queued] = await commentRuns(f, commentId);
        expect(queued).toMatchObject({ status: "queued", startedAt: null });
        await decide(f, change);
        expect(await dispatch(f, queued!.id)).toMatchObject({ outcome: "cancelled" });

        const ours = new Set([f.runId, queued!.id]);
        const nothingNew = async (path: string) => {
          expect.soft((await laterRuns(f)).filter(run => !ours.has(run.id)).map(run => run.status), path).toEqual([]);
          expect.soft(await wakeOf(f, wakeId), path).toMatchObject({ status: "deferred_issue_execution", runId: null });
          expect.soft((await taskOf(f)).status, path).toBe(change.status);
        };
        await callback(f);
        await nothingNew("the worker's repeat callback");
        await passes(f);
        await nothingNew("the periodic passes");
        ours.add(await laterFinishedRun(f));
        await passes(f);
        await nothingNew("a later finished run's release");
        await pause(f);
        await callback(f);
        await resume(f);
        await callback(f);
        await nothingNew("a Pause and its Resume");
        await expectRecordsKept(f, { [commentId]: "Only April, please." });
      });
    }

    it("the person's next message starts one run, with both messages in the order they were written", async () => {
      const f = await stoppedPiStartup();
      const { commentId, run } = await queuedOnce(f);
      await decide(f, { status: "in_review" });
      expect(await dispatch(f, run.id)).toMatchObject({ outcome: "cancelled" });
      await callback(f);
      const next = await app(PERSON).post(`/api/issues/${f.issueId}/comments`).send({ body: "And send it today." }).expect(201);
      await waitForReal(async () => expect(await commentRuns(f, next.body.id)).toHaveLength(1), { timeout: 10_000 });
      await passes(f);
      const started = (await laterRuns(f)).filter(row => row.id !== run.id);
      expect(started.map(row => row.status)).toEqual(["queued"]);
      expect(started[0]!.contextSnapshot).toMatchObject({ wakeCommentIds: [commentId, next.body.id], wakeCommentId: next.body.id });
    });

    it("a message that waits after a hand-back does not hold back another agent's request", async () => {
      const f = await stoppedPiStartup();
      const { run, wakeId } = await queuedOnce(f);
      await decide(f, { status: "in_review" });
      expect(await dispatch(f, run.id)).toMatchObject({ outcome: "cancelled" });
      // Another agent's comment saved behind a later run, as admission saves it.
      const [peer] = await db.insert(agents).values({ companyId: f.companyId, name: "Reviewer", adapterType: "paperclip_runner", status: "idle" }).returning();
      const [note] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent", authorAgentId: peer!.id,
        body: "The numbers for April are ready." }).returning();
      const [behind] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "automation", triggerDetail: "system",
        reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "agent", requestedByActorId: peer!.id,
        payload: { issueId: f.issueId, commentId: note!.id, mutation: "comment", _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId,
          source: "issue.comment", wakeReason: "issue_commented", commentId: note!.id, wakeCommentId: note!.id } } }).returning();
      const later = await laterFinishedRun(f);
      await passes(f);
      const started = (await laterRuns(f)).filter(row => ![run.id, later].includes(row.id));
      expect(started.map(row => [row.status, row.wakeupRequestId])).toEqual([["queued", behind!.id]]);
      expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    });

    it("in a chat, the person's next message lets the handed-back message go first", async () => {
      const f = await stoppedPiStartup({ chat: true });
      const { commentId, run } = await queuedOnce(f);
      await decide(f, { status: "in_review" });
      expect(await dispatch(f, run.id)).toMatchObject({ outcome: "cancelled" });
      await callback(f);
      expect((await laterRuns(f)).filter(row => row.id !== run.id)).toEqual([]);
      const next = await comment(f, PERSON, "And send it today.");
      await waitForReal(async () => expect((await laterRuns(f)).filter(row => row.id !== run.id)).toHaveLength(1), { timeout: 10_000 });
      expect((await commentRuns(f, commentId)).map(row => row.status)).toEqual(["cancelled", "queued"]);
      expect(await commentRuns(f, next)).toEqual([]);
    });

    for (const chat of [true, false]) for (const order of ["before", "after"] as const) for (const repeat of [false, true]) {
      it(`${chat ? "in a chat" : "on a task"}, a message written ${order} the person's move and before dispatch sees it does not overtake the first${
        repeat ? ", when the worker calls back too" : ""}`, async () => {
        const f = await stoppedPiStartup({ chat });
        const { commentId, wakeId, run } = await queuedOnce(f);
        if (order === "after") await decide(f, { status: "in_review" });
        const next = await comment(f, PERSON, "And send it today.");
        if (order === "before") await decide(f, { status: "in_review" });
        expect(await commentRuns(f, next)).toEqual([]);
        expect(await dispatch(f, run.id)).toMatchObject({ outcome: "cancelled" });
        if (repeat) await callback(f);
        await passes(f);
        const [started, ...more] = (await laterRuns(f)).filter(row => row.id !== run.id);
        expect(more).toEqual([]);
        // The first message goes first. Its run either takes the second along, after it, or leaves it saved for the next turn.
        expect(started).toMatchObject({ status: "queued", wakeupRequestId: wakeId });
        const carried = started!.contextSnapshot!.wakeCommentIds as string[];
        expect(carried).toEqual(chat ? [commentId] : carried.length > 1 ? [commentId, next] : [commentId]);
        if (carried.length === 1) expect((await wakesOf(f)).find(row => row.payload?.commentId === next)).toMatchObject({ status: "deferred_issue_execution", runId: null });
      });
    }

    for (const place of ["", "in a chat, ", "in a chat and before its checkout, "]) for (const alone of [false, true]) for (const [name, change] of [["nobody changed the task", null], ["a person moved the task to in_review", { status: "in_review" }]] as const) {
      it(`${place}${place.includes("before") ? "a started" : "a checked-out"} run handed back because of a new hold: ${name}${alone ? ", and only the periodic passes run" : ""}`, async () => {
        const f = await stoppedPiStartup({ chat: place !== "" });
        const { commentId, wakeId, run } = await queuedOnce(f);
        await claimAndCheckOut(f, run, !place.includes("before"));
        const version = (await taskOf(f)).statusVersion;
        // The checked-out run is healthy: dispatch keeps it.
        expect(await dispatch(f, run.id, "running")).toMatchObject({ outcome: "not_stale" });
        if (change) await decide(f, change);
        // Another recovery hold of this task appears before the provider starts, so the final check drops the run.
        const holds = issueRecoveryActionService(db);
        const hold = await holds.upsertSourceScoped({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
          cause: CAUSE, ownerType: "board", returnOwnerAgentId: f.agentId, fingerprint: randomUUID(), nextAction: "Review the stopped run.",
          evidence: { runId: f.runId } });
        expect(await dispatch(f, run.id, "running")).toMatchObject({ outcome: "cancelled" });
        if (!alone) await callback(f);
        await passes(f);
        expect(await commentRuns(f, commentId)).toHaveLength(1);

        await holds.resolveActiveForIssue({ companyId: f.companyId, sourceIssueId: f.issueId, actionId: hold.id, status: "resolved", outcome: "restored" });
        if (!alone) await callback(f);
        await passes(f);
        const again = (await commentRuns(f, commentId)).filter(row => row.id !== run.id);
        if (change) {
          expect(again).toEqual([]);
          expect(await taskOf(f)).toMatchObject({ status: "in_review" });
          expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
          return;
        }
        expect(again.map(row => row.status)).toEqual(["queued"]);
        expect(again[0]).toMatchObject({ wakeupRequestId: wakeId, contextSnapshot: { savedPersonDecision: { status: "in_progress", statusVersion: version } } });
        // The second run can take the task over from the dropped one.
        await claimAndCheckOut(f, again[0]!);
      });
    }
  });

  describe("the message's run really starts", () => {
    /** The dispatcher claims and executes the queued run. There is no Runner here, so the agent is a local process, and the
     * stopped run's remote workspace is not opened again. */
    async function start(f: Stopped) {
      await db.update(issues).set({ executionWorkspaceId: null }).where(eq(issues.id, f.issueId));
      await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "console.log('started')"] } })
        .where(eq(agents.id, f.agentId));
      resetProcessRunAdmissionForTests();
      try {
        await heartbeatService(db).resumeQueuedRuns();
        await waitForReal(async () => expect((await laterRuns(f)).filter(run => !run.finishedAt)).toEqual([]), { timeout: 30_000 });
      } finally {
        closeProcessRunAdmission();
      }
      await heartbeatService(db).drainActiveRunExecutions();
    }

    /** The only point between the claim and the chat's own step is the claim's write, so a trigger writes there what the route
     * writes for a person's decision. */
    async function whenClaimed(change: string, act: () => Promise<void>) {
      const fn = `post_stop_claimed_${randomUUID().replaceAll("-", "")}`;
      await db.execute(sql.raw(`create function ${fn}() returns trigger language plpgsql as $$ begin
        if new.status = 'running' and old.status = 'queued' then
          update issues set ${change} where id::text = new.context_snapshot->>'issueId';
        end if;
        return new; end $$`));
      await db.execute(sql.raw(`create trigger ${fn} after update on heartbeat_runs for each row execute function ${fn}()`));
      try {
        await act();
      } finally {
        await db.execute(sql.raw(`drop trigger if exists ${fn} on heartbeat_runs`));
        await db.execute(sql.raw(`drop function if exists ${fn}()`));
      }
    }

    for (const chat of [true, false]) for (const move of [null, "todo", "in_progress", "in_review"] as const) {
      it(`${chat ? "in a chat" : "on a task"}, ${move ? `moved to ${move} during the save` : "blocked until the save is verified"}: the run starts, and does not take its own start for a person's change`, async () => {
        const f = await stoppedPiStartup({ chat });
        const { commentId, wakeId } = await savedWhileRepairing(f);
        if (move) await decide(f, { status: move });
        await completeSave(f);
        await passes(f);
        expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["queued"]);
        await start(f);
        expect((await commentRuns(f, commentId)).map(run => [run.status, run.errorCode, run.wakeupRequestId])).toEqual([["succeeded", null, wakeId]]);
        await expectRecordsKept(f, { [commentId]: "Only April, please." });
      });
    }

    for (const [name, change] of [["block", "status = 'blocked', unblock_descriptor = '{\"owner\":\"board\",\"action\":\"Check the saved files first.\"}'::jsonb"],
      ["move to in_progress", "status = 'in_progress'"], ["move to in_review", "status = 'in_review'"]] as const) {
      it(`in a chat, a person's ${name} right after the claim: the run is dropped before the chat starts, and the decision stays`, async () => {
        const f = await stoppedPiStartup({ chat: true });
        const { commentId, wakeId } = await savedWhileRepairing(f);
        await completeSave(f);
        await passes(f);
        const before = await taskOf(f);
        await whenClaimed(change, () => start(f));
        const [dropped, ...more] = await commentRuns(f, commentId);
        expect(more).toEqual([]);
        expect(dropped).toMatchObject({ status: "cancelled", resultJson: { savedReceiptReturned: true, savedReceiptStatusVersion: before.statusVersion } });
        // The person's own status and version: the chat's start wrote nothing, and nothing was prepared for the run.
        expect(await taskOf(f)).toMatchObject({ status: change.split("'")[1], statusVersion: before.statusVersion + 1 });
        expect(dropped!.contextSnapshot).not.toHaveProperty("conversationMode");
        expect(await db.select().from(workspaceOperations).where(eq(workspaceOperations.heartbeatRunId, dropped!.id))).toEqual([]);
        expect(await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, dropped!.id))).toEqual([]);
        expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
        await callback(f);
        await passes(f);
        expect(await commentRuns(f, commentId)).toHaveLength(1);
      });
    }

    for (const chat of [true, false]) {
      it(`${chat ? "in a chat" : "on a task"}, a person's block while the run is queued: the claim drops the run before it starts, and the block and the message stay`, async () => {
        const f = await stoppedPiStartup({ chat });
        const { commentId, wakeId } = await savedWhileRepairing(f);
        await completeSave(f);
        await passes(f);
        expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["queued"]);
        await decide(f, BLOCK);
        const block = await taskOf(f);
        await start(f);
        await callback(f);
        await passes(f);
        const [dropped, ...more] = await commentRuns(f, commentId);
        expect(more).toEqual([]);
        expect(dropped).toMatchObject({ status: "cancelled", startedAt: null, resultJson: { savedReceiptReturned: true } });
        expect(await taskOf(f)).toMatchObject({ status: "blocked", statusVersion: block.statusVersion, unblockDescriptor: { owner: "board" } });
        expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
      });
    }

    describe("in a chat, the person blocks it or moves it to the backlog, and writes again", () => {
      // The route takes a block with no reason only while the chat is blocked already.
      const steps = [["a block", BLOCK, "during"], ["a block", BLOCK, "after"], ["a block with no reason", { status: "blocked" }, "during"],
        ["the backlog", { status: "backlog" }, "during"], ["the backlog", { status: "backlog" }, "after"]] as const;
      const texts = { first: "Only April, please.", second: "Hello again?" };

      /** The first message, the person's step during the save or once the run is queued, and nothing that starts by itself. */
      async function silenced(change: Record<string, unknown>, when: "during" | "after", before = false) {
        const f = await stoppedPiStartup({ chat: true });
        const { commentId, wakeId } = await savedWhileRepairing(f);
        const step = async () => { if (before) await comment(f, PERSON, texts.second); await decide(f, change); };
        if (when === "during") await step();
        await completeSave(f);
        await passes(f);
        if (when === "after") {
          const [queued] = await commentRuns(f, commentId);
          await step();
          expect(await dispatch(f, queued!.id)).toMatchObject({ outcome: "cancelled" });
        }
        const task = await taskOf(f);
        await callback(f);
        await passes(f);
        expect((await laterRuns(f)).filter(run => run.status !== "cancelled")).toEqual([]);
        expect(await taskOf(f)).toMatchObject({ status: change.status, statusVersion: task.statusVersion, unblockDescriptor: task.unblockDescriptor });
        expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
        return { f, commentId, wakeId, version: task.statusVersion };
      }

      for (const field of ["text", "blockers"]) it(`editing only the block's ${field} holds the first message until the next one`, async () => {
        const f = await stoppedPiStartup({ chat: true });
        const { commentId, wakeId } = await savedWhileRepairing(f);
        const blocker = randomUUID();
        if (field === "blockers") await db.insert(issues).values({ id: blocker, companyId: f.companyId, title: "Check April", status: "todo" });
        await decide(f, field === "text" ? { unblockDescriptor: BLOCK.unblockDescriptor } : { blockedByIssueIds: [blocker] });
        const block = await taskOf(f);
        await completeSave(f);
        await passes(f);
        expect((await laterRuns(f)).map(run => run.status)).toEqual([]);
        expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
        const chat = (await app(PERSON).get(`/api/issues/${f.issueId}`).expect(200)).body;
        expect(chat).toMatchObject({ status: "blocked", statusVersion: block.statusVersion,
          ...(field === "text" ? { unblockDescriptor: BLOCK.unblockDescriptor } : { blockedBy: [{ id: blocker }] }) });

        const next = await comment(f, PERSON, texts.second);
        await passes(f);
        await start(f);
        await passes(f);
        await start(f);
        expect((await laterRuns(f)).map(run => [run.status, run.contextSnapshot?.wakeCommentIds]))
          .toEqual([["succeeded", [commentId]], ["succeeded", [next]]]);
      });

      for (const [name, change, when] of steps) {
        it(`${name} ${when === "during" ? "during the save" : "after the run is queued"}: silence until the person writes again, then the first message runs, then the second`, async () => {
          const { f, commentId, wakeId, version } = await silenced(change, when);
          const next = await comment(f, PERSON, texts.second);
          await waitForReal(async () => expect((await commentRuns(f, commentId)).some(run => run.status === "queued")).toBe(true), { timeout: 10_000 });
          expect((await commentRuns(f, commentId)).at(-1)).toMatchObject({ status: "queued", wakeupRequestId: wakeId,
            contextSnapshot: { wakeCommentIds: [commentId], savedPersonDecision: { status: "todo", statusVersion: version + 1 } } });
          expect(await taskOf(f)).toMatchObject({ status: "todo", statusVersion: version + 1, unblockDescriptor: null });
          for (let i = 0; i < 4 && !(await commentRuns(f, next)).some(run => run.finishedAt); i++) {
            await start(f);
            await passes(f);
          }
          const ran = (await laterRuns(f)).filter(run => run.status !== "cancelled");
          expect(ran.map(run => [run.status, run.contextSnapshot?.wakeCommentIds])).toEqual([["succeeded", [commentId]], ["succeeded", [next]]]);
          await expectRecordsKept(f, { [commentId]: texts.first, [next]: texts.second });
        });

        it(`${name} ${when === "during" ? "during the save" : "after the run is queued"}: a second message written before it does not count`, async () => {
          await silenced(change, when, true);
        });
      }

      for (const [name, change] of [["a block", BLOCK], ["the backlog", { status: "backlog" }]] as const) {
        it(`${name} during the save, and only then a message: that message runs`, async () => {
          const f = await stoppedPiStartup({ chat: true });
          await decide(f, change);
          const commentId = await comment(f, PERSON, texts.first);
          await completeSave(f);
          await passes(f);
          await start(f);
          expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["succeeded"]);
        });

        it(`${name} again, after the second message and before dispatch: the run is dropped, and both messages wait`, async () => {
          const { f, commentId } = await silenced(change, "during");
          const next = await comment(f, PERSON, texts.second);
          await waitForReal(async () => expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["queued"]), { timeout: 10_000 });
          await decide(f, change);
          expect(await dispatch(f, (await commentRuns(f, commentId))[0]!.id)).toMatchObject({ outcome: "cancelled" });
          const version = (await taskOf(f)).statusVersion;
          await callback(f);
          await passes(f);
          expect((await laterRuns(f)).map(run => run.status)).toEqual(["cancelled"]);
          expect(await commentRuns(f, next)).toEqual([]);
          expect(await taskOf(f)).toMatchObject({ status: change.status, statusVersion: version });
        });
      }
    });

    for (const status of ["todo", "in_progress", "in_review"] as const) for (const moved of [false, true]) {
      it(`control: an ordinary message in a chat in ${status}, with no Stop before it${moved ? ", and a person's move right after the claim" : ""}: its run starts`, async () => {
        const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
        await db.insert(authUsers).values({ id: PERSON, name: "Task owner", email: `${PERSON}@example.test`, createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
        await db.insert(companies).values({ id: companyId, name: "Reports", issuePrefix: `P${companyId.replaceAll("-", "").slice(0, 7)}`,
          defaultResponsibleUserId: PERSON, requireBoardApprovalForNewAgents: false });
        await db.insert(companyMemberships).values({ companyId, principalId: PERSON, principalType: "user", status: "active", membershipRole: "owner" });
        await db.insert(agents).values({ id: agentId, companyId, name: "Writer", adapterType: "paperclip_runner", status: "idle",
          runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } });
        await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status, assigneeAgentId: agentId, responsibleUserId: PERSON,
          conversationAgentId: agentId, conversationUserId: PERSON, conversationState: "active" });
        const f = { companyId, agentId, issueId, runId: randomUUID(), chat: true } as Stopped;
        const commentId = await comment(f, PERSON, "Which months are done?");
        await waitForReal(async () => expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["queued"]), { timeout: 10_000 });
        if (moved) await whenClaimed("status = case when status = 'in_review' then 'todo' else 'in_review' end", () => start(f));
        else await start(f);
        const [run, ...more] = await commentRuns(f, commentId);
        expect(more).toEqual([]);
        expect(run).toMatchObject({ status: "succeeded", contextSnapshot: { conversationMode: true } });
        // It carries no saved decision, so the chat's start decides nothing about it.
        expect(run!.contextSnapshot).not.toHaveProperty("savedPersonDecision");
      });
    }

    it("in a chat, a person's block with a text, then their next message: the run starts, and the text is gone", async () => {
      const f = await stoppedPiStartup({ chat: true });
      const { commentId } = await savedWhileRepairing(f);
      await completeSave(f);
      await passes(f);
      await start(f);
      expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["succeeded"]);
      // From here on an ordinary chat: nothing was stopped.
      await decide(f, BLOCK);
      const next = await comment(f, PERSON, "Hello again?");
      await waitForReal(async () => expect((await commentRuns(f, next)).map(run => run.status)).toEqual(["queued"]), { timeout: 10_000 });
      await start(f);
      expect((await commentRuns(f, next)).map(run => run.status)).toEqual(["succeeded"]);
      const chat = (await app(PERSON).get(`/api/issues/${f.issueId}`).expect(200)).body;
      expect(chat.status).not.toBe("blocked");
      expect(chat.unblockDescriptor ?? null).toBeNull();
    });

    for (const status of ["todo", "in_review"] as const) {
      it(`in a chat, a message that waited on another hold, the chat in ${status}: its run starts too`, async () => {
        const f = await stoppedPiStartup({ chat: true });
        const { commentId, wakeId } = await savedWhileRepairing(f);
        await waitsOnAnotherHold(f, wakeId);
        await decide(f, { status });
        await completeSave(f);
        await passes(f);
        expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["queued"]);
        await start(f);
        expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["succeeded"]);
      });
    }
  });

  describe("a Pause after the message", () => {
    for (const [name, change, order] of [["no decision", null, "before"], ["block, then Pause", BLOCK, "before"], ["Pause, then block", BLOCK, "after"],
      ["cancel, then Pause", { status: "cancelled" }, "before"], ["Pause, then cancel", { status: "cancelled" }, "after"]] as const) {
      it(`${name}: Resume ${change ? "starts nothing" : "starts the message once, on its own request"}`, async () => {
        const f = await stoppedPiStartup();
        const { commentId, wakeId } = await savedWhileRepairing(f);
        if (change && order === "before") await decide(f, change);
        await pause(f);
        expect(await wakeOf(f, wakeId)).toMatchObject({ payload: { executionWait: { trigger: "pause_lifted" } } });
        if (change && order === "after") await decide(f, change);
        await completeSave(f).catch(() => undefined);
        await passes(f);
        expect(await laterRuns(f)).toEqual([]);
        await resume(f);
        const started = await laterRuns(f);
        if (change) {
          expect(started).toEqual([]);
          expect(await taskOf(f)).toMatchObject({ status: change.status });
          expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
          return;
        }
        expect(started.map(run => run.status)).toEqual(["queued"]);
        expect(started[0]).toMatchObject({ wakeupRequestId: wakeId, contextSnapshot: { wakeCommentIds: [commentId], savedPersonDecision: { wakeId, status: "todo" } } });
        expect(await taskOf(f)).toMatchObject({ status: "todo" });
      });
    }
  });

  // The next run waits until the stopped run's log is final. The recovery callback asks for that log, and nothing calls it again
  // for certain: whatever refused the message then, the passes alone start it once that is gone.
  describe("the stopped run's log is not final when the save is verified", () => {
    const BACKLOG = { status: "backlog" } as const;
    type Out = "in_progress" | "in_review" | "message" | null;
    const rows: Array<[name: string, chats: boolean[], step: { change?: Record<string, unknown>; pause?: "before" | "after"; out: Out; away?: true }]> = [];
    for (const out of ["in_progress", "in_review"] as const) rows.push([`a person's block during the save, and later their move to ${out}`, [false, true], { change: BLOCK, out }]);
    for (const [name, change] of [["a person's block", BLOCK], ["a person's move to the backlog", BACKLOG]] as const)
      rows.push([`${name} during the save, and later their next message`, [true], { change, out: "message" }]);
    for (const [name, pause] of [["block, then Pause", "after"], ["Pause, then block", "before"]] as const) {
      rows.push([`${name}, the save, Resume, and later their move to in_progress`, [false, true], { change: BLOCK, pause, out: "in_progress" }]);
      rows.push([`${name}, the save, Resume, and later their next message`, [true], { change: BLOCK, pause, out: "message" }]);
    }
    rows.push(["the first try to finish the log fails", [false, true], { out: null, away: true }],
      ["the first try to finish the log fails during a Pause, then Resume", [false, true], { pause: "before", out: null, away: true }],
      ["a person's block during the save, the first tries to finish the log fail, and later their move to in_progress", [false, true], { change: BLOCK, out: "in_progress", away: true }],
      ["a person's block during the save, the first tries to finish the log fail, and later their next message", [true], { change: BLOCK, out: "message", away: true }]);

    for (const [name, chats, { change, pause: paused, out, away }] of rows) for (const chat of chats) {
      it(`${chat ? "in a chat" : "on a task"}, ${name}: one run starts with the message`, async () => {
        const f = await stoppedPiStartup({ chat });
        await openLog(f);
        const { commentId, wakeId } = await savedWhileRepairing(f);
        if (paused === "before") await pause(f);
        if (change) await decide(f, change);
        if (paused === "after") await pause(f);
        storage.away = away === true;
        await completeSave(f);
        await passes(f);
        if (paused) await resume(f);
        // Trying again adds nothing. (The pass after a Pause takes its requests in turn by `updatedAt`.)
        const standing = async () => ({ final: await logIsFinal(f), task: await taskOf(f), runs: await laterRuns(f),
          requests: (await wakesOf(f)).map(({ updatedAt: _turn, ...row }) => row),
          activity: (await db.select().from(activityLog).where(eq(activityLog.companyId, f.companyId))).length,
          comments: (await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).length });
        const before = await standing();
        expect(before).toMatchObject({ task: { status: change?.status ?? "blocked" }, runs: [] });
        await passes(f);
        expect(await standing()).toEqual(before);
        storage.away = false;

        const next = out === "message" ? await comment(f, PERSON, "Hello again?") : null;
        if (out && !next) await decide(f, { status: out });
        await passes(f);
        if (away) {
          // Within the pause nobody tries again, and the message waits.
          expect(await laterRuns(f)).toEqual([]);
          await repairPauseEnds(f);
        }
        await passes(f);
        await passes(f);
        const started = await laterRuns(f);
        expect(started.map(run => [run.status, run.wakeupRequestId, run.contextSnapshot?.wakeCommentIds])).toEqual([["queued", wakeId, [commentId]]]);
        // The person's next message is still saved behind the first one.
        if (next) expect((await wakesOf(f)).filter(row => row.status === "deferred_issue_execution").map(row => row.payload?.commentId)).toEqual([next]);
        // The stopped run's log was final before that start, and right after the save unless that try failed.
        expect([before.final, await logIsFinal(f)]).toEqual([!away, true]);
        await expectRecordsKept(f, { [commentId]: "Only April, please.", ...(next ? { [next]: "Hello again?" } : {}) });
      });
    }
  });

  // Every person's block of an open chat has a text. Nobody reopens the chat for the next message: the turn's own start does,
  // and has to clear that text, or the next hold's block reads as the person's.
  describe("in a chat that went on after a block with a text", () => {
    // The stopped run was started for the message that the person wrote after the block.
    const blockAndWriteAgain = async (f: Stopped) => {
      await decide(f, BLOCK);
      await db.update(issueComments).set({ createdAt: new Date() }).where(eq(issueComments.issueId, f.issueId));
    };
    for (const [name, before] of [["a person blocked it and wrote again", blockAndWriteAgain],
      ["an older server started it and left the text", (f: Stopped) => db.update(issues).set({ unblockDescriptor: BLOCK.unblockDescriptor }).where(eq(issues.id, f.issueId))]] as const) {
      it(`${name}: a message during the save of the next stopped run starts, and the one after it waits its turn`, async () => {
        const f = await stoppedPiStartup({ chat: true, beforeBlock: async early => {
          await before(early);
          // The stopped run had opened its chat before it prepared its workspace.
          await prepareConversationTurn(db, (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, early.runId)))[0]!);
          expect(await taskOf(early)).toMatchObject({ status: "in_progress" });
        } });
        const { commentId, wakeId } = await savedWhileRepairing(f);
        await completeSave(f);
        await passes(f);
        const next = await comment(f, PERSON, "Hello again?");
        await passes(f);
        const started = await laterRuns(f);
        expect(started.map(run => [run.status, run.wakeupRequestId, run.contextSnapshot?.wakeCommentIds])).toEqual([["queued", wakeId, [commentId]]]);
        expect((await wakesOf(f)).filter(row => row.status === "deferred_issue_execution").map(row => row.payload?.commentId)).toEqual([next]);
        await expectRecordsKept(f, { [commentId]: "Only April, please.", [next]: "Hello again?" });
      });
    }
  });

  describe("in a chat whose hold's block already took over an old text, as an earlier server left it", () => {
    const stuck = () => stoppedPiStartup({ chat: true, beforeBlock: async early => {
      await db.update(issues).set({ unblockDescriptor: BLOCK.unblockDescriptor }).where(eq(issues.id, early.issueId)); } });
    it("the saved message starts by itself, the text goes, and the next message waits its turn", async () => {
      const f = await stuck();
      const { commentId, wakeId } = await savedWhileRepairing(f);
      expect((await taskOf(f)).unblockDescriptor).toEqual(BLOCK.unblockDescriptor);
      await completeSave(f);
      await passes(f);
      const next = await comment(f, PERSON, "Hello again?");
      await passes(f);
      expect((await laterRuns(f)).map(run => [run.status, run.wakeupRequestId, run.contextSnapshot?.wakeCommentIds])).toEqual([["queued", wakeId, [commentId]]]);
      expect((await wakesOf(f)).filter(row => row.status === "deferred_issue_execution").map(row => row.payload?.commentId)).toEqual([next]);
      expect(await taskOf(f)).toMatchObject({ status: "todo", unblockDescriptor: null });
    });
    it("a text that the server writes on the standing block, without a new version, still holds the message back", async () => {
      const f = await stoppedPiStartup({ chat: true });
      await savedWhileRepairing(f);
      // As refused-conversation.fork.ts on fix-line does it: the text, a new time of the block, and an entry in the history.
      const now = new Date(), unblockDescriptor = { owner: "board" as const, action: "Change the text and start a fresh session." };
      await db.update(issues).set({ unblockDescriptor, blockedTransitionAt: now }).where(eq(issues.id, f.issueId));
      await persistActivity(db, { companyId: f.companyId, actorType: "system", actorId: "refused-task", action: "issue.updated", entityType: "issue", entityId: f.issueId,
        details: { status: "blocked", unblockDescriptor, source: "refused_task_held_again" } });
      expect(await taskOf(f)).toMatchObject({ statusVersion: f.blockVersion });
      await completeSave(f);
      await passes(f);
      expect(await laterRuns(f)).toEqual([]);
      expect(await taskOf(f)).toMatchObject({ status: "blocked", statusVersion: f.blockVersion, unblockDescriptor });
    });
    it("a person's block during the save, with the same text, still holds the message back", async () => {
      const f = await stuck();
      await savedWhileRepairing(f);
      await decide(f, BLOCK);
      const block = await taskOf(f);
      await completeSave(f);
      await passes(f);
      expect(await laterRuns(f)).toEqual([]);
      expect(await taskOf(f)).toMatchObject({ status: "blocked", statusVersion: block.statusVersion, unblockDescriptor: BLOCK.unblockDescriptor });
    });
  });

  for (const chat of [false, true]) it(`${chat ? "in a chat" : "on a task"}, the repair of the stopped run's log is asked for ${MAX_LOG_REPAIRS} times at most, and again after the person's next message`, async () => {
    const f = await stoppedPiStartup({ chat });
    await openLog(f);
    const { commentId } = await savedWhileRepairing(f);
    storage.away = true;
    await completeSave(f);
    for (let i = 0; i < MAX_LOG_REPAIRS; i++) { await passes(f); await repairPauseEnds(f); }
    const tries = async () => (await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, f.runId), eq(heartbeatRunEvents.eventType, "run_log.repair_started")))).length;
    expect(await tries()).toBe(MAX_LOG_REPAIRS);
    storage.asked = 0;
    for (let i = 0; i < 3; i++) { await passes(f); await repairPauseEnds(f); }
    expect([await tries(), storage.asked]).toEqual([MAX_LOG_REPAIRS, 0]);
    storage.away = false;
    await passes(f);
    expect([await logIsFinal(f), await laterRuns(f)]).toEqual([false, []]);
    const next = await comment(f, PERSON, "Hello again?");
    await passes(f);
    await passes(f);
    // On a task the comment route reopens it, and the message goes along with the new one by the ordinary way, as before.
    // In a chat the log is final before that. On a task the next message does not wait for it, as before: then whoever reads the log completes it.
    if (!chat) await waitForReal(async () => {
      await app(PERSON).get(`/api/heartbeat-runs/${f.runId}/log`).expect(200);
      expect(await logIsFinal(f)).toBe(true);
    }, { timeout: 10_000 });
    expect(await logIsFinal(f)).toBe(true);
    const started = (await laterRuns(f)).filter(run => run.status !== "cancelled");
    expect(started.map(run => run.contextSnapshot?.wakeCommentIds).flat()[0]).toBe(commentId);
    await expectRecordsKept(f, { [commentId]: "Only April, please.", [next]: "Hello again?" });
  });

  it("the storage is not asked for the stopped run's log when that try cannot be written down", async () => {
    const f = await stoppedPiStartup();
    await openLog(f);
    const { commentId } = await savedWhileRepairing(f);
    storage.away = true;
    storage.asked = 0;
    await db.execute(sql.raw(`create function refuse_repair_record() returns trigger language plpgsql as $$ begin raise exception 'not written'; end $$;
      create trigger refuse_repair_record before insert on heartbeat_run_events for each row when (new.event_type like 'run_log.repair%') execute function refuse_repair_record()`));
    try {
      await completeSave(f);
      for (let i = 0; i < 3; i++) await passes(f);
      expect([storage.asked, await laterRuns(f)]).toEqual([0, []]);
    } finally { await db.execute(sql.raw("drop trigger refuse_repair_record on heartbeat_run_events; drop function refuse_repair_record()")); }
    storage.away = false;
    await passes(f);
    await passes(f);
    expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["queued"]);
  });

  it("on a task, after a hand-back, a person's Retry takes the message along", async () => {
    const f = await stoppedPiStartup();
    const { commentId, run } = await queuedOnce(f);
    await decide(f, { status: "in_review" });
    expect(await dispatch(f, run.id)).toMatchObject({ outcome: "cancelled" });
    const retry = await app(PERSON).post(`/api/issues/${f.issueId}/retry`).send({ observedRunId: run.id, idempotencyKey: randomUUID() });
    await passes(f);
    const started = (await laterRuns(f)).filter(row => row.status !== "cancelled");
    expect({ status: retry.status, runs: started.map(row => row.contextSnapshot?.wakeCommentIds), left: (await wakesOf(f)).filter(row => row.status === "deferred_issue_execution").length })
      .toEqual({ status: 202, runs: [[commentId]], left: 0 });
  });

  for (const [name, reason, extra] of [["for another reason", "issue_status_changed", {}], ["that is an answer to a card", "issue_commented", { interactionId: randomUUID() }],
    ["that is a message (control)", "issue_commented", {}]] as const) {
    it(`after a hand-back, a newer saved request ${name} ${name.includes("control") ? "starts the first message" : "does not start the first message"}`, async () => {
      const f = await stoppedPiStartup();
      const { commentId, wakeId, run } = await queuedOnce(f);
      await decide(f, { status: "in_progress" });
      expect(await dispatch(f, run.id)).toMatchObject({ outcome: "cancelled" });
      // No route saves the first of these with a message; the rows are written.
      const [later] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: PERSON, body: "Hello again?" }).returning();
      const { id: _id, ...saved } = (await wakeOf(f, wakeId))!, context = { issueId: f.issueId, wakeReason: reason, wakeCommentId: later!.id, wakeCommentIds: [later!.id] };
      await db.insert(agentWakeupRequests).values({ ...saved, reason, idempotencyKey: null, requestedAt: new Date(), payload: { issueId: f.issueId, commentId: later!.id,
        queuedCommentIds: [later!.id], executionWait: { reason: "issue_execution_same_name" }, _paperclipWakeContext: context, ...extra } });
      const [wake] = [(await wakeOf(f, wakeId))!];
      const answer = await db.transaction(tx => savedStopMessageMayStart(tx as unknown as typeof db, { companyId: f.companyId, issueId: f.issueId, wake }));
      expect(answer).toMatchObject(name.includes("control") ? { start: true } : { start: false, reason: "changed_since_hand_back" });
      expect(await commentRuns(f, commentId)).toHaveLength(1);
    });
  }

  // The first message's run fails before its turn, and the failure is settled for the second message, which keeps the
  // conversation (fresh-continuation-fallback.ts records that decision and marks the request; no provider session exists here,
  // so both rows are written). The conversation cannot be verified, so the second message waits for its owner's next one.
  describe("a second message, whose conversation could not be verified after the first message's run failed", () => {
    const texts = { second: "And send it today.", third: "Use the new template.", next: "Please continue." };
    async function settledForSecond() {
      const f = await stoppedPiStartup({ chat: true });
      const first = await savedWhileRepairing(f);
      const second = await comment(f, PERSON, texts.second);
      await completeSave(f);
      await passes(f);
      const [run, ...more] = await laterRuns(f);
      expect(more).toEqual([]);
      expect(run!.contextSnapshot?.wakeCommentIds).toEqual([first.commentId]);
      const finished = new Date();
      await db.update(heartbeatRuns).set({ status: "failed", errorCode: CAUSE, runtimeMode: "native", nativeIssueId: f.issueId, startedAt: finished, finishedAt: finished }).where(eq(heartbeatRuns.id, run!.id));
      await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: finished }).where(eq(agentWakeupRequests.id, run!.wakeupRequestId!));
      await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: run!.id, phase: "committed", attempt: 0, controllerGeneration: 0 });
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
      const [keep] = await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog", cause: CAUSE,
        ownerType: "system", status: "resolved", outcome: "restored", resolvedAt: finished, returnOwnerAgentId: f.agentId, fingerprint: `native-recovery:${run!.id}`,
        nextAction: "Continue with the saved message.", evidence: { runId: run!.id, continuationDelivery: "not_requested",
          freshContinuation: { schema: "paperclip.fresh-continuation.v1", sourceRunId: run!.id, delivery: "saved_input", session: "kept" } } }).returning();
      const wake = (await wakesOf(f)).find(row => row.payload?.commentId === second)!;
      const context = wake.payload!._paperclipWakeContext as Record<string, unknown>;
      await db.update(agentWakeupRequests).set({ payload: { ...wake.payload, _paperclipWakeContext: { ...context, previousRunId: run!.id,
        savedInputFreshContinuation: { schema: "paperclip.fresh-continuation.v1", sourceRunId: run!.id } } } }).where(eq(agentWakeupRequests.id, wake.id));
      const keepOf = async () => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, keep!.id)))[0]!;
      const notices = () => db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId), eq(issueComments.authorType, "system")));
      const later = async () => (await laterRuns(f)).filter(row => row.id !== run!.id);
      return { f, second, wakeId: wake.id, keepOf, notices, later };
    }

    it("it waits with one notice; the owner's next message lets it go first, in a new conversation", async () => {
      const { f, second, wakeId, keepOf, notices, later } = await settledForSecond();
      await passes(f);
      await callback(f);
      await passes(f);
      expect(await keepOf()).toMatchObject({ outcome: "blocked", evidence: { continuationInvalidatedReason: "saved_session_unverified" } });
      expect(await notices()).toHaveLength(1);
      expect(await taskOf(f)).toMatchObject({ status: "blocked" });
      expect(await later()).toEqual([]);

      const next = await comment(f, PERSON, texts.next);
      await heartbeatService(db).drainActiveRunExecutions();
      await passes(f);
      const [started, ...more] = await later();
      expect(more).toEqual([]);
      expect(started).toMatchObject({ status: "queued", wakeupRequestId: wakeId, contextSnapshot: { wakeCommentId: second, forceFreshSession: true,
        savedPersonDecision: { status: "todo", statusVersion: (await taskOf(f)).statusVersion } } });
      expect(started!.contextSnapshot!.wakeCommentIds).not.toContain(next);
      expect((await wakesOf(f)).find(row => row.payload?.commentId === next)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    });

    it("the owner's /new goes first, and the message stays saved", async () => {
      const { f, wakeId, later } = await settledForSecond();
      await passes(f);
      const reset = await comment(f, PERSON, "/new");
      await heartbeatService(db).drainActiveRunExecutions();
      await passes(f);
      expect((await later()).map(run => run.contextSnapshot?.wakeCommentIds)).toEqual([[reset]]);
      expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    });

    it("in a chat the person had blocked and wrote in again: the notice stays too, and their next message starts it", async () => {
      const { f, second, wakeId, keepOf, notices, later } = await settledForSecond();
      expect(await wakeOf(f, wakeId)).toMatchObject({ payload: { executionWait: { refusalKept: true } } });
      await decide(f, BLOCK);
      await comment(f, PERSON, texts.third);
      await heartbeatService(db).drainActiveRunExecutions();
      await passes(f);
      expect(await keepOf()).toMatchObject({ outcome: "blocked" });
      expect(await notices()).toHaveLength(1);
      expect(await later()).toEqual([]);

      await comment(f, PERSON, texts.next);
      await heartbeatService(db).drainActiveRunExecutions();
      await passes(f);
      expect((await later()).map(run => [run.wakeupRequestId, run.contextSnapshot?.wakeCommentId])).toEqual([[wakeId, second]]);
    });
  });

  for (const chat of [true, false]) it(`${chat ? "in a chat" : "on a task"}, the first message's run may not restore the saved conversation: both messages reach one new run, in a new conversation`, async () => {
    const f = await stoppedPiStartup({ chat });
    const first = await savedWhileRepairing(f);
    const second = await comment(f, PERSON, "And send it today.");
    await completeSave(f);
    await passes(f);
    const [queued, ...others] = await laterRuns(f);
    expect(others).toEqual([]);
    // In a chat the first message goes alone; on a task one run takes both.
    expect(queued!.contextSnapshot?.wakeCommentIds).toEqual(chat ? [first.commentId] : [first.commentId, second]);
    const run = await claimAndCheckOut(f, queued!);
    // What the executor writes when the sandbox may not restore the saved conversation (no Runner here).
    await db.update(heartbeatRuns).set({ status: "failed", runtimeMode: "native", nativeIssueId: f.issueId, finishedAt: new Date(),
      errorCode: "runner_harness_state_mismatch", error: "runner_harness_state_mismatch: backup_without_reusable_lease" }).where(eq(heartbeatRuns.id, run.id));
    await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: run.id, phase: "terminal_failure",
      attempt: 0, controllerGeneration: 0, recoveryState: "blocked", failureCode: "runner_harness_state_mismatch" });
    expect(await ensureFreshContinuation(db, { companyId: f.companyId, runId: run.id, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", delivery: chat ? "saved_input" : "recorded" });
    await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
    await callback(f);
    await passes(f);
    await callback(f);
    const [started, ...more] = (await laterRuns(f)).filter(row => row.id !== run.id);
    expect(more).toEqual([]);
    expect(started).toMatchObject({ status: "queued", contextSnapshot: { forceFreshSession: true, previousRunId: run.id, refusedBackupSourceRunId: run.id } });
    if (chat) expect(started).toMatchObject({ contextSnapshot: { wakeCommentId: second, savedPersonDecision: { status: "in_progress" } } });
    expect(started!.contextSnapshot!.wakeCommentIds).toEqual([first.commentId, second]);
    await expectRecordsKept(f, { [first.commentId]: "Only April, please.", [second]: "And send it today." });
  });

  it("a later finished run's release does not start the message before the stopped run's log is final", async () => {
    const f = await stoppedPiStartup();
    await db.update(heartbeatRuns).set({ logStore: "local_file", logRef: `${f.companyId}/${f.agentId}/${f.runId}.ndjson` }).where(eq(heartbeatRuns.id, f.runId));
    const { commentId, wakeId } = await savedWhileRepairing(f);
    await decide(f, { status: "in_progress" });
    const later = await laterFinishedRun(f);
    await completeSave(f);
    await passes(f);
    expect((await laterRuns(f)).filter(run => run.id !== later)).toEqual([]);
    expect(await wakeOf(f, wakeId)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    await db.update(heartbeatRuns).set({ logBytes: 0 }).where(eq(heartbeatRuns.id, f.runId));
    await passes(f);
    await callback(f);
    expect((await commentRuns(f, commentId)).map(run => run.status)).toEqual(["queued"]);
  });
});
