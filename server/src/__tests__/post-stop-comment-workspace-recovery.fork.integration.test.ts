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
import { tmpdir } from "node:os";
import path from "node:path";
import { and, asc, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments,
  issueRecoveryActions, issues, nativeRunFinalizations, workspaceOperations } from "@paperclipai/db";
import { remoteWorkspaceAuthoritySchema, remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { waitForReal } from "./helpers/deferred-execution-receipt-harness.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { persistActivity } from "../services/activity-log.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { issueService } from "../services/issues.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { preserveCancelledNativeWorkspaces } from "../services/native-runtime/native-failed-workspace-recovery.js";
import { getRunLogStore } from "../services/run-log-store.js";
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
  beforeAll(async () => {
    // Run logs of this suite go to a temporary directory (the local log store reads it once, on first use).
    runLogs = await mkdtemp(path.join(tmpdir(), "post-stop-run-logs-"));
    process.env.RUN_LOG_BASE_PATH = runLogs;
    database = await startEmbeddedPostgresTestDatabase("post-stop-comment-");
    db = createDb(database.connectionString);
    // Runs are created and stay queued: there is no Runner here. A queued run is the start this suite checks.
    closeProcessRunAdmission();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => {
    await heartbeatService(db).drainActiveRunExecutions();
    await db.transaction(async tx => {
      await tx.execute(sql`set local client_min_messages = warning`);
      await tx.execute(sql`truncate companies cascade`);
    });
  });
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
    if (runLogs) await rm(runLogs, { recursive: true, force: true });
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
  async function stoppedPiStartup() {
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
    await db.insert(issues).values({ id: issueId, companyId, title: "Monthly report", status: "in_progress", assigneeAgentId: agentId });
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
    // The executor's terminal failure path: the task is blocked under that hold, with its status receipt.
    const blocked = await issueService(db).update(issueId, { status: "blocked" });
    await db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence,
      nativeFailureBlock: { runId, statusVersion: blocked!.statusVersion } } }).where(eq(issueRecoveryActions.id, hold!.id));
    await persistActivity(db, { companyId, actorType: "system", actorId: "execution-recovery", action: "issue.updated",
      entityType: "issue", entityId: issueId, runId,
      details: { status: "blocked", previousStatus: "in_progress", reason: CAUSE, unblockOwner: "board" } });
    // The recovery worker adopts the save.
    const source = { companyId, issueId, runId, actionId: hold!.id };
    await adoptSystemRecovery(db, source);
    return { companyId, agentId, issueId, runId, leaseId, workspaceId, holdId: hold!.id, source, inputId: input!.id,
      pressedAt, run: (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!, lease: lease! };
  }
  type Stopped = Awaited<ReturnType<typeof stoppedPiStartup>>;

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
    const response = await app(userId).post(`/api/issues/${f.issueId}/comments`).send({ body }).expect(201);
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
  async function completeSave(f: Stopped) {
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
    await callback(f);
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
      payload: { executionWait: { reason: "workspace_repair_required", recoveryActionId: f.holdId } } });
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
    const handle = await store.begin({ companyId: f.companyId, agentId: f.agentId, runId: f.runId, newRun: true });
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
    // Its native log was opened in object storage and its byte count is not recorded; this server has no object storage.
    await db.update(heartbeatRuns).set({ logStore: "s3_segments", logRef: `${f.companyId}/${f.agentId}/${f.runId}` })
      .where(eq(heartbeatRuns.id, f.runId));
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
});
