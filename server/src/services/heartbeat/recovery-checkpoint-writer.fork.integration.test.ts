// Fork: recovery may keep a verified checkpoint, never change the requester.
// Real PostgreSQL, authenticated HTTP, heartbeat, Runner and session publication.
import { randomUUID } from "node:crypto";
import { readFile, rename, writeFile } from "node:fs/promises";
import { and, eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import {
  agentTaskSessions, companies, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions,
  issues, nativeRunFinalizations, nativeRunnerCheckpoints,
} from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { findNativeSessionResumeRun } from "../native-runtime/native-session-resume.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { createHeartbeatRunState } from "./run-state.js";
import { issueService } from "../issues.js";
import { requestTaskRetry } from "../task-retry.js";
import { useRestartRecovery } from "../../__tests__/helpers/restart-recovery.js";

describeEmbeddedPostgres("restart recovery of a task with a kept native conversation", () => {
  const box = useRestartRecovery();
  const {
    drain, opens, runs, taskWakes, openBoard, occupySlot, taskDirectory,
    park, lostUpload,
  } = box;

  realProcessIt.each([...box.common.map(cause => ({ route: "detail", cause })),
    ...box.automatic.map(cause => ({ route: "held", cause }))])(
    "the $route continuation after $cause respects the current conversation", box.checkContinuation, 60_000);

  realProcessIt.each(["Retry", "recorded", "later work", "changed checkpoint", "wrong successor", "reset", "not kept"])(
    "uses the failed writer's own published checkpoint only for its authorized successor: %s", async mode => {
    const { db, companyId, agentId, owner, calls, heartbeat } = box.current();
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Check the ledger", status: "in_progress",
      priority: "medium", assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    await taskDirectory(issueId);
    // Fail the first provider turn and its ordinary status retry. Both runs
    // publish through the real executor. Never seed or edit a session field.
    await writeFile(calls + ".fail", "interrupt");
    await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId },
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" } });
    async function probe(phase: string) {
      const history = await runs(issueId);
      const actions = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
      console.info("HOLD264", JSON.stringify({ phase, statuses: history.map(r => r.status), actions: actions.map(a => ({
        kind: a.kind, status: a.status, cause: a.cause, owner: a.ownerType, outcome: a.outcome,
        latest: history.findIndex(r => r.id === a.evidence?.latestRunId), source: history.findIndex(r => r.id === a.evidence?.runId),
        hasRecoveryTask: a.recoveryIssueId != null,
      })) }));
    }
    await drain();
    await probe("first-drained");
    // This harness has no controller to consume the committed native status intent.
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await drain();
    await probe("second-drained");
    await rename(calls + ".fail", calls + ".ended");
    const initial = await runs(issueId);
    expect(initial).toHaveLength(2);
    const source = initial.at(-1)!;
    expect(source.status).toBe("failed");
    const sessionId = source.nativeSessionId;
    expect(sessionId).toBeTruthy();
    const thread = `thread-${sessionId}`;
    expect(source.runnerProfileJson?.sessionCheckpoint).toMatchObject({ sessionId: thread,
      identity: { runId: source.id, companyId, agentId, sessionId, issueId } });
    const state = createHeartbeatRunState(db);
    const pointer = () => state.getTaskSession(companyId, agentId, "paperclip_runner", issueId);
    expect(await pointer()).toMatchObject({ lastRunId: source.id, sessionParamsJson: { sessionId } });
    const before = await opens();
    expect(before).toEqual([`thread/start:${thread}`, `thread/resume:${thread}`]);
    // The local peer cannot lose a remote controller. Project just that failure
    // classification and its watchdog action on the already failed writer.
    await issueService(db).update(issueId, { companyGuard: companyId, actorUserId: owner, status: "in_progress" });
    await db.update(heartbeatRuns).set({ errorCode: "native_session_interrupted", error: "runner_remote_process_identity_unavailable" })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, source.id)));
    const release = await occupySlot();
    if (mode === "Retry") {
      const request = await requestTaskRetry({ db, companyId, issueId, actorId: owner, actorSource: "session", initiatedBy: "restart_recovery",
        observedRunId: source.id, idempotencyKey: `native-restart:${source.id}` });
      expect(request.accepted).toBe(true);
      await heartbeat.resumeTaskRetry(companyId, request.requestId!);
    } else {
      await probe("before-insert");
      const [action] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
        status: "active", ownerType: "board", returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation",
        fingerprint: `native-continuation:${source.id}`, nextAction: "Awaiting recovery", maxAttempts: 3,
        evidence: { runId: source.id, originalFailureCode: "native_session_interrupted" } }).returning();
      expect(await ensureFreshContinuation(db, { companyId, runId: source.id, trigger: "held_recovery" }))
        .toMatchObject({ kind: "continued", delivery: "recorded" });
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      if (mode === "not kept") await db.update(issueRecoveryActions).set({
        evidence: sql`${issueRecoveryActions.evidence} #- '{freshContinuation,session}'`,
      }).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, action!.id)));
    }
    if (mode === "wrong successor") await db.update(issueRecoveryActions).set({
      evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{continuationRunId}', to_jsonb(gen_random_uuid()))`,
    }).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
    if (mode === "changed checkpoint") await db.update(heartbeatRuns).set({
      runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{sessionCheckpoint,cursor}', '42'::jsonb)`,
    }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, source.id)));
    if (mode === "later work") await appendHeartbeatRunEvent(db, { companyId, agentId, runId: source.id,
      eventType: "turn.started", stream: "provider", level: "info", message: "Late provider work" });
    if (mode === "reset") await state.clearTaskSessions(companyId, agentId, { taskKey: issueId });
    await release();
    await drain();
    const completed = await runs(issueId);
    expect(completed).toHaveLength(3);
    const next = completed.at(-1)!;
    expect(next.status).toBe("succeeded");
    const turns = (await readFile(calls + ".turns", "utf8")).trim().split("\n");
    expect(turns).toHaveLength(3);
    if (mode === "Retry" || mode === "recorded") {
      expect.soft(next.nativeSessionId).toBe(sessionId);
      expect.soft((await opens()).slice(before.length)).toEqual([`thread/resume:${thread}`]);
      expect.soft(turns.slice(before.length)).toEqual([thread]);
      expect(await pointer()).toMatchObject({ lastRunId: next.id, sessionParamsJson: { sessionId } });
    } else {
      expect(next.nativeSessionId).not.toBe(sessionId);
      expect((await opens()).slice(before.length)).toEqual([`thread/start:thread-${next.nativeSessionId}`]);
    }
  }, 90_000);

  realProcessIt.each(["recorded", "waiting comment", "later Send", "foreign events", "provider started", "superseded writer", "late work",
    "writer changed", "late settlement", "controller checkpoint", "provider event", "reset", "pointer B",
    "no copy on another session", "unrelated pointer", "wrong session", "repeat recorded", "repeat waiting comment", "repeat with work",
    "four upload losses", "four then waiting comment", "provider delay waiting comment"])(
    "passes a refused Runner-stage upload only to the last committed writer: %s", async mode => {
    const { db, companyId, agentId, owner, commenter, calls, heartbeat } = box.current();
    const waiting = mode.endsWith("waiting comment") || mode === "later Send";
    const actor = waiting ? commenter : owner;
    const lost = await lostUpload(actor, mode.startsWith("four") ? 4 : mode.startsWith("repeat") ? 2 : 1);
    const previous = lost.prior;
    const f = { ...lost, commentId: randomUUID() };
    if (mode === "pointer B" || mode === "unrelated pointer") {
      const writer = mode === "unrelated pointer" ? (await db.insert(heartbeatRuns).values({ companyId, agentId,
        status: "succeeded", invocationSource: "automation" }).returning())[0]!.id : f.runId;
      await db.update(agentTaskSessions).set({ lastRunId: writer })
        .where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.id, lost.pointerId)));
    }
    // With no inherited copy the failed attempt has its own native id. It is
    // outside the previous session's search even without a recovery decision.
    if (mode === "no copy on another session") {
      const other = randomUUID();
      await db.update(heartbeatRuns).set({ nativeSessionId: other,
        runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson} - 'sessionCheckpoint',
          '{nativeExecutionInput,session,normalizedSessionId}', to_jsonb(${other}::text))`,
      }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, f.runId)));
    }
    const providerStarted = () => appendHeartbeatRunEvent(db, { companyId, agentId, runId: f.runId, eventType: "turn.started",
      stream: "provider", level: "info", message: "Provider work" });
    if (mode === "provider started") await providerStarted();
    if (mode === "foreign events") {
      const foreign = randomUUID();
      await db.insert(companies).values({ id: foreign, name: "Separate company", issuePrefix: `OT${foreign.slice(0, 8).toUpperCase()}` });
      // The event foreign keys are independent. A mismatched event may not
      // supply evidence for this run or give the other company a checkpoint.
      await db.insert(heartbeatRunEvents).values(["session.started", "turn.started", "item.completed"].map((eventType, index) => ({
        companyId: foreign, agentId, runId: f.runId, eventType, seq: 1_000_000 + index, stream: "provider",
        payload: { prpEvent: { turnId: "other-turn" } },
      })));
      expect(await findNativeSessionResumeRun(db, { companyId: foreign, agentId, issueId: f.issueId,
        normalizedSessionId: previous.nativeSessionId!, beforeCreatedAt: new Date() })).toBeNull();
    }
    if (waiting) {
      await db.insert(issueComments).values({ id: f.commentId, companyId, issueId: f.issueId, authorType: "user", authorUserId: actor,
        body: "The latest person input on this task." });
      await park(f);
    }
    const release = await occupySlot();
    let now = new Date(Date.now() + 8 * 60_000);
    if (mode === "four then waiting comment") now = new Date();
    if (mode === "provider delay waiting comment") {
      const ended = (await runs(f.issueId)).at(-1)!.finishedAt!;
      await db.update(nativeRunFinalizations).set({ failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb)
        || '{"transferRetryAfterMs":93000}'::jsonb` }).where(eq(nativeRunFinalizations.runId, f.runId));
      const wait = await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused", now: ended });
      now = new Date(ended.getTime() + 93_000);
      expect(wait).toEqual({ kind: "backoff", retryAt: now });
    }
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused", now }))
      .toMatchObject({ kind: "continued", delivery: waiting ? "saved_input" : "recorded" });
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    if (waiting) await drain();
    const carrier = (await runs(f.issueId)).at(-1)!;
    expect(carrier.status).toBe("queued");
    if (mode !== "provider started") expect(carrier.contextSnapshot?.forceFreshSession).not.toBe(true);
    if (mode === "later Send") {
      const browser = await openBoard(commenter);
      const sent = await browser.post(`/api/issues/${f.issueId}/comments`).send({ body: "A separate later instruction." }).expect(201);
      await waitForCondition("later Send after the saved carrier", async () =>
        (await taskWakes(f.issueId)).some(w => w.payload?.commentId === sent.body.id));
    }
    if (mode === "late work") await providerStarted();
    if (mode === "repeat with work") await appendHeartbeatRunEvent(db, { companyId, agentId, runId: lost.earlier,
      eventType: "turn.started", stream: "provider", level: "info", message: "Work on the intervening run" });
    if (mode === "controller checkpoint") await db.insert(nativeRunnerCheckpoints).values({ companyId, issueId: f.issueId,
      runId: f.runId, part: "header", material: { sessionId: previous.nativeSessionId } });
    if (mode === "provider event") await appendHeartbeatRunEvent(db, { companyId, agentId, runId: f.runId,
      eventType: "session.resumed", stream: "provider", level: "info", message: "Provider session was opened" });
    if (mode === "wrong session") await db.update(agentTaskSessions).set({
      sessionParamsJson: sql`${agentTaskSessions.sessionParamsJson} || jsonb_build_object('sessionId', gen_random_uuid())`,
    }).where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.id, lost.pointerId)));
    if (mode === "writer changed") await appendHeartbeatRunEvent(db, { companyId, agentId, runId: previous.id, eventType: "turn.started",
      stream: "provider", level: "info", message: "The earlier writer ran another turn" });
    if (mode === "late settlement") await db.update(heartbeatRuns).set({
      resultJson: sql`${heartbeatRuns.resultJson} || '{"executionRecovery":{"providerWorkStarted":true}}'::jsonb`,
    }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, f.runId)));
    if (mode === "reset") await createHeartbeatRunState(db).clearTaskSessions(companyId, agentId, { taskKey: f.issueId });
    if (mode === "superseded writer") await db.update(heartbeatRuns).set({
      resultJson: sql`${heartbeatRuns.resultJson} || jsonb_build_object('freshContinuationSupersededAt', clock_timestamp())`,
    }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, previous.id)));
    const selected = await findNativeSessionResumeRun(db, { companyId, agentId, issueId: f.issueId, normalizedSessionId: previous.nativeSessionId!,
      currentRunId: carrier.id, beforeCreatedAt: carrier.createdAt });
    const keep = ["waiting comment", "recorded", "foreign events", "pointer B", "no copy on another session", "repeat recorded", "repeat waiting comment",
      "four upload losses", "four then waiting comment", "provider delay waiting comment"].includes(mode);
    expect.soft(selected?.id).toBe(keep ? previous.id : f.runId);
    await release();
    await drain();
    const next = (await runs(f.issueId)).at(-1)!;
    if (waiting) {
      if (keep) expect(next.contextSnapshot?.wakeCommentIds).toEqual([f.commentId]);
      const received = await db.select({ run: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
        sql`position('The latest person input' in ${heartbeatRunEvents.payload}::text) > 0`));
      expect(received).toEqual([{ run: carrier.id }]);
    }
    if (!keep) {
      expect(next.nativeSessionId).not.toBe(previous.nativeSessionId);
      return;
    }
    expect.soft(next).toMatchObject({ id: carrier.id, status: "succeeded", nativeSessionId: previous.nativeSessionId, responsibleUserId: actor });
    expect((await readFile(calls + ".turns", "utf8")).trim().split("\n")).toEqual([
      `thread-${previous.nativeSessionId}`, `thread-${previous.nativeSessionId}`,
    ]);
    expect(await opens()).toEqual([`thread/start:thread-${previous.nativeSessionId}`, `thread/resume:thread-${previous.nativeSessionId}`]);
  }, 60_000);
});
