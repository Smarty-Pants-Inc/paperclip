// Fork: recovery may keep a verified checkpoint, never change the requester.
// Real PostgreSQL, authenticated HTTP, heartbeat, Runner and session publication.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import request from "supertest";
import { expect } from "vitest";
import { agents, agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { agentService } from "../agents.js";
import { aiConnectionService } from "../ai-connections.js";
import { boardAuthService } from "../board-auth.js";
import { findAutomaticSteeringHead } from "../../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { ensureFreshContinuation, nativeSessionUntouchedBySourceRun } from "../fresh-continuation-fallback.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "../recovery/ownership-invariant-report.js";
import { applyOwnershipReportBackstops } from "../native-runtime/native-finalization-reconciler.js";
import { preTurnFailure } from "../native-runtime/pre-turn-session.js";
import { issueService } from "../issues.js";
import { AgentDirectoryPreparationDeferral } from "./agent-directory-busy.js";
import { AgentDirectoryOperationBusyError } from "../agent-directory-working-copies.js";
import { useRestartRecovery } from "../../__tests__/helpers/restart-recovery.js";

describeEmbeddedPostgres("restart recovery of a task with a kept native conversation", () => {
  const box = useRestartRecovery();
  const {
    drain, opens, runs, wakeWhere, taskWakes, openBoard, occupySlot,
    settlePrelaunchFailure, lostUpload,
  } = box;

  const press = async (route: string, browser: Awaited<ReturnType<typeof openBoard>>, issueId: string, runId: string) => {
    const { agentId } = box.current();
    const release = await occupySlot();
    if (route === "task") await browser.post(`/api/issues/${issueId}/retry`)
      .send({ idempotencyKey: randomUUID(), observedRunId: runId }).expect(202);
    else await browser.post(`/api/agents/${agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual",
      reason: "retry_failed_run", failedRunId: runId, payload: { issueId }, idempotencyKey: randomUUID() }).expect(202);
    const queued = (await runs(issueId)).at(-1)!;
    expect(queued.status).toBe("queued");
    await release();
    return queued;
  };
  const waitForDirectory = () => {
    box.beforeSelection = undefined;
    throw new AgentDirectoryPreparationDeferral(new AgentDirectoryOperationBusyError());
  };
  const promote = async (issueId: string) => {
    const scheduled = (await runs(issueId)).at(-1)!;
    expect(scheduled.status).toBe("scheduled_retry");
    await box.current().heartbeat.promoteDueScheduledRetries(new Date(scheduled.scheduledRetryAt!.getTime() + 1));
    await drain();
  };

  realProcessIt.each(["task", "detail"].flatMap(route => ["directory", "startup Stop", "directory with late work"].map(reason => ({ route, reason }))))(
    "a $route Retry looks past a proved cancellation before the failed start: $reason", async ({ route, reason }) => {
      const { db, companyId, agentId, heartbeat, owner } = box.current();
      const issueId = randomUUID();
      await db.insert(issues).values({ id: issueId, companyId, title: "Check the ledger", status: "in_progress",
        assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
      await box.taskDirectory(issueId);
      const open = async () => {
        await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", manualUserWake: true, reason: "manual",
          requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, taskId: issueId } });
        await drain();
      };
      await open();
      await issueService(db).update(issueId, { companyGuard: companyId, actorUserId: owner, status: "in_progress" });
      const browser = await openBoard(owner, true);
      if (reason !== "startup Stop") box.beforeSelection = waitForDirectory;
      else box.afterClaim = async id => {
        box.afterClaim = undefined;
        await browser.post(`/api/heartbeat-runs/${id}/cancel`).send({}).expect(200);
      };
      await open();
      const [writer, stopped] = await runs(issueId);
      expect(stopped).toMatchObject({ status: "cancelled", startedAt: expect.any(Date) });
      box.prelaunchFailure = "upload";
      if (reason !== "startup Stop") await promote(issueId);
      else await open();
      box.prelaunchFailure = null;
      const failed = (await runs(issueId)).at(-1)!;
      expect(failed).toMatchObject({ status: "failed", errorCode: "native_session_interrupted" });
      await settlePrelaunchFailure(issueId, failed.id);
      await press(route, browser, issueId, failed.id);
      if (reason === "directory with late work") await appendHeartbeatRunEvent(db, { companyId, agentId, runId: stopped!.id,
        eventType: "turn.accepted", stream: "provider", level: "info", message: "A late acceptance contradicts the wait." });
      await drain();
      const next = (await runs(issueId)).at(-1)!;
      if (reason === "directory with late work") {
        expect(next).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
        expect(await opens()).toHaveLength(1);
        return;
      }
      expect(next).toMatchObject({ status: "succeeded", nativeSessionId: writer!.nativeSessionId });
      expect((await opens()).slice(1)).toEqual([`thread/resume:thread-${writer!.nativeSessionId}`]);
    }, 90_000);

  /** The agent gets a second account of the company's. Returns the way back to the first. */
  const useAnotherAccount = async () => {
    const { db, companyId, agentId, owner } = box.current();
    const [agent] = await db.select().from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    const grant = await aiConnectionService(db).save(companyId, owner, { provider: "openai", method: "api_key", ownership: "shared",
      name: "Second company key", apiKey: "fixture-second", agentIds: [], allAgents: true }, `second-${agentId}`);
    await agentService(db).update(agentId, { runtimeConfig: { ...agent!.runtimeConfig, aiConnection: { provider: "openai", method: "api_key", mode: "shared", ...grant } } });
    return () => agentService(db).update(agentId, { runtimeConfig: agent!.runtimeConfig });
  };

  // "account restored": the first try found another account and was to begin a new conversation. The next one finds the first account again.
  realProcessIt.each(["task", "detail"].flatMap(route => ["setup", "directory"].flatMap(reason =>
    ["late turn", "another author", "unchanged", "another account", "account restored", "account restored, late turn", "account restored, another author"]
      .map(change => ({ route, reason, change })))))(
    "the replacement of a $route Retry after $reason checks the whole interval: $change", async ({ route, reason, change }) => {
      const { db, companyId, agentId, owner, commenter } = box.current();
      const { issueId, runId, prior } = await lostUpload(owner, 1, true);
      const browser = await openBoard(owner, true);
      const queued = await press(route, browser, issueId, runId);
      box.checkRetryWriter(queued, prior);
      const note = "Check the cedar ledger.", goesOn = change === "unchanged" || change === "account restored";
      const restore = change.includes("account") ? await useAnotherAccount() : null;
      box.beforeSelection = async id => {
        box.beforeSelection = undefined;
        if (id !== queued.id) throw new Error("Unexpected first receiver");
        if (change !== "another account") await restore?.();
        if (change.endsWith("late turn")) await appendHeartbeatRunEvent(db, { companyId, agentId, runId,
          eventType: "turn.accepted", stream: "provider", level: "info", message: "The earlier opening was accepted." });
        if (change.endsWith("another author")) await issueService(db).addComment(issueId, note, { userId: commenter }, { authorType: "user" });
        if (reason === "directory") waitForDirectory();
        throw new Error("The workspace could not be prepared");
      };
      await drain();
      if (reason === "directory") await promote(issueId);
      else await drain();
      const history = await runs(issueId);
      expect(history).toHaveLength(4);
      const [receiver, next] = history.slice(2);
      expect(receiver).toMatchObject({ id: queued.id, status: reason === "directory" ? "cancelled" : "failed" });
      if (change.endsWith("late turn")) {
        expect(next).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
        expect(await opens()).toHaveLength(1);
      } else {
        expect(next?.status, next?.error ?? "the next try").toBe("succeeded");
        expect(next!.nativeSessionId === prior.nativeSessionId).toBe(goesOn);
        expect((await opens()).slice(1)).toEqual([`${goesOn ? "thread/resume" : "thread/start"}:thread-${next!.nativeSessionId}`]);
        if (change.endsWith("another author")) expect(await db.select({ run: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
          eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
          sql`position(${note} in ${heartbeatRunEvents.payload}::text) > 0`))).toEqual([{ run: next!.id }]);
      }
    }, 90_000);

  realProcessIt("a directory Retry sees a late turn even after the replacement claims the task", async () => {
    const { db, companyId, agentId, owner } = box.current();
    const { issueId, runId } = await lostUpload(owner, 1, true);
    const queued = await press("task", await openBoard(owner, true), issueId, runId);
    box.beforeSelection = waitForDirectory;
    await drain();
    const scheduled = (await runs(issueId)).at(-1)!;
    expect.soft(scheduled).toMatchObject({ retryOfRunId: queued.id, scheduledRetryReason: "agent_directory_busy",
      contextSnapshot: { executionRetryAccounting: { agentDirectoryWaits: 1, failureRetries: 0 } } });
    let pinAtClaim: unknown;
    box.afterClaim = async id => {
      if (id !== scheduled.id) return;
      box.afterClaim = undefined;
      pinAtClaim = (await runs(issueId)).find(run => run.id === id)?.contextSnapshot?.preTurnRetrySession;
      await appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType: "turn.accepted",
        stream: "provider", level: "info", message: "The earlier opening was accepted." });
    };
    await promote(issueId);
    expect.soft(pinAtClaim).toMatchObject({ receivingRunId: scheduled.id, failedStartId: runId, personRetry: true });
    expect((await runs(issueId)).at(-1)).toMatchObject({ id: scheduled.id, status: "failed", errorCode: "native_checkpoint_resume_refused" });
    expect(await opens()).toHaveLength(1);
  }, 90_000);

  // The server then prepares this same run again. What it had decided for the other account does not bind it.
  realProcessIt.each(["task", "detail"])("a %s Retry goes on in the saved conversation when the first account is back before its launch", async route => {
    const { db, companyId, agentId, owner } = box.current();
    // A changed environment of the agent is what makes the server prepare a run again. Its account alone would count from the next message.
    const [{ adapterConfig }] = await db.select().from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId))) as [typeof agents.$inferSelect];
    const ledger = (value: string) => agentService(db).update(agentId, { adapterConfig: { ...adapterConfig, env: { LEDGER: { type: "plain", value } } } });
    await ledger("march");
    const { issueId, runId, prior } = await lostUpload(owner, 1, true);
    const queued = await press(route, await openBoard(owner, true), issueId, runId);
    const restore = await useAnotherAccount();
    await ledger("april");
    box.beforeSelection = async () => {
      box.beforeSelection = undefined;
      await restore();
      await ledger("march");
    };
    await drain();
    await drain();
    const history = await runs(issueId);
    expect(history).toHaveLength(3);
    expect(history.at(-1)).toMatchObject({ id: queued.id, status: "succeeded", nativeSessionId: prior.nativeSessionId, resultJson: { configurationSupersession: { attempt: 1 } } });
    expect((await opens()).slice(1)).toEqual([`thread/resume:thread-${prior.nativeSessionId}`]);
  }, 90_000);

  realProcessIt.each([...box.common, ...box.taskControls].map(cause => ({ route: "task", cause })))(
    "the $route continuation after $cause respects the current conversation", box.checkContinuation, 60_000);

  realProcessIt.each(["task", "detail"].flatMap(route => ["pre-turn", "pre-turn B note", "pinned", "pin missing", "receipt changed", "A note", "B note", "turn accepted"].map(mode => ({ route, mode }))))(
    "a $route Retry interrupted at handover before selection: $mode", async ({ route, mode }) => {
    const { db, companyId, agentId, owner, commenter, heartbeat } = box.current();
    const { issueId, runId, prior } = await lostUpload(owner, 1, true);
    const body = "Read the elm ledger.";
    if (mode.endsWith("note")) await issueService(db).addComment(issueId, body,
      { userId: mode === "A note" ? owner : commenter }, { authorType: "user" });
    if (!mode.startsWith("pre-turn")) {
      // An older failed download has no before-turn receipt. This must
      // exercise the forced-reset path, not the broader pre-turn path.
      await db.update(heartbeatRuns).set({ error: "Boat signed download failed",
        runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'failedBeforeProviderTurn'` })
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
      await db.update(nativeRunFinalizations).set({ failureDetail: sql`${nativeRunFinalizations.failureDetail} - 'beforeFirstTurn'` })
        .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
      expect(await preTurnFailure(db, { companyId, runId })).toBeNull();
    }
    const browser = await openBoard(owner, true);
    const release = await occupySlot();
    if (route === "task") await browser.post(`/api/issues/${issueId}/retry`)
      .send({ idempotencyKey: randomUUID(), observedRunId: runId }).expect(202);
    else await browser.post(`/api/agents/${agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual",
      reason: "retry_failed_run", failedRunId: runId, payload: { issueId }, idempotencyKey: randomUUID() }).expect(202);
    const retry = (await runs(issueId)).at(-1)!;
    expect(retry).toMatchObject({ status: "queued", nativeSessionId: null });
    box.checkRetryWriter(retry, prior);
    expect(retry.contextSnapshot?.forceFreshSession === true).toBe(!mode.startsWith("pre-turn"));
    // Lose the claim before any session selection.
    const stamp = new Date();
    await db.update(heartbeatRuns).set({ status: "failed", runtimeMode: "native", nativeIssueId: issueId,
      nativePhase: "terminal_failure", startedAt: stamp, finishedAt: stamp,
      errorCode: "native_warm_owner_handover_timeout", error: "native_warm_owner_handover_timeout",
      ...(mode === "pin missing" ? { runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'personRetryCheckpoint'` } : {}),
    }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, retry.id)));
    await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: stamp,
      ...(mode === "receipt changed" ? { requestedByActorId: commenter } : {}),
    }).where(wakeWhere(retry.wakeupRequestId!));
    await db.insert(nativeRunFinalizations).values({ runId: retry.id, companyId, issueId, phase: "terminal_failure",
      failureCode: "native_warm_owner_handover_timeout", recoveryState: "blocked" });
    await settlePrelaunchFailure(issueId, retry.id);
    if (mode === "turn accepted") {
      const source = { companyId, runId: retry.id };
      expect(await nativeSessionUntouchedBySourceRun(db, source)).toBe(true);
      await appendHeartbeatRunEvent(db, { ...source, agentId, eventType: "turn.accepted", stream: "provider",
        level: "info", message: "An accepted turn arrived before the handover settled." });
      expect(await preTurnFailure(db, source)).toBeNull();
      expect(await nativeSessionUntouchedBySourceRun(db, source)).toBe(false);
    }
    expect(await ensureFreshContinuation(db, { companyId, runId: retry.id, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await release();
    await drain();
    const history = await runs(issueId);
    expect(history).toHaveLength(4);
    const next = history.at(-1)!;
    expect(next.status).toBe("succeeded");
    if (mode.endsWith("note")) {
      const sent = await db.select({ run: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
        sql`position(${body} in ${heartbeatRunEvents.payload}::text) > 0`));
      expect(sent).toEqual([{ run: next.id }]);
    }
    const kept = mode === "pinned" || mode === "pre-turn" || mode === "A note";
    expect.soft(next.nativeSessionId === prior.nativeSessionId).toBe(kept);
    expect((await opens()).slice(1)).toEqual([`${kept ? "thread/resume" : "thread/start"}:thread-${next.nativeSessionId}`]);
  }, 60_000);

  realProcessIt.each(["task", "detail"].flatMap(route => ["before press", "before claim", "started"].map(order => ({ route, order }))))(
    "a $route Retry crosses only an unstarted cancellation: $order", async ({ route, order }) => {
    const { db, companyId, agentId, owner } = box.current();
    const { issueId, runId, prior } = await lostUpload(owner, 1, true);
    const browser = await openBoard(owner, true);
    const release = await occupySlot();
    const cancel = () => db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "cancelled",
      invocationSource: "automation", contextSnapshot: { issueId }, finishedAt: new Date(),
      errorCode: order === "before press" ? "issue_closed_before_start" : "issue_dependencies_blocked",
      startedAt: order === "started" ? new Date() : null });
    if (order === "before press") await cancel();
    if (route === "task") await browser.post(`/api/issues/${issueId}/retry`)
      .send({ idempotencyKey: randomUUID(), observedRunId: runId }).expect(202);
    else await browser.post(`/api/agents/${agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual",
      reason: "retry_failed_run", failedRunId: runId, payload: { issueId }, idempotencyKey: randomUUID() }).expect(202);
    const queued = (await runs(issueId)).at(-1)!;
    expect(queued.status).toBe("queued");
    if (order !== "before press") await cancel();
    await release();
    await drain();
    const next = (await runs(issueId)).find(run => run.id === queued.id)!;
    if (order === "started") {
      expect(next).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
      expect(await opens()).toHaveLength(1);
    } else {
      expect(next).toMatchObject({ status: "succeeded", nativeSessionId: prior.nativeSessionId });
      expect((await opens()).slice(1)).toEqual([`thread/resume:thread-${prior.nativeSessionId}`]);
      box.checkRetryWriter(queued, prior);
    }
  }, 60_000);

  realProcessIt.each(["task", "detail"].flatMap(route => ["B then A", "A only", "B before claim", "B after claim", "B with wake", "B answer", "B before failure"].map(order => ({ route, order })))
    // A run-detail Retry names its failed run, so B's message waits for its own run (the case below).
    .filter(({ route, order }) => route === "task" || order !== "B then A"))(
    "a queued manual $route Retry checks the authors on its shared account: $order", async ({ route, order }) => {
    const { db, companyId, agentId, owner, commenter, grantId, heartbeat } = box.current();
    const text = "Check the cedar ledger.";
    const { issueId, runId, prior } = await lostUpload(owner, 1, true, false, order === "B before failure" ? text : undefined);
    const browser = await openBoard(owner, true);
    const release = await occupySlot();
    if (route === "task") await browser.post(`/api/issues/${issueId}/retry`)
      .send({ idempotencyKey: randomUUID(), observedRunId: runId }).expect(202);
    else await browser.post(`/api/agents/${agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual",
      reason: "retry_failed_run", failedRunId: runId, payload: { issueId }, idempotencyKey: randomUUID() }).expect(202);
    const queued = (await runs(issueId)).at(-1)!;
    expect(queued.status).toBe("queued");
    box.checkRetryWriter(queued, prior);
    let later: string | undefined;
    const separate = order === "B before claim" || order === "B after claim" || order === "B with wake";
    if (separate) {
      const write = async () => {
        later = (await issueService(db).addComment(issueId, text, { userId: commenter }, { authorType: "user" })).id;
        if (order !== "B with wake") return; // Crash after comment commit, before the wake.
        await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
          requestedByActorType: "user", requestedByActorId: commenter, payload: { issueId, commentId: later, mutation: "comment" },
          contextSnapshot: { issueId, taskId: issueId, commentId: later, wakeCommentId: later, source: "issue.comment", wakeReason: "issue_commented" } });
        const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
        const [active] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, queued.id));
        expect(await findAutomaticSteeringHead(db, task!, active!, false)).toBeNull();
      };
      if (order === "B before claim") await write();
      else box.afterClaim = async id => { if (id === queued.id) await write(); };
    } else if (order === "B answer") {
      const cards = (await import("../issue-thread-interactions.js")).issueThreadInteractionService(db);
      const issue = { companyId, id: issueId };
      const card = await cards.create(issue, { kind: "ask_user_questions", continuationPolicy: "wake_assignee",
        payload: { version: 1, questions: [{ id: "report", prompt: "Which month?", selectionMode: "single", required: true,
          options: [{ id: "may", label: "May" }, { id: "june", label: "June" }] }] } }, { agentId });
      await cards.answerQuestions(issue, card.id, { answers: [{ questionId: "report", optionIds: ["may"] }] }, { userId: commenter });
    } else if (order !== "B before failure") {
      const send = async (client: typeof browser, body: string) => {
        const message = await client.post(`/api/issues/${issueId}/comments`).send({ body }).expect(201);
        await waitForCondition("comment joined the manual Retry", async () => (await taskWakes(issueId))
          .some(w => w.payload?.commentId === message.body.id && w.runId === queued.id));
      };
      if (order === "B then A") {
        const { token } = await boardAuthService(db).createNamedBoardApiKey({ companyId, userId: commenter, name: "Comment" });
        await send(request.agent(box.api!).set("Origin", "http://127.0.0.1:3100").set("Authorization", `Bearer ${token}`), text);
      }
      await send(browser, order === "A only" ? text : "Check the pine ledger too.");
      await heartbeat.drainActiveRunExecutions();
    }
    await release();
    await drain();
    const next = (await runs(issueId)).find(run => run.id === queued.id)!;
    expect(next).toMatchObject({ id: queued.id, status: "succeeded", responsibleUserId: owner,
      contextSnapshot: { aiConnection: { grantId } } });
    let receiver = queued.id;
    if (separate) {
      expect(later).toBeTruthy();
      // Run the missing-wake repair past its grace, twice. Only B's run should receive B's text.
      for (const pass of [1, 2]) {
        const report = await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), now: new Date(Date.now() + pass * 31_000) });
        await applyOwnershipReportBackstops(db, report);
        await heartbeat.resumeDeferredExecutionReceipts({ companyId });
        await drain();
      }
      const own = (await runs(issueId)).at(-1)!;
      expect(own).toMatchObject({ status: "succeeded", responsibleUserId: commenter, contextSnapshot: { wakeCommentIds: [later],
        aiConnection: { grantId, sessionIdentity: expect.stringContaining(`${grantId}:${commenter}:`) } } });
      receiver = own.id;
    }
    if (order !== "B answer") {
      const submissions = await db.select({ run: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
        sql`position(${text} in ${heartbeatRunEvents.payload}::text) > 0`));
      expect(submissions).toEqual([{ run: receiver }]);
    }
    // An unqueued note predating the first loss is ordinary task history.
    const keep = order === "A only" || order === "B before failure";
    expect(next.nativeSessionId === prior.nativeSessionId).toBe(keep);
    expect((await opens()).slice(1)).toEqual([`${keep ? "thread/resume" : "thread/start"}:thread-${next.nativeSessionId}`,
      ...(later ? [`thread/resume:thread-${next.nativeSessionId}`] : [])]);
  }, 60_000);

  realProcessIt("another person's message waits behind a queued detail Retry and starts a run of its own", async () => {
    const { db, companyId, agentId, owner, commenter } = box.current();
    const { issueId, runId } = await lostUpload(owner, 1, true);
    const browser = await openBoard(owner, true), release = await occupySlot();
    await browser.post(`/api/agents/${agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual",
      reason: "retry_failed_run", failedRunId: runId, payload: { issueId }, idempotencyKey: randomUUID() }).expect(202);
    const queued = (await runs(issueId)).at(-1)!;
    const { token } = await boardAuthService(db).createNamedBoardApiKey({ companyId, userId: commenter, name: "Comment" });
    const text = "Check the cedar ledger.";
    const theirs = await request.agent(box.api!).set("Origin", "http://127.0.0.1:3100").set("Authorization", `Bearer ${token}`)
      .post(`/api/issues/${issueId}/comments`).send({ body: text }).expect(201);
    await waitForCondition("the message waits for its own run", async () => (await taskWakes(issueId))
      .some(w => w.payload?.commentId === theirs.body.id && w.status === "deferred_issue_execution"));
    const own = await browser.post(`/api/issues/${issueId}/comments`).send({ body: "Check the pine ledger too." }).expect(201);
    await waitForCondition("the Retry's own person joins it", async () => (await taskWakes(issueId))
      .some(w => w.payload?.commentId === own.body.id && w.runId === queued.id));
    await release();
    await waitForCondition("the message's own run ends", async () => {
      await drain();
      return (await runs(issueId)).some(run => run.contextSnapshot?.wakeCommentId === theirs.body.id && run.status === "succeeded");
    });
    const all = await runs(issueId), last = all.at(-1)!;
    expect(all.find(run => run.id === queued.id)).toMatchObject({ status: "succeeded", responsibleUserId: owner });
    expect(last).toMatchObject({ responsibleUserId: commenter, contextSnapshot: { wakeCommentIds: [theirs.body.id] } });
    expect(await db.select({ run: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
      sql`position(${text} in ${heartbeatRunEvents.payload}::text) > 0`))).toEqual([{ run: last.id }]);
  }, 60_000);
});
