// test-budget:allow-standalone-db: fork-only real-Postgres cases kept out of the upstream suites so upstream syncs merge cleanly
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agentTaskSessions, agents, authUsers, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { and } from "drizzle-orm";
import { agentWakeupRequests } from "@paperclipai/db";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "./execution-recovery-resolution.js";
import { ensureFreshContinuation, resetBacklogContinuationPacingForTests } from "./fresh-continuation-fallback.js";
import { heartbeatService } from "./heartbeat.js";
import { queuedCommentIdsFromRunContext, withQueuedCommentIdsInRunContext, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

/**
 * A continuation that keeps the task's Pi session continues ONE person's conversation: another person's queued text must never enter it. It still
 * reaches the agent, in a new session. Real Postgres, the real recovery delivery and wake admission; no Runner process runs.
 */
suite("a kept Pi session never receives another person's text", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", alice = "", bob = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-kept-session-mixed-authors-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); alice = randomUUID(); bob = randomUUID();
    await db.insert(authUsers).values([alice, bob].map(id => ({ id, name: id === alice ? "Alice" : "Bob", email: `${id}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() })));
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "KMA", requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: alice });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle", adapterType: "paperclip_runner", adapterConfig: {},
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);

  afterEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await heartbeatService(db).drainActiveRunExecutions();
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, agent_task_sessions, chat_conversations, issue_approvals, approvals,
      issue_thread_interactions, activity_log, agent_wakeup_requests, environment_leases, execution_workspaces, heartbeat_runs, issue_comments, issues cascade`);
  });
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** A comment on the task by `author`. */
  async function comment(issueId: string, author: string, body: string) {
    const [row] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: author, body }).returning();
    return row!.id;
  }

  /**
   * alice's Pi run that ended on a transient failure (the way staging leaves it: its own sealed checkpoint, the task's saved session pointing at it), owing the
   * queued messages `queued` to the agent, and the board recovery action that restores it.
   */
  async function failedPiRun(queued: (issueId: string) => Promise<string[]>, running?: () => string) {
    const issueId = randomUUID(), sessionId = randomUUID();
    const finishedAt = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Ship the release notes", status: "blocked", assigneeAgentId: agentId, statusVersion: 4,
      blockedTransitionAt: finishedAt });
    const owed = await queued(issueId);
    // A run that was running while its messages were written ends here as the failure; its issue lock goes with it.
    const runId = running?.() ?? randomUUID();
    // The failure blocks the task; its hold records the status version that block has (each status change moves the version).
    if (running) await db.update(issues).set({ status: "blocked", blockedTransitionAt: finishedAt, executionRunId: null, executionAgentNameKey: null,
      executionLockedAt: null }).where(eq(issues.id, issueId));
    const [{ statusVersion }] = await db.select({ statusVersion: issues.statusVersion }).from(issues).where(eq(issues.id, issueId)) as [{ statusVersion: number }];
    const failed = { id: runId, companyId, agentId, invocationSource: "assignment", issueId, nativeIssueId: issueId, runtimeMode: "native",
      driverKind: "pi_rpc", nativeSessionId: sessionId, status: "failed", errorCode: "native_session_interrupted",
      error: "runner_ingress_auth_failed: Runner ingress did not complete PRP authentication",
      startedAt: new Date(finishedAt.getTime() - 10 * 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 11 * 60_000), responsibleUserId: alice,
      nativePhase: "terminal_failure", contextSnapshot: withQueuedCommentIdsInRunContext({ issueId, wakeReason: "issue_assigned" }, owed),
      runnerProfileJson: { sessionCheckpoint: { sessionId, driverKind: "pi_rpc", providerSessionId: "provider-session", identity: { companyId, issueId, runId, agentId, sessionId } } } } satisfies typeof heartbeatRuns.$inferInsert;
    if (running) await db.update(heartbeatRuns).set(failed).where(eq(heartbeatRuns.id, runId));
    else await db.insert(heartbeatRuns).values(failed);
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure", recoveryState: "blocked",
      failureCode: "native_continuation_requires_reconciliation", leaseOwner: null });
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, eventType: "turn.completed", seq: 1 });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId, sessionParamsJson: { sessionId }, lastRunId: runId });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active", ownerType: "board",
      returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${runId}`,
      nextAction: "Inspect the original failure and reconcile the previous execution before continuing. Automatic recovery cannot start another incident.",
      maxAttempts: 3, createdAt: finishedAt, evidence: { runId, originalFailureCode: "native_session_interrupted", nativeFailureBlock: { runId, statusVersion } } });
    return { issueId, runId, owed };
  }

  /** The recovery settles the held run into one continuation and delivers it; the successor's context is what session preparation reads. */
  async function continuationOf(f: { issueId: string; runId: string }) {
    await settleUnrecoverableExecutions(db);
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } });
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const next = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.runId));
    expect(next).toHaveLength(1);
    return next[0]!.contextSnapshot as Record<string, unknown>;
  }

  const kept = (context: Record<string, unknown>) => ({ kept: context.keptSessionContinuation === true, fresh: context.forceFreshSession === true,
    delivered: queuedCommentIdsFromRunContext(context) });

  it("RED (recovery restore of a failed source): bob's owed message starts a new session, still delivered", async () => {
    const f = await failedPiRun(async issueId => [await comment(issueId, alice, "Use the March numbers."), await comment(issueId, bob, "Also add my private note.")]);
    const observed = kept(await continuationOf(f));
    console.log("OBS recovery-mixed", JSON.stringify(observed));
    expect(observed).toMatchObject({ kept: false, fresh: true });
    expect(observed.delivered).toEqual(expect.arrayContaining(f.owed));
  }, 60_000);

  // What must still work: the held run's own person's owed message keeps the session.
  it("the held run's own person's owed message still keeps the session", async () => {
    const f = await failedPiRun(async issueId => [await comment(issueId, alice, "Use the March numbers.")]);
    const observed = kept(await continuationOf(f));
    console.log("OBS recovery-own", JSON.stringify(observed));
    expect(observed).toMatchObject({ kept: true, fresh: false });
    expect(observed.delivered).toEqual(expect.arrayContaining(f.owed));
  }, 60_000);

  // As the ordinary resume (heartbeat/session-preparation.ts:310-320 at 79c279b3): an agent's message, or one that cannot be read, does not change the keep.
  it("an agent's owed message, or one that cannot be read, keeps the session as the ordinary resume would", async () => {
    const f = await failedPiRun(async issueId => {
      const [byAgent] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId, body: "Status: half done." }).returning();
      return [await comment(issueId, alice, "Use the March numbers."), byAgent!.id, randomUUID()];
    });
    const observed = kept(await continuationOf(f));
    console.log("OBS recovery-agent-missing", JSON.stringify(observed));
    expect(observed).toMatchObject({ kept: true, fresh: false });
  }, 60_000);

  /** `author`'s message saved on the task while the agent was busy: an ordinary deferred comment wake, which admission adopts into the next run. */
  async function savedMessage(issueId: string, author: string, body: string) {
    const id = await comment(issueId, author, body);
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: author, idempotencyKey: `saved-${id}`,
      payload: withQueuedCommentIdsInWakePayload({ issueId, _paperclipWakeContext: { issueId, wakeReason: "issue_commented", source: "issue.comment" } }, [id]) });
    return id;
  }

  /**
   * alice's Pi run on the task failed and its stop left a hold; `saved` messages wait on the task. alice's next message releases the hold through the real wake
   * admission (the run stays queued: the agent's only slot is taken).
   */
  async function releasedByMessage(saved: (issueId: string) => Promise<string[]>) {
    const issueId = randomUUID(), sourceId = randomUUID(), sessionId = randomUUID();
    const started = new Date(Date.now() - 3 * 60 * 60_000), finished = new Date(Date.now() - 2 * 60 * 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Ship the release notes", assigneeAgentId: agentId, responsibleUserId: alice, status: "in_progress" });
    await db.insert(heartbeatRuns).values({ companyId, agentId, id: sourceId, issueId, nativeIssueId: issueId, runtimeMode: "native", driverKind: "pi_rpc", status: "failed",
      processPid: 999999999, responsibleUserId: alice, errorCode: "adapter_failed", nativeSessionId: sessionId, sessionIdAfter: "provider-session",
      createdAt: started, startedAt: started, finishedAt: finished, contextSnapshot: { issueId },
      runnerProfileJson: { sessionCheckpoint: { backendKind: "pi_rpc", driverKind: "pi_rpc", sessionId, providerSessionId: "provider-session", cursor: "40",
        identity: { companyId, agentId, issueId, runId: sourceId, sessionId } } } });
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: sourceId, eventType: "turn.started", seq: 1 });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId, sessionParamsJson: { sessionId }, lastRunId: sourceId });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: sourceId, phase: "terminal_failure", attempt: 1,
      failureDetail: { replacementDenied: "uncertain_external_action" } });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation",
      fingerprint: sourceId, status: "resolved", outcome: "blocked", nextAction: "Automatic recovery stopped.",
      evidence: { runId: sourceId, originalFailureCode: "adapter_failed", automaticRecovery: { replay: "blocked", actionOutcome: "unknown" } } });
    const waiting = await saved(issueId);
    const next = await comment(issueId, alice, "Please continue");
    const [busy] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: busy!.id, status: "running", contextSnapshot: { issueId: busy!.id } });
    await heartbeatService(db).wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user",
      requestedByActorId: alice, payload: { issueId, commentId: next }, contextSnapshot: { issueId, wakeCommentId: next } });
    const queued = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.status, "queued")));
    expect(queued).toHaveLength(1);
    return { waiting, next, context: queued[0]!.contextSnapshot as Record<string, unknown> };
  }

  it("RED (admission adopts a saved message into a released hold's kept run): bob's message starts a new session, still delivered", async () => {
    const f = await releasedByMessage(async issueId => [await savedMessage(issueId, bob, "Also add my private note.")]);
    const observed = { previousRunIdSet: typeof f.context.previousRunId === "string", ...kept(f.context) };
    console.log("OBS release-adopt-mixed", JSON.stringify(observed));
    expect(observed).toMatchObject({ previousRunIdSet: true, kept: false, fresh: true });
    expect(observed.delivered).toEqual(expect.arrayContaining(f.waiting));
  }, 60_000);

  // What must still work: alice's own saved message adopted into her released hold keeps the session.
  it("alice's own saved message adopted into her released hold still keeps the session", async () => {
    const f = await releasedByMessage(async issueId => [await savedMessage(issueId, alice, "And the April ones.")]);
    const observed = kept(f.context);
    console.log("OBS release-adopt-own", JSON.stringify(observed));
    expect(observed).toMatchObject({ kept: true, fresh: false });
    expect(observed.delivered).toEqual(expect.arrayContaining(f.waiting));
  }, 60_000);

  /**
   * alice's Pi run while it is still running: the `writers` write on the task through the real wake admission, and their messages wait behind the running
   * execution in ONE saved wake, which keeps its first writer. Then the run fails and is held (as `failedPiRun` leaves it), the fallback continues the task
   * from that saved input, and the saved input is delivered while the agent's slot is taken. Returns every later run of the task, as session preparation
   * reads it.
   */
  async function savedInputContinuation(writers: string[]) {
    const said: string[] = [];
    let held: { issueId: string; runId: string } | null = null;
    const f = await failedPiRun(async issueId => {
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId, nativeIssueId: issueId, runtimeMode: "native",
        driverKind: "pi_rpc", status: "running", startedAt: new Date(Date.now() - 12 * 60_000), responsibleUserId: alice, contextSnapshot: { issueId, wakeReason: "issue_assigned" } });
      await db.update(issues).set({ status: "in_progress", executionRunId: runId, executionAgentNameKey: "coder", executionLockedAt: new Date() }).where(eq(issues.id, issueId));
      const heartbeat = heartbeatService(db);
      for (const author of writers) {
        const id = await comment(issueId, author, `Note ${said.length + 1}`);
        said.push(id);
        await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
          payload: { issueId, commentId: id, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: author,
          contextSnapshot: { issueId, taskId: issueId, commentId: id, wakeCommentId: id, source: "issue.comment", wakeReason: "issue_commented" } });
      }
      held = { issueId, runId };
      return [];
    }, () => held!.runId);
    const heartbeat = heartbeatService(db);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued", delivery: "saved_input" });
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } });
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await heartbeat.resumeQueuedRuns();
    const runs = await db.select().from(heartbeatRuns).where(and(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`, sql`${heartbeatRuns.id} <> ${f.runId}`));
    return { said, runs: runs.map(run => kept(run.contextSnapshot as Record<string, unknown>)) };
  }

  it("RED (a saved-input continuation): alice's and bob's messages saved behind her running turn start a new session, both delivered", async () => {
    const f = await savedInputContinuation([alice, bob]);
    console.log("OBS saved-mixed", JSON.stringify(f.runs));
    expect(f.runs).toHaveLength(1);
    expect(f.runs[0]).toMatchObject({ kept: false, fresh: true });
    expect(f.runs[0]!.delivered).toEqual(expect.arrayContaining(f.said));
  }, 60_000);

  // What must still work: alice's own messages saved behind her running turn keep her session.
  it("alice's own messages saved behind her running turn keep the session", async () => {
    const f = await savedInputContinuation([alice, alice]);
    console.log("OBS saved-own", JSON.stringify(f.runs));
    expect(f.runs).toHaveLength(1);
    expect(f.runs[0]).toMatchObject({ kept: true, fresh: false });
    expect(f.runs[0]!.delivered).toEqual(expect.arrayContaining(f.said));
  }, 60_000);

  /**
   * alice's chat with the agent: her Pi run failed owing her earlier message and bob's (the run's own queued input), and its stop left a hold. alice's next
   * message releases it through the real wake admission (the run stays queued: the agent's only slot is taken).
   */
  async function releasedChatHold(owedAuthors: string[]) {
    const issueId = randomUUID(), sourceId = randomUUID(), sessionId = randomUUID();
    const started = new Date(Date.now() - 3 * 60 * 60_000), finished = new Date(Date.now() - 2 * 60 * 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", assigneeAgentId: agentId, responsibleUserId: alice, status: "in_progress",
      conversationAgentId: agentId, conversationUserId: alice, conversationState: "active" });
    const owed: string[] = [];
    for (const author of owedAuthors) owed.push(await comment(issueId, author, author === alice ? "Use the March numbers." : "Also add my private note."));
    await db.insert(heartbeatRuns).values({ companyId, agentId, id: sourceId, issueId, nativeIssueId: issueId, runtimeMode: "native", driverKind: "pi_rpc", status: "failed",
      processPid: 999999999, responsibleUserId: alice, errorCode: "adapter_failed", nativeSessionId: sessionId, sessionIdAfter: "provider-session",
      createdAt: started, startedAt: started, finishedAt: finished, contextSnapshot: withQueuedCommentIdsInRunContext({ issueId }, owed),
      runnerProfileJson: { sessionCheckpoint: { backendKind: "pi_rpc", driverKind: "pi_rpc", sessionId, providerSessionId: "provider-session", cursor: "40",
        identity: { companyId, agentId, issueId, runId: sourceId, sessionId } } } });
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: sourceId, eventType: "turn.started", seq: 1 });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId, sessionParamsJson: { sessionId }, lastRunId: sourceId });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: sourceId, phase: "terminal_failure", attempt: 1,
      failureDetail: { replacementDenied: "uncertain_external_action" } });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation",
      fingerprint: sourceId, status: "resolved", outcome: "blocked", nextAction: "Automatic recovery stopped.",
      evidence: { runId: sourceId, originalFailureCode: "adapter_failed", automaticRecovery: { replay: "blocked", actionOutcome: "unknown" } } });
    const next = await comment(issueId, alice, "Please continue");
    const [busy] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: busy!.id, status: "running", contextSnapshot: { issueId: busy!.id } });
    await heartbeatService(db).wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user",
      requestedByActorId: alice, payload: { issueId, commentId: next }, contextSnapshot: { issueId, wakeCommentId: next } });
    const queued = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.status, "queued")));
    expect(queued).toHaveLength(1);
    const context = queued[0]!.contextSnapshot as Record<string, unknown>;
    return { owed, next, context };
  }

  // GUARD (never OK: another person's text in a kept session). A message that releases a held chat carries into the run only the chat person's own owed
  // messages: the owed-input read filters on the chat's person (conversation-owed-input.ts:90-91), so bob's message never enters alice's kept session.
  it("GUARD (a message that releases a held chat): bob's owed message never enters alice's kept session; hers are delivered", async () => {
    const f = await releasedChatHold([alice, bob]);
    const observed = { previousRunIdSet: typeof f.context.previousRunId === "string", ...kept(f.context) };
    console.log("OBS release-chat-mixed", JSON.stringify(observed));
    expect(observed.previousRunIdSet).toBe(true);
    expect(observed.delivered).toEqual(expect.arrayContaining([f.owed[0]!, f.next]));
    expect(observed.kept && observed.delivered.includes(f.owed[1]!)).toBe(false);
  }, 60_000);

  /**
   * alice's stamped restore of her failed Pi run waits queued (the agent's only slot is taken) on a task that is not a chat; then `author` comments
   * on the task through the real wake admission, which may join that queued run. Returns the restored run's context afterwards.
   */
  async function commentJoinsQueuedRestore(author: string) {
    const f = await failedPiRun(async issueId => [await comment(issueId, alice, "Use the March numbers.")]);
    const restored = await continuationOf(f);
    expect(kept(restored)).toMatchObject({ kept: true, fresh: false });
    const joining = await comment(f.issueId, author, author === alice ? "And the April ones." : "Also add my private note.");
    await heartbeatService(db).wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user",
      requestedByActorId: author, payload: { issueId: f.issueId, commentId: joining, mutation: "comment" },
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: joining, wakeCommentId: joining, source: "issue.comment", wakeReason: "issue_commented" } });
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.runId));
    return { owed: f.owed, joining, status: after!.status, ...kept(after!.contextSnapshot as Record<string, unknown>) };
  }

  it("RED (a person's comment joins a stamped restore waiting queued): bob's comment starts a new session, both delivered", async () => {
    const observed = await commentJoinsQueuedRestore(bob);
    console.log("OBS join-mixed", JSON.stringify(observed));
    expect(observed.delivered).toEqual(expect.arrayContaining([...observed.owed, observed.joining]));
    expect(observed).toMatchObject({ status: "queued", kept: false, fresh: true });
  }, 60_000);

  // What must still work: alice's own comment joining her stamped restore keeps her session.
  it("alice's own comment joining her stamped restore keeps the session", async () => {
    const observed = await commentJoinsQueuedRestore(alice);
    console.log("OBS join-own", JSON.stringify(observed));
    expect(observed.delivered).toEqual(expect.arrayContaining([...observed.owed, observed.joining]));
    expect(observed).toMatchObject({ status: "queued", kept: true, fresh: false });
  }, 60_000);
});
