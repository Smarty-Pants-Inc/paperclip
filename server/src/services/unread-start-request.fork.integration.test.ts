// Fork: a start that could not read the saved conversation did nothing with what the person asked for (native-runtime/unread-saved-conversation.fork.ts).
// The next try takes the request over: a message, the Retry of a run, a message sent into a running turn. Without it the message
// would never be answered. Any other failed start keeps its one-run request, and so does one whose message has changed since.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  nativeRunFinalizations, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { buildExecutionContinuation } from "./execution-continuation.js";
import { admitExplicitContinuationRetry, admitExplicitNativeContinuation } from "./explicit-native-continuation.js";
import { unreadSaveError } from "./native-runtime/unread-saved-conversation.fork.js";

const support = await getEmbeddedPostgresTestSupport();
const REQUESTS = ["a message", "the Retry of a run", "a message sent into a running turn", "a message that somebody else sent into a running turn"] as const;

describe.skipIf(!support.supported)("the next try of a start that could not read the saved conversation", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("unread-start-request-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  /** A failed run with a hold, and a person who asks for more: the next run takes the request up, and fails before it did anything. */
  async function start(request: typeof REQUESTS[number], /** Why it failed; null: for another reason. */ unread: "away" | "gone" | null = "away") {
    const ids = { companyId: randomUUID(), agentId: randomUUID(), issueId: randomUUID() }, { companyId, agentId, issueId } = ids;
    const sourceRunId = randomUUID(), runId = randomUUID(), commentId = randomUUID(), queueId = randomUUID(), at = (minute: number) => new Date(Date.UTC(2026, 8, 11, 10, minute));
    await db.insert(companies).values({ id: companyId, name: "Unread start", defaultResponsibleUserId: "board", issuePrefix: `U${companyId.replaceAll("-", "")}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", adapterType: "paperclip_runner", status: "idle" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "failed", processPid: 999999999,
      contextSnapshot: { issueId }, createdAt: at(0), finishedAt: at(1) });
    await db.insert(nativeRunFinalizations).values({ runId: sourceRunId, companyId, issueId, phase: "terminal_failure", attempt: 3, failureDetail: { replacementDenied: "uncertain_external_action" } });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", cause: "uncertain_external_action", fingerprint: sourceRunId,
      status: "resolved", outcome: "blocked", nextAction: "Automatic recovery stopped.", evidence: { runId: sourceRunId, automaticRecovery: { replay: "blocked", actionOutcome: "unknown" } } });
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: "board", body: "What happened?", createdAt: at(2) });
    const sent = request.includes("running turn"), actorId = request.includes("somebody else") ? "colleague" : "board", retry = request === "the Retry of a run";
    if (sent) await db.insert(agentWakeupRequests).values({ id: queueId, companyId, agentId, source: "on_demand", reason: "issue_commented", status: "deferred_issue_execution",
      payload: { issueId, _paperclipWakeContext: { wakeCommentIds: [commentId] }, queuedCommentInterrupt: { actorId, requestedAt: at(3).toISOString() } } });
    const explicitUserContinuation = await db.transaction(tx => admitExplicitNativeContinuation({ ...ids, db: tx as unknown as Db, actorType: "user", actorId, successorRunId: runId,
      reason: retry ? "retry_failed_run" : "issue_commented", commentId: retry ? null : commentId, ...(retry ? { failedRunId: sourceRunId } : {}), ...(sent ? { queuedCommentInterruptId: queueId } : {}) }));
    expect(explicitUserContinuation).toMatchObject({ previousRunId: sourceRunId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "failed", errorCode: "storage_unavailable",
      ...(retry ? { retryOfRunId: sourceRunId } : {}), contextSnapshot: { issueId, explicitUserContinuation }, createdAt: at(4), finishedAt: at(5) });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure", failureDetail: { beforeFirstTurn: true, providerEventsExist: false,
      ...(unread ? { savedConversationUnread: unread } : {}) } });
    if (sent) await db.update(agentWakeupRequests).set({ status: "coalesced", runId }).where(eq(agentWakeupRequests.id, queueId));
    if (retry) await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "retry_failed_run", status: "completed", requestedByActorType: "user",
      requestedByActorId: actorId, runId, payload: { issueId } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    return { ...ids, runId, commentId, sourceRunId };
  }
  /** What the server does when that start has failed: its next try, admitted, made and let in at dispatch. */
  async function nextTry({ companyId, agentId, issueId }: Awaited<ReturnType<typeof start>>, parentRunId: string, minute: number, unread: "away" | "gone" = "away") {
    const id = randomUUID(), now = new Date(Date.UTC(2026, 8, 11, 11, minute));
    const explicitUserContinuation = await db.transaction(tx => admitExplicitContinuationRetry({ db: tx as unknown as Db, companyId, issueId, agentId, parentRunId, successorRunId: id, now }));
    if (!explicitUserContinuation) return null;
    const context = { issueId, retryOfRunId: parentRunId, explicitUserContinuation };
    await db.insert(heartbeatRuns).values({ id, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running", retryOfRunId: parentRunId, contextSnapshot: context, createdAt: now });
    await db.update(issues).set({ executionRunId: id }).where(eq(issues.id, issueId));
    const dispatch = () => buildExecutionContinuation({ db, companyId, issueId, agentId, runId: id, context, summary: null, exposeLowTrustRaw: false });
    const let_in = await dispatch().then(() => true, (error: Error) => error.message);
    await db.update(heartbeatRuns).set({ status: "failed", errorCode: "storage_unavailable", finishedAt: now }).where(eq(heartbeatRuns.id, id));
    await db.insert(nativeRunFinalizations).values({ runId: id, companyId, issueId, phase: "terminal_failure", failureDetail: { savedConversationUnread: unread, beforeFirstTurn: true, providerEventsExist: false } });
    return { id, letIn: let_in, dispatch };
  }

  it.each(REQUESTS)("takes over %s, as often as the storage makes it wait", async request => {
    const task = await start(request);
    let parent = task.runId;
    for (let n = 0; n < 4; n++) {
      const next = await nextTry(task, parent, n, n === 2 ? "gone" : "away");
      expect(next?.letIn, `try ${n + 1}`).toBe(true);
      parent = next!.id;
    }
  });

  it.each(REQUESTS)("does not take over %s from a start that failed for another reason", async request => {
    const task = await start(request, null);
    expect(await nextTry(task, task.runId, 0)).toBeNull();
  });

  it.each(REQUESTS.filter(request => request.startsWith("a message")))("does not go on with %s that was changed, before the next try or while it waits", async request => {
    const task = await start(request), change = (body: string) => db.update(issueComments).set({ body, updatedAt: new Date() }).where(eq(issueComments.id, task.commentId));
    const next = await nextTry(task, task.runId, 0);
    expect(next?.letIn).toBe(true);
    await change("Something else.");
    await expect(next!.dispatch()).rejects.toThrow("continuation_user_authorization_missing");
    expect(await nextTry(task, next!.id, 1)).toBeNull();
  });

  // Whether a save that is gone is believed is asked a minute after the start that found it so. A person who writes or presses Retry then has waited enough.
  it.each([[2, "a second look", "none could be opened to compare"], [0, "the first look still", "looks again by itself, 60 seconds later"]] as const)(
    "a person's request %s minutes after such a start is %s", async (minutes, _look, words) => {
      const task = await start("a message", "gone"), { companyId, agentId, issueId } = task, nativeSessionId = randomUUID(), runId = randomUUID(), ended = new Date(Date.now() - minutes * 60_000 - 1_000);
      await db.update(heartbeatRuns).set({ nativeSessionId, createdAt: ended, finishedAt: ended, processPid: 999999999 }).where(eq(heartbeatRuns.id, task.runId));
      await db.update(nativeRunFinalizations).set({ updatedAt: ended }).where(eq(nativeRunFinalizations.runId, task.runId));
      await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", cause: "uncertain_external_action", fingerprint: task.runId,
        status: "resolved", outcome: "blocked", nextAction: "It stopped.", evidence: { runId: task.runId, automaticRecovery: { replay: "blocked", actionOutcome: "unknown" } } });
      const commentId = randomUUID();
      await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: "board", body: "Are you there?" });
      const refused: string[] = [];
      expect(await db.transaction(tx => admitExplicitNativeContinuation({ companyId, agentId, issueId, db: tx as unknown as Db, actorType: "user", actorId: "board", successorRunId: runId,
        reason: "issue_commented", commentId, onBlocked: reason => refused.push(reason) })), refused.join()).toMatchObject({ previousRunId: task.runId });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, nativeSessionId, runtimeMode: "native", status: "running", contextSnapshot: { issueId } });
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
      const error = await unreadSaveError(db, {} as never, { companyId, runId, issueId }, {}, new Error("not found"));
      expect((error as Error).message).toContain(words);
    });
});
