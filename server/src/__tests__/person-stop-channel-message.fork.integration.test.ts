// test-budget:allow-standalone-db: one chat-channel task per case; a person's Stop and Pi's hand-back read real rows.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments,
  issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { returnQueuedStopInput, settleProviderReturnedStopInput } from "../services/person-stop-before-turn.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";

// A GitHub review task: the GitHub channel posts each "GitHub review request" as a user comment authored
// by the Paperclip account the channel is linked to. When that same person presses Stop on the reviewer's turn, Pi
// hands back the steered review request (pi_stop_returned_input). It was never typed in that person's input box,
// so it must not go "back" there (where nobody would see it and no run takes it): it is admitted again like another
// person's message. The person's own message typed in Paperclip still goes back to their input box.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("a person's Stop on a chat-channel task with a channel message", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("person-stop-channel-");
    db = createDb(database.connectionString);
  }, 120_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  /** A GitHub review task whose reviewer turn is running, stopped by the user the GitHub channel posts as. */
  async function stoppedReviewTurn() {
    const companyId = randomUUID(), agentId = randomUUID(), channelUser = `user-${randomUUID()}`;
    const startedAt = new Date(Date.now() - 60_000);
    await db.insert(authUsers).values({ id: channelUser, name: "Setup account", email: `${channelUser}@example.test`,
      createdAt: startedAt, updatedAt: startedAt });
    await db.insert(companies).values({ id: companyId, name: "Review", issuePrefix: `R${companyId.replaceAll("-", "").slice(0, 7)}` });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: channelUser, status: "active",
      membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Fork Reviewer", status: "running", lifecycleState: "ready",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { wakeOnDemand: true } } });
    const [task] = await db.insert(issues).values({ companyId, title: "Review a pull request", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: channelUser, originKind: "chat_channel" }).returning();
    const comment = async (body: string, at: Date, channel: boolean) => (await db.insert(issueComments).values({ companyId,
      issueId: task!.id, authorType: "user", authorUserId: channelUser, body, createdAt: at, updatedAt: at,
      // chat-channels.ts writes this on every inbound channel message (here, the GitHub review request).
      metadata: channel ? { version: 1, sourceChannel: "github", sections: [{ title: "GitHub sender", rows: [
        { type: "key_value", label: "Authority", value: "Linked Paperclip user" }] }] } : null }).returning())[0]!;
    const opening = await comment("GitHub review request (configuration revision 45). Review this new pull request.",
      new Date(startedAt.getTime() - 1_000), true);
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: task!.id, nativeIssueId: task!.id,
      scopeKind: "issue", status: "running", startedAt, runtimeMode: "native", runtimeModeResolvedAt: startedAt,
      invocationSource: "assignment", responsibleUserId: channelUser,
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      contextSnapshot: { issueId: task!.id, taskId: task!.id, commentId: opening.id, wakeCommentId: opening.id,
        wakeReason: "External chat message received" } }).returning();
    await db.update(issues).set({ executionRunId: run!.id, executionLockedAt: startedAt }).where(eq(issues.id, task!.id));
    // The PR's next push: the channel's next review request, steered into the running turn.
    const review = await comment("GitHub review request (configuration revision 45). Review the updated commits.",
      new Date(Date.now() - 20_000), true);
    // The same person's own message, typed in Paperclip's composer.
    const typed = await comment("Please also check the migration.", new Date(Date.now() - 10_000), false);
    const pressedAt = new Date(Date.now() - 1_000).toISOString();
    // The Stop route's mark (agents.ts / returnWakeComments): this person pressed Stop at pressedAt.
    await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
      || ${JSON.stringify({ personStop: { requestedAt: pressedAt, userId: channelUser } })}::jsonb` })
      .where(eq(heartbeatRuns.id, run!.id));
    return { companyId, agentId, channelUser, task: task!, run: run!, review, typed, pressedAt };
  }
  type Stopped = Awaited<ReturnType<typeof stoppedReviewTurn>>;
  const runRow = async (f: Stopped) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id)))[0]!;
  const returned = async (f: Stopped) => {
    const stop = (await runRow(f)).resultJson?.personStop as { returned?: string[] } | undefined;
    return stop?.returned ?? [];
  };
  const wakesCarrying = async (f: Stopped, commentId: string) => (await db.select().from(agentWakeupRequests)
    .where(eq(agentWakeupRequests.companyId, f.companyId)))
    .filter(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(commentId));

  it("admits Pi's handed-back review request again, and returns only the person's typed message", async () => {
    const f = await stoppedReviewTurn();
    // Pi's interrupt ends the turn and hands back both steered messages (pi_stop_returned_input, in send order).
    const handBack = async () => settleProviderReturnedStopInput(db, await runRow(f), [f.review.id, f.typed.id]);
    await handBack();

    expect(await returned(f), "the person's typed message goes back to their input box").toContain(f.typed.id);
    expect(await returned(f), "the channel's review request is not the person's typing").not.toContain(f.review.id);
    const readmitted = await wakesCarrying(f, f.review.id);
    expect(readmitted, "the review request waits for the reviewer's next run").toHaveLength(1);
    expect(readmitted[0]).toMatchObject({ agentId: f.agentId, status: "deferred_issue_execution", runId: null,
      reason: "issue_commented" });
    expect(await wakesCarrying(f, f.typed.id), "the typed message is not sent to a run").toEqual([]);

    // A replay of the same hand-back adds nothing.
    await handBack();
    expect(await wakesCarrying(f, f.review.id)).toHaveLength(1);
    expect(await returned(f)).not.toContain(f.review.id);
  }, 60_000);

  it("keeps a review request still queued behind the stopped turn waiting for the next run", async () => {
    const f = await stoppedReviewTurn();
    const [queued] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId,
      source: "assignment", triggerDetail: "system", reason: "External chat message received", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: f.channelUser,
      payload: { issueId: f.task.id, mutation: "chat_message_received", wakeCommentId: f.review.id,
        _paperclipWakeContext: { issueId: f.task.id, taskId: f.task.id, source: "chat:github",
          wakeReason: "External chat message received", commentId: f.review.id, wakeCommentId: f.review.id,
          wakeCommentIds: [f.review.id] } } }).returning();

    await db.transaction(tx => returnQueuedStopInput(tx, { id: f.run.id, companyId: f.companyId, agentId: f.agentId,
      issueId: f.task.id }, { userId: f.channelUser, pressedAt: f.pressedAt }));

    const [kept] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, queued!.id));
    expect(kept, "the Stop leaves the queued review request for the next run").toMatchObject({
      status: "deferred_issue_execution", runId: null });
    expect(queuedCommentIdsFromWakePayload(kept!.payload)).toContain(f.review.id);
    expect(await returned(f)).not.toContain(f.review.id);
  }, 60_000);
});
