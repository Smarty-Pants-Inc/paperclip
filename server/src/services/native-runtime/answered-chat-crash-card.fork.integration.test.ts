// Fork: Pi twice fails to open a chat's saved conversation, and the person gets a failure card. The message comes back by itself and is
// answered, or, when the model may have read it already, the person writes again and is answered. The card stayed up in the chat,
// although nothing was left to do. In a task the same answer takes it down. Real queue, worker, PostgreSQL, executor and Runner; the
// sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { authUsers, companyMemberships, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverConversationComments } from "../agent-conversations.js";
import { attentionService } from "../attention.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE as CRASHED } from "./native-terminal-hold.js";

describeEmbeddedPostgres("a failure card in a chat", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    await t.db.insert(authUsers).values({ id: t.owner, name: "Owner", email: `${t.owner}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: t.owner, principalType: "user", status: "active", membershipRole: "owner" }).onConflictDoNothing();
    await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "waiting", status: "in_review",
      originKind: "agent_conversation", assigneeAgentId: t.agentId, assigneeUserId: null }).where(eq(issues.id, t.issueId));
  });
  afterEach(async () => { await t?.close(); });

  const say = async (body: string) => {
    await issueService(t.db).addComment(t.issueId, body, { userId: t.owner }, { clientRequestId: randomUUID(), authorType: "user" });
    const [chat] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    await deliverConversationComments(t.db, chat!, t.heartbeat.wakeup);
  };
  async function pass(minutes = 0) {
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(eq(nativeRunFinalizations.phase, "retryable_failure"));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, new Date(Date.now() + minutes * 60_000));
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    return t.drain();
  }
  const cards = async () => (await t.holds()).filter(hold => ["active", "escalated"].includes(hold.status));
  const feed = async () => (await attentionService(t.db).list(t.companyId, { userId: t.owner, view: "all" })).items
    .filter(item => item.subject.id === t.issueId || item.subject.metadata?.sourceIssueId === t.issueId);

  /** Pi ends twice while it opens the saved conversation: for the person's message, and for the server's own next start. */
  async function twoFalls() {
    await say("Good morning.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
      { timeout: 60_000 }).toContain("current");
    await t.crashNextResume();
    await say("Check April too.");
    await t.drain();
    await t.crashNextResume();
    for (const minutes of [0, 0, 1]) await pass(minutes);
    expect((await t.runs()).map(run => run.errorCode)).toEqual([null, CRASHED, CRASHED]);
    expect(await cards()).toMatchObject([{ cause: CRASHED, ownerType: "board" }]);
  }

  /** The fourth run is there and has ended. */
  async function answered() {
    let last;
    while (!(last = (await pass())[3])?.finishedAt) await new Promise(resolve => setTimeout(resolve, 100));
    expect(last.status, last.error ?? "answer").toBe("succeeded");
    await pass();
    expect(await cards()).toEqual([]);
    expect(await feed()).toEqual([]);
  }

  boxIt("goes when the message that came back by itself is answered", async () => {
    await twoFalls();
    expect(await feed(), "the card").toHaveLength(1);
    await answered();
    expect(await t.heard("Check April too.")).toBe(1);
    expect(await t.runs()).toHaveLength(4);
  }, 300_000);

  boxIt("goes when the person's next message is answered, and not before, where nothing comes back by itself", async () => {
    // The server's own start had committed its first turn to go to the model, so nothing is sent a second time.
    await t.db.execute(sql.raw(`create function commit_first_turn() returns trigger language plpgsql as $$ begin
      new.result_json = coalesce(new.result_json, '{}'::jsonb) || '{"firstTurnDispatchCommitted":true}'::jsonb; return new; end $$`));
    await t.db.execute(sql.raw(`create trigger commit_first_turn before update of status on heartbeat_runs for each row
      when (new.agent_id = '${t.agentId}' and new.retry_of_run_id is not null and new.status = 'failed') execute function commit_first_turn()`));
    try { await twoFalls(); }
    finally { await t.db.execute(sql.raw("drop trigger commit_first_turn on heartbeat_runs; drop function commit_first_turn()")); }
    for (const minutes of [5, 65]) await pass(minutes);
    expect(await cards(), "nobody has answered yet").toHaveLength(1);
    expect(await feed(), "the card").toHaveLength(1);
    await say("Check May as well.");
    await answered();
    expect(await t.heard("Check May as well.")).toBe(1);
  }, 300_000);
});
