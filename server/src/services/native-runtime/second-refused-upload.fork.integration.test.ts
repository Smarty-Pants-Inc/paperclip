// Fork: a conversation is saved and its sandbox is gone. The Runner's files are refused on their way into a new one, the person writes
// again, and they are refused once more. Nothing was lost, so the conversation goes on. It used to begin anew after the second refusal
// when a message lay between. Real queue, worker, PostgreSQL, object store, executor and Runner; only the provider and the model are
// stand-ins.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { authUsers, companyMemberships, issueComments, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";

describeEmbeddedPostgres("uploads into a new sandbox that are refused more than once", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    resetBacklogContinuationPacingForTests(t.db);
  });
  afterEach(async () => { await t?.close(); });

  const saves = async () => (await t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, t.issueId),
    eq(nativeHarnessBackups.status, "current")))).map(row => row.runId);
  const seen = async () => [...(await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} for=${run.responsibleUserId} ${run.error ?? ""}`),
    ...(await t.holds()).map(hold => `hold ${hold.cause} ${hold.status} ${hold.outcome ?? "-"}`), JSON.stringify(await t.opens())].join("\n");

  /** One saved answer, its sandbox is gone, and the next uploads of the Runner's files are refused. */
  async function savedAndGone(refusals: number) {
    await t.say("Check March.");
    const first = (await t.drain())[0]!;
    expect(first.status, first.error ?? "first turn").toBe("succeeded");
    await expect.poll(saves, { timeout: 15_000 }).toEqual([first.id]);
    expect(await environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager })
      .destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId })).toHaveLength(1);
    expect(t.boxes.size).toBe(0);
    let refused = 0;
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/provider-pack") && refused < refusals && ++refused > 0;
    return first;
  }
  /** The server's own periodic work, with every wait it recorded already over, until the model has heard these words. */
  async function untilHeard(words: string, ms = 150_000) {
    for (const end = Date.now() + ms; Date.now() < end && !await t.heard(words);) {
      const later = new Date(Date.now() + 60 * 60_000);
      await settleUnrecoverableExecutions(t.db, later);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(later);
      await t.drain();
      await new Promise(resolve => setTimeout(resolve, 250));
    }
  }
  const expectFallen = async (count: number) => {
    expect((await t.runs()).filter(run => run.status === "failed"), await seen()).toHaveLength(count);
    expect(await t.turns(), "no turn began").toHaveLength(1);
  };
  async function expectSameConversation(first: { nativeSessionId: string | null }, words: string[]) {
    const last = (await t.runs()).at(-1)!, saw = await seen();
    expect(last.status, saw).toBe("succeeded");
    expect.soft(last.nativeSessionId, saw).toBe(first.nativeSessionId);
    expect.soft((await t.opens()).filter(open => open.event === "start"), saw).toHaveLength(1);
    expect.soft((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    for (const said of words) expect.soft(await t.heard(said), `${said} is heard once\n${saw}`).toBe(1);
  }

  boxIt.each([[2], [3]])("goes on in the same conversation when the person writes after each of %i refusals", async refusals => {
    const first = await savedAndGone(refusals), words = ["Check April.", "Check May.", "Check June."].slice(0, refusals);
    for (const [n, said] of words.entries()) {
      await t.say(said);
      await t.drain();
      await expectFallen(n + 1);
    }
    await untilHeard(words.at(-1)!);
    await expectSameConversation(first, words);
  }, 280_000);

  // The conversation can hold what was read with that person's access.
  boxIt("begins a new conversation when the message in between was another person's", async () => {
    const id = randomUUID();
    await savedAndGone(2);
    await t.say("Check April.");
    await t.drain();
    await expectFallen(1);
    await t.db.insert(authUsers).values({ id, name: "Colleague", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: id, principalType: "user", status: "active", membershipRole: "owner" });
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: id, body: "And May?" }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: id,
      payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    await t.drain();
    await untilHeard("And May?");
    const answered = (await t.turns())[1], saw = await seen();
    expect(answered?.text, saw).toContain("And May?");
    expect(answered!.before, "it knows nothing of the other conversation").toBe(0);
    expect((await t.opens()).map(open => open.event), saw).toEqual(["start", "start"]);
  }, 280_000);

  // That note has no start of its own: it only stands in the task when the same person writes again.
  boxIt.each([["the same person's", "resume"], ["another person's", "start"]])("with %s note between two refused starts the next one is a %s", async (whose, opening) => {
    const id = randomUUID(), first = await savedAndGone(2);
    await t.say("Check April.");
    await t.drain();
    await expectFallen(1);
    await t.db.insert(authUsers).values({ id, name: "Colleague", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: id, principalType: "user", status: "active", membershipRole: "owner" });
    await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user",
      authorUserId: whose === "another person's" ? id : first.responsibleUserId!, body: "And May?" });
    await t.say("Check June.");
    await t.drain();
    await expectFallen(2);
    await untilHeard("Check June.");
    const saw = await seen();
    expect((await t.opens()).map(open => open.event), saw).toEqual(["start", opening]);
    for (const said of ["Check April.", "And May?", "Check June."]) expect.soft(await t.heard(said), `${said} is heard once\n${saw}`).toBe(1);
  }, 280_000);
});
