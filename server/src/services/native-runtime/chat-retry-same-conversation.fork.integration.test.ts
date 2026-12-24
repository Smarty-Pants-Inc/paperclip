// Fork: a Retry in a task with an outside chat goes on in the conversation as the app's own Retry does, for the person who started the failed run only.
import { randomUUID } from "node:crypto";
import { and, asc, eq } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { authUsers, companyMemberships, heartbeatRuns, issueThreadInteractions } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";
import { acceptSteeredIdentity, reserveSteeredIdentity } from "../run-identity.js";

describeEmbeddedPostgres("Retry in a task with an outside chat", () => {
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof sandboxConversation>>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const succeeded = { status: "succeeded" }, failed = { status: "failed" };
  /** The task's owner, another member with an account, or a sender without one. */
  type Person = "the owner" | "a member" | "a stranger";
  let member: string;
  const account = (person: Person) => person === "the owner" ? t.owner : person === "a member" ? member : null;

  /** Two turns are done. `writer`: who writes in the task's chat, or nobody for a task of the app alone. */
  async function started(writer: Person | "nobody") {
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "true");
    t = await sandboxConversation(fixture);
    member = randomUUID();
    await t.db.insert(authUsers).values({ id: member, name: "Member", email: `${member}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: member, principalType: "user", status: "active", membershipRole: "owner" });
    const server = await t.startController();
    if (writer !== "nobody") await server.openChat(account(writer));
    const say = (words: string) => writer === "nobody" ? server.say(words) : server.write(words);
    expect(await say("Check March.")).toMatchObject(succeeded);
    expect(await say("Check April.")).toMatchObject(succeeded);
    return { server, say, press: (by: Person) => server.pressRetry(account(by)!) };
  }
  /** Each run's turn fails, the server's own continuation of it loses its process, and all turns are saved. */
  async function failsAfterItsTurn(start: () => Promise<unknown>, runs = 1) {
    await t.failNextTurns("The provider stopped this turn.", ...Array<string>(2 * runs - 1).fill("Pi exited unexpectedly (SIGKILL)"));
    expect(await start()).toMatchObject(failed);
    expect(await t.turns()).toHaveLength(2 + 2 * runs);
  }
  const reason = async () => (await t.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId),
    eq(heartbeatRuns.agentId, t.agentId))).orderBy(asc(heartbeatRuns.createdAt))).map(run =>
    (run.runnerProfileJson as { sessionContinuity?: { reason?: string } } | null)?.sessionContinuity?.reason).at(-1);
  /** The Retry's turn opened a conversation that knew none of the turns before it. */
  async function expectNewConversation() {
    const turns = await t.turns(), last = turns.at(-1)!;
    expect(last.before).toBe(0);
    expect(turns.slice(0, -1).map(({ thread }) => thread)).not.toContain(last.thread);
  }

  boxIt.each([
    { writer: "nobody", by: "the owner" }, { writer: "the owner", by: "the owner" }, { writer: "a member", by: "a member" },
  ] as const)("goes on in the conversation: $writer writes in the chat, $by presses", async ({ writer, by }) => {
    const { say, press } = await started(writer);
    await failsAfterItsTurn(() => say("Check May."));
    expect(await press(by)).toMatchObject(succeeded);
    expect(await say("Check June.")).toMatchObject(succeeded);
    const turns = await t.turns();
    expect(turns.map(({ before }) => before)).toEqual([0, 1, 2, 3, 4, 5]);
    expect(new Set(turns.map(({ thread }) => thread)).size).toBe(1);
  }, 300_000);

  boxIt.each([
    { writer: "the owner", by: "a member" }, { writer: "a member", by: "the owner" }, { writer: "a stranger", by: "the owner" },
  ] as const)("begins a new conversation and says why: $writer writes in the chat, $by presses", async ({ writer, by }) => {
    const { say, press } = await started(writer);
    await failsAfterItsTurn(() => say("Check May."));
    expect(await press(by)).toMatchObject(succeeded);
    await expectNewConversation();
    expect(await reason()).toBe("another person works on this task now");
  }, 300_000);

  boxIt.each(["last", "in between"])("begins a new conversation when the failed run took in the message of another person, who wrote %s", async when => {
    const { server, press } = await started("the owner");
    // The first message starts a run. The two that come meanwhile share the next one, under the wake of whoever wrote first.
    const others = [{ words: "Check June.", by: t.owner }, { words: "Check July.", by: member }, { words: "Check August.", by: t.owner }];
    await failsAfterItsTurn(() => server.sayAll([{ words: "Check May.", by: t.owner }, ...others.slice(0, when === "last" ? 2 : 3)]), 2);
    expect(await press("the owner")).toMatchObject(succeeded);
    await expectNewConversation();
    expect(await reason()).toBe("another person works on this task now");
  }, 300_000);

  /** This person's answer to a card of the task. */
  async function answered(by: Person) {
    const [card] = await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, kind: "ask_user_questions",
      status: "answered", resolvedByUserId: account(by), resolvedAt: new Date(), payload: { version: 1, questions: [{ id: "q", prompt: "Which ledger?",
        selectionMode: "single", options: [{ id: "a", label: "Payroll" }] }] }, result: { version: 1, answers: [{ questionId: "q", optionIds: ["a"] }] } }).returning();
    return card!.id;
  }
  const failedRuns = () => t.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.agentId, t.agentId),
    eq(heartbeatRuns.status, "failed"))).orderBy(asc(heartbeatRuns.createdAt));
  boxIt.each([
    { by: "a member", into: "the person's own run while it worked" }, { by: "a member", into: "the server's own run at its start" },
    { by: "the owner", into: "the person's own run while it worked" }, { by: "the owner", into: "the server's own run at its start" },
  ] as const)("asks whose answer to a card the failed run took in: $by answered, into $into", async ({ by, into }) => {
    const { say, press } = await started("the owner");
    await failsAfterItsTurn(() => say("Check May."));
    const [first, last] = await failedRuns(), card = await answered(by);
    if (into === "the server's own run at its start") {
      await t.db.update(heartbeatRuns).set({ contextSnapshot: { ...last!.contextSnapshot, interactionId: card } }).where(eq(heartbeatRuns.id, last!.id));
    } else {
      // The stand-in model's turn is over at once. The product's own two steps of taking the answer in are done with the run open once more.
      await t.db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, first!.id));
      const identity = await reserveSteeredIdentity(t.db, { companyId: t.companyId, issueId: t.issueId, runId: first!.id, messageId: card, source: "interaction" });
      await t.db.transaction(tx => acceptSteeredIdentity(tx, identity!));
      await t.db.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, first!.id));
    }
    expect(await press("the owner")).toMatchObject(succeeded);
    if (by === "the owner") {
      expect((await t.turns()).map(({ before }) => before)).toEqual([0, 1, 2, 3, 4]);
      return;
    }
    await expectNewConversation();
    expect(await reason()).toBe("another person works on this task now");
  }, 300_000);

  boxIt("begins a new conversation when nobody is known to have started the failed run", async () => {
    const { server, press } = await started("the owner");
    await failsAfterItsTurn(() => server.wake());
    expect(await press("the owner")).toMatchObject(succeeded);
    await expectNewConversation();
    expect(await reason()).not.toBe("another person works on this task now");
  }, 300_000);

  boxIt.each([{ writer: "the owner" }, { writer: "a stranger" }] as const)("works after a run that got no sandbox at all: $writer writes in the chat, the owner presses", async ({ writer }) => {
    const { server, say, press } = await started(writer);
    expect(await server.pause()).toMatchObject({ closed: 1, failed: 0 });
    t.refuseBoxes(true);
    expect(await say("Check May.")).toMatchObject(failed);
    t.refuseBoxes(false);
    expect(await t.turns()).toHaveLength(2);
    expect(await press("the owner")).toMatchObject(succeeded);
    await expectNewConversation();
  }, 300_000);
});
