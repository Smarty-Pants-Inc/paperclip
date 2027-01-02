// Fork: a person's message broke off in mid-turn, and so did the server's own second try. The page then offers Retry. It goes on in the
// saved conversation, as a message does, as long as one of the last two turns got something done. After two that did nothing it begins a
// new one. A text that the provider refused, or a request that it rejected, isn't sent once more into the same conversation. Real queue,
// routes, workers, executor, Runner and store; only the model is a stand-in. Run with one server process and with
// PAPERCLIP_CROSS_PROCESS_WORK=true.
import { randomUUID } from "node:crypto";
import { and, asc, eq, inArray } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { authUsers, companyMemberships, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";

describeEmbeddedPostgres("Retry after the server's own second try broke off too", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>> | undefined;
  const role = { PAPERCLIP_SERVER_ROLE: "controller", HEARTBEAT_SCHEDULER_ENABLED: "true" };
  // The conversation is saved after every turn, as on a server in use.
  const saves = { PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT: "true" };
  const before = Object.fromEntries(Object.keys({ ...role, ...saves }).map(name => [name, process.env[name]]));
  afterEach(async () => {
    for (const [name, value] of Object.entries(before)) if (value === undefined) delete process.env[name]; else process.env[name] = value;
    // The cases share a company. The next one's server would go on with what a failed case left open.
    if (t) {
      await t.db.update(issues).set({ status: "cancelled", conversationAgentId: null, conversationUserId: null, conversationState: null }).where(eq(issues.id, t.issueId));
      await t.db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, t.companyId),
        inArray(heartbeatRuns.status, ["queued", "scheduled_retry", "running"])));
    }
    await t?.close();
    t = undefined;
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 2);

  /** One answered turn, then the person's message, whose turn and the server's own second try end in these ways. */
  async function brokenOff(where: "task" | "chat", ...ends: Parameters<Awaited<ReturnType<typeof sandboxConversation>>["failNext"]>) {
    Object.assign(process.env, saves, process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true" ? role : {});
    const talk = t = await sandboxConversation(fixture), { db, issueId } = talk;
    if (where === "chat") await db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, issueId));
    const server = await t.startController();
    await server.work();
    const address = `${await server.serve()}/api`;
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, talk.agentId)).orderBy(asc(heartbeatRuns.createdAt));
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    const report = async () => JSON.stringify({ task: (await task()).status, opens: await talk.opens(), heard: (await talk.heard()).map(turn => [turn.thread, turn.before]),
      runs: (await runs()).map(run => [run.status, run.errorCode, run.contextSnapshot?.wakeReason, run.contextSnapshot?.forceFreshSession]) });
    const send = async (method: string, path: string, body?: unknown, by: string = talk.owner) => {
      const answer = await fetch(`${address}${path}`, { method, headers: { "content-type": "application/json", "x-test-user": by }, body: JSON.stringify(body ?? {}) });
      expect(answer.ok, `${path} ${answer.status} ${await answer.clone().text()}`).toBe(true);
    };
    /** The server does its own work until this is so. */
    const until = async (what: string, so: () => Promise<boolean>, seconds = 120) => {
      for (const end = Date.now() + seconds * 1000; !await so(); await server.pass()) if (Date.now() > end) throw new Error(`${what}: not in ${seconds} s. ${await report()}`);
    };
    const live = async () => (await runs()).some(run => ["queued", "running", "scheduled_retry"].includes(run.status));
    /** Nothing runs, and several of the server's own rounds start nothing. */
    const quiet = async (starts: number) => {
      await until(`${starts} starts`, async () => (await runs()).length >= starts && !await live());
      for (let round = 0; round < 5; round++) await server.pass();
      expect(await live(), await report()).toBe(false);
      expect(await runs(), await report()).toHaveLength(starts);
    };
    const say = (body: string) => send("POST", `/issues/${issueId}/comments`, { body, ...(where === "chat" ? { clientRequestId: randomUUID() } : {}) });
    const retry = async (by?: string) => send("POST", `/issues/${issueId}/retry`, { observedRunId: (await runs()).at(-1)!.id, idempotencyKey: randomUUID() }, by);
    await say("The word is VIOLET. Check March.");
    await quiet(1);
    expect((await runs())[0]!.status, await report()).toBe("succeeded");
    await t.failNext(...ends);
    await say("Check May.");
    await quiet(3);
    expect((await runs()).slice(1).map(run => run.status), await report()).toEqual(["failed", "failed"]);
    expect(await task()).toMatchObject({ status: "blocked" });
    expect(new Set((await t.heard()).map(turn => turn.thread)).size, "one conversation until now").toBe(1);
    return { talk, server, runs, task, report, send, until, live, quiet, say, retry, first: (await t.heard())[0]!.thread };
  }
  const newSessionLines = async () => (await t!.db.select().from(issueComments).where(eq(issueComments.issueId, t!.issueId))).filter(line => line.body.startsWith("New session"));

  boxIt.each([["task", "broken"], ["task", "gone"], ["chat", "broken"], ["chat", "gone"]] as const)(
    "goes on in the saved conversation, in one start, for the person who pressed: %s, the turns ended %s", async (where, end) => {
      const { talk, runs, report, quiet, retry, first } = await brokenOff(where, end, end), known = (await talk.heard()).length;
      await retry();
      await quiet(4);
      const run = (await runs()).at(-1)!, turns = (await talk.heard()).slice(known);
      expect(run, await report()).toMatchObject({ status: "succeeded", responsibleUserId: talk.owner });
      expect(turns.map(turn => [turn.thread, turn.before]), await report()).toEqual([[first, known]]);
      expect(await newSessionLines()).toEqual([]);
    }, 300_000);

  boxIt("and again, as often as one of the last two turns got something done: after two that did nothing, Retry begins a new conversation", async () => {
    const { talk, runs, report, quiet, retry, first } = await brokenOff("task", "broken", "broken", "broken", "broken", "nothing", "nothing");
    await retry();
    await quiet(5);
    await retry();
    await quiet(7);
    expect(new Set((await talk.heard()).map(turn => turn.thread)), await report()).toEqual(new Set([first]));
    await retry();
    await quiet(8);
    expect((await runs()).at(-1)!.status, await report()).toBe("succeeded");
    expect((await talk.heard()).at(-1), await report()).toMatchObject({ before: 0 });
    expect((await talk.heard()).at(-1)!.thread).not.toBe(first);
  }, 420_000);

  boxIt.each([["nothing", "nothing", false], ["broken", "nothing", true], ["nothing", "broken", true]] as const)(
    "the first turn did %s, the second one %s: Retry goes on in the same conversation: %s", async (one, two, same) => {
      const { talk, report, quiet, retry, first } = await brokenOff("task", one, two);
      await retry();
      await quiet(4);
      expect((await talk.heard()).at(-1)!.thread === first, await report()).toBe(same);
    }, 300_000);

  boxIt("two presses at once make one start", async () => {
    const { talk, report, quiet, retry, first } = await brokenOff("task", "broken", "broken"), known = (await talk.heard()).length;
    await Promise.all([retry(), retry()]);
    await quiet(4);
    expect((await talk.heard()).slice(known).map(turn => turn.thread), await report()).toEqual([first]);
  }, 300_000);

  // Not on a task that is refused at once: it waits for the person after one start and offers no Retry (refused-turn-goes-on).
  boxIt.each([["task", "broken", "refused"], ["chat", "refused", "refused"], ["chat", "broken", "refused"],
    ["task", "rejected", "rejected"], ["chat", "broken", "rejected"], ["task", "rejected", "nothing"]] as const)(
    "what the provider refused or rejected isn't sent once more into the same conversation: %s, %s and then %s", async (where, first, second) => {
      const { talk, report, quiet, retry, first: old } = await brokenOff(where, first, second), known = (await talk.heard()).length;
      await retry();
      await quiet(4);
      const turns = (await talk.heard()).slice(known);
      expect(turns, await report()).toMatchObject([{ before: 0 }]);
      expect(turns[0]!.thread).not.toBe(old);
    }, 300_000);

  boxIt("somebody else's Retry on her task acts for the one who pressed", async () => {
    const { talk, runs, report, quiet, retry } = await brokenOff("task", "broken", "broken"), other = randomUUID();
    await talk.db.insert(authUsers).values({ id: other, name: "Pearl", email: `${other}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await talk.db.insert(companyMemberships).values({ companyId: talk.companyId, principalId: other, principalType: "user", status: "active", membershipRole: "owner" });
    await retry(other);
    await quiet(4);
    expect((await runs()).at(-1), await report()).toMatchObject({ status: "succeeded", responsibleUserId: other });
  }, 300_000);

  boxIt("a person's Stop of that Retry holds: nothing starts by itself, and the next message goes on in the same conversation", async () => {
    const { talk, server, runs, report, send, until, quiet, say, retry, first } = await brokenOff("task", "gone", "gone"), known = (await talk.heard()).length;
    await talk.holdNext();
    await retry();
    await until("the Retry's turn is with the model", async () => (await talk.heard()).length > known);
    await send("POST", `/heartbeat-runs/${(await runs()).at(-1)!.id}/cancel`);
    await quiet(4);
    // The stand-in holds every turn of this one process. The idle close ends it, if the Stop has left it running.
    await server.pause();
    await say("Check June.");
    await quiet(5);
    expect((await runs()).at(-1)!.status, await report()).toBe("succeeded");
    expect((await talk.heard()).slice(known).map(turn => turn.thread), await report()).toEqual([first, first]);
  }, 300_000);

  boxIt.each([["blocked", { unblockDescriptor: { owner: "board", action: "Wait for the figures." } }], ["backlog", {}]] as const)(
    "a person sets the task to %s after the two broken turns: the server starts nothing by itself", async (status, why) => {
      const { talk, task, report, send, quiet } = await brokenOff("task", "broken", "broken");
      await send("PATCH", `/issues/${talk.issueId}`, { status, ...why });
      await quiet(3);
      expect(await task(), await report()).toMatchObject({ status, ...why });
    }, 300_000);
});
