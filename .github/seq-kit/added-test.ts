// Fork: a person ends a turn that has already written and used a tool, by closing its task for example, and then writes again. That ends
// the work and not the conversation: the message is answered in it. When the ended turn is in a save, the agent knows it. When it is in
// none, the conversation goes on from the last saved turn, and both the agent and the person are told so.
// Real queue, routes, workers, executor, Runner, store and PostgreSQL, with one server process and with several. Stand-ins only for the
// sandbox provider and the model.
// The cases stand in four files, person-ends-turn*.fork.integration.test.ts: the lanes of the CI share out files, and one with all of them takes half an hour.
import { randomUUID } from "node:crypto";
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agents, authUsers, companyMemberships, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "./native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "./sandbox-conversation.fork.js";

const PERSON = "This turn was ended before it was finished, and it couldn’t be saved. Your agent goes on from your last saved turn.";
const BY_PERSON = "A person ended your last turn before it was finished, and you don't remember it.", BY_AGENT = "Your last turn was ended before it was finished, and you don't remember it.";
const TOOLS = "You had already used tools in it, and what they did is not undone.", SAID = "March looks right so far.";

type How = { way: "Done" | "Cancelled" | "an agent's Cancelled" | "a Stop that is not confirmed" | "a message that interrupts"; saved: boolean;
  but?: "another person writes" | "a tool lives on" | "its files never load" | "its files load for long" | "it is still being saved" | "the server ends while it is saved" | "no turn before it"
    | "the start that waits for its files is stopped" | "the start that waits for its files is stopped, and another person writes" };

/** `ways`: the ways to end a turn, and nothing else happens. `others`: something happens between the end of the turn and the answer. */
export function endedTurnCases(processes: "one server process" | "several", which: "ways" | "others") {
describeEmbeddedPostgres("a turn that was ended in the middle", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>> | undefined;
  const several = { PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller", HEARTBEAT_SCHEDULER_ENABLED: "true" };
  const before = Object.fromEntries(Object.keys(several).map(name => [name, process.env[name]]));
  afterEach(async () => {
    for (const [name, value] of Object.entries(before)) if (value === undefined) delete process.env[name]; else process.env[name] = value;
    // The cases share a company. The next one's server would go on with what a failed case left open.
    if (t) {
      await t.db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, t.issueId));
      await t.db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, t.companyId),
        inArray(heartbeatRuns.status, ["queued", "scheduled_retry", "running"])));
    }
    await t?.close();
    t = undefined;
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const call = async (method: string, url: string, body: unknown, who: Record<string, string> = {}) => {
    const response = await fetch(url, { method, headers: { "content-type": "application/json", ...who }, body: JSON.stringify(body) });
    return { status: response.status, body: await response.json() as Record<string, unknown> };
  };

  const cases: How[] = [
    ...(["Done", "Cancelled", "a Stop that is not confirmed", "a message that interrupts"] as const).flatMap(way => [{ way, saved: true }, { way, saved: false }]),
    { way: "an agent's Cancelled", saved: false },
    { way: "Done", saved: true, but: "another person writes" }, { way: "Done", saved: false, but: "another person writes" },
    { way: "Done", saved: false, but: "a tool lives on" }, { way: "Done", saved: false, but: "its files never load" }, { way: "Done", saved: false, but: "its files load for long" },
    { way: "Done", saved: false, but: "the start that waits for its files is stopped" }, { way: "Done", saved: false, but: "the start that waits for its files is stopped, and another person writes" },
    ...(["Done", "Cancelled"] as const).map(way => ({ way, saved: true, but: "it is still being saved" as const })), { way: "Done", saved: true, but: "the server ends while it is saved" }, { way: "Done", saved: false, but: "no turn before it" },
    { way: "Done", saved: true, but: "no turn before it" }, { way: "a message that interrupts", saved: true, but: "no turn before it" },
  ];
  boxIt.each(cases.filter(how => (how.but === undefined) === (which === "ways")).map(how => ({ but: "nothing else", ...how, processes })))(
    "is followed by the next message: ended by $way, saved: $saved, $but, $processes", async how => {
    if (how.processes === "several") Object.assign(process.env, several); else for (const name of Object.keys(several)) delete process.env[name];
    t = await sandboxConversation(fixture);
    const { db, companyId, issueId } = t, conversation = t, earlier = how.but === "no turn before it" ? 0 : 1;
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)).orderBy(asc(heartbeatRuns.createdAt));
    const saves = async () => (await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, issueId)))
      .filter(row => row.status === "current").map(row => row.runId);
    const holder = await t.startController();
    await holder.work();
    if (earlier) {
      expect(await holder.wake()).toMatchObject({ status: "succeeded" });
      await holder.pause();
      await waitForCondition("the first turn to be saved", async () => (await saves()).length > 0, 30_000);
    }
    await t.holdNext();
    void (earlier ? holder.say("Check March again.") : holder.wake()).catch(() => undefined);
    await waitForCondition("the turn to write and to use a tool", async () => {
      const run = (await runs())[earlier];
      const types = run ? (await db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run.id))).map(event => event.type) : [];
      return types.filter(type => type === "item.delta").length >= 20 && types.includes("tool.execution.completed");
    }, 120_000);
    const endedRun = (await runs())[earlier]!.id;
    let holds = holder, api = `${await holder.serve()}/api`;
    const status = async () => (await runs()).find(run => run.id === endedRun)!.status;

    // Every save of the ended turn is refused: then only its sandbox has it.
    const losing = how.saved ? undefined : setInterval(() => conversation.loseNextSave(), 5);
    if (how.but === "a tool lives on") t.letToolLiveOn();
    if (how.but === "its files never load") t.letFilesLoad(Number.POSITIVE_INFINITY, "silent");
    const stopsTheStart = how.but?.startsWith("the start that waits for its files is stopped");
    if (how.but === "its files load for long" || stopsTheStart) t.letFilesLoad(110_000, "answers");
    const writer: Record<string, string> = {};
    const another = async () => {
      const id = writer["x-test-user"] = randomUUID(), now = new Date();
      await db.insert(authUsers).values({ id, name: "Other", email: `${id}@example.test`, emailVerified: true, createdAt: now, updatedAt: now });
      await db.insert(companyMemberships).values({ companyId, principalId: id, principalType: "user", status: "active", membershipRole: "admin" });
    };
    if (how.but === "another person writes") await another();
    const say = async (more: Record<string, unknown> = {}) =>
      expect(await call("POST", `${api}/issues/${issueId}/comments`, { body: "Check April too.", ...more }, writer)).toMatchObject({ status: 201 });
    if (how.way === "a message that interrupts") await say({ interrupt: true });
    else if (how.way === "a Stop that is not confirmed") {
      // The Runner stands still, and goes on only after the server has given the turn up.
      const hung = t.hangRunner(), pressed = call("POST", `${api}/heartbeat-runs/${endedRun}/cancel`, {});
      await waitForCondition("the turn to be given up", async () => await status() === "cancelled", 120_000);
      for (const pid of hung) try { process.kill(pid, "SIGCONT"); } catch { /* the sandbox was stopped before */ }
      expect(await pressed).toMatchObject({ status: 200 });
      await say();
    } else {
      const by: Record<string, string> = {};
      if (how.way === "an agent's Cancelled") {
        const [lead] = await db.insert(agents).values({ companyId, name: "Lead", role: "ceo", status: "active", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
        const [task] = await db.insert(issues).values({ companyId, title: "Lead the work", status: "in_progress", priority: "medium", assigneeAgentId: lead!.id }).returning();
        const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: lead!.id, invocationSource: "assignment", status: "running", startedAt: new Date(),
          issueId: task!.id, contextSnapshot: { issueId: task!.id } }).returning();
        Object.assign(by, { "x-test-agent": lead!.id, "x-test-run": run!.id });
      }
      const slow = how.but === "it is still being saved" || how.but === "the server ends while it is saved";
      if (slow) t.slowSaves(15_000);
      const closedAt = Date.now();
      expect(await call("PATCH", `${api}/issues/${issueId}`, { status: how.way === "Done" ? "done" : "cancelled" }, by)).toMatchObject({ status: 200 });
      if (slow) {
        // The person who closed the task isn't kept waiting for the save, and it is still going on now.
        expect(Date.now() - closedAt, "the answer to the click").toBeLessThan(10_000);
        await waitForCondition("the save to begin", async () => conversation.slowSavesBegun() > 0, 60_000);
        expect((await saves()).includes(endedRun)).toBe(false);
      }
      if (how.but === "the server ends while it is saved") {
        await (holder as typeof holder & { kill(): Promise<void> }).kill();
        t.slowSaves(0);
        holds = await t.startController();
        await holds.work();
        api = `${await holds.serve()}/api`;
      }
      await say({ reopen: true });
    }
    let words = "Check April too.";
    if (stopsTheStart) {
      for (const end = Date.now() + 90_000; conversation.askedForFiles() < 2 && Date.now() < end; await new Promise(done => setTimeout(done, 500))) await holds.pass().catch(() => undefined);
      expect(conversation.askedForFiles(), "the start waits for the files").toBeGreaterThan(1);
      const waits = (await runs()).at(-1)!;
      expect(waits.status).toBe("running");
      expect(await call("POST", `${api}/heartbeat-runs/${waits.id}/cancel`, {})).toMatchObject({ status: 200 });
      await waitForCondition("the start to end", async () => (await runs()).find(run => run.id === waits.id)!.status === "cancelled", 60_000);
      t.letFilesLoad(0, "answers");
      if (how.but!.endsWith("another person writes")) await another();
      // The Stop gave the first message back. This one stands for it.
      words = "Check June instead.";
      expect(await call("POST", `${api}/issues/${issueId}/comments`, { body: words, reopen: true }, writer)).toMatchObject({ status: 201 });
    }
    const saidAt = Date.now(), answered = async () => (await conversation.heard()).some(turn => turn.text!.includes(words)) && (await runs()).at(-1)!.status === "succeeded";
    while (Date.now() - saidAt < 200_000 && !await answered()) { await holds.pass().catch(() => undefined); await new Promise(done => setTimeout(done, 500)); }
    clearInterval(losing);

    const heard = await t.heard(), last = heard.at(-1)!, opens = await t.opens();
    const told = (await db.select().from(issueComments).where(eq(issueComments.issueId, issueId))).filter(comment => comment.authorType !== "user").map(comment => comment.body);
    const seen = JSON.stringify({ opens, told, before: heard.map(turn => turn.before), runs: (await runs()).map(run => `${run.status} ${run.errorCode ?? "-"} ${run.error ?? ""}`) });
    expect(await answered(), seen).toBe(true);
    expect(await status()).toBe("cancelled");
    // A server that ended in the middle of the save may have left none. The conversation then goes on without that turn.
    const saved = how.but === "the server ends while it is saved" ? (await saves()).includes(endedRun) : how.saved;
    process.stdout.write(`ENDED-TURN ${how.way}, ${how.but}: own save ${(await saves()).includes(endedRun)} (wanted ${saved}); saves ${(await saves()).length}; opened as ${JSON.stringify(opens.at(-1))}, first thread ${opens[0]?.thread}; knows ${last.before} turns of ${earlier + 1}; files ${JSON.stringify(last.files)}; heard ${heard.length} of ${earlier + 2}; told ${JSON.stringify(told.map(body => body?.slice(0, 60)))}\n`);
    expect.soft((await saves()).includes(endedRun), "the ended turn has a save of its own").toBe(saved);
    // The ended turn isn't taken up again, and the message is worked on once, with the files of that turn.
    expect(heard, seen).toHaveLength(earlier + 2);
    expect(last.text).toContain(words);
    expect(last.files).toEqual(["march.txt"]);
    const sameConversation = how.but === "nothing else" || how.but === "no turn before it" && how.saved || how.but === "its files load for long" || how.but === "the start that waits for its files is stopped" || how.but === "it is still being saved" || how.but === "the server ends while it is saved", withoutIt = sameConversation && !saved;
    expect.soft(opens.at(-1), seen).toEqual(sameConversation ? { event: "resume", thread: opens[0]!.thread } : { event: "start", thread: expect.not.stringMatching(opens[0]!.thread) });
    expect.soft(last.before, "the turns that the agent knows").toBe(!sameConversation ? 0 : saved ? earlier + 1 : earlier);
    // Nobody is told of a loss that isn't one, and nobody is left without a word about one.
    expect.soft(told.filter(body => body === PERSON), JSON.stringify(told)).toHaveLength(withoutIt ? 1 : 0);
    expect.soft(told.filter(body => body.startsWith("New session")), JSON.stringify(told)).toHaveLength(sameConversation ? 0 : 1);
    expect.soft([how.way === "an agent's Cancelled" ? BY_AGENT : BY_PERSON, TOOLS, SAID].map(words => last.text!.includes(words)), last.text)
      .toEqual([withoutIt, withoutIt, withoutIt]);
  }, 480_000);
});
}
