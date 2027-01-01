// Fork: a person stops a run in the middle of its turn. The provider confirms the Stop, and then the turn never ends. After ten minutes the run ends
// as cancelled by that person: the sandbox is stopped, its files are saved, and the stopped work is not taken up again. What the person writes after
// the Stop is answered, in the same conversation from its last saved turn, and so is what somebody else wrote before it.
// Real queue, routes, workers, executor, Runner and store. The provider of the sandbox and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterEach, expect, it } from "vitest";
import { agentWakeupRequests, authUsers, companyMemberships, heartbeatRunEvents, heartbeatRuns, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";
import { personStoppedTurn } from "../person-stop-result.js";
import { requestedRunCancellation } from "../run-cancellation.js";

const PRESS = { requestedAt: "2026-12-24T12:00:00.000Z", userId: "person" };
const SETTINGS = ["PAPERCLIP_CROSS_PROCESS_WORK", "PAPERCLIP_SERVER_ROLE", "HEARTBEAT_SCHEDULER_ENABLED", "TEST_CONFIRMED_STOP_ENDS_WITHIN_MS", "PAPERCLIP_AGENT_CHAT_STEERING"] as const;

describeEmbeddedPostgres("a turn that never ends after the provider confirmed a person's Stop", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>> | undefined;
  const before = Object.fromEntries(SETTINGS.map(name => [name, process.env[name]]));
  afterEach(async () => {
    for (const [name, value] of Object.entries(before)) if (value === undefined) delete process.env[name]; else process.env[name] = value;
    await t?.close();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const post = async (url: string, body: unknown, method = "POST") => {
    const response = await fetch(url, { method, headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
    return { status: response.status, body: await response.json() as Record<string, unknown> };
  };

  it.each([
    ["a confirmed Stop", { personStop: PRESS }, true], ["a Stop that is still being answered", { personStop: { ...PRESS, pending: ["press"] } }, false],
    ["messages of an earlier Stop that came back", { personStop: { ...PRESS, pending: [], returned: ["message"] } }, false],
    ["a Pause of the agent", { personStop: PRESS, pauseTurnStop: { requestedAt: PRESS.requestedAt } }, false],
    ["a Pause of the task", { personStop: PRESS, treeHoldTurnStop: { holdId: "hold" } }, false], ["a Pause of the company", { personStop: PRESS, pauseStop: { holds: ["company_paused"] } }, false],
    ["a Runner that didn't answer", { stopReason: "failed" }, false], ["no record", null, false],
  ])("counts as a turn that a person stopped, or not: %s", (_name, result, stopped) => { expect(personStoppedTurn(result)).toBe(stopped); });

  it("cancels the run as of the Stop, and any other run as of now", () => {
    const from = Date.now(), time = (result: Record<string, unknown>) => Date.parse(requestedRunCancellation({ cancelledByActorType: "user", ...result }, "Cancelled by a user").recordedAt);
    expect(time({ turnStoppedAt: PRESS.requestedAt })).toBe(Date.parse(PRESS.requestedAt));
    for (const result of [{}, { turnStoppedAt: "no time" }, { turnStoppedAt: new Date(from + 3_600_000).toISOString() }]) expect(time(result)).toBeGreaterThanOrEqual(from);
  });

  boxIt.each([
    ["one server, the person writes later", false, false, "later"], ["several servers, pressed on another one, the person writes at once", true, true, "at once"],
    ["several servers, pressed on the one that has the run, the person writes later", true, false, "later"], ["one server, somebody else's message has waited", false, false, "somebody else, before"],
    ["one server, somebody else's message has waited, and the person then sets the task to blocked", false, false, "somebody else, before", "blocked"],
    ["one server, somebody else's message has waited, and the person then moves the task to the backlog", false, false, "somebody else, before", "backlog"],
    ["several servers, pressed on another one, somebody else's message has waited, and the person then sets the task to blocked", true, true, "somebody else, before", "blocked"],
    ["several servers, pressed on another one, somebody else's message has waited, and the person then moves the task to the backlog", true, true, "somebody else, before", "backlog"],
  ] as [string, boolean, boolean, "later" | "at once" | "somebody else, before", ("blocked" | "backlog")?][])("ends its run without going on, and answers what waits: %s", async (_name, several, elsewhere, says, decides) => {
    Object.assign(process.env, { PAPERCLIP_CROSS_PROCESS_WORK: String(several), PAPERCLIP_SERVER_ROLE: several ? "controller" : "all", HEARTBEAT_SCHEDULER_ENABLED: "true", TEST_CONFIRMED_STOP_ENDS_WITHIN_MS: "20000" });
    const other = says === "somebody else, before", words = other ? "And what about May?" : "Check April too.", colleague = randomUUID();
    // Otherwise what somebody else writes goes straight into the running turn, and nothing waits.
    if (other) process.env.PAPERCLIP_AGENT_CHAT_STEERING = "false"; else delete process.env.PAPERCLIP_AGENT_CHAT_STEERING;
    t = await sandboxConversation(fixture);
    const { db, companyId, issueId } = t;
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)).orderBy(asc(heartbeatRuns.createdAt));
    const holder = await t.startController();
    await holder.work();
    expect(await holder.wake()).toMatchObject({ status: "succeeded" });
    await holder.pause();
    await waitForCondition("the conversation to be saved", async () => (await db.select().from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, issueId))).some(row => row.status === "current"), 30_000);
    await t.holdNext(["--accept-interrupt-without-terminal"]);
    void holder.say("Check March again.").catch(() => undefined);
    await waitForCondition("the turn to write", async () => {
      const run = (await runs())[1];
      return run !== undefined && (await db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
        .where(eq(heartbeatRunEvents.runId, run.id))).filter(event => event.type === "item.delta").length >= 20;
    }, 120_000);
    const stoppedRun = (await runs())[1]!.id, pressing = elsewhere ? await t.startController() : holder;
    if (elsewhere) await pressing.work();
    const server = await pressing.serve();
    const pass = async () => {
      for (const one of new Set([holder, pressing])) await one.pass().catch(() => undefined);
      await new Promise(done => setTimeout(done, 1_000));
    };
    const seen = async () => JSON.stringify({ opens: await t!.opens(), stops: t!.stops, runs: (await runs()).map(run => `${run.status} ${run.errorCode ?? "-"} ${run.error ?? ""}`) });

    const write = async () => { if (other) void holder.say(words, colleague).catch(() => undefined);
      else expect((await post(`${server}/api/issues/${issueId}/comments`, { body: words })).status).toBe(201); };
    if (other) {
      const now = new Date();
      await db.insert(authUsers).values({ id: colleague, name: "Other", email: `${colleague}@example.test`, emailVerified: true, createdAt: now, updatedAt: now });
      await db.insert(companyMemberships).values({ companyId, principalId: colleague, principalType: "user", status: "active", membershipRole: "admin" });
      const waiting = async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.status, "deferred_issue_execution")))).length;
      await write();
      await waitForCondition("somebody else's message to wait", async () => await waiting() === 1, 30_000);
      // Not where the person decides: the first look at the message is then the one after the run's end.
      if (!decides) for (let n = 0; n < 5; n++) await pass();
      expect(await waiting(), "it still waits when Stop is pressed").toBe(1);
    }
    // Confirmed, not cancelled: the turn is only waited for.
    expect(await post(`${server}/api/heartbeat-runs/${stoppedRun}/cancel`, {})).toMatchObject({ status: 200, body: { status: "running" } });
    const decide = async (body: unknown) => expect((await post(`${server}/api/issues/${issueId}`, body, "PATCH")).status).toBe(200);
    if (decides) await decide(decides === "blocked" ? { status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the figures." } } : { status: "backlog" });
    const pressedAt = Date.now(), over = async () => (await runs())[1]!.status !== "running";
    if (says === "at once") await write();
    while (Date.now() - pressedAt < 200_000 && !await over()) await pass();
    expect(await over(), await seen()).toBe(true);
    expect((await runs())[1], await seen()).toMatchObject({ id: stoppedRun, status: "cancelled", resultJson: { cancelledByActorType: "user" } });
    // As of the press, not of its confirmation: what was written in between came after the Stop.
    const { personStop, turnStoppedAt } = (await runs())[1]!.resultJson as { personStop: { requestedAt: string }; turnStoppedAt: string };
    expect(Date.parse(turnStoppedAt)).toBe(Date.parse(personStop.requestedAt));
    if (says === "later") {
      // Nobody writes: nothing goes on by itself. A next try would come 30 seconds later.
      for (const endedAt = Date.now(); Date.now() - endedAt < 45_000;) await pass();
      expect(await t.heard(), `the stopped turn is not taken up again: ${await seen()}`).toHaveLength(2);
      expect(await runs(), await seen()).toHaveLength(2);
      await write();
    }
    if (decides) {
      // Nothing starts on a task that the person has set aside. The message stays saved, and goes on when the task is open again.
      // The look at it comes only when the files of the stopped run are saved, some two minutes later.
      const why = async () => (await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.requestedByActorId, colleague),
        eq(agentWakeupRequests.status, "deferred_issue_execution")))).map(({ payload }) => (payload?.executionWait as { message?: string } | undefined)?.message);
      const words = decides === "blocked" ? "Your message waits: the task is set to Blocked." : "Your message waits: the task is in the backlog.";
      for (const endedAt = Date.now(); Date.now() - endedAt < 240_000 && !(await why()).includes(words) && (await runs()).length === 2;) await pass();
      for (let n = 0; n < 10; n++) await pass();
      expect(await t.heard(), await seen()).toHaveLength(2);
      expect(await why()).toEqual([words]);
      expect(await runs(), await seen()).toHaveLength(2);
      const [task] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, issueId));
      expect(task!.status).toBe(decides);
      await decide({ status: "in_progress" });
    }
    const saidAt = Date.now(), answered = async () => { const last = (await runs()).at(-1)!; return last.id !== stoppedRun && last.status === "succeeded"; };
    while (Date.now() - saidAt < 200_000 && !await answered()) await pass();
    console.info(`a Stop without an end (${_name}): ${await seen()}`);
    expect(await answered(), await seen()).toBe(true);
    for (let n = 0; n < 5; n++) await pass();
    const heard = await t.heard(), last = heard.at(-1)!, opens = await t.opens();
    expect(heard, await seen()).toHaveLength(3);
    expect(last.text).toContain(words);
    expect.soft(last.files, "the files of the stopped turn").toEqual(["march.txt"]);
    // Somebody else begins a conversation of their own after a turn that was cut off, as always.
    if (other) return;
    expect.soft(opens.at(-1), await seen()).toEqual({ event: "resume", thread: opens[0]!.thread });
    expect.soft(last.before, "what the conversation knows").toBe(1);
    // It doesn't remember the stopped turn, so it is told what was said there, and that a person ended it.
    expect.soft(last.text).toContain("A person ended your last turn before it was finished");
    // What the stopped turn left is kept beside the saves, never as one of them.
    const saves = await db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.runId, stoppedRun)));
    expect.soft(saves.filter(save => save.status !== "broken_off"), "no save has the open turn").toEqual([]);
  }, 600_000);
});
