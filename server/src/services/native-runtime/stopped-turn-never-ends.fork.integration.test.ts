// Fork: a person stops a run in the middle of its turn. The provider confirms the Stop, and then the turn never ends. After ten minutes the run ends
// as cancelled by that person: the sandbox is stopped, its files are saved, and the stopped work is not taken up again. What the person writes after
// the Stop is answered, in the same conversation from its last saved turn, and so is what somebody else wrote before it.
// Real queue, routes, workers, executor, Runner and store. The provider of the sandbox and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agentWakeupRequests, authUsers, companyMemberships, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";
import { heartbeatService } from "../heartbeat.js";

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
  const post = async (url: string, body: unknown) => {
    const response = await fetch(url, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
    return { status: response.status, body: await response.json() as Record<string, unknown> };
  };

  boxIt.each([
    ["one server, the person writes later", false, false, "later"], ["several servers, pressed on another one, the person writes at once", true, true, "at once"],
    ["several servers, pressed on the one that has the run, the person writes later", true, false, "later"], ["one server, somebody else's message has waited", false, false, "somebody else, before"],
  ] as const)("ends its run without going on, and answers what waits: %s", async (_name, several, elsewhere, says) => {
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
      for (let n = 0; n < 5; n++) await pass();
      expect(await waiting(), "it still waits when Stop is pressed").toBe(1);
    }
    // Confirmed, not cancelled: the turn is only waited for.
    expect(await post(`${server}/api/heartbeat-runs/${stoppedRun}/cancel`, {})).toMatchObject({ status: 200, body: { status: "running" } });
    const pressedAt = Date.now(), over = async () => (await runs())[1]!.status !== "running";
    if (says === "at once") await write();
    while (Date.now() - pressedAt < 200_000 && !await over()) await pass();
    expect(await over(), await seen()).toBe(true);
    expect((await runs())[1], await seen()).toMatchObject({ id: stoppedRun, status: "cancelled", resultJson: { cancelledByActorType: "user" } });
    if (says === "later") {
      // Nobody writes: nothing goes on by itself. A next try would come half a minute later.
      for (const endedAt = Date.now(); Date.now() - endedAt < 45_000;) await pass();
      expect(await t.heard(), `the stopped turn is not taken up again: ${await seen()}`).toHaveLength(2);
      expect(await runs(), await seen()).toHaveLength(2);
      await write();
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

  // The provider cuts the turn off by itself two seconds after the Stop. The run then ends as cancelled by nobody, and only the Stop's own mark is left.
  boxIt.each([["one server", false], ["several servers, pressed on another one", true]] as const)("stays stopped when its provider cuts the turn off right after the Stop, and answers the next message: %s", async (_name, several) => {
    Object.assign(process.env, { PAPERCLIP_CROSS_PROCESS_WORK: String(several), PAPERCLIP_SERVER_ROLE: several ? "controller" : "all", HEARTBEAT_SCHEDULER_ENABLED: "true" });
    delete process.env.TEST_CONFIRMED_STOP_ENDS_WITHIN_MS;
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
    await t.holdNext(["--interrupt-terminal-delay-ms", "2000"]);
    void holder.say("Check March again.").catch(() => undefined);
    await waitForCondition("the turn to write", async () => {
      const run = (await runs())[1];
      return run !== undefined && (await db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
        .where(eq(heartbeatRunEvents.runId, run.id))).filter(event => event.type === "item.delta").length >= 20;
    }, 120_000);
    const stoppedRun = (await runs())[1]!.id, pressing = several ? await t.startController() : holder;
    if (several) await pressing.work();
    const server = await pressing.serve(), pass = async () => {
      for (const one of new Set([holder, pressing])) await one.pass().catch(() => undefined);
      await new Promise(done => setTimeout(done, 1_000));
    };
    const seen = async () => JSON.stringify({ opens: await t!.opens(), runs: (await runs()).map(run => `${run.status} ${run.errorCode ?? "-"} ${run.contextSnapshot?.wakeReason}`) });
    expect(await post(`${server}/api/heartbeat-runs/${stoppedRun}/cancel`, {})).toMatchObject({ status: 200, body: { status: "running" } });
    for (const pressedAt = Date.now(); Date.now() - pressedAt < 60_000 && (await runs())[1]!.status === "running";) await pass();
    const ended = (await runs())[1]!;
    expect({ status: ended.status, byNobody: (ended.resultJson?.cancellation as { source?: string } | undefined)?.source }, await seen()).toEqual({ status: "cancelled", byNobody: "unknown" });
    for (let n = 0; n < 5; n++) await pass();
    expect(await runs(), await seen()).toHaveLength(2);
    // Eleven minutes later the regular look at assigned work comes by.
    for (const query of [sql`update heartbeat_runs set created_at = created_at - interval '11 minutes', started_at = started_at - interval '11 minutes', finished_at = finished_at - interval '11 minutes', updated_at = updated_at - interval '11 minutes' where company_id = ${companyId}`,
      sql`update issues set updated_at = updated_at - interval '11 minutes' where company_id = ${companyId}`]) await db.execute(query);
    expect(await heartbeatService(db).checkAssignedWorkInvariant({ companyId, issueId }), await seen()).toMatchObject({ verdict: { kind: "ok", clause: "waiting", reason: "user_stop" } });
    for (let n = 0; n < 3; n++) await pass();
    expect(await runs(), await seen()).toHaveLength(2);
    expect((await post(`${server}/api/issues/${issueId}/comments`, { body: "Check April too." })).status).toBe(201);
    const answered = async () => { const last = (await runs()).at(-1)!; return last.id !== stoppedRun && last.status === "succeeded"; };
    for (const saidAt = Date.now(); Date.now() - saidAt < 120_000 && !await answered();) await pass();
    expect(await answered(), await seen()).toBe(true);
    expect((await t.heard()).at(-1)!.text).toContain("Check April too.");
    expect(await runs(), await seen()).toHaveLength(3);
  }, 480_000);
});
