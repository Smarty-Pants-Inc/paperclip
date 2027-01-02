// Fork: a person's Stop reaches a run whose sandbox doesn't answer any more. The run waits two minutes for its turn to end. Then the
// sandbox is stopped, its files are saved, and the next message is answered: in the same conversation, from its last saved turn.
// Real queue, routes, workers, executor, Runner and store, with cross-process work on, as on HQ's server.
import { and, asc, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";
import { executionProjectionForRun } from "../execution-projection.js";
import { lastSavedTurnPersonNotice } from "./last-saved-turn-pin.fork.js";

const PERSON = lastSavedTurnPersonNotice({ answers: 0, sandbox: "restarted", ended: { person: true, tools: false } });

describeEmbeddedPostgres("a person's Stop when the sandbox doesn't answer", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>> | undefined;
  const SETTINGS = { PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller", HEARTBEAT_SCHEDULER_ENABLED: "true" };
  const before = Object.fromEntries(Object.keys(SETTINGS).map(name => [name, process.env[name]]));
  beforeEach(() => { Object.assign(process.env, SETTINGS); });
  afterEach(async () => {
    for (const [name, value] of Object.entries(before)) if (value === undefined) delete process.env[name]; else process.env[name] = value;
    await t?.close();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 2);

  const post = async (url: string, body: unknown) => {
    const response = await fetch(url, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
    return { status: response.status, body: await response.json() as Record<string, unknown> };
  };
  const alive = (pid: number) => { try { process.kill(pid, 0); return true; } catch { return false; } };

  boxIt.each([
    { turn: "second", server: "another server", says: "at once", next: "whichever server is quicker" },
    { turn: "second", server: "the server that has the run", says: "later", next: "the same server" },
    { turn: "second", server: "the server that has the run", says: "later", next: "another server" },
    { turn: "first", server: "the server that has the run", says: "at once", next: "the same server" },
  ] as const)("answers the next message: the $turn turn hangs, Stop is pressed on $server, the person writes $says, the next start is taken by $next", async how => {
    t = await sandboxConversation(fixture);
    const { db, companyId, issueId } = t, earlier = how.turn === "second" ? 1 : 0;
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)).orderBy(asc(heartbeatRuns.createdAt));
    let holder = await t.startController();
    await holder.work();
    if (earlier) {
      expect(await holder.wake()).toMatchObject({ status: "succeeded" });
      await holder.pause();
      await waitForCondition("the conversation to be saved", async () => (await db.select().from(nativeHarnessBackups)
        .where(eq(nativeHarnessBackups.issueId, issueId))).some(row => row.status === "current"), 30_000);
    }
    await t.holdNext();
    void (earlier ? holder.say("Check March again.") : holder.wake()).catch(() => undefined);
    await waitForCondition("the turn to write", async () => {
      const run = (await runs())[earlier];
      return run !== undefined && (await db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
        .where(eq(heartbeatRunEvents.runId, run.id))).filter(event => event.type === "item.delta").length >= 20;
    }, 120_000);
    const stoppedRun = (await runs())[earlier]!.id;
    let pressing = how.server === "another server" ? await t.startController() : holder;
    if (pressing !== holder) await pressing.work();
    let server = await pressing.serve();
    const pass = async () => {
      for (const one of new Set([holder, pressing])) await one.pass().catch(() => undefined);
      await new Promise(done => setTimeout(done, 1_000));
    };

    const hung = t.hangRunner();
    expect(hung.length).toBeGreaterThan(0);
    const pressedAt = Date.now(), stopped = await post(`${server}/api/heartbeat-runs/${stoppedRun}/cancel`, {});
    expect(stopped).toMatchObject({ status: 200, body: { status: "cancelled" } });
    if (how.says === "later") {
      // Nobody writes: the sandbox is stopped, and nothing goes on by itself.
      const stoppedOnce = async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, stoppedRun))).some(lease => lease.cleanupStatus === "success");
      while (Date.now() - pressedAt < 180_000 && !await stoppedOnce()) await pass();
      expect(await stoppedOnce(), "the sandbox is stopped").toBe(true);
      for (let n = 0; n < 10; n++) await pass();
      expect(await t.heard(), "the stopped turn is not taken up again").toHaveLength(earlier + 1);
      if (how.next === "another server") {
        // It has nothing of this conversation on its own disk.
        await holder.kill();
        holder = pressing = await t.startController();
        await holder.work();
        server = await holder.serve();
      }
    }
    const saidAt = Date.now();
    expect((await post(`${server}/api/issues/${issueId}/comments`, { body: "Check April too." })).status).toBe(201);
    if (how.says === "at once") {
      await waitForCondition("the message to wait", async () => (await runs()).length === earlier + 2, 20_000);
      expect((await executionProjectionForRun(db, companyId, (await runs()).at(-1)!.id))?.label).toBe("Waiting for previous run to stop");
    }
    const answered = async () => { const last = (await runs()).at(-1)!; return last.id !== stoppedRun && last.status === "succeeded"; };
    while (Date.now() - saidAt < 200_000 && !await answered()) await pass();
    const seen = JSON.stringify({ seconds: [Math.round((Date.now() - pressedAt) / 1000), Math.round((Date.now() - saidAt) / 1000)], opens: await t.opens(), stops: t.stops,
      runs: (await runs()).map(run => `${run.status} ${run.errorCode ?? "-"} ${run.error ?? ""}`) });
    console.info(`stop without an answer (${how.turn} turn, next start: ${how.next}): ${seen}`);
    expect(await answered(), seen).toBe(true);
    for (let n = 0; n < 5; n++) await pass();

    // Only the person's new message was worked on, once, and with the files of the stopped turn.
    const heard = await t.heard(), last = heard.at(-1)!;
    expect(heard, seen).toHaveLength(earlier + 2);
    expect(last.text).toContain("Check April too.");
    expect(last.files, "the files of the stopped turn").toEqual(["march.txt"]);
    // The same conversation, as it was saved last. Without a saved turn there is none to go on from.
    const opens = await t.opens(), told = (await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId)))).map(comment => comment.body);
    expect.soft(opens.at(-1), seen).toEqual(earlier ? { event: "resume", thread: opens[0]!.thread } : { event: "start", thread: expect.not.stringMatching(opens[0]!.thread) });
    expect.soft(last.before, "what the conversation knows").toBe(earlier);
    expect.soft(told.filter(body => body === PERSON), JSON.stringify(told)).toHaveLength(earlier);
    expect.soft(told.filter(body => body.includes("press Retry") || body.startsWith("Couldn't answer your message")), "nothing asks for a Retry that isn't needed").toEqual([]);
    // Never two at once: the old Runner's sandbox was stopped before the conversation opened again, and nothing of it is left.
    expect(t.stops[0]!.at).toBeLessThan((await t.openedAt()).at(-1)!);
    expect(hung.filter(alive)).toEqual([]);
  }, 480_000);
});
