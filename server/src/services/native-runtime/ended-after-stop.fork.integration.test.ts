// Fork: a person's Stop isn't confirmed in time, and the server ends the run. The turn comes to its own end after that, and is saved. A Stop
// ends the work, not the conversation: the next message goes on in it, with the stopped turn, and nobody is told that something is
// missing. When that turn could not be saved, it goes on from the last saved one.
// Real queue, routes, workers, executor, Runner and store, with one server process and with several.
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeHarnessBackups, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { stoppedTurnEndedAndSaved } from "./stopped-turn-end.fork.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";

const CUT = "The agent’s computer stopped in the middle of the last answer. Your agent goes on, but doesn’t remember what it did there. The files are still in place, but some may be half done.";
const ENDED = "This turn was ended before it was finished, and it couldn’t be saved. Your agent goes on from your last saved turn.";

describeEmbeddedPostgres("a stopped turn that came to a proper end", () => {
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
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 3);

  const post = async (url: string, body: unknown) => {
    const response = await fetch(url, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
    return { status: response.status, body: await response.json() as Record<string, unknown> };
  };
  const alive = (pid: number) => { try { process.kill(pid, 0); return true; } catch { return false; } };

  const cases = [
    { ends: "with a new Runner, after the old one hung and died", next: "the same server", saved: true },
    { ends: "with a new Runner, after the old one hung and died", next: "a server that was started after it", saved: true },
    { ends: "by itself, a little late", next: "the same server", saved: true },
    { ends: "by itself, a little late", next: "a server that was started after it", saved: true },
    { ends: "with a new Runner, after the old one hung and died", next: "the same server", saved: false },
    { ends: "with a new Runner, after the old one hung and died in the first turn", next: "the same server", saved: true },
  ] as const;
  boxIt.each(["one server process", "several"].flatMap(processes => cases.map(how => ({ ...how, processes }))))(
    "is followed by the next message: it ends $ends, $next answers, saved: $saved, $processes", async how => {
    if (how.processes === "several") Object.assign(process.env, several); else for (const name of Object.keys(several)) delete process.env[name];
    t = await sandboxConversation(fixture);
    const { db, companyId, issueId } = t, conversation = t, earlier = how.ends.includes("in the first turn") ? 0 : 1;
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)).orderBy(asc(heartbeatRuns.createdAt));
    const holder = await t.startController();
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
    let holds = holder, server = await holder.serve();
    const pass = async () => { await holds.pass().catch(() => undefined); await new Promise(done => setTimeout(done, 1_000)); };
    const losing = how.saved ? undefined : setInterval(() => conversation.loseNextSave(), 5);

    const hung = t.hangRunner();
    expect(hung.length).toBeGreaterThan(0);
    const pressedAt = Date.now(), stopped = await post(`${server}/api/heartbeat-runs/${stoppedRun}/cancel`, {});
    expect(stopped).toMatchObject({ status: 200, body: { status: "cancelled" } });
    // The server puts a new Runner in its place, which opens the conversation and ends the stopped turn. Or the old one answers after all.
    if (how.ends.startsWith("with a new Runner")) t.stopRunner();
    else for (const pid of hung) process.kill(pid, "SIGCONT");
    // Nobody writes: the sandbox is stopped, and nothing goes on by itself.
    const stoppedOnce = async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, stoppedRun))).some(lease => lease.cleanupStatus === "success");
    while (Date.now() - pressedAt < 170_000 && !await stoppedOnce()) await pass();
    expect(await stoppedOnce(), "the sandbox is stopped").toBe(true);
    for (let n = 0; n < 10; n++) await pass();
    clearInterval(losing);
    expect(await t.heard(), "the stopped turn is not taken up again").toHaveLength(earlier + 1);
    const saves = (await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, issueId))).filter(row => row.status === "current").map(row => row.runId);
    expect(saves.includes(stoppedRun), "the stopped turn has its own save").toBe(how.saved);
    if (how.ends === "with a new Runner, after the old one hung and died" && how.saved && how.next === "the same server") {
      // The new Runner can also write such an end down as a failed one, with a code of its own. What counts then, on these very rows. Nothing of it stays.
      const undone = new Error("undone"), [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, stoppedRun));
      const goesOn = async (change: { code?: string; recoverable?: boolean; saveIsOlder?: boolean; run?: Partial<typeof heartbeatRuns.$inferInsert> }) => {
        let answer: boolean | undefined;
        await db.transaction(async tx => {
          const error = JSON.stringify({ status: "failed", error: { code: change.code ?? "provider_turn_lost_on_restore", message: "The previous turn is no longer active.", recoverable: change.recoverable ?? true } });
          await tx.execute(sql`update heartbeat_run_events set event_type = 'turn.failed', payload = case when payload ? 'prpEvent' then jsonb_set(payload, '{prpEvent,payload}', ${error}::jsonb) else ${error}::jsonb end
            where run_id = ${stoppedRun}::uuid and event_type in ('turn.completed', 'turn.failed', 'turn.interrupted', 'turn.cancelled')`);
          await tx.update(heartbeatRuns).set({ ...change.run, runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{sessionCheckpoint,terminal}',
            ${heartbeatRuns.runnerProfileJson}#>'{sessionCheckpoint,terminal}' || '{"runTerminalState":"failed","turnTerminalState":"failed"}'::jsonb)` }).where(eq(heartbeatRuns.id, stoppedRun));
          if (change.saveIsOlder) await tx.execute(sql`update native_harness_backups set created_at = created_at - interval '1 minute' where run_id = ${stoppedRun}::uuid`);
          answer = await stoppedTurnEndedAndSaved(tx as unknown as Db, { companyId, issueId, runId: stoppedRun, providerLeaseId: lease!.providerLeaseId });
          throw undone;
        }).catch(error => { if (error !== undone) throw error; });
        return answer;
      };
      const { resultJson } = (await runs()).find(run => run.id === stoppedRun)!;
      expect.soft(await goesOn({}), "over with the old Runner, and saved after that").toBe(true);
      expect.soft(await goesOn({ recoverable: false }), "a conversation that the Runner didn't open again").toBe(false);
      expect.soft(await goesOn({ code: "provider_process_exited" }), "another failure").toBe(false);
      expect.soft(await goesOn({ saveIsOlder: true }), "a save from before that end").toBe(false);
      expect.soft(await goesOn({ run: { status: "failed" } }), "a run that failed").toBe(false);
      expect.soft(await goesOn({ run: { resultJson: { ...resultJson, cancelledByActorType: "system" } } }), "a run that no person stopped").toBe(false);
    }
    if (how.next !== "the same server") {
      await (holder as typeof holder & { kill(): Promise<void> }).kill();
      holds = await t.startController();
      await holds.work();
      server = await holds.serve();
    }
    const saidAt = Date.now();
    expect((await post(`${server}/api/issues/${issueId}/comments`, { body: "Check April too." })).status).toBe(201);
    const answered = async () => { const last = (await runs()).at(-1)!; return last.id !== stoppedRun && last.status === "succeeded"; };
    while (Date.now() - saidAt < 200_000 && !await answered()) await pass();
    const seen = JSON.stringify({ seconds: [Math.round((Date.now() - pressedAt) / 1000), Math.round((Date.now() - saidAt) / 1000)], opens: await t.opens(), stops: t.stops,
      runs: (await runs()).map(run => `${run.status} ${run.errorCode ?? "-"} ${run.error ?? ""}`) });
    console.info(`a stopped turn that ended (${how.ends}, ${how.next}, saved ${how.saved}, ${how.processes}): ${seen}`);
    expect(await answered(), seen).toBe(true);
    for (let n = 0; n < 5; n++) await pass();

    // Only the person's new message was worked on, once, and with the files of the stopped turn.
    const heard = await t.heard(), last = heard.at(-1)!;
    expect(heard, seen).toHaveLength(earlier + 2);
    expect(last.text).toContain("Check April too.");
    expect(last.files, "the files of the stopped turn").toEqual(["march.txt"]);
    // The same conversation, with the stopped turn in it. Not saved, that turn alone is missing, and the person is told.
    const opens = await t.opens(), told = (await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId)))).map(comment => comment.body);
    expect.soft(opens.at(-1), seen).toEqual({ event: "resume", thread: opens[0]!.thread });
    expect.soft(last.before, "what the conversation knows, the stopped turn as well").toBe(how.saved ? earlier + 1 : earlier);
    expect.soft(told.filter(body => body === CUT || body === ENDED || body.startsWith("New session")), JSON.stringify(told)).toEqual(how.saved ? [] : [ENDED]);
    expect.soft(told.filter(body => body.includes("press Retry") || body.startsWith("Couldn't answer your message")), "nothing asks for a Retry that isn't needed").toEqual([]);
    // Never two at once: the old Runner's sandbox was stopped before the conversation opened again, and nothing of it is left.
    expect(t.stops[0]!.at).toBeLessThan((await t.openedAt()).at(-1)!);
    expect(hung.filter(alive)).toEqual([]);
  }, 480_000);
});
