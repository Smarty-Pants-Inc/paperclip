// Fork: Pi is asked to open a saved conversation and doesn't answer. A person presses Stop, which ends that start, and writes again. The turn
// before it had been answered, or a person had stopped that one too and it came to its own end afterwards. In both cases the conversation goes
// on with everything that is in it, also on a server that was started since: it has no files of its own, and the stopped start has left its
// state in the sandbox and made a save. When nothing says that this start did nothing, a new conversation answers, in the first run.
// Real queue, routes, workers, executor, Runner and store, with one server process and with several.
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";

describeEmbeddedPostgres("a message after a person's Stop ended the start of the provider", () => {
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
    await t?.db.execute(sql`drop function if exists no_note() cascade`);
    await t?.close();
    t = undefined;
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 2);

  const post = async (url: string, body: unknown) => {
    const response = await fetch(url, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
    return { status: response.status, body: await response.json() as Record<string, unknown> };
  };

  const cases = [
    { last: "was answered", next: "the same server", settled: true },
    { last: "was answered", next: "a server that was started after it", settled: true },
    { last: "was stopped and ended by itself", next: "the same server", settled: true },
    { last: "was stopped and ended by itself", next: "a server that was started after it", settled: true },
    { last: "was stopped and ended by itself", next: "the same server", settled: false },
    { last: "was stopped and ended by itself", next: "a server that was started after it", settled: false },
  ] as const;
  boxIt.each(["one server process", "several"].flatMap(processes => cases.map(how => ({ ...how, processes }))))(
    "is heard: the turn before $last, on record that the stopped start did nothing: $settled, $next answers, $processes", async how => {
    if (how.processes === "several") Object.assign(process.env, several); else for (const name of Object.keys(several)) delete process.env[name];
    const conversation = t = await sandboxConversation(fixture);
    const { db, companyId, issueId } = t;
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)).orderBy(asc(heartbeatRuns.createdAt));
    const report = async () => JSON.stringify({ opens: await conversation.opens(), stops: conversation.stops.length,
      runs: (await runs()).map(run => `${run.status} ${run.errorCode ?? "-"} ${run.error ?? ""}`),
      holds: (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId))).map(hold => `${hold.cause} ${hold.status} ${hold.outcome}`) });
    let server = await t.startController();
    await server.work();
    let address = await server.serve(), passing: Promise<unknown> | null = null;
    /** The server's own passes go on until this is so. */
    const until = async (what: string, so: () => Promise<boolean>, seconds: number) => {
      const end = Date.now() + seconds * 1000;
      while (!await so()) {
        if (Date.now() > end) throw new Error(`${what}: not in ${seconds} s. ${await report()}`);
        passing ??= server.pass().catch(() => undefined).finally(() => { passing = null; });
        await new Promise(done => setTimeout(done, 250));
      }
    };
    const saved = (runId: string) => db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.runId, runId), eq(nativeHarnessBackups.status, "current")));
    const sandboxStopped = async (runId: string) => (await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, runId)))
      .some(lease => lease.cleanupStatus === "success");
    const say = async (body: string) => expect((await post(`${address}/api/issues/${issueId}/comments`, { body })).status).toBe(201);
    const stop = async (runId: string) => expect(await post(`${address}/api/heartbeat-runs/${runId}/cancel`, {})).toMatchObject({ status: 200 });

    expect(await server.wake()).toMatchObject({ status: "succeeded" });
    await server.pause();
    const first = (await runs())[0]!.id;
    await until("the first turn is saved", async () => (await saved(first)).length > 0, 30);
    if (how.last !== "was answered") {
      await t.holdNext();
      await say("Check March again.");
      const held = async () => (await runs())[1]?.id;
      await until("the second turn writes", async () => {
        const run = await held();
        return run !== undefined && (await db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
          .where(eq(heartbeatRunEvents.runId, run))).filter(event => event.type === "item.delta").length >= 20;
      }, 120);
      // The Stop isn't confirmed in time, and the server ends the run. Then the Runner answers after all, and the turn ends and is saved.
      const hung = t.hangRunner(), run = (await held())!;
      expect(hung.length).toBeGreaterThan(0);
      await stop(run);
      for (const pid of hung) process.kill(pid, "SIGCONT");
      await until("the stopped turn is saved and its sandbox stopped", async () => (await saved(run)).length > 0 && await sandboxStopped(run), 170);
    }
    const known = (await t.heard()).length, opened = (await t.opens()).length, earlier = (await runs()).length;

    // Without this note nobody may open the conversation from what the stopped start left behind.
    if (!how.settled) {
      await db.execute(sql`create function no_note() returns trigger language plpgsql as $$ begin raise exception 'the note is refused'; end $$`);
      await db.execute(sql`create trigger no_note before update on heartbeat_runs for each row when (new.result_json ? 'providerStartEndedByStop') execute function no_note()`);
    }
    await t.holdNextResume();
    await say("Check May.");
    await until("Pi is asked to open the conversation", async () => (await conversation.opens()).length > opened, 120);
    const slow = (await runs()).at(-1)!.id;
    expect(await runs()).toHaveLength(earlier + 1);
    await stop(slow);
    // The message can come at once, or when everything has ended.
    if (how.next !== "the same server") {
      await until("the sandbox of the stopped start is stopped", () => sandboxStopped(slow), 120);
      await (server as typeof server & { kill(): Promise<void> }).kill();
      passing = null; // A pass that was under way there never answers.
      server = await t.startController();
      await server.work();
      address = await server.serve();
    }
    const saidAt = Date.now();
    await say("Check April too.");
    await until("the message is answered", async () => { const last = (await runs()).at(-1)!; return last.id !== slow && last.status === "succeeded"; }, 200);
    const seen = await report();
    console.info(`a message after a stopped start (the turn before ${how.last}, ${how.next}, ${how.processes}): ${Math.round((Date.now() - saidAt) / 1000)} s, ${seen}`);

    const heard = await t.heard(), last = heard.at(-1)!, opens = await t.opens();
    expect(heard, seen).toHaveLength(known + 1);
    expect((await runs()).slice(earlier + 1).map(run => run.status), "the first run answers").toEqual(["succeeded"]);
    expect(last.text).toContain("Check April too.");
    expect(opens.filter(open => open.event === "start"), seen).toHaveLength(how.settled ? 1 : 2);
    expect(last.thread === opens[0]!.thread, seen).toBe(how.settled);
    expect(last.before, "what the conversation knows, a stopped turn as well").toBe(how.settled ? known : 0);
    const told = (await db.select().from(issueComments).where(eq(issueComments.issueId, issueId))).map(comment => comment.body);
    if (how.settled) expect(told.filter(body => body.startsWith("New session") || body.startsWith("The computer stopped") || body.includes("press Retry") || body.startsWith("Couldn't answer your message")), JSON.stringify(told)).toEqual([]);
  }, 600_000);
});
