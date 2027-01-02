// Fork: a person presses Stop, and the program behind the turn doesn't confirm it in time. One that falls silent is let go soon, so the next
// message starts. One that writes on, confirms late or is just being saved keeps its time, up to two minutes from the run's cancellation.
// The board, controller(s), PostgreSQL, Runner, queue and sandbox files are real. Only the model and the sandbox provider are stand-ins.
import { and, asc, eq, sql } from "drizzle-orm";
import { expect, vi, type it } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";

type Conversation = Awaited<ReturnType<typeof sandboxConversation>>;
type Play = {
  /** Options of the model for the turn that is stopped. */
  model?: string[];
  /** It says one word after the other, and no Stop ends that. */
  writes?: true;
  /** It confirms a Stop only when the play lets it. */
  withholds?: true;
  /** Servers that share their work through the database, as HQ's do: one, or two and the second takes the press. Otherwise a server by itself. */
  servers?: 1 | 2;
  /** From the press on. `written` is over when the next message is sent, after the run is cancelled. */
  meanwhile?: (on: { t: Conversation; stopped: string; written: Promise<void>; cancelled: () => Promise<void> }) => Promise<void>;
  /** The turn's own end is on record, or the server gave it up so many seconds after the cancellation. */
  ends: "by itself" | { givenUpAfter: [number, number] };
  /** How many turns of the conversation the next one knows. Nothing: the conversation is a new one, as before this change. */
  knows?: number;
};

const LATE = ["--ignore-repeated-interrupt", "--interrupt-terminal-delay-ms", "55000"];
const plays: Record<string, Play> = {
  "silent provider": { servers: 2, model: ["--silent-on-stop"], ends: { givenUpAfter: [34, 90] }, knows: 1, meanwhile: blockSettlement },
  "writing without acknowledging Stop": { writes: true, withholds: true, ends: "by itself", knows: 2, async meanwhile({ t, cancelled }) {
    // On a slow machine the second Stop is there before the Runner has read anything after the first.
    t.sight.slowRunners();
    // Longer than two waits of the Runner for an answer, while ordinary text is no longer published.
    await cancelled();
    const more = t.sight.said() + 300;
    await expect.poll(t.sight.said, { timeout: 100_000, interval: 500 }).toBeGreaterThanOrEqual(more);
    expect(await t.heard()).toHaveLength(2);
    await t.sight.endWords();
  } },
  "answers cancellation but ends late": { model: ["--fail-first-interrupt", "--interrupt-terminal-delay-ms", "45000"], ends: "by itself", knows: 2 },
  "silent provider and Runner": { ends: { givenUpAfter: [34, 90] }, knows: 1 },
  "confirms Stop before the server cancels, and ends late": { servers: 1, model: LATE, withholds: true, ends: "by itself", knows: 2, meanwhile: confirmBeforeCancellation },
  "confirms Stop after the server cancelled, and ends late": { servers: 1, model: LATE, withholds: true, ends: "by itself", knows: 2, async meanwhile({ t, cancelled }) {
    await cancelled();
    await t.sight.confirmStops();
  } },
  "writes for ever, and confirms the second Stop": { servers: 1, writes: true, withholds: true, ends: { givenUpAfter: [119, 150] }, knows: 1, async meanwhile({ t }) {
    await waitForCondition("the second Stop", () => t.sight.stops() === 2, 60_000);
    await t.sight.confirmStops();
  } },
  "saves a finished turn for 5 seconds": { servers: 1, model: ["--refuse-stops=5000"], ends: "by itself", knows: 2 },
  "saves a finished turn for 7.5 seconds": { servers: 1, model: ["--refuse-stops=7500"], ends: "by itself", knows: 2 },
  "refuses every Stop": { servers: 1, model: ["--refuse-stops"], ends: { givenUpAfter: [34, 60] } },
};

/** The provider confirms in the gap: the server has stopped waiting for that, and has not cancelled yet. The gap is held open by the cancellation's own write. */
async function confirmBeforeCancellation({ t, stopped }: Parameters<NonNullable<Play["meanwhile"]>>[0]) {
  await waitForCondition("the Stop to reach the model", () => t.sight.stops() === 1);
  await t.db.transaction(async hold => {
    await hold.execute(sql`lock table activity_log in share mode`);
    /** Somebody waits for a lock and already has one on this table. */
    const waits = async (table: string, mode: string, where = sql`true`) => (await t.db.execute(sql`select 1 from pg_locks l join pg_locks has using (pid)
      where not l.granted and has.granted and has.database = (select oid from pg_database where datname = current_database())
        and has.relation = ${table}::regclass and has.mode = ${mode} and ${where}`)).length > 0;
    // It has locked the run by then. The note of the press itself has not.
    await waitForCondition("the cancellation to wait", () => waits("heartbeat_runs", "RowShareLock", sql`l.relation = 'activity_log'::regclass`), 30_000);
    await t.sight.confirmStops();
    // The confirmation has come to the server when it is written down, or its writing waits behind the cancellation.
    await waitForCondition("the confirmation", async () => await waits("heartbeat_run_events", "AccessShareLock") || (await t.db.select({ id: heartbeatRunEvents.id })
      .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, t.companyId), eq(heartbeatRunEvents.runId, stopped),
        sql`${heartbeatRunEvents.payload}#>>'{prpEvent,payload,kind}' = 'interrupt_acknowledgement'`))).length > 0);
    const [run] = await t.db.select({ cancellation: sql`${heartbeatRuns.resultJson}->'nativeCancellation'` }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.id, stopped)));
    expect(run!.cancellation, "the run is not cancelled yet").toBeNull();
  });
}

/** PostgreSQL rolls back the server's first attempt to write down the timeout and to release the run. A second one has to follow. */
async function blockSettlement({ t, written }: Parameters<NonNullable<Play["meanwhile"]>>[0]) {
  await written;
  await t.db.transaction(async lock => {
    // Inserts are blocked, not reads.
    const [me] = await lock.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
    await lock.execute(sql`lock table heartbeat_run_events in share mode`);
    const waiting = async () => (await t.db.execute<{ xid: string }>(sql`
      select a.backend_xid::text as xid from pg_stat_activity a join pg_locks l using (pid)
      where ${me!.pid}::int = any(pg_blocking_pids(a.pid)) and a.datname = current_database()
      and l.relation = 'native_run_finalizations'::regclass and l.mode = 'RowExclusiveLock' and l.granted
      and exists (select 1 from pg_locks w where w.pid = a.pid and w.relation = 'heartbeat_run_events'::regclass
        and w.mode = 'RowExclusiveLock' and not w.granted)`))[0]?.xid;
    let first: string | undefined;
    await waitForCondition("settlement blocked", async () => Boolean(first = await waiting()), 75_000);
    await waitForCondition("statement timeout and new settlement", async () => {
      const xid = await waiting();
      return !!xid && xid !== first;
    });
    console.info("Controller settlement retried after PostgreSQL statement timeout");
  });
}

const post = async (url: string, body: unknown) => {
  const response = await fetch(url, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
  expect(response.status).toBeLessThan(300);
  await response.body?.cancel();
};

const describePart = inParts(describeEmbeddedPostgres as unknown as typeof it.skip, 2) as unknown as typeof describeEmbeddedPostgres;
// Each case owns a database: no earlier case's queued message can turn up in this model's transcript.
for (const [how, play] of Object.entries(plays)) {
  describePart(how, () => {
    const fixture = nativeRestartFixture();
    objectStorage(fixture);
    const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
    boxIt("answers the next message once", async () => {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(Boolean(play.servers)));
      vi.stubEnv("PAPERCLIP_SERVER_ROLE", play.servers ? "controller" : "all");
      vi.stubEnv("HEARTBEAT_SCHEDULER_ENABLED", "true");
      const t = await sandboxConversation(fixture);
      const { db, companyId, agentId, issueId } = t;
      const runs = () => db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, error: heartbeatRuns.errorCode,
        cancelledAt: sql<string | null>`${heartbeatRuns.resultJson}#>>'{nativeCancellation,recordedAt}'` }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId))).orderBy(asc(heartbeatRuns.createdAt));
      try {
        if (play.servers === 2) {
          const target = new URL(fixture.current.temporary.connectionString);
          target.searchParams.set("statement_timeout", "2500");
          vi.stubEnv("DATABASE_URL", target.href);
        }
        const holder = await t.startController();
        await holder.work();
        expect(await holder.wake()).toMatchObject({ status: "succeeded" });
        await holder.pause();
        await waitForCondition("the first save", async () => (await db.select().from(nativeHarnessBackups)
          .where(and(eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.issueId, issueId)))).some(row => row.status === "current"), 30_000);
        const board = play.servers === 2 ? await t.startController() : holder;
        if (play.servers === 2) await board.work();
        const server = await board.serve();
        if (play.writes) await t.sight.sayWords();
        if (play.withholds) await t.sight.withholdConfirmations();
        await t.holdNext(play.model);
        const work = holder.say("Check March again.");
        const events = (id: string) => db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
          .where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, id))).orderBy(asc(heartbeatRunEvents.seq));
        await waitForCondition("provider output", async () => {
          const run = (await runs())[1];
          return run !== undefined && (await events(run.id)).some(event => event.type === "item.delta");
        }, 60_000);
        const stopped = (await runs())[1]!.id;
        if (how.endsWith("Runner")) expect(t.hangRunner().length).toBeGreaterThan(0);
        const start = Date.now(), words = "Only April, please.";
        const claim = async () => (await db.select({ phase: nativeRunFinalizations.phase, held: sql<boolean>`${nativeRunFinalizations.leaseOwner} is not null`,
          failure: nativeRunFinalizations.failureCode }).from(nativeRunFinalizations)
          .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, stopped))))[0];
        const replies = () => db.select({ run: nativeRunResults.runId, summary: sql<string>`${nativeRunResults.resultJson}#>>'{result,summary}'` })
          .from(nativeRunResults).where(and(eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.issueId, issueId),
            eq(nativeRunResults.schemaStatus, "accepted"))).orderBy(asc(nativeRunResults.createdAt));
        const published = async () => (await events(stopped)).filter(event => event.type === "item.delta").length;
        const cancelled = () => waitForCondition("the run to be cancelled", async () => (await runs())[1]!.status === "cancelled", 60_000);
        let before = 0, letGo = 0;
        try {
          const pressed = post(server + "/api/heartbeat-runs/" + stopped + "/cancel", {});
          const written = pressed.then(cancelled).then(() => post(server + "/api/issues/" + issueId + "/comments", { body: words }));
          const counted = cancelled().then(async () => { before = await published(); });
          const over = (async () => {
            await cancelled();
            await waitForCondition("the run to be let go", async () => (await claim())?.held === false, 200_000);
            letGo = (Date.now() - Date.parse((await runs())[1]!.cancelledAt!)) / 1000;
          })();
          await Promise.all([pressed, written, counted, over, play.meanwhile?.({ t, stopped, written, cancelled })]);
          await expect.poll(async () => (await t.heard()).length, { timeout: 90_000, interval: 500 }).toBe(3);
          await expect.poll(async () => {
            const last = (await runs()).at(-1)!;
            return last.id !== stopped && last.status === "succeeded";
          }, { timeout: 60_000, interval: 500 }).toBe(true);
          await work;
          const history = await runs();
          expect(history[1]).toMatchObject({ id: stopped, status: "cancelled" });
          expect(await claim()).toEqual({ phase: "terminal_failure", failure: "native_retry_cancelled", held: false });
          expect(await replies()).toEqual([{ run: history[0]!.id, summary: "Checked." }, { run: history.at(-1)!.id, summary: "Checked." }]);
          const heard = await t.heard();
          expect(heard).toHaveLength(3);
          expect(heard.at(-1)!.text).toContain(words);
          if (play.knows) expect(heard.at(-1)).toMatchObject({ thread: heard[0]!.thread, before: play.knows });
          const trace = (await events(stopped)).map(event => event.type);
          if (play.ends === "by itself") {
            expect(trace).toContain("turn.cancelled");
            expect(trace).not.toContain("native.stopped_turn_unanswered");
          } else {
            expect(trace.filter(type => type === "native.stopped_turn_unanswered")).toHaveLength(1);
            expect(letGo).toBeGreaterThanOrEqual(play.ends.givenUpAfter[0]);
            expect(letGo).toBeLessThan(play.ends.givenUpAfter[1]);
          }
          expect(await published(), "nothing is published after the Stop").toBe(before);
          expect(t.sight.stops(), "the press, the cancellation, and the cleanup of a turn that was given up").toBeLessThanOrEqual(play.ends === "by itself" ? 2 : 3);
        } finally {
          const history = (await events(stopped)).map(event => event.type);
          console.info(how, JSON.stringify({ seconds: (Date.now() - start) / 1000, letGo, stops: t.sight.stops(), turns: await t.turns(), runs: await runs(),
            lease: await claim(), replies: await replies(), trace: history.filter(type => type.startsWith("turn.") || type === "native.stopped_turn_unanswered") }));
        }
      } finally { await t.close(); }
    }, 360_000);
  });
}
