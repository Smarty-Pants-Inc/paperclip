// Fork: the board, controller(s), PostgreSQL, Runner, queue and sandbox files are real. Only the model and sandbox provider are stand-ins.
import { and, asc, eq, sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";

const post = async (url: string, body: unknown) => {
  const response = await fetch(url, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
  expect(response.status).toBeLessThan(300);
  await response.body?.cancel();
};

// Each case owns a database: no earlier case's queued message can turn up in this model's transcript.
for (const how of ["silent provider", "silent provider and Runner", "answers cancellation but ends late", "writing without acknowledging Stop"] as const) {
  describeEmbeddedPostgres(how, () => {
    const fixture = nativeRestartFixture();
    objectStorage(fixture);
    const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
    boxIt("answers the next message once in the same conversation", async () => {
      const shared = how === "silent provider", writing = how.startsWith("writing"), late = how.endsWith("late");
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(shared));
      vi.stubEnv("PAPERCLIP_SERVER_ROLE", shared ? "controller" : "all");
      vi.stubEnv("HEARTBEAT_SCHEDULER_ENABLED", "true");
      const t = await sandboxConversation(fixture);
      const { db, companyId, agentId, issueId } = t;
      const runs = () => db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, error: heartbeatRuns.errorCode }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId))).orderBy(asc(heartbeatRuns.createdAt));
      try {
        if (shared) {
          const target = new URL(fixture.current.temporary.connectionString);
          target.searchParams.set("statement_timeout", "2500");
          vi.stubEnv("DATABASE_URL", target.href);
        }
        const holder = await t.startController();
        await holder.work();
        expect(await holder.wake()).toMatchObject({ status: "succeeded" });
        await holder.pause();
        await waitForCondition("the first save", async () => (await db.select().from(nativeHarnessBackups)
          .where(eq(nativeHarnessBackups.issueId, issueId))).some(row => row.status === "current"), 30_000);
        const board = shared ? await t.startController() : holder;
        if (shared) await board.work();
        const server = await board.serve();
        if (writing) await t.sight.sayWords("keep-writing");
        // The late model refuses the first interrupt, answers the fallback, then takes longer than the quiet period to finish.
        await t.holdNext(late ? ["--fail-first-interrupt", "--interrupt-terminal-delay-ms", "45000"] : shared ? ["--silent-on-stop"] : []);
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
        await post(server + "/api/heartbeat-runs/" + stopped + "/cancel", {});
        await post(server + "/api/issues/" + issueId + "/comments", { body: words });
        const claim = async () => (await db.select({ phase: nativeRunFinalizations.phase, held: sql<boolean>`${nativeRunFinalizations.leaseOwner} is not null`,
          failure: nativeRunFinalizations.failureCode }).from(nativeRunFinalizations)
          .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, stopped))))[0];
        const replies = () => db.select({ run: nativeRunResults.runId, summary: sql<string>`${nativeRunResults.resultJson}#>>'{result,summary}'` })
          .from(nativeRunResults).where(and(eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.issueId, issueId),
            eq(nativeRunResults.schemaStatus, "accepted"))).orderBy(asc(nativeRunResults.createdAt));
        try {
          if (shared) {
            // Block inserts, not reads. Hold until PostgreSQL rolls back the controller's first
            // attempt to store the timeout and release its claim, and a new transaction tries again.
            await db.transaction(async lock => {
              const [me] = await lock.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
              await lock.execute(sql`lock table heartbeat_run_events in share mode`);
              const waiting = async () => (await db.execute<{ xid: string }>(sql`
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
          if (writing) {
            // Beyond the old two-minute cutoff, while ordinary text is no longer published.
            const more = t.sight.said() + 500;
            await expect.poll(t.sight.said, { timeout: 155_000, interval: 500 }).toBeGreaterThanOrEqual(more);
            expect((await claim())?.held).toBe(true);
            expect(await t.heard()).toHaveLength(2);
            await t.sight.endWords();
          }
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
          expect(heard.at(-1)!.thread).toBe(heard[0]!.thread);
          expect(heard.at(-1)!.before).toBeGreaterThanOrEqual(1);
          const trace = (await events(stopped)).map(e => e.type);
          if (writing || late) {
            expect(trace).toContain("turn.cancelled");
            expect(trace).not.toContain("native.stopped_turn_unanswered");
          } else expect(trace.filter(type => type === "native.stopped_turn_unanswered")).toHaveLength(1);
        } finally {
          const history = (await events(stopped)).map(event => event.type);
          console.info(how, JSON.stringify({ seconds: (Date.now() - start) / 1000, turns: await t.turns(), runs: await runs(),
            lease: await claim(), replies: await replies(), trace: history.filter(type => type.startsWith("turn.") || type === "native.stopped_turn_unanswered") }));
        }
      } finally { await t.close(); }
    }, 360_000);
  });
}
