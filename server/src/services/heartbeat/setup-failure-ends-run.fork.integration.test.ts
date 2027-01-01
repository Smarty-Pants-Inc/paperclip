// Fork: a start that falls before its turn ends its own run, also while somebody else holds the rows it has to write. Real queue,
// worker, PostgreSQL, executor and Runner; only the provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { controllerInstances, createDb, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";

const WORDS = "Check March.";

describeEmbeddedPostgres("a start whose setup falls", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });

  afterEach(async () => { await t?.close(); });

  /** The first start falls in its setup, before anything reached the model. */
  function firstStartFalls() {
    let fell = false;
    t.provider.before = async method => {
      if (method !== "environmentAcquireLease" || fell) return;
      fell = true;
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "The sandbox was not made" });
    };
  }
  /** Somebody holds what matching updates have to write. Each waits, for as long as its own lock timeout lets it. */
  async function held(table: string, condition: string) {
    const name = `held_${randomUUID().slice(0, 8)}`, holder = createDb(fixture.current.temporary.connectionString, { maxConnections: 1 });
    const key = Math.floor(Math.random() * 1e9), mine = sql.raw(`locktype = 'advisory' and not granted and objid = ${key} and database = (select oid from pg_database where datname = current_database())`);
    await holder.execute(sql`select pg_advisory_lock(${key}::bigint)`);
    await holder.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$ begin
      if ${condition} then perform pg_advisory_xact_lock_shared(${key}); end if; return new; end $$`));
    await holder.execute(sql.raw(`create trigger ${name} before update on ${table} for each row execute function ${name}()`));
    return {
      waiting: async () => (await t.db.execute(sql`select pid from pg_locks where pid in (select pid from pg_stat_activity where datname = current_database()) and ${mine}`)).length,
      /** The sessions that wait here end, as they do when their server dies. */
      end: () => t.db.execute(sql`select pg_terminate_backend(pid) from pg_locks where pid in (select pid from pg_stat_activity where datname = current_database()) and ${mine}`),
      async free() { await holder.execute(sql`select pg_advisory_unlock(${key}::bigint)`); },
      async drop() { await holder.execute(sql.raw(`drop function ${name}() cascade`)); await holder.$client.end(); },
    };
  }
  const mine = async () => (await t.runs()).filter(run => run.contextSnapshot?.issueId === t.issueId);
  const show = async (label: string) => process.stdout.write(`KC ${label} ${JSON.stringify({ at: new Date().toISOString().slice(11, 23),
    runs: (await mine()).map(run => [run.id.slice(0, 8), run.status, run.errorCode, run.error, run.contextSnapshot?.wakeReason]), heard: await t.heard(WORDS) })}\n`);

  boxIt("ends its run as soon as the rows are free, and the message gets the next one", async () => {
    firstStartFalls();
    const ends = await held("heartbeat_runs", "new.status <> 'running' and old.status = 'running'");
    void t.say(WORDS).then(() => t.heartbeat.resumeQueuedRuns());
    await expect.poll(ends.waiting, { timeout: 30_000 }).toBeGreaterThan(0);
    // Five seconds: longer than the three tries of one second each that a single write makes.
    await new Promise(resolve => setTimeout(resolve, 5_000));
    await show("held");
    expect((await mine()).map(run => run.status)).toEqual(["running"]);
    await ends.free();
    await expect.poll(async () => (await mine())[0]!.status, { timeout: 10_000 }).toBe("failed").finally(() => show("freed"));
    expect((await mine())[0]!.error).toContain("The sandbox was not made");
    await ends.drop();
    // The task is free: the next message starts at once, and brings the first one along.
    await t.say("And April.");
    const runs = await t.drain();
    await show("next");
    expect(runs.map(run => run.status)).toEqual(["failed", "succeeded"]);
    expect((await t.turns()).map(turn => [turn.text!.includes(WORDS), turn.text!.includes("And April.")]), "one turn knows both").toEqual([[true, true]]);
  }, 200_000);

  boxIt("ends its run at once when nobody holds the rows", async () => {
    firstStartFalls();
    await t.say(WORDS);
    await t.heartbeat.resumeQueuedRuns();
    await t.heartbeat.drainActiveRunExecutions();
    await show("control");
    expect((await mine())[0]).toMatchObject({ status: "failed", error: expect.stringContaining("The sandbox was not made") });
  }, 200_000);

  boxIt("does not begin while the server that ran the task before still has that run in hands", async () => {
    const other = await t.otherServer();
    const settling = await held("environment_leases", "old.status = 'active' and new.status <> 'active'");
    void t.say("Check February.", {}, other.wakeup).catch(() => undefined);
    await expect.poll(settling.waiting, { timeout: 60_000 }).toBeGreaterThan(0);
    const [first] = await mine();
    expect(first!.status, first!.error ?? "").toBe("succeeded");
    // The other server lives: it says so in its own row, as every server does that has work.
    const [coordinator] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first!.id));
    await t.db.insert(controllerInstances).values({ bootId: coordinator!.controllerBootId!, processSpace: "test", pid: other.child.pid!, leaseExpiresAt: new Date(Date.now() + 60_000) })
      .onConflictDoUpdate({ target: controllerInstances.bootId, set: { leaseExpiresAt: new Date(Date.now() + 60_000) } });
    await t.say(WORDS);
    for (let pass = 0; pass < 3; pass++) await t.heartbeat.resumeQueuedRuns();
    await show("held");
    expect((await mine()).map(run => run.status)).toEqual(["succeeded", "queued"]);
    await settling.free();
    for (const end = Date.now() + 180_000; Date.now() < end && (await mine())[1]!.status !== "succeeded";) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.issueId} = ${t.issueId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.drain();
    }
    await show("end");
    const runs = await mine();
    expect(runs.map(run => [run.status, run.nativeSessionId])).toEqual([["succeeded", first!.nativeSessionId], ["succeeded", first!.nativeSessionId]]);
    expect(await t.heard(WORDS)).toBe(1);
    await settling.drop();
  }, 320_000);

  boxIt("does not wait for a server that is gone", async () => {
    const other = await t.otherServer();
    const settling = await held("environment_leases", "old.status = 'active' and new.status <> 'active'");
    void t.say("Check February.", {}, other.wakeup).catch(() => undefined);
    await expect.poll(settling.waiting, { timeout: 60_000 }).toBeGreaterThan(0);
    const exited = new Promise(resolve => other.child.once("exit", resolve));
    other.child.kill("SIGKILL");
    await exited;
    await settling.end();
    await settling.free();
    await settling.drop();
    const next = t.say(WORDS).then(() => t.drain());
    await expect.poll(async () => (await mine()).slice(1).map(run => run.status !== "queued"), { timeout: 30_000 }).toEqual([true]);
    await next;
    await show("end");
  }, 200_000);
});
