// Fork: a run that goes on after a crash of its provider, or after an opening that fell, may open this one conversation only. Its server
// is stopped while it works, as at every deployment, and the next server takes the run over. It is the same run, in the conversation that
// it opened itself: it goes on. Real queue, workers, PostgreSQL, object store, executor and Runner; each server is a process of its own.
// Only the provider and the model are stand-ins. Each moment is held open by the test.
import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdir } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, join } from "node:path";
import { and, eq, inArray, ne, sql } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { agents, createDb, heartbeatRuns, issueRecoveryActions, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import type { Asked } from "../../__tests__/fixtures/stopped-server.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";

const WORDS = "Check April too.";
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Why = "crash" | "opening";
type Run = Awaited<ReturnType<Task["runs"]>>[number];

describeEmbeddedPostgres("a run that may open one conversation only, and the next server", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  // In three parts: the files with ".part-2" and ".part-3" in their names play the other two thirds of these cases.
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 3);
  let t: Task, servers: ChildProcess[] = [];
  afterEach(async () => {
    for (const child of servers.splice(0)) await ends(child, "SIGKILL");
    await t?.release("answer");
    await t?.close();
  });

  async function ends(child: ChildProcess, signal: "SIGTERM" | "SIGKILL") {
    if (child.exitCode !== null || child.signalCode !== null) return;
    const exited = new Promise(resolve => child.once("exit", resolve));
    child.kill(signal);
    await exited;
  }
  /** A server on the same database, storage and provider, with its own disk. */
  async function startServer() {
    const root = dirname(t.controller), own = join(root, `own-disk-${servers.length}`);
    const { supportedMethods } = t.pluginWorkerManager.getWorker("") as unknown as { supportedMethods: string[] };
    await mkdir(join(own, "home"), { recursive: true });
    const child = fork(join(import.meta.dirname, "../../__tests__/fixtures/stopped-server.fork.ts"), { stdio: ["ignore", "inherit", "inherit", "ipc"],
      serialization: "advanced", execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")],
      env: { ...process.env, PAPERCLIP_HOME: join(own, "home"), PAPERCLIP_RUNNER_STATE_DIR: join(own, "controller"),
        NODE_EXTRA_CA_CERTS: join(root, "c"), SERVER_PROCESS_METHODS: JSON.stringify(supportedMethods) } });
    servers.push(child);
    const answers = new Map<number, (error?: string) => void>();
    let asks = 0;
    const call = t.pluginWorkerManager.call as (plugin: string, method: string, params: unknown) => Promise<unknown>;
    await new Promise<void>((resolve, reject) => {
      child.once("exit", code => { reject(new Error(`The server stopped (${code})`)); for (const answer of answers.values()) answer("The server stopped"); });
      child.on("message", (message: any) => {
        if (message.ready) return resolve();
        if (message.asked) return answers.get(message.asked)?.(message.error);
        void call(message.plugin, message.method, message.params).then(value => ({ value }),
          error => ({ error: { code: error?.code ?? PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: String(error?.message ?? error) } }))
          .then(answer => { if (child.connected) child.send({ reply: message.call, ...answer }); });
      });
    });
    const ask = (what: Asked) => new Promise<void>((resolve, reject) => {
      answers.set(++asks, error => error ? reject(new Error(error)) : resolve());
      child.send({ ask: asks, ...what });
    });
    return { child, ask, wakeup: (...wake: Extract<Asked, { wake: unknown }>["wake"]) => ask({ wake }) };
  }
  type Server = Awaited<ReturnType<typeof startServer>>;

  const finalization = async (run: { id: string }) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id)))[0]!;
  const fresh = async (run: { id: string }) => (await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id)))[0]!;
  const live = (run: Run) => ["queued", "running", "scheduled_retry"].includes(run.status);
  const told = async () => (await t.runs()).map(run => `${run.id.slice(0, 8)} ${run.status} ${run.errorCode ?? "-"} ${run.error ?? ""}`).join("\n");

  /** Statements that match are held before they write, until the test ends them. */
  async function holdWrites(table: string, condition: string, on: "insert" | "update") {
    const name = `held_${randomUUID().slice(0, 8)}`, holder = createDb(fixture.current.temporary.connectionString, { maxConnections: 1 });
    const key = Math.floor(Math.random() * 1e9), mine = sql.raw(`locktype = 'advisory' and not granted and objid = ${key} and database = (select oid from pg_database where datname = current_database())`);
    await holder.execute(sql.raw(`select pg_advisory_lock(${key})`));
    await holder.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$ begin
      if ${condition} then perform pg_advisory_xact_lock_shared(${key}); end if; return new; end $$`));
    await holder.execute(sql.raw(`create trigger ${name} before ${on} on ${table} for each row execute function ${name}()`));
    const waiting = async () => (await t.db.execute(sql`select pid from pg_locks where ${mine}`)).length;
    return { waiting, async end() {
      await t.db.execute(sql`select pg_terminate_backend(pid) from pg_locks where ${mine}`);
      await expect.poll(waiting).toBe(0);
      await holder.execute(sql.raw(`select pg_advisory_unlock(${key})`));
      await holder.execute(sql.raw(`drop function ${name}() cascade`));
      await holder.$client.end();
    } };
  }

  /** One answered message on a first server, its conversation saved and its Runner gone. */
  async function firstTurn(shared: boolean) {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(shared));
    // A server that is gone is known to be gone after this time, instead of 90 seconds.
    vi.stubEnv("PAPERCLIP_CONTROLLER_LEASE_TTL_MS", "10000");
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    // The cases share a database, and a server takes whatever work it finds there: what an earlier case left stays out of this one.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    await t.db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() })
      .where(and(ne(heartbeatRuns.agentId, t.agentId), inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"])));
    await t.db.update(issueRecoveryActions).set({ status: "cancelled" }).where(ne(issueRecoveryActions.sourceIssueId, t.issueId));
    const server = await startServer();
    await t.say("Check March.", {}, server.wakeup);
    await expect.poll(async () => (await t.runs()).map(run => run.status), { timeout: 150_000 }).toEqual(["succeeded"]);
    const [first] = await t.runs();
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).map(row => row.status),
      { timeout: 150_000 }).toContain("current");
    await server.ask({ idle: t.environmentId });
    return { server, first: first! };
  }
  /** How far the clock may go on: to the server's own next look at what fell, and not at all while the files are still being saved. */
  async function due() {
    const evidence = (await t.holds()).filter(hold => ["active", "escalated"].includes(hold.status)).map(hold => hold.evidence) as
      { systemRecovery?: { state?: string }; freshContinuationCheck?: { nextCheckAt?: number } }[];
    if (evidence.some(({ systemRecovery }) => ["scheduled", "running", "awaiting_evidence"].includes(systemRecovery?.state ?? ""))) return 0;
    return Math.max(0, ...evidence.map(({ freshContinuationCheck }) => (freshContinuationCheck?.nextCheckAt ?? 0) - Date.now() + 1_000));
  }
  /** The person's next message fails before its turn. The server goes on with it in a second run, in the same conversation, and that run's
   * answer is held. */
  async function secondTry(why: Why, shared: boolean, still?: "opening") {
    const { server, first } = await firstTurn(shared);
    if (why === "crash") await t.crashNextResume();
    else {
      let refused = false;
      t.provider.refuse = ({ direction }) => { if (direction !== "in" || refused) return false; refused = true; return true; };
    }
    await t.say(WORDS, {}, server.wakeup);
    await expect.poll(async () => (await t.runs()).map(run => run.status), { timeout: 150_000 }).toEqual(["succeeded", "failed"]);
    expect(await t.heard(WORDS), "no turn began").toBe(0);
    await t.hold("answer");
    let dials = 0;
    // The Runner is there, and nothing it says reaches the server.
    if (still) t.provider.answers = () => { dials++; return false; };
    await expect.poll(async () => { await server.ask({ pass: await due() }); return (await t.runs()).length; }, { timeout: 240_000, interval: 500 }).toBe(3);
    if (still) {
      const next = (await t.runs())[2]!;
      await expect.poll(async () => (await finalization(next))?.controllerGeneration, { timeout: 150_000, message: "the server has claimed the second run" }).toBe(1);
      dials = 0;
      await expect.poll(() => dials, { timeout: 150_000, message: "the second run opens the conversation" }).toBeGreaterThan(0);
      return { server, first, run: (await t.runs())[2]! };
    }
    await expect.poll(() => t.heard(WORDS), { timeout: 150_000, message: "the second run's turn" }).toBe(1);
    const run = (await t.runs())[2]!;
    expect(why === "crash" ? run.contextSnapshot?.requireSameSession : run.contextSnapshot?.preTurnRetrySession, "the mark").toBeTruthy();
    await expect.poll(async () => (await fresh(run)).sessionIdAfter, { timeout: 90_000, message: "a save of this run" }).toBeTruthy();
    await expect.poll(async () => ((await fresh(run)).runnerProfileJson?.sessionCheckpoint as { activeTurnId?: string }).activeTurnId, { timeout: 90_000 }).toBeTruthy();
    return { server, first, run };
  }
  /** The run's server is gone, and another one has the run. */
  async function nextServer(run: Run, server: Server, how: "stopped" | "killed", between?: () => Promise<unknown>) {
    const { controllerGeneration } = await finalization(run);
    await ends(server.child, how === "stopped" ? "SIGTERM" : "SIGKILL");
    if (how === "killed") await t.db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.runId, run.id));
    await between?.();
    const next = await startServer();
    await expect.poll(async () => {
      await next.ask({ takesOver: true });
      return (await finalization(run)).controllerGeneration > controllerGeneration || !live(await fresh(run));
    }, { timeout: 150_000, interval: 500, message: "another server takes the run" }).toBe(true);
    return next;
  }
  /** The answer comes. Everything the server still has to do is done. */
  async function answered(server: Server, runs: number) {
    await t.release("answer");
    await expect.poll(async () => {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
      await server.ask({ pass: 0 });
      return (await t.runs()).some(live);
    }, { timeout: 180_000, interval: 500 }).toBe(false);
    expect((await t.runs()).length, await told()).toBe(runs);
  }
  /** The same run answered the message once, in the same conversation, which knows its earlier turns; so does the next message. */
  async function wentOn(server: Server, first: Run, run: Run) {
    await answered(server, 3);
    expect(await fresh(run), await told()).toMatchObject({ status: "succeeded", errorCode: null, nativeSessionId: first.nativeSessionId });
    const [opened] = await t.opens();
    expect((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
    expect(new Set((await t.opens()).map(open => open.thread))).toEqual(new Set([opened!.thread]));
    expect(await t.heard(WORDS)).toBe(1);
    expect((await t.turns()).map(turn => turn.before), "the turns the model already knew").toEqual([0, 1]);
    await t.say("And May?", {}, server.wakeup);
    await answered(server, 4);
    expect((await t.runs())[3], await told()).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => [turn.before, turn.thread])).toEqual([0, 1, 2].map(before => [before, opened!.thread]));
  }

  const WHY = { crash: "after a crash of the provider", opening: "after an opening that fell" };
  const each = (["crash", "opening"] as const).map(why => [WHY[why], why] as const);
  for (const [name, why] of each) for (const how of ["stopped", "killed"] as const) for (const shared of [true, false]) {
    boxIt(`${name}: goes on when its server was ${how} (servers ${shared ? "share" : "don't share"} their work)`, async () => {
      const { server, first, run } = await secondTry(why, shared);
      const next = await nextServer(run, server, how);
      await wentOn(next, first, run);
    }, 600_000);
  }

  boxIt.each(each)("%s: goes on when the servers are stopped one after the other", async (_name, why) => {
    const { server, first, run } = await secondTry(why, true);
    let next = await nextServer(run, server, "stopped");
    for (const how of ["stopped", "killed", "stopped"] as const) next = await nextServer(run, next, how);
    await wentOn(next, first, run);
  }, 600_000);

  for (const [name, why] of each) for (const how of ["stopped", "killed"] as const) for (const shared of [true, false]) {
    boxIt(`${name}: goes on when the task's conversation was reset while it worked, and its server was ${how} (servers ${shared ? "share" : "don't share"} their work)`, async () => {
      const { server, first, run } = await secondTry(why, shared);
      expect((await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId }))?.clearedTaskSessions).toBe(1);
      const next = await nextServer(run, server, how);
      await answered(next, 3);
      expect(await fresh(run), await told()).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
      expect(await t.heard(WORDS)).toBe(1);
    }, 600_000);
  }

  boxIt.each(each)("%s: goes on when the next server's first try to prepare it fails", async (_name, why) => {
    const { server, first, run } = await secondTry(why, true);
    let refused = 0;
    const next = await nextServer(run, server, "stopped", async () => { t.provider.resume = () => refused++ ? undefined as never : "refused"; });
    await wentOn(next, first, run);
    expect(refused).toBeGreaterThan(1);
  }, 600_000);

  for (const [name, why] of each) for (const whose of ["another conversation", "another agent's run"] as const) {
    boxIt(`${name}: goes on in no other conversation when its save names ${whose}`, async () => {
      const { server, run } = await secondTry(why, true), other = randomUUID();
      const save = heartbeatRuns.runnerProfileJson, opened = await t.opens();
      await nextServer(run, server, "stopped", () => t.db.update(heartbeatRuns).set({ runnerProfileJson: whose === "another conversation"
        ? sql`jsonb_set(jsonb_set(${save}, '{sessionCheckpoint,sessionId}', to_jsonb(${other}::text)), '{sessionCheckpoint,providerSessionId}', to_jsonb(${other}::text))`
        : sql`jsonb_set(${save}, '{sessionCheckpoint,identity,agentId}', to_jsonb(${other}::text))` }).where(eq(heartbeatRuns.id, run.id)));
      await expect.poll(async () => live(await fresh(run)), { timeout: 150_000 }).toBe(false);
      if (whose === "another conversation") expect(await fresh(run), await told()).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
      else expect((await fresh(run)).status, await told()).toBe("failed");
      expect(await t.opens(), "nothing was opened").toEqual(opened);
    }, 600_000);
  }

  for (const [name, why] of each) for (const how of ["stopped", "killed"] as const) {
    boxIt(`${name}: its server was ${how} while it still opened the conversation`, async () => {
      const { server, first, run } = await secondTry(why, true, "opening");
      const next = await nextServer(run, server, how, async () => { t.provider.answers = () => true; });
      await t.release("answer");
      await expect.poll(async () => { await next.ask({ pass: await due() }); return t.heard(WORDS); }, { timeout: 240_000, interval: 500 }).toBe(1);
      await answered(next, (await t.runs()).length);
      expect(await t.heard(WORDS)).toBe(1);
      expect((await t.runs()).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    }, 600_000);
  }

  for (const [name, why] of each) for (const how of ["stopped", "killed"] as const) {
    boxIt(`${name}: its server was ${how} after the turn's end and before the last save`, async () => {
      const { server, first, run } = await secondTry(why, true);
      const save = await holdWrites("heartbeat_runs", `new.id = '${run.id}' and jsonb_typeof(new.runner_profile_json->'sessionCheckpoint'->'terminal') = 'object'`, "update");
      await t.release("answer");
      await expect.poll(save.waiting, { timeout: 150_000, message: "the turn has ended, and its save is on the way" }).toBeGreaterThan(0);
      expect(await t.answerCount()).toBe(2);
      const next = await nextServer(run, server, how, save.end);
      await wentOn(next, first, run);
      expect(await t.answerCount(), "the ended turn is not asked again").toBe(3);
    }, 600_000);
  }
});
