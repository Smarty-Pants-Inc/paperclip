// Fork: a person writes while the server rescues the files of the answered turn. The files are safe, and that turn's own result is being booked.
// The files' worker looks at her message just then. It still starts by itself, once, and also when the server goes down right after that look.
// Real queue, workers, PostgreSQL, executor and Runner. The provider is a stand-in at its plug-in's RPC edge.
import { eq, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agents, agentWakeupRequests, createDb, issueRecoveryActions, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { startSharedServerWork } from "../../__tests__/helpers/shared-server-work.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { heartbeatService } from "../heartbeat.js";
import { createToolGatewayService } from "../tool-gateway.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { registerAssignedMcpGateway } from "./assigned-mcp-tools.js";

const WORDS = "Only April, please.", LOCK = 48_763;
/** The steps of the booking, in their order. The look falls into the moment just before the step is written. */
const MOMENTS = {
  "while the result is being booked": ["native_run_finalizations", "new.phase = 'committed' and old.phase <> 'committed'"],
  "before the run says that it succeeded": ["heartbeat_runs", "new.status = 'succeeded' and old.status = 'failed'"],
  "before the hold of its files is over": ["issue_recovery_actions", "new.status = 'resolved' and old.status <> 'resolved'"],
} as const;

describeEmbeddedPostgres("a message that is looked at while the rescued turn's result is booked", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopServer = async () => {}, goOn = async () => {};
  afterEach(async () => {
    if (!t) return;
    await goOn();
    await stopServer();
    // The workers look at every task: what a failed case left open must not run in the next one.
    await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
    await t.close();
  });

  /** A server's own background work, with a memory and connections of its own: whatever waits for a held step must not keep the look waiting.
   * `look` stands around what the files' worker does with the waiting message. */
  async function startServer(look: (go: () => Promise<void>) => Promise<void> = go => go()) {
    const url = fixture.current.temporary.connectionString, db = createDb(url, { maxConnections: 30 }) as unknown as Db;
    registerAssignedMcpGateway(db, createToolGatewayService(db));
    const server = heartbeatService(db, { pluginWorkerManager: t.pluginWorkerManager });
    const stop = await startSharedServerWork(db, { ...server, resumeRemoteStopComments: run => look(() => server.resumeRemoteStopComments(run)) },
      t.pluginWorkerManager, url, false);
    stopServer = async () => {
      stopServer = async () => {};
      await stop();
      await server.drainActiveRunExecutions();
    };
  }

  /** Whoever writes this step waits, with its transaction open, until `goOn`. */
  async function holdAt([table, when]: readonly [string, string]) {
    await t.db.execute(sql.raw(`create or replace function booking_step() returns trigger language plpgsql as
      $$ begin perform pg_advisory_xact_lock(${LOCK}); return new; end $$`));
    await t.db.execute(sql.raw(`create trigger booking_step before update on ${table} for each row when (${when}) execute function booking_step()`));
    let open = () => {}, locked = () => {};
    const held = new Promise<void>(resolve => { open = resolve; }), ready = new Promise<void>(resolve => { locked = resolve; });
    const holding = t.db.transaction(async tx => { await tx.execute(sql`select pg_advisory_xact_lock(${LOCK})`); locked(); await held; });
    await ready;
    goOn = async () => {
      goOn = async () => {};
      open();
      await holding;
      await t.db.execute(sql.raw(`drop trigger booking_step on ${table}`));
    };
    return () => expect.poll(async () => (await t.db.execute(sql`select 1 from pg_locks where locktype = 'advisory' and objid = ${LOCK} and not granted`)).length,
      { timeout: 60_000, interval: 20 }).toBeGreaterThan(0);
  }

  const waiting = async () => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId)))
    .filter(wake => wake.status === "deferred_issue_execution");
  const taskStatus = async () => (await t.db.select({ status: issues.status }).from(issues).where(eq(issues.id, t.issueId)))[0]!.status;
  const report = async () => JSON.stringify({ task: await taskStatus(), runs: (await t.runs()).map(run => [run.status, run.errorCode]),
    holds: (await t.holds()).map(hold => [hold.cause, hold.status, hold.outcome]), waits: (await waiting()).map(wake => wake.payload?.executionWait) });

  /** An answered turn whose files the provider keeps, until the server gives the save up. Then she writes, and the provider works again. */
  async function messageBehindRescue() {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"lifecycleMode":"per_turn"}'::jsonb` }).where(eq(agents.id, t.agentId));
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    t.provider.refuse = transfer => transfer.direction === "out" && transfer.to.endsWith("/workspace.pcws");
    await t.say("Check May.");
    const answered = (await t.drain()).at(-1)!, row = async () => (await t.runs()).find(run => run.id === answered.id)!;
    for (let tries = 0; tries < 6 && (await row()).status === "running"; tries++) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.runId, answered.id));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
    }
    expect(await row(), await report()).toMatchObject({ status: "failed", errorCode: "native_workspace_sync_out_retry_exhausted" });
    // The rescue's own first try fails, too. It has ended before she writes, so the next one is made by the server of the case.
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    await expect.poll(async () => {
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, async () => undefined, true) ?? []);
      const [state] = (await t.holds()).flatMap(hold => hold.evidence.systemRecovery as { state: string; attempts: number } ?? []);
      return state && { state: state.state, attempts: state.attempts };
    }, { timeout: 60_000, interval: 500 }).toEqual({ state: "scheduled", attempts: 1 });
    await t.say(WORDS);
    expect(await waiting(), await report()).toHaveLength(1);
    t.provider.refuse = () => false;
    // The next try of the rescue is due now.
    await t.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,nextAttemptAt}', '1'::jsonb)` })
      .where(sql`${issueRecoveryActions.sourceIssueId} = ${t.issueId} and ${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'scheduled'`);
    return { first: first!, answered: row };
  }

  /** Her words got one finished answer, in the conversation that knew every turn before it, and nothing more starts. */
  async function expectHeardOnce({ first, answered }: Awaited<ReturnType<typeof messageBehindRescue>>, within: number) {
    await expect.poll(() => t.heard(WORDS), { timeout: within, interval: 100 }).toBe(1).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    await expect.poll(async () => [(await t.runs()).at(-1)!.status, await taskStatus()], { timeout: 60_000 }).toEqual(["succeeded", "done"]);
    await new Promise(resolve => setTimeout(resolve, 5_000));
    expect(await t.heard(WORDS), await report()).toBe(1);
    expect(await waiting(), "nothing of it waits any more").toEqual([]);
    const runs = await t.runs();
    expect(runs, await report()).toHaveLength(3);
    expect((await answered()).status, "the rescued turn's own end").toBe("succeeded");
    expect(runs.at(-1)!.nativeSessionId).toBe(first.nativeSessionId);
    expect((await t.turns()).map(turn => turn.before), "each turn knew every turn before it").toEqual([0, 1, 2]);
  }

  boxIt.each(Object.keys(MOMENTS) as (keyof typeof MOMENTS)[])("starts by itself, once, when the look comes %s", async moment => {
    const rescue = await messageBehindRescue();
    const reached = await holdAt(MOMENTS[moment]);
    let looked = false;
    await startServer(async go => {
      if (looked) return go();
      looked = true;
      await reached();
      await go();
      await goOn();
    });
    await expectHeardOnce(rescue, 60_000);
  }, 300_000);

  boxIt.each(Object.keys(MOMENTS) as (keyof typeof MOMENTS)[])("starts on the next server when the look came %s and the server went down then", async moment => {
    const rescue = await messageBehindRescue();
    const reached = await holdAt(MOMENTS[moment]);
    // This server never gets as far as the message's start.
    await t.db.execute(sql.raw(`create or replace function server_is_gone() returns trigger language plpgsql as $$ begin raise exception 'server_is_gone'; end $$`));
    await t.db.execute(sql.raw(`create trigger server_is_gone before update on agent_wakeup_requests for each row
      when (old.status = 'deferred_issue_execution' and new.status = 'queued') execute function server_is_gone()`));
    let looked = false;
    try {
      await startServer(async go => {
        if (looked) return;
        await reached();
        await go();
        looked = true;
        await goOn();
      });
      await expect.poll(async () => looked && (await rescue.answered()).status === "succeeded"
        && (await t.holds()).every(hold => !["active", "escalated"].includes(hold.status)), { timeout: 90_000 }).toBe(true);
      await stopServer();
    } finally { await t.db.execute(sql.raw("drop trigger server_is_gone on agent_wakeup_requests")); }
    expect(await t.heard(WORDS)).toBe(0);
    expect(await waiting(), await report()).toHaveLength(1);
    await startServer();
    await expectHeardOnce(rescue, 90_000);
  }, 300_000);
});
