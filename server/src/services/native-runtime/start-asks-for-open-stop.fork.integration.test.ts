// Fork: a start fails, its files are saved, and the provider doesn't confirm that their sandbox has stopped again. The regular
// clean-up asks again later, up to half an hour. The next start of the task doesn't wait for that: it asks for the open stop itself,
// before it chooses its box, and goes on in the same conversation. Before, it got a new box while the stop was open, could not open
// the conversation there (backup_without_reusable_lease), and the task went on in a new one. Real queue, worker, PostgreSQL,
// executor and Runner. Only the provider and the model are stand-ins.
// The next start may be on another server, a process of its own, with the same folder for the Runner's state or without. The failed start's
// Runner had signed in, and that start wrote no session record of its own. The next one goes on from the run that saved the conversation.
import { randomUUID } from "node:crypto";
import { and, desc, eq, ne, sql, TransactionRollbackError } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, agentTaskSessions, companies, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentRunOrchestrator, keptPredecessorStop } from "../environment-run-orchestrator.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { readSystemRecovery } from "../system-recovery-state.js";
import { writerBeforeFallenOpening } from "./fallen-opening-writer.fork.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { findNativeSessionRunBefore } from "./native-session-resume.js";

const WORDS = "Check April too.", STOP = "environmentStopLease";
/** Who takes the next start. Servers can share the folder that holds the Runner's state, as a server also finds it after a restart. */
const SERVERS = ["this server", "another server with the same folder", "another server"];
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Call = (plugin: string, method: string, params: Record<string, any>, ...rest: unknown[]) => Promise<unknown>;
type Answer = "yes" | "no" | "silence";

describeEmbeddedPostgres("a start whose predecessor's sandbox still owes a stop", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    // The cases share a database, and each one's clock and passes move every task in it: another case's task stays out of this one.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    resetBacklogContinuationPacingForTests(t.db);
  });
  const usual = { ...keptPredecessorStop };
  afterEach(async () => { Object.assign(keptPredecessorStop, usual); await t?.close(); });

  /** One finished turn. The next start signs its Runner in and never opens the conversation; its files are saved, and from then on
   * the provider doesn't confirm the stop of that box. `asked`: what it is asked about that box once the second start is there. */
  async function fallen(answer: () => Promise<Answer>, savesConversation = false, before: () => Promise<unknown> = async () => undefined) {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
      { timeout: 60_000 }).toContain("current");
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
    t.provider.reopenRecordedFolder = true;
    const [old] = [...t.boxes.keys()], asked: string[] = [], events: string[] = [];
    let ended = false, reopened = false;
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    manager.call = async (plugin, method, params, ...rest) => {
      if ((params?.providerLeaseId ?? params?.lease?.providerLeaseId) === old) {
        if ((await t.runs()).length > 2) asked.push(method);
        if (ended && method === "environmentResumeLease") reopened = true;
        if (method === STOP && reopened) {
          const said = await answer();
          events.push(said);
          // As the plug-in's own manager ends a call without an answer.
          if (said === "silence") await new Promise((_, reject) => setTimeout(() => reject(new JsonRpcCallError({ code: -32001, message: "RPC call timed out" })), Number(rest[0] ?? 30_000))); // test-budget:allow-sleep: the provider is silent for as long as the caller waits, which is the case
          if (said === "no") throw new JsonRpcCallError({ code: -32000, message: "Boat request failed: 502 Bad Gateway" });
        }
      }
      if (method === "environmentAcquireLease") events.push("new box");
      return call(plugin, method, params, ...rest);
    };
    await before();
    await t.holdNextResume();
    await t.say(WORDS);
    await expect.poll(async () => (await t.opens()).length, { timeout: 60_000 }).toBeGreaterThan(1);
    t.provider.refuse = ({ providerLeaseId, direction, to }) => !savesConversation && providerLeaseId === old && direction === "out" && to.includes("/failover-backups/");
    await t.drain();
    expect((await t.runs())[1]!.status, "the start fell").toBe("failed");
    ended = true;
    expect(await t.heard(WORDS), "no turn began in the failed start").toBe(0);
    const owing = async () => (await t.db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, t.companyId),
      eq(environmentLeases.providerLeaseId, old!))).orderBy(desc(environmentLeases.acquiredAt)).limit(1))[0]!;
    return { first: first!, old: old!, asked, events, owing };
  }
  const answered = async () => (await t.runs()).at(-1)!.status === "succeeded" && await t.heard(WORDS) > 0;
  const started = async () => (await t.runs()).length > 2;

  /** The server's own work, one minute after the other. `wakeup`: the server that takes the task's next start. */
  async function minutes(until: () => Promise<boolean>, wakeup: Task["heartbeat"]["wakeup"], { sweep = () => t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }),
    beforeJump = async () => undefined, beforeStart = async () => undefined }: { [step in "sweep" | "beforeJump" | "beforeStart"]?: () => Promise<unknown> } = {}) {
    const saving = async () => (await t.holds()).some(hold => readSystemRecovery(hold.evidence)?.state === "running");
    for (const end = Date.now() + 200_000; Date.now() < end && !await until();) {
      // The stored clock never jumps into a save or a clean-up: it would change the stop order that they compare their own with.
      await expect.poll(async () => { await beforeJump(); return saving(); }, { timeout: 60_000 }).toBe(false);
      await expect.poll(() => advanceStoredTime(t.db, 60_000).then(() => true, () => false), { timeout: 20_000 }).toBe(true);
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      await sweep();
      await beforeStart();
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, wakeup);
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      await t.drain();
    }
  }
  const server = async (which: string) => (which === "this server" ? t.heartbeat.wakeup : (await t.otherServer({ sameDisk: which === "another server with the same folder" })).wakeup) as Task["heartbeat"]["wakeup"];
  async function expectSameConversation(first: Awaited<ReturnType<Task["runs"]>>[number]) {
    const runs = await t.runs(), seen = JSON.stringify(runs.map(run => [run.status, run.errorCode, run.error]));
    expect.soft(runs, "at the first try").toHaveLength(3);
    expect.soft(runs.at(-1), seen).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect.soft((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
    expect.soft((await t.turns()).map(turn => turn.before), "each turn knew every turn before it").toEqual([0, 1]);
    expect(await t.heard(WORDS), "the message reaches the model once").toBe(1);
  }

  boxIt.each(SERVERS)("asks for that stop itself, and nothing else, and goes on in the same conversation: on %s", async which => {
    const wakeup = await server(which), { first, asked } = await fallen(async () => await started() ? "yes" : "no");
    await minutes(answered, wakeup);
    await expectSameConversation(first);
    expect([...new Set(asked)], "never to remove the box, and nobody works in it").toEqual([STOP]);
  }, 280_000);

  boxIt("asks again when its own request stays without a confirmation, says so on the page, and goes on in the same conversation", async () => {
    keptPredecessorStop.pauseMs = 6_000;
    let own = 0;
    const { first, asked } = await fallen(async () => await started() && ++own === 3 ? "yes" : "no");
    await minutes(answered, t.heartbeat.wakeup, { sweep: async () => undefined });
    await expectSameConversation(first);
    expect(asked.filter(method => method === STOP).length, "until it was confirmed").toBe(3);
    const [, , next] = await t.runs();
    expect((await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, next!.id), eq(heartbeatRunEvents.eventType, "native.runner_connection")))
      .orderBy(heartbeatRunEvents.seq)).map(event => event.payload?.state)).toEqual(["saving_last_turn", "restored"]);
  }, 280_000);

  boxIt.each([["the first start after it, however late, the whole wait", false], ["a later one what is left of it", true]] as const)(
    "counts the wait once for a sandbox: %s", async (_name, waited) => {
    keptPredecessorStop.waitMs = 40_000;
    keptPredecessorStop.leastMs = 5_000;
    const { owing } = await fallen(async () => "no"), { heartbeatRunId } = await owing();
    const fell = (await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, heartbeatRunId!)))[0]!, ago = (ms: number) => new Date(Date.now() - ms);
    let began = 0;
    await minutes(started, t.heartbeat.wakeup, { sweep: async () => undefined, beforeStart: async () => {
      if (began) return;
      began = Date.now();
      // The run ended an hour ago. Another start waited for its sandbox from the next minute on, and a person ended that one.
      await t.db.update(heartbeatRuns).set({ startedAt: ago(3_700_000), finishedAt: ago(3_600_000) }).where(eq(heartbeatRuns.nativeIssueId, t.issueId));
      if (waited) await t.db.insert(heartbeatRuns).values({ companyId: fell.companyId, agentId: fell.agentId, issueId: t.issueId, nativeIssueId: t.issueId,
        runtimeMode: "native", status: "cancelled", createdAt: ago(3_540_000), startedAt: ago(3_540_000), finishedAt: ago(3_500_000), contextSnapshot: { issueId: t.issueId } });
    } });
    const took = Date.now() - began;
    if (waited) expect(took, "only the least wait").toBeLessThan(35_000);
    else expect(took, "the whole wait").toBeGreaterThan(40_000);
  }, 280_000);

  boxIt.each((["says no", "never answers"] as const).flatMap(how => SERVERS.map(which => [how, which] as const)))(
    "changes nothing in the open stop when the provider %s, and the message is heard all the same: on %s", async (how, which) => {
    // Its time is over before it would ask again, on another server as well.
    vi.stubEnv("TEST_KEPT_STOP_WAIT_MS", "5000");
    const wakeup = await server(which), { asked, owing } = await fallen(async () => how === "never answers" && await started() && asked.length === 1 ? "silence" : "no");
    const order = async () => {
      const { status, leasePolicy, cleanupStatus, providerLeaseId, heartbeatRunId, metadata } = await owing();
      const { pendingCleanupAttemptId: _id, pendingCleanupController: _who, pendingCleanupLeaseExpiresAtMs: _until, ...rest } = metadata!;
      return { status, leasePolicy, cleanupStatus, providerLeaseId, heartbeatRunId, metadata: rest };
    };
    let before: Awaited<ReturnType<typeof order>> | undefined;
    keptPredecessorStop.waitMs = 5_000;
    await minutes(started, wakeup, { beforeStart: async () => { before = await order(); } });
    expect(before).toMatchObject({ status: "pending_cleanup", leasePolicy: "retain_on_failure" });
    // Another server is a process of its own and waits its full time: it asks again meanwhile, and for nothing else.
    expect(which === "this server" ? asked : [...new Set(asked)], "what the start asked for").toEqual([STOP]);
    expect(await order()).toEqual(before);
    await minutes(answered, wakeup);
    expect(await t.heard(WORDS), `the message reaches the model once: ${JSON.stringify(await t.turns())}`).toBe(1);
    expect(asked).not.toContain("environmentDestroyLease");
  }, 280_000);

  boxIt.each(SERVERS)("waits while a server still has that box, and doesn't ask a second time: on %s", async which => {
    const wakeup = await server(which);
    const waiting = new Set<() => void>(), end = () => { for (const go of waiting) go(); waiting.clear(); };
    // The clean-up of this server asks, and the provider lets it wait until the next start has looked again and again.
    const looks = new Set<string>();
    const { first, events } = await fallen(() => new Promise<Answer>((resolve, reject) => {
      waiting.add(() => resolve("no"));
      void (async () => {
        await expect.poll(started, { timeout: 60_000 }).toBe(true);
        await expect.poll(async () => {
          for (const row of await t.db.execute<{ at: string }>(sql`select query_start::text as at from pg_stat_activity where pid <> pg_backend_pid()
            and query like '%order by "environment_leases"."acquired_at" desc, "environment_leases"."created_at" desc%'`)) looks.add(row.at);
          return looks.size;
        }, { timeout: 60_000, interval: 100 }).toBeGreaterThan(5);
        if (!events.includes("looked")) events.push("looked");
        resolve("yes");
      })().catch(reject);
    }));
    let sweep: Promise<unknown> = Promise.resolve();
    await minutes(answered, wakeup, { beforeJump: async () => { end(); await sweep; }, sweep: async () => { sweep = t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); } });
    await sweep;
    await expectSameConversation(first);
    expect(events.slice(events.indexOf("looked")), "one answer, and the new box only after it").toEqual(["looked", "yes", "new box"]);
  }, 280_000);

  // Then the old sandbox is given back. It holds the state of the crashed start's Runner, and a server with that start's files goes on from it.
  boxIt.each(["this server", "another server with the same folder"])("goes on in the same sandbox when that stop was confirmed before: on %s", async which => {
    const wakeup = await server(which), { first, old } = await fallen(async () => "yes");
    await minutes(answered, wakeup);
    await expectSameConversation(first);
    expect([...t.boxes.keys()]).toEqual([old]);
  }, 280_000);

  // The other cases let the crashed start's own save of the conversation fail. Here the provider takes it.
  boxIt.each(SERVERS)("opens the save of the run before when the crashed start could save too: on %s", async which => {
    const wakeup = await server(which), { first } = await fallen(async () => await started() ? "yes" : "no", true);
    expect((await t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current")))).map(row => row.runId),
      "the save that the next start opens").toEqual([first.id]);
    await minutes(answered, wakeup);
    await expectSameConversation(first);
  }, 280_000);

  // As an earlier version of the server left it, or when the run before could not save.
  boxIt.each(SERVERS)("answers the message in a new conversation when only the crashed start could save: on %s", async which => {
    const saves = () => t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current")));
    const wakeup = await server(which), { first } = await fallen(async () => await started() ? "yes" : "no", true, () => t.db.update(nativeHarnessBackups)
      .set({ status: "superseded" }).where(eq(nativeHarnessBackups.issueId, t.issueId)));
    expect((await saves()).map(row => row.runId), "the crashed start's own save").toEqual([(await t.runs())[1]!.id]);
    await minutes(answered, wakeup);
    const runs = await t.runs();
    expect(runs.at(-1), JSON.stringify(runs.map(run => [run.status, run.errorCode, run.error]))).toMatchObject({ status: "succeeded" });
    expect(runs.at(-1)!.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(await t.heard(WORDS), "the message reaches the model once").toBe(1);
    expect((await t.holds()).filter(hold => hold.status === "active"), "nothing waits for a person").toEqual([]);
  }, 280_000);

  boxIt("goes back only over starts in which no turn began, and only for the start that its own hold delivered", async () => {
    const { first } = await fallen(async () => await started() ? "yes" : "no");
    await minutes(answered, t.heartbeat.wakeup);
    const [, fell, next] = await t.runs(), session = { companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, normalizedSessionId: first.nativeSessionId! };
    // As it stood when the third start began.
    await t.db.update(agentTaskSessions).set({ lastRunId: fell!.id }).where(eq(agentTaskSessions.companyId, t.companyId));
    const asked = async <Answer>(change: (db: typeof t.db) => Promise<unknown>, question: (db: typeof t.db) => Promise<Answer>) => {
      let answer: Answer | undefined;
      await t.db.transaction(async tx => {
        const db = tx as unknown as typeof t.db;
        await change(db);
        answer = await question(db);
        tx.rollback();
      }).catch(error => { if (!(error instanceof TransactionRollbackError)) throw error; });
      return answer;
    };
    const seen = (change: (db: typeof t.db) => Promise<unknown>, currentRunId = next!.id) => asked(change, async db => {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, fell!.id));
      return (await writerBeforeFallenOpening(db, { ...session, currentRunId }, run as unknown as Parameters<typeof writerBeforeFallenOpening>[2], skipped =>
        findNativeSessionRunBefore(db, { ...session, currentRunId, beforeCreatedAt: next!.createdAt, includeProgressBarrier: true }, skipped)))?.id ?? null;
    });
    const run = (values: object) => (db: typeof t.db) => db.update(heartbeatRuns).set(values).where(eq(heartbeatRuns.id, fell!.id));
    const finalization = (values: object) => (db: typeof t.db) => db.update(nativeRunFinalizations).set(values).where(eq(nativeRunFinalizations.runId, fell!.id));
    expect(await seen(async () => undefined), "the run that saved the conversation").toBe(first.id);
    expect(await seen(async () => undefined, first.id), "a start that no hold delivered").toBeNull();
    // Another start before it that fell for another reason.
    const before = (began: boolean) => async (db: typeof t.db) => {
      const id = randomUUID(), [end] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, fell!.id));
      await db.insert(heartbeatRuns).values({ ...fell!, id, errorCode: "runner_ingress_startup_failed", createdAt: new Date(fell!.createdAt.getTime() - 1),
        resultJson: { ...fell!.resultJson, firstTurnDispatchCommitted: began } });
      await db.insert(nativeRunFinalizations).values({ ...end!, runId: id });
    };
    expect(await seen(before(false)), "two failed starts in a row").toBe(first.id);
    expect(await seen(before(true)), "a turn was sent in the one before").toBeNull();
    for (const [what, change] of Object.entries({
      "a turn was sent": run({ resultJson: { ...fell!.resultJson, firstTurnDispatchCommitted: true } }),
      "a turn began": db => db.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId: fell!.id, agentId: t.agentId, seq: 100_000, eventType: "turn.started" }),
      "a tool was called": db => db.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId: fell!.id, agentId: t.agentId, seq: 100_000, eventType: "tool.call.started" }),
      "it kept a session of its own": run({ sessionIdAfter: "talk-2" }),
      "it still runs": run({ status: "running" }),
      "a server still ends it": finalization({ leaseOwner: "another server" }),
      "its end is tried again": finalization({ phase: "retryable_failure" }),
    } satisfies Record<string, (db: typeof t.db) => Promise<unknown>>)) expect(await seen(change), what).toBeNull();
  }, 280_000);

  boxIt("looks only at the box of its own task, and only for a stop", async () => {
    const { owing } = await fallen(async () => "no");
    await minutes(async () => (await owing()).status === "pending_cleanup" && (await owing()).leasePolicy === "retain_on_failure", t.heartbeat.wakeup);
    const { id, ...own } = await owing(), [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
    const plan = (issueId: string = t.issueId) => environmentRunOrchestrator(t.db, { pluginWorkerManager: t.pluginWorkerManager }).planPredecessorStop({ companyId: t.companyId,
      selectedEnvironmentId: t.environmentId, localEnvironmentId: randomUUID(), adapterType: agent!.adapterType, adapterConfig: agent!.adapterConfig as Record<string, unknown>,
      issueId, heartbeatRunId: randomUUID(), agentId: t.agentId, persistedExecutionWorkspace: { id: own.executionWorkspaceId!, mode: "isolated_workspace" }, executionWorkspaceSettings: null });
    expect(await plan()).toMatchObject({ leaseId: id, predecessorRunId: own.heartbeatRunId });
    const [task] = await t.db.insert(issues).values({ companyId: t.companyId, title: "Another task in the same folder", assigneeAgentId: t.agentId }).returning();
    const [company] = await t.db.insert(companies).values({ name: "Another company", issuePrefix: "OPN" }).returning();
    const [environment] = await t.db.insert(environments).values({ name: `Other ${t.issueId}`, driver: "sandbox", status: "active", config: { provider: "boat", reuseLease: true } }).returning();
    expect(await plan(task!.id), "the other task's own start").toBeNull();
    for (const other of [{ issueId: task!.id }, { companyId: company!.id }, { environmentId: environment!.id }, { metadata: { ...own.metadata, agentId: randomUUID() } }]) {
      await t.db.insert(environmentLeases).values({ ...own, acquiredAt: new Date(), ...other });
      expect(await plan(), Object.keys(other)[0]).toMatchObject({ leaseId: id });
    }
    // The same box, but it is to be removed: that is never asked for by a start.
    const { sandboxStopAndRetain: _stop, ...destroy } = own.metadata as Record<string, unknown>;
    await t.db.update(environmentLeases).set({ metadata: destroy }).where(eq(environmentLeases.id, id));
    expect(await plan()).toBeNull();
  }, 280_000);
});
