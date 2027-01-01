// Fork: the server could not save a Runner's events for 45 seconds, so it ends the run. It then saves the files and goes on with
// the task by itself, and nobody is asked to act unless that save fails. Two other failures have the same error code and keep their
// card: a save of the conversation that is older than what the server has recorded, and an event that comes again with other content.
// Real queue, worker, PostgreSQL, executor, Runner and Inbox; the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, desc, eq, isNotNull, like, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, agentWakeupRequests, environments, heartbeatRunEvents, issueRecoveryActions, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { attentionService } from "../attention.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { wakeWaitersOfStalledIssues, type BlockerStallWakeup } from "../recovery/blocker-stall-wakeups.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";

const CODE = "native_event_replay_conflict";
// Each case has words of its own: the cases share a database, and a task that a red case left behind goes on in the next one's model.
const WORDS = ["Check April too.", "Check May too.", "Check June too.", "Check July too."];

describeEmbeddedPostgres("a run that ends because of the Runner's events", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, lead: string, words: string;
  beforeEach(async () => {
    if (!boxSupported) return;
    words = WORDS.shift()!;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
  });
  afterEach(async () => { await t?.close(); });

  const report = async () => JSON.stringify({ runs: (await t.runs()).map(run => [run.status, run.errorCode, run.error]),
    holds: (await t.holds()).map(hold => [hold.cause, hold.status, hold.ownerType, hold.outcome, recovery(hold)?.state, hold.evidence.freshContinuationCheck]) }, null, 1);
  const statuses = async () => (await t.runs()).map(run => run.status);
  const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const recovery = (hold: Awaited<ReturnType<typeof t.holds>>[number]) => hold.evidence.systemRecovery as { state: string } | undefined;
  /** The hold of the failed run itself. */
  const stop = async () => (await t.holds()).find(hold => hold.cause === CODE)!;
  /** How far the server's own save of the failed run's files is. */
  const save = async () => (await t.holds()).map(recovery).find(Boolean)!.state;

  /** What a person finds about this task in the Inbox now, and how often the task that waits for it was woken because it stands still. */
  async function asked() {
    const cards = new Set<string>();
    for (const view of ["mine", "company"] as const) for (const item of (await attentionService(t.db).list(t.companyId, { userId: t.owner, view })).items) {
      if (item.subject?.id === t.issueId || item.relatedIssue?.id === t.issueId) cards.add(item.id);
    }
    await wakeWaitersOfStalledIssues(t.db, t.heartbeat.wakeup as unknown as BlockerStallWakeup, { companyId: t.companyId });
    await t.heartbeat.drainActiveRunExecutions();
    const wakes = await t.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.agentId, lead), like(agentWakeupRequests.idempotencyKey, "issue_blocker_stalled:%")));
    return { cards: cards.size, wakes: wakes.length };
  }
  const NOBODY = { cards: 0, wakes: 0 }, ONE_CARD = { cards: 1, wakes: 1 };

  /** The server's periodic work, once. The next try of the save is due. */
  async function round() {
    await t.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,nextAttemptAt}', to_jsonb(${Date.now() - 1_000}::bigint))` })
      .where(and(eq(issueRecoveryActions.sourceIssueId, t.issueId), sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'scheduled'`));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await Promise.all(await reconcileRetainedWorkspaces(t.db, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
      t.heartbeat.resumeRemoteStopComments, true) ?? []);
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.promoteDueScheduledRetries(new Date());
    await t.drain();
  }
  /** The server works on, until its save has this end. What it asked of others before that. */
  async function until(end: "complete" | "exhausted") {
    const before = [await asked()];
    for (let rounds = 0; await save() !== end; rounds++) {
      expect(rounds, await report()).toBeLessThan(30);
      await round();
      if (await save() !== end) before.push(await asked());
    }
    return before;
  }

  /** One finished turn, saved. Then another agent's task waits for this one. */
  async function firstTurn() {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
      { timeout: 60_000 }).toContain("current");
    lead = randomUUID();
    const parentId = randomUUID();
    await t.db.insert(agents).values({ id: lead, companyId: t.companyId, name: "Lead", role: "engineer", status: "idle", adapterType: "process",
      adapterConfig: { command: "true" }, runtimeConfig: {}, permissions: {} });
    await t.db.insert(issues).values({ id: parentId, companyId: t.companyId, title: "Close the books", status: "todo", assigneeAgentId: lead,
      createdByUserId: t.owner, responsibleUserId: t.owner });
    await t.db.update(issues).set({ parentId }).where(eq(issues.id, t.issueId));
  }
  async function ended(error: string) {
    const failed = (await t.drain()).at(-1)!;
    expect(failed, await report()).toMatchObject({ status: "failed", errorCode: CODE, error: expect.stringContaining(error) });
    return failed;
  }

  /** The database takes no usage of the second turn, so the server can't save the Runner's events. */
  async function stalled() {
    await firstTurn();
    await t.db.execute(sql`create or replace function refuse_receipt() returns trigger language plpgsql as $$
      begin raise exception 'the disk of the database is full' using errcode = '53100'; end $$`);
    await t.db.execute(sql`create trigger refuse_receipt before insert on run_usage_receipts for each row execute function refuse_receipt()`);
    try {
      await t.say(words);
      return await ended("runner_event_commit_stalled");
    } finally { await t.db.execute(sql`drop trigger refuse_receipt on run_usage_receipts`); }
  }

  boxIt("asks nobody while the server saves the files after stalled saving, and goes on once", async () => {
    const failed = await stalled();
    expect.soft(await stop(), await report()).toMatchObject({ status: "active", ownerType: "system" });
    const before = await until("complete");
    expect(before, await report()).toEqual(before.map(() => NOBODY));
    await expect.poll(async () => { await round(); return statuses(); }, { timeout: 60_000 }).toEqual(["succeeded", "failed", "succeeded"]);
    expect(await stop()).toMatchObject({ status: "resolved", ownerType: "system", outcome: "restored" });
    expect((await t.runs())[2]).toMatchObject({ retryOfRunId: failed.id });
    expect((await t.turns()).at(-1)!.text, "the message is in the turn that goes on").toContain(words);
    for (let n = 0; n < 3; n++) await round();
    expect(await statuses(), "it goes on once").toHaveLength(3);
    expect(await asked()).toEqual(NOBODY);
  }, 400_000);

  boxIt("asks a person once when the save after stalled saving fails", async () => {
    await stalled();
    t.provider.refuse = ({ direction }) => direction === "out";
    const before = await until("exhausted");
    // Soft, so that a run that fails here still says how many cards there are at the end.
    expect.soft(before, await report()).toEqual(before.map(() => NOBODY));
    const after = await asked();
    console.log(`different Inbox cards after the failed save: ${after.cards}`);
    expect(after.cards, await report()).toBe(1);
    expect(after.wakes, "the task that waits hears of it").toBeGreaterThan(0);
    for (let n = 0; n < 3; n++) await round();
    expect(await asked(), "nothing is said again").toEqual(after);
    expect(await stop()).toMatchObject({ ownerType: "board" });
    expect(await statuses()).toHaveLength(2);
    expect(await task()).toMatchObject({ status: "blocked" });
  }, 400_000);

  // A start puts the last run's record away and never gets a Runner. The test moves that record ahead of the saved conversation. The next
  // start gets another sandbox, where only the save could open the conversation.
  boxIt("stops for a person, with a card, when the saved conversation is older than the server's record", async () => {
    await firstTurn();
    t.provider.answers = () => false;
    await t.say(words, { refreshTools: true });
    expect((await t.drain()).at(-1), await report()).toMatchObject({ status: "failed", errorCode: "runner_ingress_startup_failed" });
    const records = (await readdir(t.controller, { recursive: true })).filter(name => /\/authority-epochs\/epoch-[0-9a-f]+\/control-plane\/control-plane-state\.json$/.test(name));
    expect(records, "the record is put away").toHaveLength(1);
    const path = join(t.controller, records[0]!), record = JSON.parse(await readFile(path, "utf8"));
    await writeFile(path, JSON.stringify({ ...record, ackedSourceSeq: record.ackedSourceSeq + 1_000 }));
    t.provider.answers = () => true;
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` }).where(eq(environments.id, t.environmentId));
    await expect.poll(async () => { await round(); return (await t.runs()).at(-1)!.errorCode; }, { timeout: 120_000, message: "the next start" }).toBe(CODE);
    expect((await t.runs()).at(-1)!.error).toContain("failover backup is behind the controller cursor");
    const runs = await statuses();
    expect(await stop(), await report()).toMatchObject({ ownerType: "board" });
    const first = await asked();
    expect(first.cards, await report()).toBe(1);
    expect(first.wakes, "the task that waits hears of it").toBeGreaterThan(0);
    for (let n = 0; n < 8; n++) await round();
    expect(await stop()).toMatchObject({ ownerType: "board" });
    expect((await asked()).cards, await report()).toBe(1);
    expect(await statuses(), "no run starts by itself").toEqual(runs);
    expect(await task()).toMatchObject({ status: "blocked" });
    expect(await t.heard(words)).toBe(0);
  }, 400_000);

  // What the server does today; whether it should go on by itself here is not decided by this test.
  boxIt("puts up a card for an event that comes again with other content, and then goes on in a new conversation", async () => {
    await firstTurn();
    await t.hold("answer");
    const turn = t.say(words).then(() => ended(CODE));
    const events = async () => t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, (await t.runs()).at(-1)!.id),
      isNotNull(heartbeatRunEvents.sourceSeq))).orderBy(desc(heartbeatRunEvents.sourceSeq));
    await expect.poll(async () => (await events())[0]?.eventType, { timeout: 60_000 }).toBe("turn.accepted");
    // The server's record already has another event under the number of the Runner's next one.
    const { id: _id, ...last } = (await events())[0]!;
    await t.db.insert(heartbeatRunEvents).values({ ...last, seq: 1_000_000, sourceSeq: last.sourceSeq! + 1, sourceEventId: `${last.sourceEventId}:other`,
      sourcePayloadSha256: "0".repeat(64) });
    await t.release("answer");
    await turn;
    expect(await stop()).toMatchObject({ status: "active", ownerType: "board" });
    expect(await asked()).toEqual(ONE_CARD);
    await expect.poll(async () => { await round(); return statuses(); }, { timeout: 60_000 }).toEqual(["succeeded", "failed", "succeeded"]);
    expect((await t.opens()).map(open => open.event), "a new conversation").toEqual(["start", "start"]);
    expect(await asked()).toEqual({ cards: 0, wakes: 1 });
  }, 400_000);
});
