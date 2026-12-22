import { randomBytes, randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { sql } from "drizzle-orm";
import { agents, closeCheckpointDb, companies, createDb, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createRunPreparationTiming, drainRunPreparationPhases } from "../execution-preparation-timing.js";
import { lockNativeRunnerCheckpointOwner, nativeRunnerCheckpointWriter } from "./native-runner-checkpoint.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { uniqueIssuePrefix } from "../../__tests__/helpers/issue-prefix.js";

const support = await getEmbeddedPostgresTestSupport();

(support.supported ? describe : describe.skip)("native checkpoint row lock timing", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let otherDb: ReturnType<typeof createDb>;
  beforeAll(async () => {
    process.env.PAPERCLIP_SECRETS_MASTER_KEY ??= randomBytes(32).toString("base64");
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-checkpoint-row-lock-");
    db = createDb(temporary.connectionString);
    otherDb = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => {
    if (db) await closeCheckpointDb(db, 1);
    await otherDb?.$client.end({ timeout: 1 });
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  const fixture = async () => {
    const [company] = await db.insert(companies).values({ name: "Checkpoint row lock", issuePrefix: uniqueIssuePrefix("CRL") }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company!.id, name: "Checkpoint agent", adapterType: "process" }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company!.id, title: "Checkpoint task" }).returning();
    const runId = randomUUID(), leaseOwner = randomUUID(), bootId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: company!.id, agentId: agent!.id, status: "running",
      runtimeMode: "native", nativeIssueId: issue!.id, issueId: issue!.id });
    await db.insert(nativeRunFinalizations).values({ runId, companyId: company!.id, issueId: issue!.id, phase: "observed", attempt: 0,
      controllerBootId: bootId, controllerPid: process.pid, controllerProcessStartedAt: new Date(), controllerGeneration: 1,
      leaseOwner, leaseExpiresAt: new Date(Date.now() + 3_600_000) });
    const owner = { companyId: company!.id, issueId: issue!.id, runId, authorityRunId: runId,
      bootId, generation: 1, leaseOwner };
    const write = nativeRunnerCheckpointWriter(db, owner);
    const checkpoint = (changed: Map<string, string>, reset: boolean) => ({
      runId, records: new Map(changed), changedRecords: changed, removedRecords: [], reset, workCommandIds: [], predecessor: null,
      runnerVersion: "test", runnerDigest: `sha256:${"a".repeat(64)}`,
      recoveryEvidence: { runnerInstanceId: "test", normalizedSessionId: "test", authenticatedConnectionCount: 1, highestRecordedSourceSeq: 0 },
      restoreSessionDirectory() {},
    }) as unknown as Parameters<typeof write>[0];
    return { runId, owner, write, checkpoint };
  };

  const timed = <T>(runId: string, work: () => Promise<T>) =>
    createRunPreparationTiming(runId)("run_identity", work);

  const whileOwnerRowLocked = async (runId: string, queryPattern: string, work: () => Promise<void>) => {
    let release!: () => void, locked!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    const holdsLock = new Promise<void>(resolve => { locked = resolve; });
    const holder = otherDb.transaction(async tx => {
      await tx.execute(sql`select run_id from native_run_finalizations where run_id = ${runId} for update`);
      locked();
      await released;
    });
    void holder.catch(() => undefined);
    await holdsLock;
    const pending = work();
    try {
      await vi.waitFor(async () => {
        const [waiting] = await otherDb.execute<{ count: number; waited_ms: number }>(sql`
          select count(*)::int as count,
            coalesce(max(extract(epoch from (clock_timestamp() - query_start)) * 1000), 0)::int as waited_ms
          from pg_stat_activity
          where datname = current_database() and wait_event_type = 'Lock'
            and query like ${queryPattern}`);
        expect(waiting?.count).toBe(1);
        // The preparation log keeps steps of at least 50 ms.
        expect(waiting!.waited_ms).toBeGreaterThanOrEqual(75);
      }, { timeout: 10_000, interval: 10 });
    } finally {
      release();
      await holder;
    }
    await pending;
  };

  const rowLockPhases = (runId: string) =>
    drainRunPreparationPhases(runId).filter(phase => phase.name.endsWith("checkpoint.row_lock"));

  it("records a routine save under checkpoint.row_lock, and under warm_close.checkpoint.row_lock only while closing", async () => {
    const f = await fixture();
    let closing = false;
    const write = nativeRunnerCheckpointWriter(db, f.owner, () => closing);
    await write(f.checkpoint(new Map([["header", "{}"], ["cursor", "{\"ackedSourceSeq\":0}"]]), true));
    drainRunPreparationPhases(f.runId);

    await whileOwnerRowLocked(f.runId, "%with locked_owner as%", () =>
      timed(f.runId, () => write(f.checkpoint(new Map([["event:1", "{}"], ["cursor", "{\"ackedSourceSeq\":1}"]]), false))));
    expect(rowLockPhases(f.runId).map(phase => [phase.name, phase.attributes?.reason])).toEqual([
      ["checkpoint.row_lock", "lock=native_run_finalizations operation=routine_checkpoint_save"],
    ]);

    closing = true;
    await whileOwnerRowLocked(f.runId, "%with locked_owner as%", () =>
      timed(f.runId, () => write(f.checkpoint(new Map([["event:2", "{}"], ["cursor", "{\"ackedSourceSeq\":2}"]]), false))));
    expect(rowLockPhases(f.runId).map(phase => [phase.name, phase.attributes?.reason])).toEqual([
      ["warm_close.checkpoint.row_lock", "lock=native_run_finalizations operation=routine_checkpoint_save"],
    ]);
  });

  it("records the owner lock under checkpoint.row_lock during a run and warm_close.checkpoint.row_lock while closing", async () => {
    const f = await fixture();
    for (const closing of [false, true]) {
      drainRunPreparationPhases(f.runId);
      await whileOwnerRowLocked(f.runId, "%pg_current_xact_id%", () =>
        timed(f.runId, () => db.transaction(async tx => {
          await lockNativeRunnerCheckpointOwner(tx, f.owner, closing);
        })));
      expect(rowLockPhases(f.runId).map(phase => [phase.name, phase.attributes?.reason])).toEqual([
        [closing ? "warm_close.checkpoint.row_lock" : "checkpoint.row_lock",
          "lock=native_run_finalizations operation=checkpoint_owner"],
      ]);
    }
  });
});
