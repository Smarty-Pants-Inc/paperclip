import { randomBytes, randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { and, eq, sql } from "drizzle-orm";
import { agents, checkpointDb, closeCheckpointDb, companies, completionContracts, createDb, heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints,
  nativeRunResults, subscribeDatabaseWork } from "@paperclipai/db";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { nativeRunnerCheckpointWriter } from "./native-runner-checkpoint.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { uniqueIssuePrefix } from "../../__tests__/helpers/issue-prefix.js";

const support = await getEmbeddedPostgresTestSupport();

(support.supported ? describe : describe.skip)("native runner checkpoint header and predecessor write", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let otherDb: ReturnType<typeof createDb>;
  beforeAll(async () => {
    process.env.PAPERCLIP_SECRETS_MASTER_KEY ??= randomBytes(32).toString("base64");
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-checkpoint-header-write-");
    db = createDb(temporary.connectionString);
    otherDb = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => {
    if (db) await closeCheckpointDb(db, 1);
    await otherDb?.$client.end({ timeout: 1 });
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  const fixture = async (leaseExpiresAt: Date) => {
    const [company] = await db.insert(companies).values({ name: "Checkpoint save", issuePrefix: uniqueIssuePrefix("CS") }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company!.id, name: "Checkpoint agent", adapterType: "process" }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company!.id, title: "Checkpoint task" }).returning();
    const runId = randomUUID(), leaseOwner = randomUUID(), bootId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: company!.id, agentId: agent!.id, status: "running",
      runtimeMode: "native", nativeIssueId: issue!.id, issueId: issue!.id });
    await db.insert(nativeRunFinalizations).values({ runId, companyId: company!.id, issueId: issue!.id, phase: "observed", attempt: 0,
      controllerBootId: bootId, controllerPid: process.pid, controllerProcessStartedAt: new Date(), controllerGeneration: 1,
      leaseOwner, leaseExpiresAt });
    const write = nativeRunnerCheckpointWriter(db, { companyId: company!.id, issueId: issue!.id, runId, authorityRunId: runId,
      bootId, generation: 1, leaseOwner });
    const checkpoint = (changed: Map<string, string>, reset: boolean) => ({
      runId, records: new Map(changed), changedRecords: changed, removedRecords: [], reset, workCommandIds: [], predecessor: null,
      runnerVersion: "test", runnerDigest: `sha256:${"a".repeat(64)}`,
      recoveryEvidence: { runnerInstanceId: "test", normalizedSessionId: "test", authenticatedConnectionCount: 1, highestRecordedSourceSeq: 0 },
      restoreSessionDirectory() {},
    }) as unknown as Parameters<typeof write>[0];
    return { runId, companyId: company!.id, issueId: issue!.id, write, checkpoint };
  };

  const sentStatements = async (action: () => Promise<unknown>) => {
    const statements: string[] = [];
    const options = checkpointDb(db).$client.options as { debug?: unknown };
    options.debug = (_connection: number, text: string) => { statements.push(text.trim().replace(/\s+/g, " ")); };
    try { await action(); return statements; } finally { options.debug = undefined; }
  };

  const parts = async (runId: string) => (await db.select({ part: nativeRunnerCheckpoints.part })
    .from(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, runId))).map(row => row.part).sort();
  const recoveryWakes = () => {
    const events: string[] = [];
    const unsubscribe = subscribeDatabaseWork(db, DELIVERY_QUEUES.nativeProcessSessions, event => { events.push(event); });
    return { events, unsubscribe };
  };

  // A warm attachment's first write to the new run: a changed header and the prior run as predecessor.
  const attachFirstWrite = async (f: Awaited<ReturnType<typeof fixture>>, predecessor: { runId: string; normalizedSessionId: string }) => {
    const checkpoint = f.checkpoint(new Map([["header", "{\"attached\":true}"], ["cursor", "{\"ackedSourceSeq\":0}"]]), false);
    return f.write({ ...checkpoint, predecessor } as typeof checkpoint);
  };
  const priorRun = async (f: Awaited<ReturnType<typeof fixture>>, normalizedSessionId: string) => {
    const [run] = await db.select({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const priorRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: priorRunId, companyId: f.companyId, agentId: run!.agentId, status: "succeeded",
      runtimeMode: "native", nativeIssueId: f.issueId, issueId: f.issueId, nativeSessionId: normalizedSessionId });
    return priorRunId;
  };

  it("reads the header and the predecessor in the owner-lock statement on a warm attachment's first write", async () => {
    const f = await fixture(new Date(Date.now() + 3_600_000));
    const sessionId = randomUUID();
    const predecessor = { runId: await priorRun(f, sessionId), normalizedSessionId: sessionId };
    const wakes = recoveryWakes();
    let statements: string[];
    try {
      statements = await sentStatements(() => attachFirstWrite(f, predecessor));
    } finally { wakes.unsubscribe(); }
    // begin, the owner lock with the header and predecessor reads, the write, commit: no separate reads.
    expect(statements.filter(text => /native_runner_checkpoints/.test(text) && /^select/i.test(text))).toEqual([]);
    expect(statements.filter(text => /from "?heartbeat_runs"?/.test(text) && /^select/i.test(text))).toEqual([]);
    expect(statements.find(text => /for update/.test(text))).toMatch(/pg_current_xact_id\(\).*native_runner_checkpoints.*for share.*heartbeat_runs/s);
    expect(wakes.events).toEqual(["intent", "settled"]);
    expect(await parts(f.runId)).toEqual(["cursor", "header"]);
  });

  it("still refuses a warm attachment's first write whose predecessor is not this issue's run of that session", async () => {
    const f = await fixture(new Date(Date.now() + 3_600_000));
    const predecessor = { runId: await priorRun(f, randomUUID()), normalizedSessionId: randomUUID() };
    await expect(attachFirstWrite(f, predecessor)).rejects.toThrow("native_runner_checkpoint_binding_mismatch");
    expect(await parts(f.runId)).toEqual([]);
  });

  it("still refuses a warm attachment's first write over a retired header", async () => {
    const f = await fixture(new Date(Date.now() + 3_600_000));
    const sessionId = randomUUID();
    const predecessor = { runId: await priorRun(f, sessionId), normalizedSessionId: sessionId };
    const [run] = await db.select({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const retirement = { schema: "paperclip.native-runner-checkpoint-retirement.v1", companyId: f.companyId, agentId: run!.agentId,
      sessionId, runIds: [f.runId], retiredAt: new Date().toISOString() };
    await db.insert(nativeRunnerCheckpoints).values({ companyId: f.companyId, issueId: f.issueId, runId: f.runId,
      part: "header", material: retirement });
    await expect(attachFirstWrite(f, predecessor)).rejects.toThrow("native_runner_checkpoint_retired");
    expect(await parts(f.runId)).toEqual(["header"]);
  });

  it("reads the header after validation, as before, when a settled owner writes it", async () => {
    const f = await fixture(new Date(Date.now() + 3_600_000));
    await f.write(f.checkpoint(new Map([["header", "{}"]]), true));
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId: f.companyId, issueId: f.issueId,
      revision: 1, schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test",
      risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: {}, canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
    await db.update(heartbeatRuns).set({ completionContractId: contractId }).where(eq(heartbeatRuns.id, f.runId));
    await db.insert(nativeRunResults).values({ id: resultId, companyId: f.companyId, issueId: f.issueId, runId: f.runId,
      completionContractId: contractId, serverFingerprint: resultId, schemaStatus: "accepted", canonicalSha256: resultId,
      resultJson: { terminal: { runTerminalState: "succeeded" } } });
    await db.update(nativeRunFinalizations).set({ resultId, leaseExpiresAt: new Date(Date.now() - 1_000) })
      .where(eq(nativeRunFinalizations.runId, f.runId));
    const statements = await sentStatements(() => f.write(f.checkpoint(new Map([["header", "{\"settled\":true}"]]), false)));
    const lock = statements.findIndex(text => /pg_current_xact_id/.test(text));
    const header = statements.findIndex(text => /^select .*native_runner_checkpoints.* for share/.test(text));
    const validation = statements.findIndex(text => /^select .* from "issues"/.test(text));
    expect(lock).toBeGreaterThan(-1);
    expect(validation).toBeGreaterThan(lock);
    expect(header).toBeGreaterThan(validation);
    expect(await parts(f.runId)).toEqual(["header"]);
  });

  it("writes nothing when a retirement commits while a warm attachment's first write waits on the owner lock", async () => {
    const f = await fixture(new Date(Date.now() + 3_600_000));
    const sessionId = randomUUID();
    const predecessor = { runId: await priorRun(f, sessionId), normalizedSessionId: sessionId };
    await f.write(f.checkpoint(new Map([["header", "{}"]]), true));
    const [run] = await db.select({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    let release!: () => void, locked!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    const lockedOwner = new Promise<void>(resolve => { locked = resolve; });
    // The retirement's own order: raise the generation, then rewrite the header.
    const retirement = otherDb.transaction(async tx => {
      await tx.update(nativeRunFinalizations).set({ controllerGeneration: sql`${nativeRunFinalizations.controllerGeneration} + 1` })
        .where(eq(nativeRunFinalizations.runId, f.runId));
      await tx.update(nativeRunnerCheckpoints).set({ material: { schema: "paperclip.native-runner-checkpoint-retirement.v1",
        companyId: f.companyId, agentId: run!.agentId, sessionId, runIds: [f.runId], retiredAt: new Date().toISOString() } })
        .where(and(eq(nativeRunnerCheckpoints.runId, f.runId), eq(nativeRunnerCheckpoints.part, "header")));
      locked();
      await released;
    });
    void retirement.catch(() => undefined);
    await lockedOwner;
    const saved = attachFirstWrite(f, predecessor).then(() => "saved", (error: Error) => error.message);
    try {
      await vi.waitFor(async () => {
        const [waiting] = await otherDb.execute<{ count: number }>(sql`select count(*)::int as count from pg_stat_activity
          where datname = current_database() and wait_event_type = 'Lock' and query like '%pg_current_xact_id%'`);
        expect(waiting?.count).toBe(1);
      }, { timeout: 10_000, interval: 20 });
    } finally {
      release();
      await retirement;
    }
    expect(await saved).toBe("native_runner_checkpoint_owner_lost");
    expect(await parts(f.runId)).toEqual(["header"]);
  });
});
