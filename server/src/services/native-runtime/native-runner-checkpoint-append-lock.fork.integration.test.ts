import { randomBytes, randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, eq, sql } from "drizzle-orm";
import { agents, checkpointDb, closeCheckpointDb, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations,
  nativeRunnerCheckpoints, type Db } from "@paperclipai/db";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { nativeRunnerCheckpointWriter } from "./native-runner-checkpoint.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { uniqueIssuePrefix } from "../../__tests__/helpers/issue-prefix.js";

const support = await getEmbeddedPostgresTestSupport();

// A routine checkpoint save changes neither the boot nor the generation of the run's
// coordinator row. An owned event append pins that row FOR KEY SHARE while its own
// transaction is open. The two write the same run at the same time while it streams,
// so a routine save must not wait for the append, and a takeover must still fence both.
(support.supported ? describe : describe.skip)("routine checkpoint save beside an owned event append", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let otherDb: ReturnType<typeof createDb>;
  beforeAll(async () => {
    process.env.PAPERCLIP_SECRETS_MASTER_KEY ??= randomBytes(32).toString("base64");
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-checkpoint-append-lock-");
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
    const [company] = await db.insert(companies).values({ name: "Checkpoint beside append", issuePrefix: uniqueIssuePrefix("CA") }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company!.id, name: "Streaming agent", adapterType: "process" }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company!.id, title: "Streaming task" }).returning();
    const runId = randomUUID(), leaseOwner = randomUUID(), bootId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: company!.id, agentId: agent!.id, status: "running",
      runtimeMode: "native", nativeIssueId: issue!.id, issueId: issue!.id });
    await db.insert(nativeRunFinalizations).values({ runId, companyId: company!.id, issueId: issue!.id, phase: "observed", attempt: 0,
      controllerBootId: bootId, controllerPid: process.pid, controllerProcessStartedAt: new Date(), controllerGeneration: 1,
      leaseOwner, leaseExpiresAt: new Date(Date.now() + 3_600_000) });
    const write = nativeRunnerCheckpointWriter(db, { companyId: company!.id, issueId: issue!.id, runId, authorityRunId: runId,
      bootId, generation: 1, leaseOwner });
    const checkpoint = (changed: Map<string, string>, reset: boolean) => ({
      runId, records: new Map(changed), changedRecords: changed, removedRecords: [], reset, workCommandIds: [], predecessor: null,
      runnerVersion: "test", runnerDigest: `sha256:${"a".repeat(64)}`,
      recoveryEvidence: { runnerInstanceId: "test", normalizedSessionId: "test", authenticatedConnectionCount: 1, highestRecordedSourceSeq: 0 },
      restoreSessionDirectory() {},
    }) as unknown as Parameters<typeof write>[0];
    await write(checkpoint(new Map([["header", "{}"], ["cursor", "{\"ackedSourceSeq\":0}"]]), true));
    const owner = { authorityRunId: runId, bootId, generation: 1 };
    const event = { companyId: company!.id, runId, agentId: agent!.id, eventType: "log", stream: "stdout", message: "streaming", owner };
    return { runId, write, checkpoint, event };
  };

  /** The statements the checkpoint connection sends while `action` runs, whitespace collapsed. */
  const sentStatements = async (action: () => Promise<unknown>) => {
    const statements: string[] = [];
    const options = checkpointDb(db).$client.options as { debug?: unknown };
    options.debug = (_connection: number, text: string) => { statements.push(text.trim().replace(/\s+/g, " ")); };
    try { await action(); return statements; } finally { options.debug = undefined; }
  };

  const parts = async (runId: string) => (await db.select({ part: nativeRunnerCheckpoints.part })
    .from(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, runId))).map(row => row.part).sort();

  /** Holds an owned append's transaction open until released; resolves once the append is in. */
  const openAppend = (run: (tx: Db) => Promise<unknown>) => {
    let release!: () => void, appended!: () => void, failed!: (error: unknown) => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    const inside = new Promise<void>((resolve, reject) => { appended = resolve; failed = reject; });
    const done = otherDb.transaction(async tx => {
      await run(tx as unknown as Db);
      appended();
      await released;
    }).catch(error => { failed(error); throw error; });
    return { inside, release, done };
  };

  /** A bounded check: "waiting" means the work had not settled within `ms`, not that it never would. */
  const settledWithin = async (work: Promise<unknown>, ms: number) => {
    let timer: NodeJS.Timeout | undefined;
    const outcome = await Promise.race([work.then(() => "settled" as const),
      new Promise<"waiting">(resolve => { timer = setTimeout(() => resolve("waiting"), ms); })]);
    clearTimeout(timer);
    return outcome;
  };

  it("saves a routine checkpoint in one statement that locks the coordinator FOR NO KEY UPDATE", async () => {
    const f = await fixture();
    const statements = await sentStatements(() => f.write(f.checkpoint(new Map([["event:1", "{}"], ["cursor", "{\"ackedSourceSeq\":1}"]]), false)));
    expect(statements).toHaveLength(1);
    expect(statements[0]).toMatch(/^with locked_owner as .* for no key update .* lease_expires_at > clock_timestamp\(\) .* insert into "native_runner_checkpoints"/);
    expect(statements[0]).not.toMatch(/ for update /);
    expect(await parts(f.runId)).toEqual(["cursor", "event:1", "header"]);
  });

  it("saves a routine checkpoint while an owned append of the same run holds its transaction open", async () => {
    const f = await fixture();
    const append = openAppend(tx => appendHeartbeatRunEvent(tx, f.event));
    await append.inside;
    const save = f.write(f.checkpoint(new Map([["event:1", "{}"], ["cursor", "{\"ackedSourceSeq\":1}"]]), false));
    const outcome = await settledWithin(save, 2_000);
    append.release();
    await append.done;
    await save;
    expect(outcome).toBe("settled");
    expect(await parts(f.runId)).toEqual(["cursor", "event:1", "header"]);
    const events = await db.select({ seq: heartbeatRunEvents.seq }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, f.runId), eq(heartbeatRunEvents.eventType, "log")));
    expect(events).toHaveLength(1);
  });

  it("still makes a routine save wait for a takeover that holds the coordinator, and refuses the old owner after it", async () => {
    const f = await fixture();
    let release!: () => void, locked!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    const lockedOwner = new Promise<void>(resolve => { locked = resolve; });
    const takeover = otherDb.transaction(async tx => {
      await tx.execute(sql`select run_id from native_run_finalizations where run_id = ${f.runId} for update`);
      await tx.update(nativeRunFinalizations).set({ leaseOwner: randomUUID(), controllerGeneration: 2 })
        .where(eq(nativeRunFinalizations.runId, f.runId));
      locked();
      await released;
    });
    await lockedOwner;
    const save = f.write(f.checkpoint(new Map([["event:2", "{}"], ["cursor", "{\"ackedSourceSeq\":2}"]]), false))
      .then(() => "saved" as const, (error: unknown) => error);
    const outcome = await settledWithin(save, 1_000);
    release();
    await takeover;
    const result = await save;
    expect(outcome).toBe("waiting");
    expect(result).not.toBe("saved");
    expect(await parts(f.runId)).toEqual(["cursor", "header"]);
  });
});
