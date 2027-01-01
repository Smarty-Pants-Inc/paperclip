// test-budget:allow-standalone-db: fork-only case for a person's Stop that meets an event append.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { waitForCondition } from "./helpers/native-restart.js";
import { agentRoutes } from "../routes/agents.js";
import { errorHandler } from "../middleware/error-handler.js";
import { appendHeartbeatRunEvent, appendHeartbeatRunEventBatch, type AppendHeartbeatRunEventInput,
  type RunEventOwner } from "../services/heartbeat-run-events.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// The real route, the server's own event writer and PostgreSQL; nothing is mocked. A person presses Stop on a
// live Pi run while the reply's text is being saved. Two transactions then want two rows from opposite ends:
// the Stop holds the task row and wants the run row; the append holds the run row and, because it writes that
// row a second time, PostgreSQL checks the run's foreign key to the task and wants a share of the task row.
//
// The test holds each case in exactly that order with PostgreSQL advisory locks taken by triggers it installs:
// - one server process: the Stop writes the run row once before its locked step, so the Stop is held inside
//   that step (task row held, run row not yet) and the append starts then;
// - several processes: the Stop writes nothing before its locked step, so the append is held between its two
//   writes of the run row (run row held, task row not yet) and the Stop is pressed then.
const STOP_GATE = 7_301_001;
const APPEND_GATE = 7_301_002;
// A reused runner numbers its events on from its earlier turns, so a later run's first number is not 1.
const FIRST_SOURCE_SEQ = 29;

suite("a person's Stop while the reply's text is being saved", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db!: ReturnType<typeof createDb>;
  let stopDb!: ReturnType<typeof createDb>;
  let appendDb!: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-stop-during-append-");
    db = createDb(temporary.connectionString);
    // PostgreSQL ends the deadlocked transaction whose check comes first. These waits make that the Stop's in
    // both orders, as in the fault: it checks 5 s after its own wait began, the append only after 60 s.
    stopDb = createDb(`${temporary.connectionString}?deadlock_timeout=5s`);
    appendDb = createDb(`${temporary.connectionString}?deadlock_timeout=60s`);
    // Holds a transaction that has locked a task row, at its next write of a run row.
    await db.execute(sql.raw(`create function hold_task_holder() returns trigger language plpgsql as $$ begin
      if exists (select 1 from issues where xmax = pg_current_xact_id_if_assigned()::xid) then
        perform pg_advisory_xact_lock_shared(${STOP_GATE});
      end if; return null; end $$`));
    await db.execute(sql`create trigger hold_task_holder before update on heartbeat_runs for each statement execute function hold_task_holder()`);
    // Holds an append after its first event, with the run row written once.
    await db.execute(sql.raw(`create function hold_append() returns trigger language plpgsql as $$ begin
      perform pg_advisory_xact_lock_shared(${APPEND_GATE}); return null; end $$`));
    await db.execute(sql.raw(`create trigger hold_append after insert on heartbeat_run_events for each row
      when (new.source_seq = ${FIRST_SOURCE_SEQ + 1}) execute function hold_append()`));
  }, 60_000);
  afterAll(async () => {
    for (const client of [stopDb, appendDb, db]) await client?.$client.end({ timeout: 5 });
    await temporary?.cleanup();
  });
  afterEach(() => vi.unstubAllEnvs());

  /** A live Pi run on a task, part-way through its reply. */
  async function replyingRun() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `P${companyId.slice(0, 6).toUpperCase()}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Helper", status: "running", lifecycleState: "ready",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { enabled: false } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, scopeKind: "issue",
      status: "running", startedAt: new Date(), runtimeMode: "native", runtimeModeResolvedAt: new Date(), invocationSource: "on_demand",
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } }, contextSnapshot: { issueId } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed", controllerBootId: "controller-1",
      controllerGeneration: 1, leaseOwner: "owner", leaseExpiresAt: new Date(Date.now() + 120_000) });
    const event = (offset: number, eventType: string, owner?: RunEventOwner): AppendHeartbeatRunEventInput => {
      const sourceSeq = FIRST_SOURCE_SEQ + offset;
      const prpEvent = { eventType, turnId: "turn-1", sourceSeq };
      return { companyId, agentId, runId, eventType, payload: { prpEvent }, ...(owner ? { owner } : {}),
        nativeSource: { sourceInstanceId: "reused-runner", sourceEventId: `${runId}:${sourceSeq}`, sourceSeq,
          protocolSchemaVersion: 1, canonicalPayload: prpEvent } };
    };
    await appendHeartbeatRunEvent(db, event(0, "turn.started"));
    return { companyId, runId, event };
  }

  function app(companyId: string) {
    const server = express(); server.use(express.json());
    server.use((req, _res, next) => { req.actor = { type: "board", userId: "board", source: "local_implicit", isInstanceAdmin: true, companyIds: [companyId] } as never; next(); });
    server.use("/api", agentRoutes(stopDb)); server.use(errorHandler);
    return server;
  }

  const pressStop = (companyId: string, runId: string) =>
    request(app(companyId)).post(`/api/heartbeat-runs/${runId}/cancel`).then(response => response);

  /** Holds one gate shut until `open()`. */
  async function shut(gate: number) {
    let open!: () => void, taken!: () => void;
    const opened = new Promise<void>(resolve => { open = resolve; });
    const isShut = new Promise<void>(resolve => { taken = resolve; });
    const holder = db.transaction(async tx => { await tx.execute(sql`select pg_advisory_xact_lock(${gate})`); taken(); await opened; });
    await isShut;
    return async () => { open(); await holder; };
  }

  /** How many statements wait at a gate (`advisory`) or for another transaction's row. */
  async function waiting(on: "advisory" | "transactionid") {
    const [row] = await db.execute<{ count: number }>(sql`select count(*)::int as count from pg_stat_activity
      where datname = current_database() and wait_event_type = 'Lock' and wait_event = ${on}`);
    return row!.count;
  }

  async function expectStopped(companyId: string, runId: string, response: request.Response) {
    const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    const personStop = (run!.result as { personStop?: { requestedAt?: string; userId?: string; pending?: unknown } } | null)?.personStop;
    const saved = await db.select({ seq: heartbeatRunEvents.sourceSeq }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId)));
    expect({ status: response.status, stopRecorded: typeof personStop?.requestedAt === "string", savedEvents: saved.length },
      JSON.stringify(response.body)).toEqual({ status: 202, stopRecorded: true, savedEvents: 3 });
    expect(personStop).toMatchObject({ userId: "board" });
    expect(personStop).not.toHaveProperty("pending");
  }

  it("answers the Stop and records it on a server that runs as one process", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
    const { companyId, runId, event } = await replyingRun();
    const openStop = await shut(STOP_GATE);
    const stop = pressStop(companyId, runId);
    await waitForCondition("the Stop to hold the task row", async () => await waiting("advisory") === 1);
    // Two pieces of the reply, saved together as the server saves streamed text.
    let appended = false;
    const append = appendHeartbeatRunEventBatch(appendDb, [event(1, "item.delta"), event(2, "item.delta")])
      .then(receipts => { appended = true; return receipts; });
    // It waits for the task row the Stop holds, or, when the Stop's lock lets its share through, it finishes.
    await waitForCondition("the append to meet the Stop", async () => appended || await waiting("transactionid") === 1);
    await openStop();
    const [response] = await Promise.all([stop, append]);
    try {
      await expectStopped(companyId, runId, response);
    } finally {
      // The turn's end releases the Stop's wait for it.
      await appendHeartbeatRunEvent(db, event(3, "turn.interrupted"));
    }
  }, 90_000);

  it("answers the Stop and records it on a server whose work runs across processes", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_EPHEMERAL_SERVER", "");
    const { companyId, runId, event } = await replyingRun();
    // There a remote run's text is saved under its controller's name.
    const owner = { authorityRunId: runId, bootId: "controller-1", generation: 1 };
    const openAppend = await shut(APPEND_GATE);
    const append = appendHeartbeatRunEventBatch(appendDb, [event(1, "item.delta", owner), event(2, "item.delta", owner)]);
    await waitForCondition("the append to hold the run row", async () => await waiting("advisory") === 1);
    const stop = pressStop(companyId, runId);
    await waitForCondition("the Stop to wait for the run row", async () => await waiting("transactionid") === 1);
    await openAppend();
    // No controller runs here to confirm the interrupt, so the press answers 202 after its bounded wait.
    const [response] = await Promise.all([stop, append]);
    await expectStopped(companyId, runId, response);
  }, 90_000);
});
