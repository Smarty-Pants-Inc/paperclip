import { and, asc, eq, like, sql } from "drizzle-orm";
import { afterEach, expect, it, vi } from "vitest";
import { activityLog, createDb, heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import { appendHeartbeatRunEventBatch, type AppendHeartbeatRunEventInput } from "../services/heartbeat-run-events.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "./helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "./helpers/sandbox-conversation.fork.js";

// A person presses Stop on a live Pi turn, on a server that runs as one process: the product's own routes, queue,
// executor, Runner and PostgreSQL, with stand-ins only for the sandbox provider and the model. The model streams
// its reply and holds the turn. While the Stop holds the task row, the server's own event writer saves two more
// pieces of the reply in the order that collides with it. The Stop must be answered and recorded once, and the
// person's next message must be answered on the same conversation.
const STOP_GATE = 7_301_003;

describeEmbeddedPostgres("a person's Stop on a live turn, then the next message", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>> | undefined;
  let appendDb: ReturnType<typeof createDb> | undefined;
  afterEach(async () => {
    vi.unstubAllEnvs();
    await appendDb?.$client.end({ timeout: 5 });
    await t?.close();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : it.skip;

  boxIt("answers and records the Stop once, and answers the next message on the same conversation", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
    t = await sandboxConversation(fixture, { modelArgs: ["--hold-first-durable-turn", "--held-output", "--held-output-count", "20"] });
    const { db, companyId, issueId, owner } = t;
    // The append's deadlock check comes 60 s late, so PostgreSQL ends the Stop's transaction, as in the fault.
    appendDb = createDb(`${fixture.current.temporary.connectionString}?deadlock_timeout=60s&application_name=reply-append`);
    // Holds the statement with which a Stop records itself. Its transaction has locked the task row by then.
    await db.execute(sql.raw(`create function hold_stop_record() returns trigger language plpgsql as $$ begin
      if current_query() like '%- ''pending'' - ''deferred''%' then perform pg_advisory_xact_lock_shared(${STOP_GATE}); end if;
      return null; end $$`));
    await db.execute(sql`create trigger hold_stop_record before update on heartbeat_runs for each statement execute function hold_stop_record()`);
    const waiting = async (where: ReturnType<typeof sql>) => (await db.execute<{ count: number }>(sql`select count(*)::int as count
      from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock' and ${where}`))[0]!.count;
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)).orderBy(asc(heartbeatRuns.createdAt));

    const controller = await t.startController();
    const server = await controller.serve();
    const post = async (path: string, body: unknown) => {
      const response = await fetch(`${server}/api${path}`, { method: "POST", headers: { "content-type": "application/json" },
        body: JSON.stringify(body) });
      return { status: response.status, body: await response.json() as Record<string, unknown> };
    };
    const turn = controller.wake();
    await waitForCondition("the reply to stream", async () => (await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "item.delta")))).length === 20, 120_000);
    const [{ id: runId, agentId }] = await runs() as [typeof heartbeatRuns.$inferSelect];

    let open!: () => void, taken!: () => void;
    const opened = new Promise<void>(resolve => { open = resolve; });
    const shut = new Promise<void>(resolve => { taken = resolve; });
    const gate = db.transaction(async tx => { await tx.execute(sql`select pg_advisory_xact_lock(${STOP_GATE})`); taken(); await opened; });
    await shut;
    const stop = post(`/heartbeat-runs/${runId}/cancel`, {});
    await waitForCondition("the Stop to hold the task row", async () => await waiting(sql`wait_event = 'advisory'`) === 1, 30_000);
    // Two more pieces of the reply, made from one the run saved, numbered on from an earlier turn as a reused runner numbers them.
    const [sample] = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "item.delta"))).limit(1);
    const piece = (sourceSeq: number): AppendHeartbeatRunEventInput => {
      const prpEvent = { ...(sample!.payload as { prpEvent: Record<string, unknown> }).prpEvent, sourceInstanceId: "reused-runner",
        sourceEventId: `${runId}:late:${sourceSeq}`, sourceSeq };
      return { companyId, agentId, runId, eventType: "item.delta", payload: { prpEvent }, nativeSource: { sourceInstanceId: "reused-runner",
        sourceEventId: prpEvent.sourceEventId, sourceSeq, protocolSchemaVersion: 1, canonicalPayload: prpEvent } };
    };
    let appended = false;
    const append = appendHeartbeatRunEventBatch(appendDb, [piece(29), piece(30)]).then(() => { appended = true; });
    await waitForCondition("the append to meet the Stop", async () => appended || await waiting(sql`application_name = 'reply-append'`) === 1, 30_000);
    open();
    const [answer] = await Promise.all([stop, gate, append]);
    await turn;

    // The Stop is answered, and recorded once: on the run it stopped, which ended as a turn a person ends does.
    const afterStop = await runs();
    const personStop = (afterStop[0]!.resultJson as { personStop?: { requestedAt?: string; userId?: string; pending?: unknown } }).personStop;
    expect({ status: answer.status, stopRecorded: typeof personStop?.requestedAt === "string" }, JSON.stringify(answer.body).slice(0, 300))
      .toEqual({ status: 200, stopRecorded: true });
    expect(personStop).toMatchObject({ userId: owner });
    expect(personStop).not.toHaveProperty("pending");
    expect(afterStop.map(run => ({ id: run.id, status: run.status }))).toEqual([{ id: runId, status: "succeeded" }]);

    // The press has an entry of its own, under the name of whoever pressed. Only the turn ended, so nothing says that the run was cancelled.
    const said = await db.select({ action: activityLog.action, actorId: activityLog.actorId, details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityType, "heartbeat_run"), eq(activityLog.entityId, runId), like(activityLog.action, "heartbeat.%")));
    expect(said).toEqual([{ action: "heartbeat.stop_requested", actorId: owner, details: { agentId } }]);

    const next = await post(`/issues/${issueId}/comments`, { body: "Check April too." });
    expect(next.status, JSON.stringify(next.body).slice(0, 300)).toBe(201);
    await waitForCondition("the next message to be answered", async () => (await runs()).filter(run => run.status === "succeeded").length === 2,
      120_000);
    const after = await runs();
    expect(after.map(run => run.status)).toEqual(["succeeded", "succeeded"]);
    // One conversation: the second turn went to the model that already held the first.
    const turns = await t.turns();
    expect(turns).toEqual([{ thread: turns[0]!.thread, before: 0 }, { thread: turns[0]!.thread, before: 1 }]);
    expect((await t.opens()).filter(open => open.event === "start")).toHaveLength(1);
    // The Stop stays recorded once: on the stopped run only.
    expect(after.map(run => Boolean((run.resultJson as { personStop?: unknown } | null)?.personStop))).toEqual([true, false]);
  }, 300_000);
});
