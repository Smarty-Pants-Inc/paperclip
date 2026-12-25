// Fork: a start that ended before the server sent its Runner any order costs the task no conversation, whatever error or
// deadline ended it. Here a box was stopped while its session was still kept ready. The server that kept it is gone, and
// the next server's start brings the Runner up again and loses it. Real queue, PostgreSQL, executor and Runner; the first
// server is a process of its own, and only the sandbox provider and the model are stand-ins.
import { readFileSync, readdirSync } from "node:fs";
import { once } from "node:events";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { heartbeatRunEvents, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { reconcileAbandonedExecutionControl } from "../execution-control-reconciliation.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { PROCESS_IDENTITY_RECORDED, PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { runnerGotNoOrder } from "./runner-orders.fork.js";

const WORDS = "Check April too.", NEXT = "Check May as well.";

describeEmbeddedPostgres("a start whose Runner never got an order", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    t.provider.bootsAnew = true;
  });
  afterEach(async () => { await t?.close(); });

  /** The server's own periodic work, some minutes later. */
  async function pass(minutes = 1) {
    const later = new Date(Date.now() + minutes * 60_000);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await reconcileAbandonedExecutionControl(t.db, later);
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    return t.drain();
  }

  /** What the Runner in the only box last wrote down about itself. */
  function runnerState(): { generation: number; lifecycle: string } | null {
    const root = t.boxes.values().next().value!.outside("/box");
    const name = (readdirSync(root, { recursive: true }) as string[]).find(path => /sessions\/[^/]+\/runner\/runner-state\.json$/.test(path));
    try { return name ? JSON.parse(readFileSync(join(root, name), "utf8")) : null; } catch { return null; }
  }

  /** One turn on a server that is gone, its box stopped; then a start whose Runner signs in and hears nothing more. */
  async function lostStart(meanwhile?: () => Promise<unknown>) {
    const other = await t.otherServer(), wake = { issueId: t.issueId };
    await other.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: wake, contextSnapshot: { ...wake, taskId: t.issueId } });
    const [first] = await t.runs();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id)))
      .some(b => b.status === "current"), { timeout: 30_000 }).toBe(true);
    const gone = once(other.child, "exit");
    other.child.kill("SIGKILL");
    await gone;
    for (const box of t.boxes.values()) box.halt();
    await t.db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(0) }).where(sql`${nativeRunFinalizations.leaseOwner} is not null`);
    const before = runnerState()!.generation;
    let lost = false;
    t.provider.cutOff = () => {
      const state = runnerState();
      return lost ||= state !== null && state.generation > before && state.lifecycle !== "connecting";
    };
    await t.say(WORDS);
    const start = t.drain();
    await expect.poll(() => lost, { timeout: 120_000, message: "the Runner signed in" }).toBe(true);
    await meanwhile?.();
    await start;
    delete t.provider.cutOff;
    const [, fallen] = await t.runs();
    expect(fallen, fallen!.error ?? "lost start").toMatchObject({ status: "failed", nativeSessionId: first!.nativeSessionId });
    expect(await t.db.select().from(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, fallen!.id))).toEqual([]);
    return { first: first!, fallen: fallen! };
  }

  boxIt.each(["the server's next start", "a message", "a message that came while it was still running"])("costs no conversation: %s goes on with it", async next => {
    const { first, fallen } = await lostStart(next.includes("while") ? () => t.say(NEXT) : undefined);
    // Without a journal the Runner's own reports still count, of whatever kind, and so does a call of the adapter: with one
    // of them this start may have done some work. What the server wrote down about the launch is no report.
    const source = { companyId: t.companyId, runId: fallen.id }, undo = new Error("undo");
    const written = await t.db.select({ type: heartbeatRunEvents.eventType, source: heartbeatRunEvents.sourceEventId }).from(heartbeatRunEvents)
      .where(eq(heartbeatRunEvents.runId, fallen.id));
    expect(written.map(event => event.type)).toContain(PROCESS_IDENTITY_RECORDED);
    expect(written.filter(event => event.source)).toEqual([]);
    expect(await runnerGotNoOrder(t.db, source)).toBe(true);
    const report = (eventType: string) => ({ eventType, nativeSource: { sourceInstanceId: "runner", sourceEventId: `runner:${eventType}`,
      sourceSeq: 1, protocolSchemaVersion: 1, canonicalPayload: { eventType } } });
    const noOrder: Record<string, boolean> = {};
    for (const event of [{ eventType: PROCESS_START_REQUESTED }, { eventType: "session.resumed" }, { eventType: "adapter.invoke" },
      report("usage.reported"), report("runner.ready")]) {
      await expect(t.db.transaction(async tx => {
        const db = tx as unknown as typeof t.db;
        await appendHeartbeatRunEvent(db, { ...source, agentId: t.agentId, stream: "system", level: "info", ...event });
        noOrder[event.eventType] = await runnerGotNoOrder(db, source);
        throw undo;
      })).rejects.toBe(undo);
    }
    expect(noOrder).toEqual({ [PROCESS_START_REQUESTED]: true, "session.resumed": false, "adapter.invoke": false, "usage.reported": false, "runner.ready": false });
    if (next === "a message") await t.say(NEXT);
    await expect.poll(async () => (await pass(20)).at(-1)!, { timeout: 90_000 }).toMatchObject({ status: "succeeded" });
    const last = (await t.runs()).at(-1)!, [opened] = await t.opens();
    expect(last).toMatchObject({ nativeSessionId: first.nativeSessionId, sessionIdAfter: first.sessionIdAfter });
    expect((await t.opens()).every(open => open.thread === opened!.thread), "one conversation").toBe(true);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect([await t.heard(WORDS), await t.heard(NEXT)]).toEqual([1, next.startsWith("a message") ? 1 : 0]);
    // The first server start after it answers: nobody waits for a chain of refusals.
    expect(await t.runs()).toHaveLength(3);
  }, 500_000);
});
