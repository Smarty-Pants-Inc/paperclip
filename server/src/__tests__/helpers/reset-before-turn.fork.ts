import { and, eq } from "drizzle-orm";
import { expect } from "vitest";
import { agentTaskSessions, type Db, type heartbeatRuns } from "@paperclipai/db";
import { readFirstTurnQueuedInputReceipt } from "../../services/native-runtime/first-turn-queued-input.js";
import type { heartbeatService } from "../../services/heartbeat.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Task = { db: Db; companyId: string; agentId: string; issueId: string; heartbeat: ReturnType<typeof heartbeatService>;
  runs(): PromiseLike<Run[]>; drain(): Promise<Run[]> };

const pointer = (t: Task) => t.db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, t.companyId),
  eq(agentTaskSessions.agentId, t.agentId), eq(agentTaskSessions.taskKey, t.issueId), eq(agentTaskSessions.adapterType, "paperclip_runner")));

/** At the provider boundary, before letting the old opening return. */
export async function resetBeforeTurn(t: Task, service = t.heartbeat, all = false) {
  const opening = (await t.runs()).at(-1)!;
  expect(opening.status).toBe("running");
  expect(opening.resultJson?.firstTurnDispatchCommitted).not.toBe(true);
  expect((await service.resetRuntimeSession(t.agentId, all ? undefined : { taskKey: t.issueId }))?.clearedTaskSessions).toBe(1);
  expect(await pointer(t)).toEqual([]);
  return opening.id;
}

/** No new wake. Observe the old run AND the provider's next writer: refusing
 * the old turn but stranding the message isn't a successful reset. */
export async function freshAfterReset(t: Task, openingId: string) {
  const runs = await t.runs(), opening = runs.find(run => run.id === openingId)!;
  expect(opening).toMatchObject({ status: "cancelled", error: null, errorCode: null });
  expect(opening.resultJson?.firstTurnDispatchCommitted).not.toBe(true);
  expect(readFirstTurnQueuedInputReceipt(opening)).toBeNull();
  expect((await pointer(t)).some(row => row.sessionParamsJson?.sessionId === opening.nativeSessionId)).toBe(false);
  const sweep = async () => {
    await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60_000));
    return t.drain();
  };
  const next = (await sweep()).at(-1)!;
  expect(next, next.error ?? "fresh turn").toMatchObject({ status: "succeeded", retryOfRunId: opening.id,
    resultJson: { firstTurnDispatchCommitted: true } });
  expect(next.nativeSessionId).toBeTruthy();
  expect(next.nativeSessionId).not.toBe(opening.nativeSessionId);
  expect(await pointer(t)).toMatchObject([{ lastRunId: next.id, sessionParamsJson: { sessionId: next.nativeSessionId } }]);
  expect((await sweep()).slice(runs.indexOf(opening)).map(run => run.id)).toEqual([opening.id, next.id]);
  return next;
}
