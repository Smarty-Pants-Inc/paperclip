import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import type { PrpStructuredRunResult } from "../../vendor/paperclip-runner/index.js";

/** Persist the same interrupted turn for the controller's missing-result fallback and for
 * an agent's own answer. A current Pi task normally arrives with a Runner result instead. */
export async function seedInterruptedTurn(db: Db, { companyId, runId, agentId }: { companyId: string; runId: string; agentId: string }) {
  const turnId = randomUUID(), terminalId = randomUUID(), at = new Date().toISOString();
  const stallTurnStop = { turnId, requestedAt: at, lastProgressAt: at, limitMs: 30 * 60_000,
    secondInARow: false, interrupt: { state: "acknowledged", at }, nextCheckAt: at };
  await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ stallTurnStop })}::jsonb` })
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  await db.insert(heartbeatRunEvents).values([
    { companyId, agentId, runId, seq: 1, eventType: "item.completed", sourceEventId: randomUUID(),
      payload: { prpEvent: { turnId, payload: { kind: "interrupt_acknowledgement", status: "acknowledged" } } } },
    { companyId, agentId, runId, seq: 2, eventType: "turn.completed", sourceEventId: terminalId,
      payload: { prpEvent: { turnId, sourceEventId: terminalId } } },
  ]);
  return (contractRevision: string, criterionId: string): PrpStructuredRunResult => {
    const summary = "The turn made no progress, so Paperclip interrupted it.";
    const ref = `run-event:${terminalId}`;
    return { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary,
      completionClaim: { contractRevision, objectiveSatisfied: false, remainingWork: [],
        criteria: [{ criterionId, status: "unknown", evidenceRefs: [ref] }] },
      evidence: [{ ref }], verification: [], attentionRequests: [], artifacts: [],
      continuation: { kind: "response_wake", summary, idempotencyKey: `stalled-turn-end:${terminalId}` } };
  };
}
