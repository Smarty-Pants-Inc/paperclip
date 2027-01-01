import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import type { PrpStructuredRunResult } from "../../vendor/paperclip-runner/index.js";

/** Persist the same interrupted turn for the controller's missing-result fallback and for
 * an agent's own answer. A current Pi task normally arrives with a Runner result instead. */
export async function seedInterruptedTurn(db: Db, { companyId, runId, agentId }: { companyId: string; runId: string; agentId: string },
  stop: { secondInARow?: boolean } = {}) {
  const ofRun = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId));
  const turnId = randomUUID(), terminalId = randomUUID(), at = new Date().toISOString();
  const stallTurnStop = { turnId, requestedAt: at, lastProgressAt: at, limitMs: 30 * 60_000,
    secondInARow: false, ...stop, interrupt: { state: "acknowledged", at }, nextCheckAt: at };
  const [run] = await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ stallTurnStop })}::jsonb` })
    .where(ofRun).returning({ runner: heartbeatRuns.runnerInstanceId, session: heartbeatRuns.nativeSessionId });
  // As the run's own Runner reports them, in the run's own session.
  const reported = (seq: number, eventType: string, sourceEventId: string, payload: Record<string, unknown> = {}) => ({ companyId, agentId, runId, seq,
    eventType, sourceEventId, sourceInstanceId: run!.runner, sourceSeq: seq, payload: { prpEvent: { turnId, runId, sourceEventId, sourceKind: "runner",
      sourceInstanceId: run!.runner, normalizedSessionId: run!.session, payload } } });
  await db.insert(heartbeatRunEvents).values([
    reported(1, "turn.started", randomUUID()),
    reported(2, "item.completed", randomUUID(), { kind: "interrupt_acknowledgement", status: "acknowledged" }),
    reported(3, "turn.completed", terminalId),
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
