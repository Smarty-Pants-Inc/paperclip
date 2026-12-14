import { and, desc, eq } from "drizzle-orm";
import { heartbeatRunEvents, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import {
  completedPlanProposalIds,
  readCompletedAssistantMessageCandidate,
  selectHeartbeatRunFinalAgentMessage,
  type CompletedFinalAgentMessageCandidate,
} from "../heartbeat-run-summary.js";

type Reader = Pick<Db, "select">;

/**
 * The run's answer: its latest completed final agent message, or, after a
 * disposition-only recovery, the answer written before that recovery. Live
 * completion chooses here; the native finalizer chooses here only when the run
 * had such a recovery, so whichever saves it first saves the same answer.
 */
export async function selectRunFinalAgentMessage(
  db: Reader,
  input: { companyId: string; runId: string },
) {
  const { companyId, runId } = input;
  const rows = await db
    .select({
      seq: heartbeatRunEvents.seq,
      payload: heartbeatRunEvents.payload,
      sourceEventId: heartbeatRunEvents.sourceEventId,
      protocolSchemaVersion: heartbeatRunEvents.protocolSchemaVersion,
    })
    .from(heartbeatRunEvents)
    .where(and(
      eq(heartbeatRunEvents.companyId, companyId),
      eq(heartbeatRunEvents.runId, runId),
      eq(heartbeatRunEvents.eventType, "item.completed"),
    ))
    .orderBy(desc(heartbeatRunEvents.seq))
    .limit(200);
  const proposedItemIds = completedPlanProposalIds(await db
    .select({ payload: heartbeatRunEvents.payload })
    .from(heartbeatRunEvents)
    .where(and(
      eq(heartbeatRunEvents.companyId, companyId),
      eq(heartbeatRunEvents.runId, runId),
      eq(heartbeatRunEvents.eventType, "plan.proposed"),
    ))
    .limit(200));
  const candidates: CompletedFinalAgentMessageCandidate[] = [];
  for (const row of rows) {
    const candidate = readCompletedAssistantMessageCandidate({
      seq: row.seq,
      prpEvent: parseObject(parseObject(row.payload).prpEvent),
      nativeSource: { runId, sourceEventId: row.sourceEventId, protocolSchemaVersion: row.protocolSchemaVersion },
      proposedItemIds,
    });
    if (candidate) candidates.push(candidate);
  }
  const recoveryBoundary = await runSemanticResultRecoveryBoundary(db, input);
  return selectHeartbeatRunFinalAgentMessage({ candidates, semanticResultRecoveryAfterSeq: recoveryBoundary });
}

/** The event sequence of the run's disposition-only recovery, or null when it had none. */
export async function runSemanticResultRecoveryBoundary(
  db: Reader,
  input: { companyId: string; runId: string },
): Promise<number | null> {
  return db
    .select({ seq: heartbeatRunEvents.seq, payload: heartbeatRunEvents.payload })
    .from(heartbeatRunEvents)
    .where(and(
      eq(heartbeatRunEvents.companyId, input.companyId),
      eq(heartbeatRunEvents.runId, input.runId),
      eq(heartbeatRunEvents.eventType, "lifecycle"),
    ))
    .orderBy(heartbeatRunEvents.seq)
    .limit(200)
    .then((lifecycleRows) => lifecycleRows.find((row) =>
      parseObject(row.payload).retryReasonCode === "semantic_result_missing")?.seq ?? null);
}
