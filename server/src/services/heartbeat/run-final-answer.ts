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
 * completion and the native finalizer both choose the run's answer here, so
 * whichever saves it first saves the same one.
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
  const recoveryBoundary = await db
    .select({ seq: heartbeatRunEvents.seq, payload: heartbeatRunEvents.payload })
    .from(heartbeatRunEvents)
    .where(and(
      eq(heartbeatRunEvents.companyId, companyId),
      eq(heartbeatRunEvents.runId, runId),
      eq(heartbeatRunEvents.eventType, "lifecycle"),
    ))
    .orderBy(heartbeatRunEvents.seq)
    .limit(200)
    .then((lifecycleRows) => lifecycleRows.find((row) =>
      parseObject(row.payload).retryReasonCode === "semantic_result_missing")?.seq ?? null);
  return selectHeartbeatRunFinalAgentMessage({ candidates, semanticResultRecoveryAfterSeq: recoveryBoundary });
}
