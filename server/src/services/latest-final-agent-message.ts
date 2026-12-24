import { and, desc, eq } from "drizzle-orm";
import { heartbeatRunEvents, type Db } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import {
  completedPlanProposalIds,
  readCompletedAssistantMessageCandidate,
  selectHeartbeatRunFinalAgentMessage,
  type CompletedFinalAgentMessageCandidate,
} from "./heartbeat-run-summary.js";

/**
 * The final message that answers for a run. A turn repeated only to report the missing result does not displace the
 * answer of the turn before it. Live run completion and background presentation recovery both read it here, so the
 * one that comes second finds the same answer already saved.
 */
export async function findLatestFinalAgentMessage(
  db: Pick<Db, "select">,
  { runId, companyId }: { runId: string; companyId: string },
) {
  const rows = await db
    .select({
      seq: heartbeatRunEvents.seq,
      payload: heartbeatRunEvents.payload,
      sourceEventId: heartbeatRunEvents.sourceEventId,
      protocolSchemaVersion: heartbeatRunEvents.protocolSchemaVersion,
    })
    .from(heartbeatRunEvents)
    .where(
      and(
        eq(heartbeatRunEvents.companyId, companyId),
        eq(heartbeatRunEvents.runId, runId),
        eq(heartbeatRunEvents.eventType, "item.completed"),
      ),
    )
    .orderBy(desc(heartbeatRunEvents.seq))
    .limit(200);
  const candidates: CompletedFinalAgentMessageCandidate[] = [];
  const proposedItemIds = completedPlanProposalIds(await db
    .select({ payload: heartbeatRunEvents.payload })
    .from(heartbeatRunEvents)
    .where(
      and(
        eq(heartbeatRunEvents.companyId, companyId),
        eq(heartbeatRunEvents.runId, runId),
        eq(heartbeatRunEvents.eventType, "plan.proposed"),
      ),
    )
    .limit(200));
  for (const row of rows) {
    const prpEvent = parseObject(parseObject(row.payload).prpEvent);
    const candidate = readCompletedAssistantMessageCandidate({
      seq: row.seq,
      prpEvent,
      nativeSource: { runId, sourceEventId: row.sourceEventId, protocolSchemaVersion: row.protocolSchemaVersion },
      proposedItemIds,
    });
    if (candidate) candidates.push(candidate);
  }
  const recoveryBoundary = await db
    .select({
      seq: heartbeatRunEvents.seq,
      payload: heartbeatRunEvents.payload,
    })
    .from(heartbeatRunEvents)
    .where(
      and(
        eq(heartbeatRunEvents.companyId, companyId),
        eq(heartbeatRunEvents.runId, runId),
        eq(heartbeatRunEvents.eventType, "lifecycle"),
      ),
    )
    .orderBy(heartbeatRunEvents.seq)
    .limit(200)
    .then(
      (lifecycleRows) =>
        lifecycleRows.find(
          (row) =>
            parseObject(row.payload).retryReasonCode ===
            "semantic_result_missing",
        )?.seq ?? null,
    );
  return selectHeartbeatRunFinalAgentMessage({
    candidates,
    semanticResultRecoveryAfterSeq: recoveryBoundary,
  });
}
