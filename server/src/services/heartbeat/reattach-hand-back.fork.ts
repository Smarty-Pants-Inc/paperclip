import type { heartbeatRuns, Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { publishLiveEvent } from "../live-events.js";
import { handBackFailedReattachPreparation, REATTACH_PREPARATION_MAX_HAND_BACKS } from "../native-runtime/native-execution-lease.js";
import type { NativeRestartRecoveryClaim } from "../native-runtime/native-restart-recovery.js";
import { errorForLog } from "../takeover-preparation.fork.js";
import { agentDirectoryBusyRetryDelayMs } from "./agent-directory-busy.js";
import { describeReattachPreparationFailure } from "./reattach-preparation-failure.js";

/**
 * Fork: a preparation can fall long before the run's log is opened: at the sandbox, the tools, the workspace. For a run whose
 * Runner is alive that is no reason to give the run up, no more than a failure after it: nothing has touched the Runner yet.
 * The same bounded hand-back applies. Returns when the run is due again, or null when it can't be handed back.
 */
export async function handBackEarlyFailedReattach(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "contextSnapshot">,
  claim: NativeRestartRecoveryClaim | undefined, error: unknown, step?: Parameters<typeof describeReattachPreparationFailure>[1]): Promise<Date | null> {
  if (claim?.kind !== "reattach_remote_runner") return null;
  const failure = describeReattachPreparationFailure(error, step), nextAttemptAt = new Date(Date.now() + agentDirectoryBusyRetryDelayMs());
  const handBack = await handBackFailedReattachPreparation({ db, companyId: run.companyId, runId: run.id, leaseOwner: claim.leaseOwner,
    controllerGeneration: claim.controllerGeneration, providerAttempt: claim.providerAttempt, failure, nextAttemptAt }).catch(handBackError => {
    logger.warn({ ...errorForLog(handBackError), runId: run.id }, "a failed re-attach preparation could not be handed back");
    return null;
  });
  if (!handBack?.handedBack) {
    logger.warn({ runId: run.id, handBackReason: handBack?.reason ?? "hand_back_failed", ...failure },
      "failed re-attach preparation was not handed back; the run fails with its Runner unsettled");
    return null;
  }
  logger.warn({ runId: run.id, handBack: handBack.count, maxHandBacks: REATTACH_PREPARATION_MAX_HAND_BACKS, ...failure, nextAttemptAt: nextAttemptAt.toISOString() },
    "preparation failed under a live remote re-attach claim; the same run is handed back to restart recovery");
  const { event } = handBack;
  try {
    publishLiveEvent({ companyId: run.companyId, type: "heartbeat.run.event", payload: { runId: run.id, agentId: run.agentId,
      issueId: typeof run.contextSnapshot?.issueId === "string" ? run.contextSnapshot.issueId : null, seq: event.seq, eventType: event.eventType,
      stream: event.stream, level: event.level, color: event.color, message: event.message, payload: event.payload, transcriptBody: false,
      currentToolName: null, lastAssistantSnippet: null, lastEventAt: event.createdAt.toISOString() } });
  } catch { /* The event is durable; telling the page is best effort. */ }
  return nextAttemptAt;
}
