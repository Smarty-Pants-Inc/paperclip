import { heartbeatRuns, type issues } from "@paperclipai/db";
import { heartbeatRunJsonKeys } from "./heartbeat/run-json-keys.js";

/** The context keys the claim check reads. */
export type ExplicitContinuationClaimContext = { issueId?: unknown; explicitUserContinuation?: unknown } | null;

/**
 * A run read for the claim check and the terminal-lock decisions around it:
 * the columns they read, and only the two context keys the check reads.
 */
export const explicitContinuationClaimRunColumns = {
  id: heartbeatRuns.id,
  companyId: heartbeatRuns.companyId,
  runtimeMode: heartbeatRuns.runtimeMode,
  status: heartbeatRuns.status,
  contextSnapshot: heartbeatRunJsonKeys(heartbeatRuns.contextSnapshot, ["issueId", "explicitUserContinuation"]),
};

/**
 * This claim must be settled by queue-first recovery, not generic terminal-lock
 * cleanup. It is pending intent only; admission still validates its authority.
 */
export function isExplicitContinuationRetryClaim(
  issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "executionRunId">,
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "runtimeMode" | "status"> & {
    contextSnapshot: ExplicitContinuationClaimContext;
  } | null | undefined,
) {
  return Boolean(run && issue.executionRunId === run.id && run.companyId === issue.companyId &&
    run.runtimeMode === "legacy" && ["failed", "timed_out"].includes(run.status) &&
    run.contextSnapshot?.issueId === issue.id && run.contextSnapshot.explicitUserContinuation);
}
