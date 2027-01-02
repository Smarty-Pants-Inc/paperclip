import { agentsApi } from "../api/agents";
import { ApiError } from "../api/client";
import { issuesApi } from "../api/issues";
import { STALE_TASK_RETRY_MESSAGE, taskRetryNotStartedReason } from "../hooks/useTaskRetry";
import { createUuid } from "./uuid";

const uncertain = "Retry may start a new conversation. The agent may not have all of its earlier work.";

/** Lists have no per-reader preview. Never treat an unavailable or different offer as a promise of continuity. */
async function offerFor(issueId: string, runId: string) {
  const { interruption } = await issuesApi.get(issueId);
  return interruption?.observedRunId === runId && !interruption.retryAction ? interruption : null;
}

/** What a list says before its press. A press that the task already refuses gets the reason here and isn't sent: the hold
 * could end before it arrives, and it would begin a new conversation without a word. Without any attempt nothing can begin:
 * there the server answers. */
export async function retryConversationWarning(issueId: string, runId: string) {
  const { interruption } = await issuesApi.get(issueId);
  if (!interruption?.observedRunId) return undefined;
  if (interruption.retryRefusal) throw new Error(interruption.retryRefusal.message);
  if (interruption.observedRunId !== runId) throw new Error(STALE_TASK_RETRY_MESSAGE);
  const offer = interruption.retryAction ? null : interruption;
  return offer?.retryConversation?.message ?? (offer?.canRetry ? undefined : uncertain);
}

/** Keep the exact-run checks, then use the task's own Retry when it offers one for this run.
 * A historical run, a review or a task the reader cannot open retains the exact-run path. */
export async function retryRunThroughTask(agentId: string, runId: string, companyId: string, issueId?: string | null) {
  let warning = uncertain;
  if (issueId && (await agentsApi.checkRunRetry(agentId, runId, companyId, issueId)).throughTask) {
    const offer = await offerFor(issueId, runId).catch((error: unknown) => {
      if (error instanceof ApiError && [403, 404].includes(error.status)) return null;
      throw error;
    });
    if (offer?.canRetry) {
      if (offer.retryConversation && !window.confirm(offer.retryConversation.message + "\n\nRetry now?")) return null;
      const result = await issuesApi.retryTask(issueId, { idempotencyKey: createUuid(), observedRunId: runId });
      const notStarted = taskRetryNotStartedReason(result);
      if (notStarted) throw new Error(notStarted);
      return { runId: null, issueId };
    }
    warning = offer?.retryConversation?.message ?? uncertain;
  }
  if (!window.confirm(warning + "\n\nRetry this run?")) return null;
  return agentsApi.retryFailedRun(agentId, runId, companyId);
}
