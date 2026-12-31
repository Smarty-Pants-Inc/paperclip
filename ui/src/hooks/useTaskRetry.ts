import { useEffect, useRef, useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import type { Issue, TaskRetryModelCorrection } from "@paperclipai/shared";
import { ApiError } from "../api/client";
import { issuesApi } from "../api/issues";
import { queryKeys } from "../lib/queryKeys";
import { createUuid } from "../lib/uuid";

type RetryRequest = { issueId: string; identifier?: string | null; idempotencyKey: string; observedRunId: string | null;
  retryAction?: "move_forward"; modelCorrection?: TaskRetryModelCorrection; withoutSavedFiles?: true };
type RetryResult = Awaited<ReturnType<typeof issuesApi.retryTask>>;

export const STALE_TASK_RETRY_MESSAGE = "This attempt was already replaced, so Retry did not start new work. The task now shows its current state.";

export const ALREADY_MOVED_ON_MESSAGE = "The task already moved on, so nothing new was started. It now shows its current state.";

export function taskRetryNotStartedReason(result: RetryResult): string | null {
  if (!result.accepted && result.refused) return result.refused.message;
  if (!result.accepted && result.alreadyMovedOn) return ALREADY_MOVED_ON_MESSAGE;
  if (!result.accepted) return STALE_TASK_RETRY_MESSAGE;
  const outcome = result.scheduledRetry?.outcome;
  if (outcome && outcome !== "promoted" && outcome !== "already_promoted") return result.scheduledRetry!.message;
  return null;
}

function projectionKey(issue: Issue | undefined, interruption = issue?.interruption) {
  return JSON.stringify([issue?.id, interruption, issue?.executionBlocker]);
}

export function useTaskRetry(issue: Issue | undefined) {
  const queryClient = useQueryClient();
  const request = useRef<RetryRequest | null>(null);
  const presentationKey = projectionKey(issue);
  const requestIssue = useRef(issue);
  const [requestError, setRequestError] = useState<{ error: Error; key: string; replyKey?: string } | null>(null);
  const [optimistic, setOptimistic] = useState(false);
  const [takingLonger, setTakingLonger] = useState(false);
  const [requestKey, setRequestKey] = useState<string | null>(null);
  const [reconcile, setReconcile] = useState<{ refs: string[]; sourceRunId: string | null } | null>(null);
  const mutation = useMutation({
    mutationFn: ({ issueId, identifier: _identifier, ...body }: RetryRequest) =>
      issuesApi.retryTask(issueId, body),
    onSuccess: async (result, variables) => {
      const isCurrent = request.current?.idempotencyKey === variables.idempotencyKey;
      if (isCurrent) request.current = null;
      const refs = [...new Set([variables.issueId, variables.identifier].filter((ref): ref is string => Boolean(ref)))];
      if (isCurrent && result.accepted) setReconcile({ refs, sourceRunId: variables.observedRunId });
      if (isCurrent) {
        const reason = taskRetryNotStartedReason(result);
        setRequestError(reason ? { error: new Error(reason), key: projectionKey(requestIssue.current),
          replyKey: projectionKey(requestIssue.current, result.presentation) } : null);
      }
      {
        // Only the current request's reply is applied, and only while the task still shows the run it was sent for:
        // an older reply never replaces a newer run's state. The reads below refresh it either way.
        const sentFor = requestIssue.current?.interruption?.observedRunId;
        if (isCurrent) for (const ref of refs) queryClient.setQueryData<Issue>(queryKeys.issues.detail(ref), current =>
          current && current.interruption?.observedRunId === sentFor ? { ...current, interruption: result.presentation } : current);
        // Retry can queue retained-file recovery; refresh its inspected state too.
        await Promise.all(refs.flatMap(ref => [queryKeys.issues.detail(ref), queryKeys.issues.runs(ref),
          queryKeys.issues.liveRuns(ref), queryKeys.issues.activeRun(ref),
          queryKeys.issues.allRecoveryActions(ref)]).map(queryKey =>
          queryClient.invalidateQueries({ queryKey })));
      }
      if (isCurrent && !request.current) { setOptimistic(false); setTakingLonger(false); }
    },
    onError: (error, variables) => {
      if (request.current?.idempotencyKey !== variables.idempotencyKey) return;
      setRequestError({ error, key: projectionKey(requestIssue.current) });
      if (error instanceof ApiError && error.status >= 400 && error.status < 500) {
        request.current = null;
        setOptimistic(false);
        setTakingLonger(false);
      } else {
        setTakingLonger(true);
      }
    },
  });
  useEffect(() => {
    // Refetch can still show the original offer after the reply updates the cache.
    if (requestError && requestError.key !== presentationKey && requestError.replyKey !== presentationKey) setRequestError(null);
  }, [presentationKey, requestError]);
  useEffect(() => {
    if (!reconcile || !issue || !reconcile.refs.includes(issue.id) || issue.interruption?.retryWait ||
        issue.interruption?.observedRunId !== reconcile.sourceRunId) return;
    // Dispatch follows the committed HTTP receipt. Read its admission reason
    // after that handoff, including the existing ten-second presentation grace.
    // These bounded reads end with this click; idle tasks do not poll.
    const timers = [1_000, 10_000].map(delay => window.setTimeout(() => {
      for (const ref of reconcile.refs) void queryClient.invalidateQueries({ queryKey: queryKeys.issues.detail(ref) });
    }, delay));
    return () => timers.forEach(timer => window.clearTimeout(timer));
  }, [reconcile, issue?.id, issue?.interruption?.observedRunId, issue?.interruption?.retryWait, queryClient]);
  useEffect(() => {
    if (!optimistic) return;
    const key = requestKey;
    const timer = window.setTimeout(() => {
      if (request.current?.idempotencyKey !== key) return; // each request's own timer resends only it
      setTakingLonger(true);
      // Reconcile the identical durable request after a lost response. This
      // creates neither a second generation nor a second optimistic tail.
      mutation.mutate(request.current);
    }, 10_000);
    return () => window.clearTimeout(timer);
  }, [optimistic, requestKey]);
  useEffect(() => {
    request.current = null;
    setOptimistic(false);
    setTakingLonger(false);
    setReconcile(null);
    setRequestError(null);
    mutation.reset();
  }, [issue?.id]);
  // A failed attempt's Retry is bound to the run its control verified, not re-read from the task at press time.
  const start = (verifiedRunId: string | null, modelCorrection?: TaskRetryModelCorrection, withoutSavedFiles?: true) => {
    if (!issue) return;
    setReconcile(null);
    setRequestError(null);
    const observedRunId = verifiedRunId ?? issue.interruption?.observedRunId ?? issue.executionBlocker?.runId ?? null;
    const retryAction = issue.interruption?.retryAction === "move_forward" ? "move_forward" as const : undefined;
    // An unanswered request keeps its key only for the same task, run, action and model choice.
    const kept = request.current;
    if (kept?.issueId !== issue.id || kept.observedRunId !== observedRunId || kept.retryAction !== retryAction || kept.withoutSavedFiles !== withoutSavedFiles ||
        kept.modelCorrection?.model !== modelCorrection?.model || kept.modelCorrection?.effort !== modelCorrection?.effort) request.current = null;
    if (!request.current) requestIssue.current = issue;
    mutation.reset();
    request.current ??= { issueId: issue.id, identifier: issue.identifier, idempotencyKey: createUuid(), observedRunId,
      ...(retryAction ? { retryAction } : {}), ...(modelCorrection ? { modelCorrection } : {}), ...(withoutSavedFiles ? { withoutSavedFiles } : {}) };
    setRequestKey(request.current.idempotencyKey);
    setOptimistic(true);
    setTakingLonger(false);
    mutation.mutate(request.current);
  };
  return { retry: () => start(null), retryRun: (runId: string, modelCorrection?: TaskRetryModelCorrection) => start(runId, modelCorrection),
    /** Fork: goes on without the saved files that this run didn't find. Every other Retry only looks for them again. */
    goOnWithoutSavedFiles: (runId: string | null) => start(runId, undefined, true), optimistic, takingLonger, error: requestError && (requestError.key === presentationKey || requestError.replyKey === presentationKey)
    ? requestError.error : null };
}
