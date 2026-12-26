import { useCallback, useEffect, useRef, type MutableRefObject } from "react";
import type { QueryClient } from "@tanstack/react-query";
import type { Agent, Issue } from "@paperclipai/shared";
import { grokBotApi } from "@/api/grokBot";
import {
  heartbeatsApi,
  type ActiveRunForIssue,
  type LiveRunForIssue,
} from "@/api/heartbeats";
import { issuesApi } from "@/api/issues";
import { isAgentChatDraftId } from "@/lib/agent-chat-draft";
import { CommentSubmissionUnknownError } from "@/lib/comment-submit-result";
import { queryKeys } from "@/lib/queryKeys";

const DEFAULT_STARTING_RUN_POLL_INTERVAL_MS = 150;
const DEFAULT_STARTING_RUN_TIMEOUT_MS = 5_000;

export const STARTING_RUN_NOT_FOUND_MESSAGE =
  "Could not find a starting run to stop yet. Try Stop again if the agent starts.";

export function resolveInterruptibleIssueRun(
  activeRun: ActiveRunForIssue | LiveRunForIssue | null | undefined,
  liveRuns: readonly LiveRunForIssue[] | undefined,
) {
  const issueLiveRun =
    (liveRuns ?? []).find((run) => run.status === "running") ??
    (liveRuns ?? []).find((run) => run.status === "queued") ??
    null;
  return (
    issueLiveRun ??
    (activeRun?.status === "running" || activeRun?.status === "queued"
      ? activeRun
      : null)
  );
}

/** The comment a finished send saved: the comment itself, or the task answer that carries it. */
function savedCommentId(saved: unknown): string | null {
  const row = saved as { id?: unknown; issueId?: unknown; comment?: { id?: unknown } | null } | null;
  if (typeof row?.comment?.id === "string") return row.comment.id;
  return typeof row?.id === "string" && typeof row.issueId === "string" ? row.id : null;
}

/** The comments a run names as the ones that woke it. */
function namedComments(run: ActiveRunForIssue | LiveRunForIssue) {
  return [run.contextCommentId, run.contextWakeCommentId].filter(Boolean);
}

/** The scheduled retry a task's state names while a failed start waits to be tried again. */
function waitingRetryId(issue: Pick<Issue, "interruption"> | null | undefined) {
  const state = issue?.interruption;
  return state?.state === "retry_scheduled" && state.observedRunStatus === "scheduled_retry"
    ? state.observedRunId ?? null
    : null;
}

export function readIssueRunStateFromCache(
  queryClient: QueryClient,
  issueId: string,
  issue: Pick<Issue, "executionRunId"> | null | undefined,
) {
  const liveRuns = queryClient.getQueryData<LiveRunForIssue[]>(
    queryKeys.issues.liveRuns(issueId),
  );
  const activeRun = queryClient.getQueryData<ActiveRunForIssue | null>(
    queryKeys.issues.activeRun(issueId),
  );
  const activeRunIsLive = Boolean(
    activeRun && liveRuns?.some((run) => run.id === activeRun.id),
  );
  const activeRunMatchesIssueLock = Boolean(
    activeRun && issue?.executionRunId && activeRun.id === issue.executionRunId,
  );
  const resolvedActiveRun =
    activeRunIsLive || activeRunMatchesIssueLock ? activeRun : null;
  return {
    liveRuns,
    activeRun: resolvedActiveRun,
    interruptibleIssueRun: resolveInterruptibleIssueRun(
      resolvedActiveRun,
      liveRuns,
    ),
  };
}

interface UseStopStartingRunOptions {
  queryClient: QueryClient;
  issue: Pick<Issue, "id" | "executionRunId" | "interruption"> | null | undefined;
  issueId: string | undefined;
  issueCacheRefs: readonly string[];
  agentMap: ReadonlyMap<string, Agent>;
  pendingCommentSubmissionRef: MutableRefObject<Promise<unknown> | null>;
  pendingCommentIssueIdRef: MutableRefObject<string | null>;
  stopRun: (runId: string) => Promise<unknown>;
  invalidateIssueRunState: () => void;
  pollIntervalMs?: number;
  timeoutMs?: number;
}

export function useStopStartingRun({
  queryClient,
  issue,
  issueId,
  issueCacheRefs,
  agentMap,
  pendingCommentSubmissionRef,
  pendingCommentIssueIdRef,
  stopRun,
  invalidateIssueRunState,
  pollIntervalMs = DEFAULT_STARTING_RUN_POLL_INTERVAL_MS,
  timeoutMs = DEFAULT_STARTING_RUN_TIMEOUT_MS,
}: UseStopStartingRunOptions) {
  // The newest send this page has started, kept after it is acknowledged: a Stop
  // pressed then still knows its message, and can tell a later send from its own.
  const newestSend = useRef<Promise<unknown> | null>(null);
  useEffect(() => {
    if (pendingCommentSubmissionRef.current) newestSend.current = pendingCommentSubmissionRef.current;
  });
  return useCallback(async () => {
    // Stop belongs to the press. Its target is the run of the newest send this
    // page had made by then, on its way or acknowledged. A send made after the
    // press is never its target.
    const pendingSubmission = pendingCommentSubmissionRef.current;
    const sendsAtPress = [pendingSubmission, newestSend.current];
    const laterSendStarted = () =>
      [pendingCommentSubmissionRef.current, newestSend.current].some(
        (send) => send !== null && !sendsAtPress.includes(send),
      );
    const ownSend = pendingSubmission ?? newestSend.current;
    let savedId: string | null = null;
    if (ownSend) {
      try {
        savedId = savedCommentId(await ownSend);
      } catch (error) {
        // A send still on its way at the press decides the Stop when it fails. A
        // refused send started nothing, so the Stop ends there. Saved or not
        // unknown: the page still shows the start, so say so.
        if (pendingSubmission) {
          invalidateIssueRunState();
          if (error instanceof CommentSubmissionUnknownError) throw new Error(STARTING_RUN_NOT_FOUND_MESSAGE);
          return;
        }
      }
    }
    const ownCommentId = savedId;

    const liveIssueId =
      (issue?.id && !isAgentChatDraftId(issue.id) ? issue.id : null) ??
      (issueId && !isAgentChatDraftId(issueId) ? issueId : null);
    const pendingIssueId =
      pendingCommentIssueIdRef.current &&
      !isAgentChatDraftId(pendingCommentIssueIdRef.current)
        ? pendingCommentIssueIdRef.current
        : null;
    const targetIssueId = liveIssueId ?? pendingIssueId;
    if (!targetIssueId) {
      invalidateIssueRunState();
      throw new Error(STARTING_RUN_NOT_FOUND_MESSAGE);
    }

    const candidateRefs = Array.from(
      new Set([
        targetIssueId,
        ...issueCacheRefs.filter((ref) => !isAgentChatDraftId(ref)),
      ]),
    );

    // The run that names this Stop's own comment comes first, then one that
    // names none. One that names another comment is taken only when the send
    // was already acknowledged at the press and no later send could own it.
    const ownRun = (
      active: ActiveRunForIssue | LiveRunForIssue | null | undefined,
      live: readonly LiveRunForIssue[] | undefined,
    ) => {
      if (!ownCommentId) return resolveInterruptibleIssueRun(active, live);
      const pick = (mine: (run: ActiveRunForIssue | LiveRunForIssue) => boolean) =>
        resolveInterruptibleIssueRun(active && mine(active) ? active : null, live?.filter(mine));
      return (
        pick((run) => namedComments(run).includes(ownCommentId)) ??
        pick((run) => namedComments(run).length === 0 || (!pendingSubmission && !laterSendStarted()))
      );
    };

    const findLiveRun = async () => {
      for (const ref of candidateRefs) {
        const cached = readIssueRunStateFromCache(queryClient, ref, issue);
        const cachedMatch = ownRun(cached.activeRun, cached.liveRuns);
        if (cachedMatch) return cachedMatch;
      }
      const live = await heartbeatsApi.liveRunsForIssue(targetIssueId);
      const liveMatch = ownRun(null, live);
      if (liveMatch) return liveMatch;
      const active = await heartbeatsApi.activeRunForIssue(targetIssueId);
      return ownRun(active, live);
    };

    let targetRun = await findLiveRun();
    // A failed start that waits for its scheduled retry has no live run, and the
    // page's copy of the task can be a render old either way: it may not say
    // "retry scheduled" yet, or a message saved since may have taken that retry
    // away. So the task is read once, fresh, beside the wait below and within
    // its deadline. The retry that read names is this Stop's only if the page
    // already held it, or the run it retries, when Stop was pressed: a retry of
    // a message saved after the press is never taken. One Stop, to a live run
    // or to that retry.
    const deadline = Date.now() + timeoutMs;
    const taskRead = { waitingRetry: null as string | null };
    if (!targetRun && !pendingSubmission) {
      const heldAtPress = [issue?.executionRunId, issue?.interruption?.observedRunId];
      void issuesApi.get(targetIssueId, { fresh: true, cache: "no-store", timeoutMs }).then(
        (task) => {
          // The read's own scheduledRetry must name that run as still scheduled: the
          // state object can go on naming a retry that a later message has cancelled.
          const scheduled = task.scheduledRetry;
          const retry = waitingRetryId(task);
          if (
            retry &&
            scheduled?.runId === retry &&
            scheduled.status === "scheduled_retry" &&
            [retry, scheduled.retryOfRunId].some((id) => id && heldAtPress.includes(id))
          ) {
            taskRead.waitingRetry = retry;
          }
          // Fork: after a crash the server still owes the task a start of its own, and no run is live. Stop names the run that fell.
          const fallen = task.interruption?.observedRunStartOwed ? task.interruption.observedRunId : null;
          if (fallen && heldAtPress.includes(fallen)) taskRead.waitingRetry ??= fallen;
        },
        () => undefined,
      );
      const heldRunId = issue?.executionRunId;
      if (heldRunId) {
        void heartbeatsApi.get(heldRunId).then(
          (run) => {
            if (run.status === "failed" && run.execution?.canStop === true) taskRead.waitingRetry ??= run.id;
          },
          () => undefined,
        );
      }
    }
    // The run may still be on its way. Wait for it as before. A Stop with no
    // message of its own gives up when a later send starts: it cannot tell
    // that send's run from the one it was pressed for.
    while (
      !targetRun &&
      !taskRead.waitingRetry &&
      Date.now() < deadline &&
      !(ownCommentId === null && laterSendStarted())
    ) {
      await new Promise((resolve) => setTimeout(resolve, pollIntervalMs));
      if (taskRead.waitingRetry || (ownCommentId === null && laterSendStarted())) break;
      targetRun = await findLiveRun();
    }
    if (!targetRun && taskRead.waitingRetry) {
      await stopRun(taskRead.waitingRetry);
      return;
    }

    if (!targetRun) {
      invalidateIssueRunState();
      throw new Error(STARTING_RUN_NOT_FOUND_MESSAGE);
    }

    const targetAgent = agentMap.get(targetRun.agentId);
    if (
      targetAgent?.adapterType === "paperclip_runner" &&
      targetAgent.adapterConfig.provider === "grok_bot"
    ) {
      await grokBotApi.stop(
        targetAgent.companyId,
        targetRun.agentId,
        targetRun.id,
      );
      invalidateIssueRunState();
      return;
    }

    await stopRun(targetRun.id);
  }, [
    agentMap,
    invalidateIssueRunState,
    issue,
    issueCacheRefs,
    issueId,
    pendingCommentIssueIdRef,
    pendingCommentSubmissionRef,
    pollIntervalMs,
    queryClient,
    stopRun,
    timeoutMs,
  ]);
}
