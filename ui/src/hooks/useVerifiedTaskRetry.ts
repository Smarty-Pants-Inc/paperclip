import { useCallback, useEffect, useLayoutEffect, useRef, useState, useSyncExternalStore } from "react";
import type { QueryClient } from "@tanstack/react-query";
import type { Issue } from "@paperclipai/shared";
import { detachInflightGet } from "../api/client";
import { issuesApi } from "../api/issues";
import { recentIssueRunWindowQueryKey } from "../lib/issue-chat-history-queries";
import { seedIssueDetailCache, seedIssueDetailProjections } from "../lib/issueDetailCache";
import { queryKeys } from "../lib/queryKeys";

type HeldRun = { runId?: string; id?: string; status?: string; createdAt?: string | Date | null; contextIssueId?: string | null };

/** The failed run the task offers a Retry for; the server picks it as this task's latest counted attempt. */
const offeredRunId = (issue: Pick<Issue, "interruption"> | undefined, allowModelRetry: boolean) => {
  const presentation = issue?.interruption;
  return (presentation?.state === "failed" && presentation.canRetry) || (allowModelRetry && presentation?.canRetryWithModel)
    ? presentation.observedRunId ?? null : null;
};

/** The newest run of this task the page holds (`id:status`). A change only asks for a new read. */
function newestHeldRun(queryClient: QueryClient, refs: readonly string[], issueId: string) {
  let newest: { id: string; status: string; at: number } | null = null;
  for (const ref of refs) for (const key of [queryKeys.issues.runs(ref), recentIssueRunWindowQueryKey(ref), queryKeys.issues.liveRuns(ref)]) {
    const data = queryClient.getQueryData<HeldRun[] | { runs?: HeldRun[] }>(key);
    for (const run of (Array.isArray(data) ? data : data?.runs) ?? []) {
      const id = run.runId ?? run.id, at = run.createdAt ? new Date(run.createdAt).getTime() : 0;
      // Another task's run, linked here only through this task's activity, is not this task's attempt.
      if (id && (run.contextIssueId ?? issueId) === issueId && (!newest || at > newest.at || (at === newest.at && id > newest.id)))
        newest = { id, status: run.status ?? "", at };
    }
  }
  return newest ? `${newest.id}:${newest.status}` : "";
}

/** Reports, two frames after the control for this run was drawn, that it has been painted. */
export function useRetryDrawn(runId: string | null | undefined, onDrawn: ((runId: string) => void) | undefined) {
  useEffect(() => {
    if (!runId || !onDrawn) return;
    let inner = 0;
    const outer = requestAnimationFrame(() => { inner = requestAnimationFrame(() => onDrawn(runId)); });
    return () => { cancelAnimationFrame(outer); cancelAnimationFrame(inner); };
  }, [runId, onDrawn]);
}

/**
 * The task's Retry offer for run R is a candidate: drawn, not enabled. After its control has been painted, one fresh
 * full-detail read (not joined to an earlier one) must name R again with no newer run of this task seen meanwhile.
 * A later run of this task asks for a new read; a failed read stays disabled. The server checks R again on the press.
 */
export function useVerifiedTaskRetry(queryClient: QueryClient, issue: Issue | undefined, issueRef: string | undefined, allowModelRetry = false) {
  const runId = offeredRunId(issue, allowModelRetry), issueId = issue?.id;
  const refsKey = [...new Set([issueId, issue?.identifier, issueRef].filter((ref): ref is string => !!ref))].join("\n");
  const subscribe = useCallback((onChange: () => void) => queryClient.getQueryCache().subscribe(onChange), [queryClient]);
  const held = useSyncExternalStore(subscribe, () => issueId ? newestHeldRun(queryClient, refsKey.split("\n"), issueId) : "");
  const heldNow = useRef(held);
  useLayoutEffect(() => { heldNow.current = held; }, [held]);
  const [drawnRunId, setDrawnRunId] = useState<string | null>(null);
  const onDrawn = useCallback((drawn: string) => setDrawnRunId(drawn), []);
  const [verdict, setVerdict] = useState<{ runId: string; held: string; result: "enabled" | "removed" | "error" } | null>(null);
  const current = verdict?.runId === runId && verdict.held === held ? verdict.result : null;
  const [readAgain, setReadAgain] = useState(0);
  useEffect(() => {
    if (!runId || !issueId || drawnRunId !== runId || current) return;
    let live = true;
    const sentHeld = heldNow.current;
    for (const ref of refsKey.split("\n")) detachInflightGet(`/issues/${ref}`);
    issuesApi.get(issueId, { fresh: true }).then((fresh) => {
      if (!live) return; // a newer candidate took over; this answer is late
      if (heldNow.current !== sentHeld) return setReadAgain((n) => n + 1); // a newer run was seen meanwhile
      seedIssueDetailProjections(queryClient, fresh, issueId);
      seedIssueDetailCache(queryClient, fresh, { issueRef: issueId });
      setVerdict({ runId, held: sentHeld, result: offeredRunId(fresh, allowModelRetry) === runId ? "enabled" : "removed" });
    }, () => {
      if (!live) return;
      if (heldNow.current !== sentHeld) return setReadAgain((n) => n + 1); // superseded like a late success
      setVerdict({ runId, held: sentHeld, result: "error" });
    });
    return () => { live = false; };
  }, [queryClient, runId, issueId, refsKey, drawnRunId, current, readAgain, allowModelRetry]);
  const state = !runId ? "none" : current === "enabled" || current === "removed" ? current : "waiting";
  return { runId, state, onDrawn } as const;
}
