import { useCallback, useEffect, useLayoutEffect, useRef, useState, useSyncExternalStore } from "react";
import type { QueryClient } from "@tanstack/react-query";
import type { Issue } from "@paperclipai/shared";
import { detachInflightGet } from "../api/client";
import { issuesApi } from "../api/issues";
import { recentIssueRunWindowQueryKey } from "../lib/issue-chat-history-queries";
import { seedIssueDetailCache, seedIssueDetailProjections } from "../lib/issueDetailCache";
import { queryKeys } from "../lib/queryKeys";

/** The task chat's one Retry for a failed attempt: the run the task names, and whether it may be pressed. */
export type VerifiedTaskRetry = {
  runId: string | null;
  state: "none" | "waiting" | "enabled" | "removed";
  /** Called by the drawn control once it has been painted; the verifying read is sent only after that. */
  onDrawn: (runId: string) => void;
};

/** Reports, after the browser has painted it, that the control for this run is on screen. */
export function useRetryDrawn(runId: string | null | undefined, onDrawn: ((runId: string) => void) | undefined) {
  useEffect(() => {
    if (!runId || !onDrawn) return;
    let inner = 0;
    const outer = requestAnimationFrame(() => { inner = requestAnimationFrame(() => onDrawn(runId)); });
    return () => { cancelAnimationFrame(outer); cancelAnimationFrame(inner); };
  }, [runId, onDrawn]);
}

type HeldRun = { runId?: string; id?: string; status?: string; createdAt?: string | Date | null; contextIssueId?: string | null };

/** The failed run this task read offers a Retry for. The server picks it as the latest counted attempt. */
export function offeredRetryRunId(issue: Pick<Issue, "interruption"> | undefined) {
  const interruption = issue?.interruption;
  return interruption?.state === "failed" && interruption.canRetry ? interruption.observedRunId ?? null : null;
}

/** The newest run of this task the page holds, as `id:status`. A change only means "read the task again". */
function newestHeldRun(queryClient: QueryClient, refs: readonly string[], issueId: string) {
  let newest: { id: string; status: string; at: number } | null = null;
  for (const ref of refs) {
    for (const key of [queryKeys.issues.runs(ref), recentIssueRunWindowQueryKey(ref), queryKeys.issues.liveRuns(ref)]) {
      const data = queryClient.getQueryData<HeldRun[] | { runs?: HeldRun[] }>(key);
      for (const run of (Array.isArray(data) ? data : data?.runs) ?? []) {
        const id = run.runId ?? run.id;
        // Another task's run, linked here only through this task's activity, is not this task's attempt.
        if (!id || (run.contextIssueId ?? issueId) !== issueId) continue;
        const at = run.createdAt ? new Date(run.createdAt).getTime() : 0;
        if (!newest || at > newest.at || (at === newest.at && id > newest.id)) newest = { id, status: run.status ?? "", at };
      }
    }
  }
  return newest ? `${newest.id}:${newest.status}` : "";
}

/**
 * A Retry offer carried onto the page (cache, saved read, placeholder or the read that first named it) is only a
 * candidate: it is drawn, not enabled. One fresh full-detail read, sent after the drawn candidate was painted and never
 * joined to an earlier one, must name the same run again, with no newer run of this task seen while it was in
 * flight. A later change in this task's runs asks for a new read. The server checks the run again on the press.
 */
export function useVerifiedTaskRetry(
  queryClient: QueryClient,
  issue: Issue | undefined,
  issueRef: string | undefined,
  readAgainKey: number,
): VerifiedTaskRetry {
  const runId = offeredRetryRunId(issue);
  const issueId = issue?.id;
  const refsKey = [...new Set([issueId, issue?.identifier, issueRef].filter((ref): ref is string => !!ref))].join("\n");
  const subscribe = useCallback((onChange: () => void) => queryClient.getQueryCache().subscribe(onChange), [queryClient]);
  const held = useSyncExternalStore(subscribe, () => issueId ? newestHeldRun(queryClient, refsKey.split("\n"), issueId) : "");
  const heldNow = useRef(held);
  const readAgainNow = useRef(readAgainKey);
  useLayoutEffect(() => { heldNow.current = held; readAgainNow.current = readAgainKey; }, [held, readAgainKey]);
  const [drawnRunId, setDrawnRunId] = useState<string | null>(null);
  const onDrawn = useCallback((drawn: string) => setDrawnRunId(drawn), []);
  const drawn = !!runId && drawnRunId === runId;
  const [verdict, setVerdict] = useState<{ runId: string; held: string; result: "enabled" | "removed" | "error"; readAgainKey: number } | null>(null);
  const current = verdict && verdict.runId === runId && verdict.held === held ? verdict : null;
  // A failed read stays waiting until the page reads the task again.
  const settled = current?.result === "enabled" || current?.result === "removed" ||
    (current?.result === "error" && current.readAgainKey === readAgainKey);
  const readAgainAfterError = current?.result === "error" ? readAgainKey : null;
  useEffect(() => {
    if (!runId || !issueId || !drawn || settled) return;
    let live = true;
    const sentHeld = held;
    for (const ref of refsKey.split("\n")) detachInflightGet(`/issues/${ref}`);
    issuesApi.get(issueId, { fresh: true }).then((fresh) => {
      if (!live) return; // a newer candidate or a newer run took over; this answer is late
      seedIssueDetailProjections(queryClient, fresh, issueId);
      seedIssueDetailCache(queryClient, fresh, { issueRef: issueId });
      if (heldNow.current !== sentHeld) return; // read again for the change seen while this was in flight
      setVerdict({ runId, held: sentHeld, result: offeredRetryRunId(fresh) === runId ? "enabled" : "removed", readAgainKey: readAgainNow.current });
    }, () => {
      if (live) setVerdict({ runId, held: sentHeld, result: "error", readAgainKey: readAgainNow.current });
    });
    return () => { live = false; };
  }, [queryClient, runId, issueId, refsKey, held, drawn, settled, readAgainAfterError]);
  if (!runId) return { runId: null, state: "none", onDrawn };
  return { runId, state: current?.result === "enabled" ? "enabled" : current?.result === "removed" ? "removed" : "waiting", onDrawn };
}
