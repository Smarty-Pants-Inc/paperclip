import { useEffect, useMemo, useRef } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { activityApi, type RunForIssue } from "@/api/activity";
import type { RecentIssueRunWindow } from "@/lib/issue-chat-history-queries";

export function useIssueStopReceipts(issueId: string, viewer: string | null, enabled: boolean,
  history: RunForIssue[] | RecentIssueRunWindow | undefined, hasPersonComment: boolean,
  recordedStop?: Pick<RunForIssue, "runId" | "resultJson">) {
  const client = useQueryClient();
  const key = useMemo(() => ["issue-stop-receipts", issueId, viewer] as const, [issueId, viewer]);
  const lookup = useQuery({ queryKey: key, enabled: false,
    queryFn: ({ signal }) => activityApi.runsForIssue(issueId, { signal, fresh: true }),
  });
  const reads = useRef<{ key: typeof key; stops: Set<string> } | null>(null);
  const { refetch } = lookup;
  useEffect(() => {
    if (!enabled || !issueId || !history || Array.isArray(history)) return;
    const stops = [...history.runs, ...(history.earlierRun ? [history.earlierRun] : []), ...(recordedStop ? [recordedStop] : [])].flatMap(run => {
      const stop = run.resultJson?.personStop as { requestedAt?: string; returned?: string[]; pending?: unknown } | undefined;
      return stop && (stop.pending === undefined || Array.isArray(stop.returned) && stop.returned.length > 0)
        ? [JSON.stringify([run.runId, stop.requestedAt, stop.returned])] : [];
    });
    const prior = reads.current?.key === key ? reads.current : null;
    if (!stops.some(stop => !prior?.stops.has(stop)) && (prior || !history.hasEarlierRuns || !hasPersonComment)) return;
    const seen = prior?.stops ?? new Set<string>();
    stops.forEach(stop => seen.add(stop));
    reads.current = { key, stops: seen };
    if (prior) void client.cancelQueries({ queryKey: key, exact: true }).then(() => refetch());
    else void refetch();
  }, [client, enabled, hasPersonComment, history, issueId, key, refetch, recordedStop]);
  return lookup;
}

export function notSentCommentIds(history: RunForIssue[], current: RunForIssue[]) {
  const ids = new Set<string>();
  for (const run of history) {
    const stop = run.resultJson?.personStop as { returned?: unknown } | undefined;
    if (Array.isArray(stop?.returned)) for (const id of stop.returned) if (typeof id === "string") ids.add(id);
  }
  for (const run of [...history, ...current]) {
    for (const id of run.firstTurnCommentIds ?? []) ids.delete(id);
    for (const id of Object.keys(run.resultJson?.queuedSteeringAcknowledgements ?? {})) ids.delete(id);
    for (const reply of Object.values(run.resultJson?.continuousReplies ?? {}) as { commentId?: string; questionCommentIds?: unknown }[]) {
      if (reply?.commentId && Array.isArray(reply.questionCommentIds)) for (const id of reply.questionCommentIds) ids.delete(id);
    }
  }
  return ids;
}
