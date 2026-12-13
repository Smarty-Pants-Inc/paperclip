import { useEffect, useRef } from "react";
import { hashKey, useQuery, useQueryClient, type Query } from "@tanstack/react-query";
import { issuesApi } from "@/api/issues";
import { useCompanyLiveEvent } from "@/context/LiveUpdatesProvider";
import { queryKeys } from "@/lib/queryKeys";

function record(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : null;
}

// Kept per query, not per surface: the chat meter and the Properties row observe
// one query, and each event must start at most one read whatever the number of surfaces.
type UsageReads = { lastEvent: unknown; readAfterFetch: boolean };
const usageReads = new WeakMap<Query, UsageReads>();
function usageReadsFor(query: Query): UsageReads {
  let reads = usageReads.get(query);
  if (!reads) usageReads.set(query, reads = { lastEvent: null, readAfterFetch: false });
  return reads;
}

/** Share the task's reading, its refresh on each live usage report, and the final refresh across surfaces. */
export function useIssueContextUsage({
  issueId,
  assigneeAgentId,
  issueStatus,
  hasActiveRun,
  sessionGeneration,
}: {
  issueId: string | null;
  assigneeAgentId: string | null;
  issueStatus?: string;
  hasActiveRun: boolean;
  sessionGeneration?: number;
}) {
  const queryClient = useQueryClient();
  const queryKey = queryKeys.issues.contextUsage(issueId ?? "", assigneeAgentId);
  const query = useQuery({
    queryKey,
    queryFn: () => issuesApi.getContextUsage(issueId!),
    enabled: issueId !== null,
    staleTime: hasActiveRun ? 0 : 60_000,
  });
  const { refetch, fetchStatus, dataUpdatedAt, errorUpdatedAt } = query;
  // A run reports usage as a native `item.completed` usage item, which the live
  // stream already delivers. Read the projection when one arrives, not on a timer.
  // A read already in flight may have started before the report was saved, so
  // queue one more read after it settles; reports during that wait share it.
  // A report saved before this page subscribed to the run's events was not
  // delivered, so the run's first delivered event also reads once.
  const subscribedRuns = useRef({ issueId, runIds: new Set<string>() });
  useCompanyLiveEvent((event) => {
    if (issueId === null || !hasActiveRun || event.type !== "heartbeat.run.event") return;
    if (event.payload.issueId !== issueId || typeof event.payload.runId !== "string") return;
    // Every surface records the run, so one that takes over from a closed surface does not read again.
    if (subscribedRuns.current.issueId !== issueId) subscribedRuns.current = { issueId, runIds: new Set() };
    const firstEvent = !subscribedRuns.current.runIds.has(event.payload.runId);
    subscribedRuns.current.runIds.add(event.payload.runId);
    const cached = queryClient.getQueryCache().get(hashKey(queryKey));
    if (!cached) return;
    const reads = usageReadsFor(cached);
    if (reads.lastEvent === event) return;
    reads.lastEvent = event;
    const item = record(record(record(event.payload.payload)?.prpEvent)?.payload);
    if (!firstEvent && (event.payload.eventType !== "item.completed" || item?.kind !== "usage")) return;
    if (cached.state.fetchStatus !== "fetching" && !reads.readAfterFetch) void refetch({ cancelRefetch: false });
    else reads.readAfterFetch = true;
  });
  useEffect(() => {
    const cached = queryClient.getQueryCache().get(hashKey(queryKey));
    const reads = cached && usageReads.get(cached);
    if (fetchStatus !== "idle" || !reads?.readAfterFetch) return;
    reads.readAfterFetch = false;
    void refetch({ cancelRefetch: false });
  }, [fetchStatus, dataUpdatedAt, errorUpdatedAt, refetch]);
  const wasActive = useRef(hasActiveRun);
  useEffect(() => {
    if (issueId !== null && wasActive.current && !hasActiveRun) void refetch();
    wasActive.current = hasActiveRun;
  }, [issueId, hasActiveRun, refetch]);
  const previousStatus = useRef(issueStatus);
  const previousSession = useRef(sessionGeneration);
  useEffect(() => {
    if (issueId !== null && (previousStatus.current !== issueStatus || previousSession.current !== sessionGeneration)) {
      void refetch();
    }
    previousStatus.current = issueStatus;
    previousSession.current = sessionGeneration;
  }, [issueId, issueStatus, sessionGeneration, refetch]);
  return query;
}
