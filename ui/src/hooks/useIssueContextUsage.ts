import { useEffect, useRef } from "react";
import { useQuery } from "@tanstack/react-query";
import { issuesApi } from "@/api/issues";
import { useCompanyLiveEvent } from "@/context/LiveUpdatesProvider";
import { queryKeys } from "@/lib/queryKeys";

function record(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : null;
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
  const query = useQuery({
    queryKey: queryKeys.issues.contextUsage(issueId ?? "", assigneeAgentId),
    queryFn: () => issuesApi.getContextUsage(issueId!),
    enabled: issueId !== null,
    staleTime: hasActiveRun ? 0 : 60_000,
  });
  const { refetch } = query;
  // A run reports usage as a native `item.completed` usage item, which the live
  // stream already delivers. Read the projection when one arrives, not on a timer.
  useCompanyLiveEvent((event) => {
    if (issueId === null || !hasActiveRun || event.type !== "heartbeat.run.event") return;
    if (event.payload.issueId !== issueId || event.payload.eventType !== "item.completed") return;
    const item = record(record(record(event.payload.payload)?.prpEvent)?.payload);
    if (item?.kind === "usage") void refetch({ cancelRefetch: false });
  });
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
