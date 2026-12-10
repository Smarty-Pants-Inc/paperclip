import { useEffect, useRef } from "react";
import { useQuery } from "@tanstack/react-query";
import { issuesApi } from "@/api/issues";
import { queryKeys } from "@/lib/queryKeys";

/** Share the task's reading, active-run polling, and final refresh across surfaces. */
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
    refetchInterval: hasActiveRun ? 8_000 : false,
    staleTime: hasActiveRun ? 0 : 60_000,
  });
  const { refetch } = query;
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
