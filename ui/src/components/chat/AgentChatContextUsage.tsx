import { useQuery } from "@tanstack/react-query";
import type { ReactNode } from "react";
import { heartbeatsApi } from "@/api/heartbeats";
import { QueryErrorState, useQueryView } from "@/components/QueryView";
import { useIssueContextUsage } from "@/hooks/useIssueContextUsage";
import { formatFullContextTokens } from "@/lib/context-tokens";
import { queryKeys } from "@/lib/queryKeys";

export function AgentChatContextUsage({
  issueId,
  assigneeAgentId,
  issueStatus,
  hasActiveRun,
  sessionGeneration,
}: {
  issueId: string | null;
  assigneeAgentId: string | null;
  issueStatus: string;
  hasActiveRun: boolean;
  sessionGeneration: number;
}) {
  const usageIssueId = assigneeAgentId ? issueId : null;
  const usageQuery = useIssueContextUsage({
    issueId: usageIssueId,
    assigneeAgentId,
    issueStatus,
    hasActiveRun,
    sessionGeneration,
  });
  const usageView = useQueryView(usageQuery);
  const usage = usageView.data;
  const reading = usageIssueId && usage && usage.agentId === assigneeAgentId && usage.sessionId &&
    Number.isFinite(usage.usedTokens) && usage.usedTokens >= 0 &&
    Number.isFinite(usage.windowTokens) && usage.windowTokens > 0
    ? usage : null;

  // After /new, the usage endpoint can still return a previous run until the
  // new session reports. Verify the reporting run's generation, even on reload.
  const runId = sessionGeneration > 0 ? reading?.runId : undefined;
  const reportingRun = useQuery({
    queryKey: queryKeys.runDetail(runId ?? ""),
    queryFn: () => heartbeatsApi.get(runId!),
    enabled: !!runId,
    staleTime: Infinity,
    // A run without a generation is a completed read, not a pending one.
    select: (run) => run?.contextSnapshot?.conversationSessionGeneration ?? null,
  });
  const reportingRunView = useQueryView(reportingRun);
  const current = reading && (sessionGeneration === 0 || reportingRunView.data === sessionGeneration) ? reading : null;

  const failedView = usageIssueId && usageView.kind === "error" ? usageView
    : runId && reportingRunView.kind === "error" ? reportingRunView : null;
  const pendingView = usageIssueId !== null && usageView.data === undefined
    ? usageView
    : runId && reportingRunView.data === undefined ? reportingRunView : null;

  let content: ReactNode;
  // Both reads can retain verified data even when a refresh fails.
  if (current) {
    content = (
      <>
        <span className="font-mono tabular-nums">
          <bdi className="whitespace-nowrap">{formatFullContextTokens(current.usedTokens)}</bdi>
          {" / "}
          <bdi className="whitespace-nowrap">{formatFullContextTokens(current.windowTokens)}</bdi>
        </span>{" tokens"}
      </>
    );
  } else if (failedView) {
    content = (
      <QueryErrorState size="inline" action="load the context reading" error={failedView.error}
        onRetry={failedView.retry} retrying={failedView.isFetching} />
    );
  } else if (pendingView?.kind === "reconnecting") {
    content = <span role="status">Reconnecting…</span>;
  } else if (pendingView?.kind === "loading") {
    content = <span role="status">Loading…</span>;
  } else {
    content = "Not measured";
  }

  return <p className="px-1 text-xs text-muted-foreground">Last measured context: {content}</p>;
}
