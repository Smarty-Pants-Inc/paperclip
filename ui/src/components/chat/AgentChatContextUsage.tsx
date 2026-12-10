import { useQuery } from "@tanstack/react-query";
import { heartbeatsApi } from "@/api/heartbeats";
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
  const query = useIssueContextUsage({
    issueId: assigneeAgentId ? issueId : null,
    assigneeAgentId,
    issueStatus,
    hasActiveRun,
    sessionGeneration,
  });
  const usage = query.data;
  const reading = issueId && usage && usage.agentId === assigneeAgentId && usage.sessionId &&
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
    select: (run) => run?.contextSnapshot?.conversationSessionGeneration,
  });
  const current = reading && (sessionGeneration === 0 || reportingRun.data === sessionGeneration) ? reading : null;

  return (
    <p className="px-1 text-xs text-muted-foreground">
      Last measured context:{" "}
      {current ? (
        <>
          <span className="font-mono tabular-nums">
            <bdi className="whitespace-nowrap">{formatFullContextTokens(current.usedTokens)}</bdi>
            {" / "}
            <bdi className="whitespace-nowrap">{formatFullContextTokens(current.windowTokens)}</bdi>
          </span>{" tokens"}
        </>
      ) : query.isError || reportingRun.isError ? "Unavailable" : "Not measured"}
    </p>
  );
}
