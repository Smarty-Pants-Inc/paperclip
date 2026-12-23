import { useQuery } from "@tanstack/react-query";
import { heartbeatsApi } from "@/api/heartbeats";
import { useQueryView } from "@/components/QueryView";
import { useIssueContextUsage } from "@/hooks/useIssueContextUsage";
import { formatFullContextTokens } from "@/lib/context-tokens";
import { queryKeys } from "@/lib/queryKeys";

/** The share of the context window at which the chat suggests a fresh start. */
const NEAR_LIMIT_SHARE = 0.8;

/**
 * Nothing in an ordinary chat. When the last reported context reaches about
 * 80% of the agent's window, one plain line suggests a new chat; the exact
 * figure is in the line's hover title.
 */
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

  // A missing, zero or non-finite window or usage is no reading: show nothing.
  if (!current || !Number.isFinite(current.windowTokens) || current.windowTokens <= 0
    || !Number.isFinite(current.usedTokens) || current.usedTokens / current.windowTokens < NEAR_LIMIT_SHARE) return null;
  const figure = `${formatFullContextTokens(current.usedTokens)} / ${formatFullContextTokens(current.windowTokens)} tokens of context used`;
  return (
    <p className="px-1 text-xs text-muted-foreground" title={figure} data-testid="agent-chat-context-near-limit">
      This conversation is getting long; start a new chat for a fresh start.
    </p>
  );
}
