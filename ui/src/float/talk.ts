import { useQuery, useQueryClient } from "@tanstack/react-query";
import type { Agent, Issue } from "@paperclipai/shared";
import { issuesApi } from "@/api/issues";
import { accountSessionQueryOptions } from "@/api/companies-query";
import { useOtherPrimaryAgents } from "@/components/SidebarPrimaryAgents";
import { useCompany } from "@/context/CompanyContext";
import { useHoldUnverifiedSavedPaint } from "@/hooks/useUnverifiedSession";
import { toCompanyRelativePath } from "@/lib/company-routes";
import { companyAgentsQuery } from "@/lib/company-agents-query";
import { queryKeys } from "@/lib/queryKeys";
import { useLocation } from "@/lib/router";
import { agentRouteRef } from "@/lib/utils";

/** The conversation on the screen: a chat and with whom, a task, or none. Also somebody else's chat, which has a task's address. */
export function useTalk(): { kind: "chat"; agent: Agent | null } | { kind: "task" } | null {
  const { pathname } = useLocation();
  const { selectedCompanyId: companyId } = useCompany();
  const held = useHoldUnverifiedSavedPaint(useQueryClient(), pathname);
  const [, root, ref] = toCompanyRelativePath(pathname).split("/");
  const chat = root === "chats" && Boolean(ref);
  const task = root === "issues" && Boolean(ref);
  const session = useQuery({ ...accountSessionQueryOptions, enabled: false }).data;
  const agents = useQuery({ ...companyAgentsQuery(companyId!), enabled: Boolean(companyId) && (chat || task) }).data;
  // The page itself reads the task. This only looks at what it got.
  const issue = useQuery<Issue>({ queryKey: queryKeys.issues.detail(ref ?? ""), queryFn: () => issuesApi.get(ref!), enabled: false }).data;
  const others = useOtherPrimaryAgents(task ? companyId : null, session?.user?.id ?? session?.session?.userId ?? null).data;
  if (!chat && !task) return null;
  const agentId = chat ? null : issue?.conversationAgentId ?? others?.find((other) => other.conversationIssueId === ref)?.agentId ?? null;
  if (task && !agentId) return { kind: "task" };
  const agent = agents?.find((one) => (chat ? one.id === ref || encodeURIComponent(agentRouteRef(one)) === ref : one.id === agentId)) ?? null;
  return { kind: "chat", agent: held ? null : agent };
}
