import type { ReactNode } from "react";
import { useCompany } from "@/context/CompanyContext";
import { useAgentChatEnabled } from "@/hooks/useAgentChatEnabled";
import { useActiveCompanyPrefix, useLocation } from "@/lib/router";
import { AgentChatOpenContext, useAgentChatOpen } from "./agent-chat-open";

/** Start beside the existing route boundary, not behind the lazy page or a new reveal gate. */
export function AgentChatOpenProvider({ children }: { children: ReactNode }) {
  const { pathname } = useLocation();
  const prefix = useActiveCompanyPrefix();
  const { selectedCompanyId, selectedCompany } = useCompany();
  const { enabled, loaded } = useAgentChatEnabled();
  const match = /^\/[^/]+\/chats\/([^/]+)\/?$/.exec(pathname);
  let agentRef = "";
  try { agentRef = match ? decodeURIComponent(match[1]) : ""; } catch { /* The router owns malformed paths. */ }
  const sameCompany = selectedCompany?.issuePrefix.toUpperCase() === prefix?.toUpperCase();
  const opened = useAgentChatOpen(selectedCompanyId, agentRef, loaded && enabled && sameCompany);
  return <AgentChatOpenContext.Provider value={opened}>{children}</AgentChatOpenContext.Provider>;
}
