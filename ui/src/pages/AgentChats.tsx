import { useEffect } from "react";
import { AgentConversationsSidebar } from "@/components/AgentConversationsSidebar";
import { useQueryView } from "@/components/QueryView";
import { useBreadcrumbs } from "@/context/BreadcrumbContext";
import { useAgentChatNavigation } from "@/hooks/useAgentChatNavigation";
import { usePageContentReady } from "@/hooks/usePageContentReady";
import { Link } from "@/lib/router";

type AgentChatsPhase = "config-loading" | "disabled" | "no-company" | "loading" | "error" | "list";

/** Chat is the list of all chats, as the page. Picking a chat replaces the list with that chat. */
export function AgentChats() {
  const { setBreadcrumbs } = useBreadcrumbs();
  const { companyId, enabled, loaded, agents, chats, session } = useAgentChatNavigation();
  useEffect(() => setBreadcrumbs([{ label: "Chat" }]), [setBreadcrumbs]);
  const agentsView = useQueryView(agents);
  const chatsView = useQueryView(chats);
  const sessionView = useQueryView(session);
  const listViews = [agentsView, chatsView, sessionView];
  const terminalError = listViews.some((view) => view.kind === "error");
  // The Chat page is the roster list, so a settled roster is ready while chat history is still loading.
  const loading = [agentsView, sessionView].some((view) => view.kind === "loading" || view.kind === "reconnecting");
  const phase: AgentChatsPhase = !loaded
    ? "config-loading"
    : !enabled
      ? "disabled"
      : !companyId
        ? "no-company"
        : terminalError
          ? "error"
          : loading
            ? "loading"
            : "list";
  usePageContentReady(
    phase === "disabled" || phase === "no-company" || phase === "error" || phase === "list",
    null,
    { enabled: phase !== "no-company" },
  );
  if (phase === "config-loading") return <p role="status" className="text-sm text-muted-foreground">Loading chat…</p>;
  if (phase === "disabled") return <p className="text-sm text-muted-foreground">Agent Chat is off for this instance. An administrator can enable it in <Link className="underline underline-offset-4" to="/company/settings/instance/experimental#experimental-enableAgentChat">Experimental settings</Link>. Your workspace preference does not change Chat availability.</p>;
  if (phase === "no-company") return <p className="text-sm text-muted-foreground">Select a company to start a conversation.</p>;
  return <div className="mx-auto h-full w-full max-w-2xl [&>aside]:border-r-0"><AgentConversationsSidebar detailed /></div>;
}
