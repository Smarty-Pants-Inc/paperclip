import { useMemo, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useHoldUnverifiedSavedPaint } from "@/hooks/useUnverifiedSession";
import { ChevronDown, ChevronRight, Eye } from "lucide-react";
import type { Agent } from "@paperclipai/shared";
import { accessApi } from "@/api/access";
import { authApi } from "@/api/auth";
import { primaryAgentApi } from "@/api/primaryAgent";
import { usePrimaryAgentPresentation } from "@/components/primary-agent/PrimaryAgentPresentation";
import { useSidebar } from "@/context/SidebarContext";
import { queryKeys } from "@/lib/queryKeys";
import { agentRouteRef, cn, relativeTime } from "@/lib/utils";
import { AgentAvatar } from "./AgentAvatar";
import { SidebarNavItem } from "./SidebarNavItem";
import { SidebarSection } from "./SidebarSection";
import { TruncatedText } from "./TruncatedText";
import { Flyout, FlyoutContent, FlyoutTrigger } from "./ui/flyout";
import { Skeleton } from "./ui/skeleton";

/** Other people's main agents shown before a "Show N more" control. */
export const OTHER_PRIMARY_AGENTS_VISIBLE = 3;

const STATUS_PRESENTATION: Record<string, { label: string; dot: string }> = {
  running: { label: "Working now", dot: "bg-emerald-500" },
  active: { label: "Ready", dot: "bg-emerald-500" },
  idle: { label: "Ready", dot: "bg-emerald-500" },
  paused: { label: "Paused", dot: "bg-amber-500" },
  error: { label: "Needs attention", dot: "bg-red-500" },
  pending_approval: { label: "Waiting for approval", dot: "bg-amber-500" },
};

/** The owner's name when there is a real one; the server sends null for an email or address-like name. */
export const ownerLabel = (owner: string | null) => `${owner ?? "A teammate"}'s Smarty`;

/**
 * A read-only card about someone else's main agent. It is information only: no
 * buttons and no link to the agent page or a chat, so nothing here is a write path.
 */
function PrimaryAgentCard({ agent, owner }: { agent: Agent; owner: string | null }) {
  const status = STATUS_PRESENTATION[agent.status] ?? { label: agent.status, dot: "bg-muted-foreground" };
  return <div role="group" aria-label={`${agent.name}, read-only`} className="flex w-64 flex-col gap-3 p-3 text-sm">
    <div className="flex items-center gap-3">
      <AgentAvatar agent={agent} size={40} />
      <div className="min-w-0">
        <div className="truncate font-semibold text-foreground">{agent.name}</div>
        <div className="truncate text-muted-foreground">{ownerLabel(owner)}</div>
      </div>
    </div>
    <dl className="grid grid-cols-[auto_1fr] gap-x-3 gap-y-1.5">
      <dt className="text-muted-foreground">Status</dt>
      <dd className="flex items-center gap-1.5 text-foreground"><span className={cn("size-2 rounded-full", status.dot)} aria-hidden />{status.label}</dd>
      <dt className="text-muted-foreground">Last active</dt>
      <dd className="text-foreground">{agent.lastHeartbeatAt ? relativeTime(agent.lastHeartbeatAt) : "No activity yet"}</dd>
    </dl>
    <p className="flex items-center gap-1.5 border-t border-border pt-2 text-xs text-muted-foreground"><Eye className="size-3.5 shrink-0" aria-hidden />Read only. You can look, not change or message it.</p>
  </div>;
}

function ReadOnlyAgentRow({ agent, owner, conversationIssueId }: { agent: Agent; owner: string | null; conversationIssueId: string | null }) {
  const { isMobile } = useSidebar();
  const [open, setOpen] = useState(false);
  // The owner's conversation with their Smarty, to read (the server refuses every write there).
  if (conversationIssueId) {
    return <SidebarNavItem className="design-sidebar-item" to={`/issues/${encodeURIComponent(conversationIssueId)}`}
      label={agent.name} iconNode={<AgentAvatar agent={agent} size={16} />} />;
  }
  return <Flyout open={open} onOpenChange={setOpen}>
    <FlyoutTrigger asChild>
      <button type="button" aria-haspopup="dialog" aria-label={`${agent.name}, ${ownerLabel(owner)}, read only. Show details`}
        className="design-sidebar-item flex w-auto items-center gap-2.5 rounded-lg py-1.5 text-left font-medium transition-colors hover:bg-sidebar-accent focus-visible:ring-2 focus-visible:ring-ring">
        <span data-slot="sidebar-nav-icon" className="relative flex size-4 shrink-0 items-center justify-center"><AgentAvatar agent={agent} size={16} /></span>
        <TruncatedText className="min-w-0 flex-1 truncate">{agent.name}</TruncatedText>
      </button>
    </FlyoutTrigger>
    <FlyoutContent side={isMobile ? "bottom" : "right"} align="start" className="w-auto p-0" aria-label={`${agent.name}, read only`}>
      <PrimaryAgentCard agent={agent} owner={owner} />
    </FlyoutContent>
  </Flyout>;
}

/**
 * The one answer for every control on another person's Smarty conversation: read only unless the viewer is its
 * owner or an instance admin (as the server decides). `entry` names whose it is. Server-backed: the conversation
 * comes from the primary agents list, the admin capability from the viewer's board access.
 */
export function useReadOnlyPrimaryConversation(
  issue: { id: string; companyId: string; conversationAgentId?: string | null; conversationUserId?: string | null } | null | undefined,
  viewerUserId: string | null,
) {
  const isConversation = Boolean(issue?.conversationAgentId) && issue?.conversationUserId !== viewerUserId;
  const access = useQuery({
    queryKey: queryKeys.access.currentBoardAccess,
    queryFn: () => accessApi.getCurrentBoardAccess(),
    enabled: isConversation,
  });
  const others = useOtherPrimaryAgents(isConversation ? issue!.companyId : null, viewerUserId);
  const entry = isConversation ? others.data?.find((row) => row.conversationIssueId === issue!.id) : undefined;
  const mayWrite = access.data?.isInstanceAdmin === true || access.data?.source === "local_implicit";
  return { readOnly: Boolean(entry) && !mayWrite, entry: entry && !mayWrite ? entry : undefined };
}

/** Other people's main agents in this company; shared by the section and by Recents. */
export function useOtherPrimaryAgents(companyId: string | null, userId: string | null) {
  const query = useQuery({
    queryKey: queryKeys.primaryAgent.others(companyId ?? "__none__", userId ?? "__none__"),
    queryFn: () => primaryAgentApi.listOthers(companyId!),
    enabled: !!companyId && !!userId,
  });
  // After a refusal or failure, rows kept from an earlier success could be people the server no longer lists: show none.
  return query.isError ? { ...query, data: undefined } : query;
}

/** The reason shown where a rename control is replaced. */
export const AGENT_NAME_FIXED_REASON = "This Smarty's name is fixed.";

/**
 * A signed-in viewer cannot rename a main agent, even as an instance admin. The implicit local board
 * may rename its own only while nobody else holds it. The agent detail's `nameFixed` is the server's own answer
 * that the viewer's rename would be refused, and covers a main agent its person took off the SMARTIES list; an
 * agent record without it (one written from a list or an update) falls back to the listed ones. The server also
 * checks every rename.
 */
export function useAgentNameFixed(
  agent: (Pick<Agent, "id" | "companyId"> & { nameFixed?: boolean }) | null | undefined,
  options?: { enabled?: boolean },
): boolean {
  const active = Boolean(agent) && (options?.enabled ?? true);
  const companyId = active ? agent?.companyId ?? null : null;
  const own = usePrimaryAgentPresentation(companyId);
  const session = useQuery({
    queryKey: queryKeys.auth.session,
    queryFn: () => authApi.getSession(),
    enabled: active,
  });
  const userId = active ? session.data?.user?.id ?? session.data?.session?.userId ?? null : null;
  const others = useOtherPrimaryAgents(companyId, userId);
  const isOwn = Boolean(agent) && own?.primaryAgentId === agent?.id;
  const access = useQuery({
    queryKey: queryKeys.access.currentBoardAccess,
    queryFn: () => accessApi.getCurrentBoardAccess(),
    enabled: active && isOwn,
  });
  if (!active || !agent) return false;
  const fixedByAnother = agent.nameFixed === true || (others.data ?? []).some(entry => entry.agentId === agent.id);
  if (!isOwn) return fixedByAnother;
  return fixedByAnother || !access.isSuccess || access.data?.source !== "local_implicit";
}

/**
 * The person's own main agent, always first and bold, then other people's main
 * agents as read-only rows. A row opens the owner's conversation with it, to read
 * (the server refuses every write there), or an information card when there is no
 * conversation the viewer may read. A person with no main agent gets no bold row:
 * none is invented.
 */
export function SidebarPrimaryAgents({ companyId, userId, agents, unreadAgentIds, open: openProp, onOpenChange }: { companyId: string | null; userId: string | null; agents: readonly Agent[]; unreadAgentIds?: ReadonlySet<string>; open?: boolean; onOpenChange?: (open: boolean) => void }) {
  const [openState, setOpenState] = useState(true);
  const open = openProp ?? openState;
  const setOpen = onOpenChange ?? setOpenState;
  const [expanded, setExpanded] = useState(false);
  const queryClient = useQueryClient();
  const holdSavedPaint = useHoldUnverifiedSavedPaint(queryClient, "sidebar-primary-agents");
  const primary = usePrimaryAgentPresentation(companyId);
  const others = useOtherPrimaryAgents(companyId, userId);
  const rows = useMemo(() => {
    const byId = new Map(agents.map(agent => [agent.id, agent]));
    return (others.data ?? []).flatMap(entry => {
      const agent = byId.get(entry.agentId);
      return agent && agent.status !== "terminated"
        ? [{ userId: entry.userId, agent, owner: entry.userName, conversationIssueId: entry.conversationIssueId ?? null }] : [];
    });
  }, [agents, others.data]);
  const own = primary?.primaryAgent ?? null;
  const loading = (primary?.loading ?? false) || others.isPending;
  if (!own && rows.length === 0 && !loading && !others.isError) return null;
  const shown = expanded ? rows : rows.slice(0, OTHER_PRIMARY_AGENTS_VISIBLE);
  const hidden = rows.length - shown.length;
  // Fork: while restored names are held, the section keeps one loading row for each row it is about to
  // show, so nothing below it moves when they arrive. Only the number of rows is used, never a name.
  const heldRows = (own || primary?.loading ? 1 : 0) + (others.isPending ? 1 : 0) + shown.length
    + (rows.length > OTHER_PRIMARY_AGENTS_VISIBLE ? 1 : 0);
  if (holdSavedPaint) return <SidebarSection label="Smarties" collapsible={{ open, onOpenChange: setOpen }}>
    <div role="status" aria-label="Loading Smarties">
      {Array.from({ length: Math.max(1, heldRows) }, (_, index) =>
        <div key={index} className="mx-4 flex h-8 items-center gap-2.5" aria-hidden><Skeleton className="size-4 rounded-full" /><Skeleton className="h-3 w-24" /></div>)}
    </div>
  </SidebarSection>;
  return <SidebarSection label="Smarties" collapsible={{ open, onOpenChange: setOpen }}>
    {own ? <SidebarNavItem className="design-sidebar-item font-semibold !text-foreground" to={`/chats/${encodeURIComponent(agentRouteRef(own))}`}
      label={own.name} iconNode={<AgentAvatar agent={own} size={16} />}
      badge={unreadAgentIds?.has(own.id) ? 1 : undefined} badgeLabel="unread chats" />
      : primary?.loading ? <div className="mx-4 flex h-8 items-center gap-2.5" aria-hidden><Skeleton className="size-4 rounded-full" /><Skeleton className="h-3 w-24" /></div> : null}
    {others.isPending ? <div className="mx-4 flex h-8 items-center gap-2.5" role="status" aria-label="Loading Smarties"><Skeleton className="size-4 rounded-full" /><Skeleton className="h-3 w-20" /></div> : null}
    {others.isError ? <div role="alert" className="mx-4 flex min-h-8 items-center gap-2 text-xs text-muted-foreground">
      <span className="min-w-0 flex-1">Couldn't load other Smarties.</span>
      <button type="button" onClick={() => { void others.refetch(); }} disabled={others.isFetching} className="rounded px-1.5 py-1 pointer-coarse:min-h-11 text-foreground underline-offset-2 hover:underline focus-visible:ring-2 focus-visible:ring-ring">Retry</button>
    </div> : null}
    {shown.map(({ userId: ownerId, agent, owner, conversationIssueId }) =>
      <ReadOnlyAgentRow key={ownerId} agent={agent} owner={owner} conversationIssueId={conversationIssueId} />)}
    {rows.length > OTHER_PRIMARY_AGENTS_VISIBLE ? <button type="button" aria-expanded={expanded} onClick={() => setExpanded(value => !value)}
      className="design-sidebar-item flex w-auto items-center gap-2.5 rounded-lg py-1.5 text-left text-muted-foreground transition-colors hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring">
      {expanded ? <ChevronDown className="size-4 shrink-0" aria-hidden /> : <ChevronRight className="size-4 shrink-0" aria-hidden />}
      <span>{expanded ? "Show fewer" : `Show ${hidden} more`}</span>
    </button> : null}
  </SidebarSection>;
}
