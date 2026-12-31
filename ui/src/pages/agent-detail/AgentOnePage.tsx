/**
 * The pieces of an agent's one page, shown while the menus are short (`useShortMenus`): who may see the
 * Advanced door, the Edit sheet and the door itself. The page's other parts are today's, from AgentDetail.
 */
import { ChevronRight } from "lucide-react";
import { useQuery } from "@tanstack/react-query";
import { useLayoutEffect, useState, type ReactNode } from "react";
import type { Agent } from "@paperclipai/shared";
import { accessApi, evaluateBoardAccessPermission } from "@/api/access";
import { authApi } from "@/api/auth";
import { primaryAgentApi } from "@/api/primaryAgent";
import { AgentAvatar } from "@/components/AgentAvatar";
import { AgentLook, type LookOptions } from "@/components/AgentLook";
import { Input } from "@/components/ui/input";
import { SmartiesListingControl } from "@/components/primary-agent/SmartiesListingControl";
import { AGENT_NAME_FIXED_REASON, useOtherPrimaryAgents } from "@/components/SidebarPrimaryAgents";
import { Sheet, SheetContent, SheetDescription, SheetHeader, SheetTitle } from "@/components/ui/sheet";
import { queryKeys } from "@/lib/queryKeys";
import { Link } from "@/lib/router";
import { agentDetailHref } from "../agent-detail-navigation";

/**
 * What this person is to this agent. `mayChange` follows the server's rule for changing an agent's settings:
 * an instance admin or the local board; otherwise whoever holds `agents:configure` in the company, except on
 * another person's main agent. `showAdvanced` narrows that to administrators: an ordinary member holds
 * `agents:configure` too. Both only decide what is drawn: the server still checks every change.
 */
export function useAgentViewer(
  agent: (Pick<Agent, "id" | "companyId"> & { nameFixed?: boolean }) | null | undefined,
  { enabled }: { enabled: boolean },
): { mayChange: boolean; showAdvanced: boolean; isOwnSmarty: boolean } {
  const companyId = enabled ? agent?.companyId ?? null : null;
  const access = useQuery({
    queryKey: queryKeys.access.currentBoardAccess,
    queryFn: () => accessApi.getCurrentBoardAccess(),
    enabled: Boolean(companyId),
  });
  const session = useQuery({
    queryKey: queryKeys.auth.session,
    queryFn: () => authApi.getSession(),
    enabled: Boolean(companyId),
  });
  const userId = session.data?.user?.id ?? session.data?.session?.userId ?? null;
  // The same read as usePrimaryAgent, held back while the page shows no one-page controls.
  const own = useQuery({
    queryKey: queryKeys.primaryAgent.mine(companyId ?? "__none__", userId ?? "local-board"),
    queryFn: () => primaryAgentApi.get(companyId!),
    enabled: Boolean(companyId) && session.isSuccess,
  });
  const others = useOtherPrimaryAgents(companyId, userId);
  const nothing = { mayChange: false, showAdvanced: false, isOwnSmarty: false };
  if (!agent || !companyId || !access.data) return nothing;
  const isOwnSmarty = own.data?.primaryAgentId === agent.id;
  // Instance admins and the local board pass the primary-agent rule; nobody else changes another person's main agent.
  if (access.data.isInstanceAdmin || access.data.source === "local_implicit") {
    return { mayChange: true, showAdvanced: true, isOwnSmarty };
  }
  // Wait for the viewer's own choice: without it, their own main agent looks like another person's.
  if (!own.data) return nothing;
  const anothersSmarty = !isOwnSmarty
    && (agent.nameFixed === true || (others.data ?? []).some(entry => entry.agentId === agent.id));
  const mayChange = !anothersSmarty
    && evaluateBoardAccessPermission(access.data, companyId, "agents:configure") === "granted";
  const role = access.data.memberships?.find(item => item.companyId === companyId && item.status === "active")?.membershipRole;
  return { mayChange, showAdvanced: mayChange && (role === "owner" || role === "admin"), isOwnSmarty };
}

/** "Edit": the name, the picture and, on one's own main agent, "Show in SMARTIES". Each saves as it is changed. */
export function AgentEditSheet({ agent, open, onOpenChange, mayChange, nameFixed, onRename, onSaveLook, error }: {
  agent: Agent;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  mayChange: boolean;
  nameFixed: boolean;
  onRename: (name: string) => Promise<unknown>;
  onSaveLook: LookOptions["onSave"];
  error: ReactNode;
}) {
  const [draft, setDraft] = useState(agent.name);
  const [saving, setSaving] = useState(false);

  // Start each edit with the saved name before the field is shown. Don't reset on
  // close (blur may still save) or when a rejected rename settles while open.
  useLayoutEffect(() => {
    if (open) setDraft(agent.name);
  }, [open, agent.id, agent.name]);

  async function saveName() {
    const name = draft.trim();
    if (!name || name === agent.name) {
      setDraft(agent.name);
      return;
    }
    setSaving(true);
    try {
      await onRename(name);
    } finally {
      setSaving(false);
    }
  }

  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent className="w-full gap-0 overflow-y-auto sm:max-w-md">
        <SheetHeader>
          <SheetTitle>Edit</SheetTitle>
          <SheetDescription className="sr-only">Name and picture of {agent.name}</SheetDescription>
        </SheetHeader>
        <div className="flex flex-col gap-4 px-4 pb-6">
          <div className="flex flex-col gap-1">
            {mayChange && !nameFixed ? (
              <label className="flex flex-col gap-1">
                <span className="text-sm text-muted-foreground">Name</span>
                <Input
                  value={draft}
                  disabled={saving}
                  onChange={event => setDraft(event.target.value)}
                  onBlur={saveName}
                  onKeyDown={event => {
                    if (event.key !== "Enter" || event.nativeEvent.isComposing) return;
                    event.preventDefault();
                    event.currentTarget.blur();
                  }}
                />
              </label>
            ) : (
              <>
                <span className="text-sm text-muted-foreground">Name</span>
                <span className="break-words text-base font-semibold text-foreground">{agent.name}</span>
              </>
            )}
            {nameFixed ? <p className="text-xs text-muted-foreground">{AGENT_NAME_FIXED_REASON}</p> : null}
            {error}
          </div>
          <div className="flex flex-col gap-2">
            <span className="text-sm text-muted-foreground">Picture</span>
            <AgentAvatar agent={agent} size={64} />
            {mayChange ? <AgentLook agent={agent} onSave={onSaveLook} /> : null}
          </div>
          <SmartiesListingControl agent={agent} />
        </div>
      </SheetContent>
    </Sheet>
  );
}

/** The door at the bottom of the page: today's pages of this agent, for administrators who may change them. */
export function AgentAdvancedDoor({ agentRef }: { agentRef: string }) {
  return (
    <Link
      to={agentDetailHref(agentRef, "runtime")}
      className="flex min-h-11 items-center gap-3 rounded-lg border border-border px-4 py-3 no-underline transition-colors hover:bg-muted focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
    >
      <span className="min-w-0 flex-1">
        <span className="block text-sm font-semibold text-foreground">Advanced</span>
        <span className="block text-xs text-muted-foreground">Settings, runs, costs and actions</span>
      </span>
      <ChevronRight className="size-4 shrink-0 text-muted-foreground" aria-hidden />
    </Link>
  );
}
