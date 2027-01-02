import { useContext, useLayoutEffect, useMemo, useSyncExternalStore, type ReactNode } from "react";
import { useIsFetching, useQueryClient, type Query } from "@tanstack/react-query";
import { Compass, Folder, Plus, Search, Settings, type LucideIcon } from "lucide-react";
import { AgentAvatar } from "@/components/AgentAvatar";
import { usePrimaryAgentPresentation } from "@/components/primary-agent/PrimaryAgentPresentation";
import type { PinnedNavigationItem } from "@/components/SortablePinnedDnd";
import { useCompany } from "@/context/CompanyContext";
import { useDialogActions } from "@/context/DialogContext";
import { useCachedUnreadChatCount } from "@/hooks/useCachedUnreadChatCount";
import { useCoordinatorAttentionCount } from "@/hooks/useCoordinatorAttentionCount";
import { PinnedNavigationContext, usePinnedNavigation } from "@/hooks/usePinnedNavigation";
import { useResponsibilitiesEnabled } from "@/hooks/useResponsibilitiesEnabled";
import { useShortMenus } from "@/hooks/useShortMenus";
import { useHoldUnverifiedSavedPaint } from "@/hooks/useUnverifiedSession";
import { toCompanyRelativePath } from "@/lib/company-routes";
import { queryKeys } from "@/lib/queryKeys";
import { useLocation } from "@/lib/router";
import { SETTINGS_HOME_PATH } from "@/lib/settings-short";
import { agentRouteRef, projectUrl } from "@/lib/utils";
import { isFloat } from "./float";
import { openSearch } from "./frame";

/* What the sidebar worked out, for the phone's bar: the same pages, pins and unread marks, by the same rules. The sidebar
   is always there on a phone, also while its window is closed. */
type Given = {
  pins: readonly PinnedNavigationItem[];
  pages: readonly { to: string; label: string; icon: LucideIcon }[];
  unread: ReadonlySet<string>;
};
let given: Given = { pins: [], pages: [], unread: new Set() };
const listeners = new Set<() => void>();
const subscribe = (listener: () => void) => { listeners.add(listener); return () => { listeners.delete(listener); }; };
const readGiven = () => given;

/** Called by the sidebar. */
export function useGiveToPhone({ pins, pages, unread }: Given) {
  useLayoutEffect(() => {
    if (!isFloat()) return;
    given = { pins, pages, unread };
    listeners.forEach((listener) => listener());
  }, [pins, pages, unread]);
}

/** One thing that can stand on the bar. */
export type Place = {
  key: string;
  label: string;
  icon: ReactNode;
  /** It leads somewhere (`to`) or does something (`press`). */
  to?: string;
  press?: () => void;
  on: boolean;
  badge: number;
  badgeLabel?: string;
  pin?: boolean;
  /** Chosen and pinned, but the server has not said yet what it is. It keeps its spot and has no name. */
  waits?: boolean;
};

export const OWN = "smarty";
export const MOST = 5;
const FIRST = ["/decisions", "/projects", "/issues", "search"];

/* Each person's bar is one entry in the list of pins that the server keeps for them. Whatever draws that list passes over
   entries it does not know. The own Smarty is always first and is not written down. A pin's key names the organization,
   which the list belongs to anyway; without it five places fit into one entry. */
const MARK = "phone-bar:";
const LONGEST = 256;
export function readBar(pins: readonly string[], companyId: string): string[] {
  const entry = pins.find((pin) => pin.startsWith(MARK));
  if (entry === undefined) return FIRST;
  return entry.slice(MARK.length).split(" ").filter(Boolean).map((key) => key.replace("::", `:${companyId}:`));
}
const isPage = (key: string) => !key.includes(":");
/**
 * `bar` is the new order of what could be seen; `seen` are all keys that could. What is saved but could not be seen, because
 * the server has not answered or could not, stays behind the one it stood behind. Only what is no longer pinned goes.
 */
export function writeBar(pins: readonly string[], bar: readonly string[], seen: ReadonlySet<string>, companyId: string): string[] {
  const next = [...bar];
  const unseen: string[] = [];
  const saved = readBar(pins, companyId);
  saved.forEach((key, index) => {
    if (seen.has(key) || next.includes(key) || !(isPage(key) || pins.includes(key))) return;
    const before = saved.slice(0, index).reverse().find((other) => next.includes(other));
    next.splice(before ? next.indexOf(before) + 1 : 0, 0, key);
    unseen.push(key);
  });
  const entry = () => MARK + next.map((key) => key.replace(`:${companyId}:`, "::")).join(" ");
  while (entry().length > LONGEST) next.splice(next.lastIndexOf(unseen.pop() ?? next.at(-1)!), 1);
  return [...pins.filter((pin) => !pin.startsWith(MARK)), entry()];
}

const SECTIONS: Record<string, readonly string[]> = {
  "/agents/all": ["/agents"],
  "/dashboard": ["/dashboard", "/responsibilities"],
  settings: ["/company/settings", "/activity", "/skills", "/apps"],
};
/** Asked for the first time and not answered yet. */
const unanswered = { predicate: (query: Query) => query.state.data === undefined };
const under = (path: string, start: string) => path === start || path.startsWith(`${start}/`);

export function usePlaces() {
  const { pathname } = useLocation();
  const { selectedCompanyId: companyId } = useCompany();
  const { openNewIssue } = useDialogActions();
  const { enabled: responsibilities } = useResponsibilitiesEnabled();
  const { short } = useShortMenus();
  const held = useHoldUnverifiedSavedPaint(useQueryClient(), "float-phone-bar");
  const own = usePrimaryAgentPresentation(companyId)?.primaryAgent ?? null;
  const attention = useCoordinatorAttentionCount(companyId);
  const unreadChats = useCachedUnreadChatCount(companyId);
  const store = useContext(PinnedNavigationContext);
  const { pins, pages, unread } = useSyncExternalStore(subscribe, readGiven, readGiven);
  const path = toCompanyRelativePath(pathname);
  const { reorder } = usePinnedNavigation(store?.userId);
  // By the kind of pin, whether its names are still on their way.
  const id = companyId ?? "";
  const tasks = useIsFetching({ queryKey: queryKeys.issues.summaryBatch(id, store?.userId, []).slice(0, 4), ...unanswered });
  const recent = useIsFetching({ queryKey: queryKeys.recentTasks.all(id), ...unanswered });
  const projects = useIsFetching({ queryKey: queryKeys.projects.all(id), ...unanswered });
  const agents = useIsFetching({ queryKey: queryKeys.agents.list(id), ...unanswered });
  const loading = [held || tasks + recent ? "task:" : "", held || projects ? "project:" : "", held || agents ? "agent-chat:" : ""].filter(Boolean).join(" ");
  const savedPins = store?.pins;
  const bar = useMemo(() => (savedPins && companyId ? readBar(savedPins, companyId) : []), [savedPins, companyId]);

  const every = useMemo(() => {
    const at = (key: string, to?: string) => (key === "/issues" ? path === "/issues" : (SECTIONS[key] ?? [to ?? key]).some((start) => under(path, start)));
    const list: Place[] = [];
    if (own) {
      const to = `/chats/${encodeURIComponent(agentRouteRef(own))}`;
      list.push({
        key: OWN, label: "Smarty", to, badge: unread.has(own.id) ? 1 : 0, badgeLabel: "unread",
        on: path === to || path === `/chats/${own.id}`, icon: held ? <span className="fl-bone" /> : <AgentAvatar agent={own} size={32} />,
      });
    }
    // With Responsibilities as home the sidebar draws the Dashboard by itself, so it is not among its pages.
    const all = responsibilities && !pages.some((page) => page.to === "/dashboard") ? [...pages, { to: "/dashboard", label: "Dashboard", icon: Compass }] : pages;
    // In the person's own order, as in the sidebar. What is not pinned follows.
    const order = new Map(pins.map((pin, index) => [pin.key, index]));
    const place = (page: { to: string }) => order.get(page.to) ?? pins.length;
    for (const { to, label, icon: Icon } of [...all].sort((a, b) => place(a) - place(b))) {
      if (to === "new-task" || to === "/search" || to === "/settings") continue;
      list.push({
        key: to, label, to: to === "/dashboard" && responsibilities ? "/responsibilities" : to, icon: <Icon />, on: at(to),
        badge: to === "/decisions" ? attention : 0, badgeLabel: to === "/decisions" ? "wait for you" : undefined,
      });
    }
    const known = new Set(pages.map((page) => page.to));
    list.push(
      { key: "search", label: "Search", icon: <Search />, press: openSearch, on: false, badge: 0 },
      { key: "new-task", label: "New task", icon: <Plus />, press: () => openNewIssue(), on: false, badge: 0 },
      { key: "settings", label: "Settings", icon: <Settings />, to: short ? SETTINGS_HOME_PATH : "/company/settings", on: at("settings") && !(short ? [] : pages).some((page) => at(page.to)), badge: 0 },
    );
    for (const pin of held ? [] : pins) {
      if (known.has(pin.key)) continue;
      const to = pin.project ? projectUrl(pin.project) : pin.to;
      list.push({
        key: pin.key, label: pin.label, to, pin: true, on: under(path, to),
        icon: pin.project ? <Folder /> : pin.icon, badge: !pin.project && pin.unreadChat ? 1 : 0, badgeLabel: "unread",
      });
    }
    for (const key of bar) {
      if (list.some((one) => one.key === key) || !savedPins?.includes(key) || !loading.split(" ").some((kind) => kind && key.startsWith(kind))) continue;
      list.push({ key, label: "", icon: <span className="fl-bone" />, pin: true, waits: true, on: false, badge: 0 });
    }
    // A pinned project is also under Projects: only the nearer one is marked.
    if (list.some((place) => place.pin && place.on)) for (const place of list) if (!place.pin) place.on = false;
    return list;
  }, [path, own, held, pages, pins, unread, attention, responsibilities, short, openNewIssue, bar, savedPins, loading]);

  return {
    companyId,
    every,
    /** The saved choice without the own Smarty. Empty until the server or this browser has said what it is. */
    bar,
    canChange: Boolean(store?.canPin && companyId),
    setBar: (next: readonly string[]) => {
      const seen = new Set(every.map((place) => place.key));
      if (companyId) store?.save((current) => writeBar(current, next, seen, companyId));
    },
    /** Everything pinned that can be drawn, pages too, in the person's order: the same list as the sidebar's. */
    pinned: held ? [] : pins.flatMap((pin) => every.find((place) => place.key === pin.key) ?? []),
    reorder,
    error: store?.error ?? null,
    own,
    /** Unread chats that stand neither on the bar nor behind its round button: they are in the window of the button on top. */
    elsewhere: Math.max(0, unreadChats - every.filter((place) => place.badgeLabel === "unread" && place.badge).length),
  };
}
