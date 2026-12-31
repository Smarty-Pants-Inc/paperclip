import { useEffect, useLayoutEffect, useMemo, useRef, useState, useSyncExternalStore, type CSSProperties, type ReactNode } from "react";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { Command } from "cmdk";
import { ArrowUp, Bot, DollarSign, Folder, History, Inbox, Search, Settings, SquarePen, Target, X } from "lucide-react";
import { Dialog as DialogPrimitive } from "radix-ui";
import type { Agent } from "@paperclipai/shared";
import { issuesApi } from "@/api/issues";
import { AgentAvatar } from "@/components/AgentAvatar";
import { NavigationPinButton } from "@/components/NavigationPinButton";
import { usePrimaryAgentPresentation } from "@/components/primary-agent/PrimaryAgentPresentation";
import { StatusIcon } from "@/components/StatusIcon";
import { Dialog, DialogPortal } from "@/components/ui/dialog";
import { useDialogActions } from "@/context/DialogContext";
import { useToastActions } from "@/context/ToastContext";
import { useMobileEntityPickerViewportStyle } from "@/hooks/useMobileEntityPickerViewportStyle";
import { useAgentChatNavigation, useStartAgentChat } from "@/hooks/useAgentChatNavigation";
import { useCombinedInboxTasksEnabled } from "@/hooks/useCombinedInboxTasksEnabled";
import { projectPinKey, usePinnedNavigation } from "@/hooks/usePinnedNavigation";
import { useRecentTasks } from "@/hooks/useRecentTasks";
import { useResponsibilitiesEnabled } from "@/hooks/useResponsibilitiesEnabled";
import { useShortMenus } from "@/hooks/useShortMenus";
import { ANALYTICS_MASK_CLASS, ANALYTICS_WORK_CONTENT_CLASS } from "@/lib/analytics/privacy";
import { companyLabelsQuery } from "@/lib/company-labels-query";
import { companyProjectsQuery } from "@/lib/company-projects-query";
import { taskPinKey } from "@/lib/navigation-pin-keys";
import { classifySendFailure } from "@/lib/pending-send";
import { queryKeys } from "@/lib/queryKeys";
import { useNavigate } from "@/lib/router";
import { buildSearchPathFromQuery, hasSearchFilters, parseSearchQuery } from "@/lib/search-query-parser";
import { SETTINGS_HOME_PATH } from "@/lib/settings-short";
import { SHORT_PAGES } from "@/lib/short-navigation";
import { taskStatusIconProps } from "@/lib/task-status-presentation";
import { agentUrl, cn, projectUrl } from "@/lib/utils";
import { beginQuestion, dropQuestion, failQuestion, questionsOf, subscribeToQuestions, type Question } from "./questions";

type Hit = { key: string; label: string; icon: ReactNode; note?: string; pin?: string; work?: boolean; newAgent?: boolean; open: () => void };
type Task = Parameters<typeof taskStatusIconProps>[0] & { id: string; companyId: string; title: string; identifier: string | null };

const RECENT = 5;
const TASKS = 7;
const OTHERS = 4;

/** Lower is better; null is no match. The start of the name, then the start of a word in it, then anywhere. */
function rank(name: string, query: string): number | null {
  const at = name.toLowerCase().indexOf(query);
  if (at < 0) return null;
  return at === 0 ? 0 : /\W/.test(name[at - 1]!) ? 1 : 2;
}
function best<T>(list: readonly T[], name: (item: T) => string, query: string, extra?: (item: T) => string | null | undefined): T[] {
  return list
    .flatMap((item) => {
      const score = rank(name(item), query) ?? (extra?.(item)?.toLowerCase().includes(query) ? 3 : null);
      return score === null ? [] : [{ item, score }];
    })
    .sort((a, b) => a.score - b.score)
    .slice(0, OTHERS)
    .map(({ item }) => item);
}

/** Where the focus still has to go back to: the dialog returns it a moment after it has closed. */
let returning: HTMLElement | null = null;

/** Mounted while Search is open, so that nothing is asked of the server before. */
export default function FloatSearch({ onClose, takeEarly }: { onClose: () => void; takeEarly: () => string }) {
  const [opener] = useState(() => returning ?? (document.activeElement as HTMLElement | null));
  const close = () => { returning = opener; onClose(); };
  // A notice over the whole app moves everything down, and Search with it.
  const [top] = useState(() => document.querySelector(".app-main-row")?.getBoundingClientRect().top ?? 0);
  const viewport = useMobileEntityPickerViewportStyle();
  return (
    <Dialog open onOpenChange={(open) => { if (!open) close(); }}>
      <DialogPortal>
        <DialogPrimitive.Overlay className="fl-veil" />
        <DialogPrimitive.Content
          className="fl-search"
          style={{ ...viewport, "--fl-main-top": `${top}px` } as CSSProperties}
          aria-describedby={undefined}
          onCloseAutoFocus={(event) => {
            event.preventDefault();
            returning = null;
            // Opened again in that moment, Search keeps the focus.
            if (document.querySelector(".fl-search")) return;
            opener?.focus({ preventScroll: true });
            // It stood in a menu that has closed meanwhile.
            if (document.activeElement !== opener) document.querySelector<HTMLElement>('.fl-show [aria-label="Search"], .fl-find')?.focus({ preventScroll: true });
          }}
        >
          <DialogPrimitive.Title className="sr-only">Search</DialogPrimitive.Title>
          <SearchBody onClose={close} takeEarly={takeEarly} />
          <DialogPrimitive.Close className="fl-search-close" aria-label="Close"><X size={22} aria-hidden /></DialogPrimitive.Close>
        </DialogPrimitive.Content>
      </DialogPortal>
    </Dialog>
  );
}

function SearchBody({ onClose, takeEarly }: { onClose: () => void; takeEarly: () => string }) {
  const navigate = useNavigate();
  const { openNewIssue, openNewAgent } = useDialogActions();
  const { companyId, userId, agents, session } = useAgentChatNavigation();
  const { short } = useShortMenus();
  const { enabled: responsibilities } = useResponsibilitiesEnabled();
  const { enabled: combinedInbox } = useCombinedInboxTasksEnabled();
  const { pushToast } = useToastActions();
  const pins = usePinnedNavigation(userId);
  const primary = usePrimaryAgentPresentation(companyId)?.primaryAgent ?? null;
  const smarty = userId ? primary : null;
  const startChat = useStartAgentChat(companyId, userId);
  const [text, setText] = useState("");
  const input = useRef<HTMLInputElement>(null);
  // What stands in the field now, for an answer that arrives later.
  const latest = useRef("");
  const write = (value: string) => { latest.current = value.trim(); setText(value); };
  // What was typed before the field was there.
  useLayoutEffect(() => { const early = takeEarly(); if (early) write(early); }, [takeEarly]);
  // A server can hide whatever leads to a new agent, by the mark `data-new-agent`. Return must not open what nobody sees.
  const [offersAgent, setOffersAgent] = useState(false);
  const probe = useRef<HTMLSpanElement>(null);
  useLayoutEffect(() => { if (probe.current) setOffersAgent(getComputedStyle(probe.current).display !== "none"); }, []);
  const typed = text.trim();

  // What is typed may hold the operators of the search page, such as assignee:me. Only the plain words are looked up here.
  const projects = useQuery({ ...companyProjectsQuery(companyId!), enabled: !!companyId }).data ?? [];
  const withLabel = /(?:^|\s)label:/i.test(text);
  const labels = useQuery({ ...companyLabelsQuery(companyId!), enabled: !!companyId && withLabel }).data ?? [];
  const context = { currentUserId: userId, agents: agents.data ?? [], projects, labels };
  const parsed = parseSearchQuery(text, context);
  const words = parsed.query.trim();
  // The finds below don't keep to such an operator, the search page does.
  const filtered = hasSearchFilters(parsed.filters);
  const query = words.toLowerCase();
  const [asked, setAsked] = useState("");
  useEffect(() => {
    const timer = setTimeout(() => setAsked(words), words ? 160 : 0);
    return () => clearTimeout(timer);
  }, [words]);
  const answer = useQuery({
    queryKey: queryKeys.issues.search(companyId!, asked, undefined, TASKS),
    queryFn: ({ signal }) => issuesApi.listCompact(companyId!, { q: asked, limit: TASKS, projection: "index", includeRoutineExecutions: true }, { signal }),
    enabled: !!companyId && !!asked,
    placeholderData: keepPreviousData,
    staleTime: 30_000,
  });
  const settled = asked === words && answer.isSuccess && !answer.isPlaceholderData;
  const unreachable = asked === words && !settled && !!asked && answer.fetchStatus !== "fetching";
  // Until the server has answered for these very words, only those earlier finds stay that hold them too. Offline it never does.
  const found: readonly Task[] = !words || !asked ? []
    : settled ? answer.data ?? []
      : (answer.data ?? []).filter((task) => `${task.identifier} ${task.title}`.toLowerCase().includes(query));

  const pinnedTaskIds = useMemo(() => {
    const prefix = taskPinKey(companyId ?? "", "");
    return pins.pins.flatMap((key) => (key.startsWith(prefix) ? [key.slice(prefix.length)] : []));
  }, [companyId, pins.pins]);
  const { entries, pinnedTasks } = useRecentTasks({ companyId: session.isSuccess ? companyId : null, userId, pinnedTaskIds });

  const go = (path: string) => () => { onClose(); navigate(path); };
  const taskHit = (task: Task): Hit => ({
    key: `task:${task.id}`, label: task.title, work: true, note: task.identifier ?? undefined, pin: taskPinKey(task.companyId, task.id),
    icon: <StatusIcon {...taskStatusIconProps(task)} />, open: go(`/issues/${task.identifier ?? task.id}`),
  });
  const projectHit = (project: (typeof projects)[number]): Hit => ({
    key: `project:${project.id}`, label: project.name, note: "Project", pin: projectPinKey(project), icon: <Folder />, open: go(projectUrl(project)),
  });
  const pages: Hit[] = [
    ...SHORT_PAGES.map(({ label, to, icon: Icon }) => ({
      key: to, label, icon: <Icon />, pin: to, open: go(to === "/dashboard" && responsibilities ? "/responsibilities" : to),
    })),
    { key: "settings", label: "Settings", icon: <Settings />, open: go(short ? SETTINGS_HOME_PATH : "/company/settings") },
    { key: "activity", label: "Activity", icon: <History />, open: go("/activity") },
    ...(short ? [] : [
      ...(combinedInbox ? [{ key: "my-work", label: "My work", icon: <Inbox />, open: go("/issues?view=mine") }] : []),
      { key: "goals", label: "Goals", icon: <Target />, open: go("/goals") },
      { key: "costs", label: "Costs", icon: <DollarSign />, open: go("/costs") },
    ]),
  ];
  const actions: Hit[] = [
    { key: "new-task", label: "New task", icon: <SquarePen />, open: () => { onClose(); openNewIssue(); } },
    ...(offersAgent ? [{ key: "new-agent", label: "New agent", icon: <Bot />, newAgent: true, open: () => { onClose(); openNewAgent(); } }] : []),
  ];

  const groups: [string, Hit[]][] = [];
  if (query) {
    groups.push(["Open", [
      ...best([...pages, ...actions], (hit) => hit.label, query),
      ...best(projects, (project) => project.name, query, (project) => project.description).map(projectHit),
      ...best(agents.data ?? [], (agent) => agent.name, query).map((agent): Hit => ({
        key: `agent:${agent.id}`, label: agent.name, note: "Agent", icon: <AgentAvatar agent={agent} size={16} />, open: go(agentUrl(agent)),
      })),
      ...found.map(taskHit),
    ]]);
  } else if (!typed) {
    const byKey = new Map([
      ...pinnedTasks.map((task) => [taskPinKey(task.companyId, task.id), taskHit(task)] as const),
      ...projects.map((project) => [projectPinKey(project), projectHit(project)] as const),
    ]);
    const pinned = pins.pins.flatMap((key) => byKey.get(key) ?? []);
    const recent = entries.filter((task) => !pins.keys.has(taskPinKey(task.companyId, task.id))).slice(0, RECENT).map(taskHit);
    groups.push(["Pinned", pinned], ["Recents", recent]);
    if (!pinned.length && !recent.length) groups.push(["Pages", pages]);
  }
  const hits = groups.flatMap(([, list]) => list);

  // Return opens the marked row. The first find is marked, also when it arrives after the words were typed.
  const everything = "everything";
  const first = filtered ? everything : hits[0]?.key ?? everything;
  const [marked, setMarked] = useState(first);
  useEffect(() => setMarked(first), [first, query]);

  // The person's own Smarty takes what nobody finds. It gets a message only when this row is pressed, never on Return.
  // Its answer can take a while. What is typed meanwhile is a new draft: it stays, and so does a message that wasn't sent.
  const mine = useSyncExternalStore(subscribeToQuestions, () => questionsOf(companyId, userId));
  const sending = mine.find((question) => question.sending);
  const unsent = mine.filter((question) => !question.sending);
  const here = useRef(true);
  useEffect(() => { here.current = true; return () => { here.current = false; }; }, []);
  async function send(question: Question) {
    if (sending || !userId) return;
    beginQuestion(userId, question);
    input.current?.focus();
    try {
      // Somebody who isn't in the list of agents any more is asked all the same: the server says what becomes of it.
      const agent = agents.data?.find(({ id }) => id === question.to.id) ?? (question.to as Agent);
      await startChat({ agent, body: question.text, clientRequestId: question.id });
    } catch (error) {
      const unsure = question.unsure || classifySendFailure(error) === "pending";
      const left = failQuestion(userId, { ...question, unsure });
      if (left === "sent" && here.current && latest.current === question.text) onClose();
      if (left === "kept" && !here.current) pushToast({ title: `${unsure ? "Perhaps your" : "Your"} message to ${question.to.name} wasn’t sent`, body: question.text, tone: "error", ttlMs: 15_000 });
      return;
    }
    dropQuestion(userId, question, "sent");
    if (here.current && latest.current === question.text) onClose();
  }
  // The same words to the same agent are the same message, so that the server takes them once.
  const again = unsent.find((question) => question.text === typed && question.to.id === smarty?.id);
  const ask = () => { if (smarty) void send(again ?? { text: typed, id: crypto.randomUUID(), to: smarty, sending: false, unsure: false }); };
  const searchPage = go(buildSearchPathFromQuery(typed, context));
  const everywhere = typed ? (
    <div className="fl-hit">
      <Command.Item value={everything} onSelect={searchPage}>
        <span className="fl-hit-icon"><Search /></span><span className={cn("fl-hit-name fl-hit-said", ANALYTICS_MASK_CLASS)}>Search everywhere for “{typed}”</span>
      </Command.Item>
    </div>
  ) : null;

  return (
    <>
      <Command shouldFilter={false} loop label="Search" value={marked} onValueChange={setMarked}>
        <div className="fl-search-field">
          <Search size={17} aria-hidden /><span ref={probe} data-new-agent="" aria-hidden />
          <Command.Input ref={input} autoFocus value={text}
            onValueChange={write}
            onKeyDown={(event) => { if (event.key === "Enter" && (event.metaKey || event.ctrlKey)) { event.preventDefault(); searchPage(); } }}
            placeholder={smarty ? "Search or ask" : "Search"} aria-label="Search" />
        </div>
        <Command.List className="fl-search-list">
          {filtered ? everywhere : null}
          {groups.map(([heading, list]) => list.length > 0 && (
            <Command.Group key={heading} heading={heading}>
              {list.map((hit) => (
                // Return on the pin button pins. The list would take it for the marked row.
                <div key={hit.key} className="fl-hit" data-new-agent={hit.newAgent ? "" : undefined}
                  onKeyDown={(event) => { if (event.key === "Enter" && (event.target as HTMLElement).closest("button")) event.stopPropagation(); }}>
                  <Command.Item value={hit.key} onSelect={hit.open}>
                    <span className="fl-hit-icon">{hit.icon}</span><span className={cn("fl-hit-name", hit.work && ANALYTICS_WORK_CONTENT_CLASS)}>{hit.label}</span>{hit.note ? <small>{hit.note}</small> : null}
                  </Command.Item>
                  {hit.pin ? <NavigationPinButton pinKey={hit.pin} label={hit.label} pins={pins} className="fl-hit-pin" /> : null}
                </div>
              ))}
            </Command.Group>
          ))}
          {query && settled && !hits.length ? <p className="fl-search-none" role="status">Nothing has this name</p> : null}
          {query && unreachable ? <p className="fl-search-none" role="status">Tasks can’t be looked up right now</p> : null}
          {filtered ? null : everywhere}
        </Command.List>
      </Command>
      {/* However much stands here, the marked find above it stays in sight. */}
      {(typed && smarty) || unsent.length ? (
        <div className="fl-search-foot">
          {typed && smarty ? (
            <button type="button" className="fl-ask" disabled={!!sending} onClick={ask}>
              <AgentAvatar agent={smarty} size={24} /><span className={cn("fl-hit-name fl-hit-said", ANALYTICS_MASK_CLASS)}>{sending ? `Sending “${sending.text}”…` : `Ask ${smarty.name}: “${typed}”`}</span><ArrowUp size={17} aria-hidden />
            </button>
          ) : null}
          {again ? <p className="fl-search-none" role="alert">{again.unsure ? "Perhaps the message" : "The message"} wasn’t sent. Press the row again to retry.</p> : null}
          {unsent.map((question) => question === again ? null : (
            // The question stands here whole: two of them may differ only at the end.
            <div key={question.id} className="fl-search-unsent" role="alert">
              <span id={`fl-unsent-${question.id}`} className={ANALYTICS_MASK_CLASS}>{question.unsure ? "Perhaps not sent" : "Not sent"} to {question.to.name}: “{question.text}”</span>
              <button type="button" aria-describedby={`fl-unsent-${question.id}`} disabled={!!sending} onClick={() => void send(question)}>Send again</button>
              <button type="button" aria-describedby={`fl-unsent-${question.id}`} onClick={() => { input.current?.focus(); if (userId) dropQuestion(userId, question, "discarded"); }}>Discard</button>
            </div>
          ))}
        </div>
      ) : null}
    </>
  );
}
