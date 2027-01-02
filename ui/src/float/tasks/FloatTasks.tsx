import { startTransition, useRef, useState, type ComponentProps, type Ref } from "react";
import { useQuery } from "@tanstack/react-query";
import { requiresExecutionReconciliation, type Issue } from "@paperclipai/shared";
import { Archive, ArchiveRestore, ChevronRight, Ellipsis, List, MailCheck, Plus, Search, SquareKanban, X } from "lucide-react";
import { issuesApi } from "@/api/issues";
import { AgentAvatar } from "@/components/AgentAvatar";
import { deriveInitials } from "@/components/Identity";
import { IssueFiltersPopover } from "@/components/IssueFiltersPopover";
import { renderRecoveryChip, type IssueRowArchiveAction } from "@/components/IssueRow";
import { KanbanBoard } from "@/components/KanbanBoard";
import { StatusIcon } from "@/components/StatusIcon";
import { SwipeToArchive } from "@/components/SwipeToArchive";
import { topRenderedTaskTargets, type TaskListItem } from "@/components/TaskList";
import { TaskListPagination } from "@/components/TaskListPagination";
import { Avatar, AvatarFallback, AvatarImage } from "@/components/ui/avatar";
import { useDialogActions } from "@/context/DialogContext";
import { useSidebar } from "@/context/SidebarContext";
import { usePreloadTaskChats } from "@/hooks/usePreloadTaskChats";
import type { useTaskListCollection } from "@/hooks/useTaskListCollection";
import { useTaskRowBudget } from "@/hooks/useTaskRowBudget";
import { ANALYTICS_WORK_CONTENT_CLASS } from "@/lib/analytics/privacy";
import { CHAT_BOOTSTRAP_PRELOAD_LIMIT } from "@/lib/issue-chat-bootstrap";
import { paperclipHumanAvatarUrl } from "@/lib/issue-chat-human-author";
import { armIssueDetailInboxQuickArchive, createIssueDetailLocationState, createIssueDetailPath, rememberIssueDetailLocationState, withIssueDetailHeaderSeed } from "@/lib/issueDetailBreadcrumb";
import { defaultIssueFilterState, issueUpdatedTime, type IssueFilterState } from "@/lib/issue-filters";
import { sortIssues } from "@/lib/issue-sort";
import { queryKeys } from "@/lib/queryKeys";
import { Link, useLocation, useNavigate } from "@/lib/router";
import { defaultTaskListSort, taskListOrderToIssueSort, type TaskListOrder } from "@/lib/task-list";
import { taskStatusIconProps } from "@/lib/task-status-presentation";
import { taskView } from "@/lib/task-views";
import { timeAgo } from "@/lib/timeAgo";
import { Bar, Empty, FloatButton, FloatMenu, FloatSheet, Group, Loading, Page, PageTitle, RoundButton, Segments } from "../parts";
import { useFloatMine } from "./mine";
import { FLOAT_TASK_VIEWS, type FloatTaskViewKey } from "./views";
import "./tasks.css";

const LAYOUTS = [{ value: "list", label: "List", Icon: List }, { value: "board", label: "Board", Icon: SquareKanban }] as const;
/** The count under the title stops here and says so. */
const COUNTED = 200;

type Props = {
  companyId: string;
  userId: string | null;
  view: string | null;
  listRef: Ref<HTMLElement>;
  collection: ReturnType<typeof useTaskListCollection>;
  query: string;
  onQueryChange: (query: string) => void;
  /** What the filter button needs. The view's own statuses are part of `state`. */
  filters: ComponentProps<typeof IssueFiltersPopover>;
  sort: TaskListOrder | undefined;
  pending: boolean;
  error: unknown;
  onRetry: () => void;
  rowDetailsError: unknown;
  onRetryRowDetails: () => void;
  enrich: (issue: Issue) => Issue;
  agents: ComponentProps<typeof KanbanBoard>["agents"];
  onUpdateIssue: (id: string, data: Record<string, unknown>) => void;
  pagination: ComponentProps<typeof TaskListPagination>;
  issueLinkState: unknown;
  getArchiveAction: (issue: Issue) => IssueRowArchiveAction | undefined;
};

/** The Tasks page in the Float look. It draws what the page it replaces has read, and reads nothing of the list again. */
export function FloatTasks(props: Props) {
  const { companyId, userId, collection, query, filters, pending, error, pagination } = props;
  const view: FloatTaskViewKey = FLOAT_TASK_VIEWS.find((option) => option.value === props.view)?.value ?? "all";
  const navigate = useNavigate();
  const { openNewIssue } = useDialogActions();
  const { isMobile } = useSidebar();
  const layout = collection.layout;
  const location = useLocation();
  const searchField = useRef<HTMLInputElement>(null);
  /** A button that clears leaves with what it cleared, so the keyboard goes to the search field. */
  const clearSearch = () => { props.onQueryChange(""); searchField.current?.focus(); };

  const inProgress = useQuery({
    queryKey: [...queryKeys.issues.list(companyId), "float-in-progress"],
    queryFn: ({ signal }) => issuesApi.listCompact(companyId, {
      status: "in_progress", projection: "index", limit: COUNTED, includeAgentCreatedTasks: true, includeRoutineExecutions: true,
    }, { signal }),
  });
  // Counted as the rows show it: a task in progress that nobody is on reads as To do.
  const working = inProgress.data?.filter((issue) => (issue.displayStatus ?? issue.status) === "in_progress").length;

  // The view is a preset of statuses; what a person picks on top of it is what the filter button counts and clears.
  const preset = view === "mine" ? [] : taskView(view).statuses ?? [];
  const statuses = filters.state.statuses;
  const atPreset = statuses.length === preset.length && preset.every((status) => statuses.includes(status));
  const picked = collection.activeFilterCount - (atPreset && preset.length ? 1 : 0);
  const narrowed = Boolean(query.trim()) || picked > 0 || !atPreset;
  const clear = () => {
    collection.updateFilters({ ...defaultIssueFilterState, statuses: preset } satisfies IssueFilterState);
    navigate(`/issues?view=${view}`, { replace: true });
  };

  const items = collection.matchingItems;
  const byId = new Map(items.map((item) => [item.issue.id, item]));
  const ordered = sortIssues(items.map((item) => item.issue), taskListOrderToIssueSort(props.sort ?? defaultTaskListSort), (issue) => {
    const item = byId.get(issue.id)!;
    return { createdBy: item.createdBy, assignee: item.assignee, parentTask: null, updated: issueUpdatedTime(issue) };
  });
  const rows = useTaskRowBudget(ordered.map((issue) => issue.id), JSON.stringify(["float-tasks", companyId, userId, view, query]));
  const drawn = ordered.slice(0, rows.limit);
  usePreloadTaskChats(companyId, topRenderedTaskTargets(drawn, new Set(drawn.map((issue) => issue.id)), CHAT_BOOTSTRAP_PRELOAD_LIMIT), layout === "list" && !pending);

  // A task opened from Mine knows where it came from, as from today's Mine: its page offers to archive it.
  const linkState = view === "mine"
    ? createIssueDetailLocationState("Tasks", `${location.pathname}${location.search}`, "inbox")
    : props.issueLinkState;
  const mine = useFloatMine({
    companyId, shown: view === "mine", listening: view === "mine" && layout === "list" && !pending, tasks: ordered,
    getArchiveAction: props.getArchiveAction, drawn: drawn.length, drawMore: rows.loadMore,
    onOpen: (issue) => {
      const path = issue.identifier ?? issue.id;
      const state = armIssueDetailInboxQuickArchive(withIssueDetailHeaderSeed(linkState, issue));
      rememberIssueDetailLocationState(path, state);
      navigate(createIssueDetailPath(path), { state });
    },
  });
  const unreadIds = view === "mine" ? items.filter((item) => item.unread || item.issue.isUnreadForMe).map((item) => item.issue.id) : [];
  const [asking, setAsking] = useState(false);

  // What has no place in the head: on a phone the choice between list and board, in Mine marking all as read.
  const more = [
    ...(isMobile ? LAYOUTS.map(({ value, label, Icon }) => ({ label, icon: <Icon size={16} aria-hidden />, checked: layout === value, onSelect: () => collection.setLayout(value) })) : []),
    ...(view === "mine" ? [{ label: "Mark all as read", icon: <MailCheck size={16} aria-hidden />, disabled: unreadIds.length === 0, onSelect: () => setAsking(true) }] : []),
  ];

  return (
    <section ref={props.listRef} aria-label="Tasks" className="ft">
      <Page>
        <div>
          <PageTitle
            aside={more.length ? <FloatMenu trigger={<RoundButton label="More for Tasks"><Ellipsis size={20} aria-hidden /></RoundButton>} items={more} /> : undefined}
            title="Tasks"
            note={working === undefined ? "\u00a0" : `${inProgress.data!.length === COUNTED ? `${working}+` : working} in progress`}
          />
          <Bar>
            <Segments
              label="Show"
              value={view}
              options={FLOAT_TASK_VIEWS}
              onChange={(next) => startTransition(() => { navigate(`/issues?view=${next}`); })}
            />
            <FloatButton onClick={() => openNewIssue()}>
              <Plus size={16} aria-hidden />New task
            </FloatButton>
          </Bar>
          <div className="ft-tools">
            {isMobile ? null : <Segments label="Show as" value={layout} options={LAYOUTS} onChange={collection.setLayout} />}
            <label className="ft-search">
              <Search size={16} aria-hidden />
              <input
                ref={searchField}
                aria-label="Search tasks"
                {...(view === "mine" ? { "data-page-search-target": "true" } : undefined)}
                placeholder="Search tasks"
                value={query}
                onChange={(event) => props.onQueryChange(event.target.value)}
                onKeyDown={(event) => { if (event.key === "Escape" && query) { event.stopPropagation(); props.onQueryChange(""); } }}
              />
              {query ? <button type="button" aria-label="Clear search" onClick={clearSearch}><X size={16} aria-hidden /></button> : null}
            </label>
            <div className="ft-filter" data-on={picked > 0 || undefined}>
              <IssueFiltersPopover {...filters} modal activeFilterCount={picked} presentation="refreshed" buttonVariant="outline" iconOnly enableExternalObjectFilters={false} />
            </div>
          </div>

          {error ? (
            <p role="alert" className="ft-alert">
              <span>{error instanceof Error ? error.message : "Could not load tasks"}</span>
              <FloatButton onClick={props.onRetry}>Retry</FloatButton>
            </p>
          ) : null}
          {props.rowDetailsError ? (
            <p role="status" className="ft-alert" data-quiet>
              <span>Task details couldn’t load.</span>
              <FloatButton onClick={props.onRetryRowDetails}>Retry</FloatButton>
            </p>
          ) : null}

          {pending ? <Loading label="Loading tasks" rows={5} /> : error ? null : (
            <>
              {items.length === 0 ? (
                <Empty
                  title={narrowed ? "No tasks match" : "Nothing here"}
                  action={narrowed ? <FloatButton onClick={(event) => { clear(); if (event.detail === 0) searchField.current?.focus(); }}>Clear search and filters</FloatButton> : undefined}
                />
              ) : layout === "board" ? (
                <div className="ft-board">
                  <KanbanBoard showOverflowFades issues={items.map((item) => props.enrich(item.issue))} agents={props.agents} onUpdateIssue={props.onUpdateIssue} />
                </div>
              ) : (
                <Group>
                  {drawn.map((issue) => (
                    <TaskRow
                      key={issue.id}
                      item={byId.get(issue.id)!}
                      issue={props.enrich(issue)}
                      linkState={linkState}
                      archive={mine.archive(issue)}
                      selected={mine.selected === issue.id}
                      onPoint={view === "mine" ? () => mine.point(issue.id) : undefined}
                      onHover={view === "mine" ? (here) => mine.hover(issue.id, here) : undefined}
                      onEnter={view === "mine" ? () => mine.enter(issue.id) : undefined}
                      onMarkRead={view === "mine" ? () => mine.markRead([issue.id]) : undefined}
                    />
                  ))}
                </Group>
              )}
              {layout === "list" && rows.hasMore ? (
                <div ref={rows.sentinel} className="ft-more"><FloatButton onClick={rows.loadMore}>Show more tasks</FloatButton></div>
              ) : null}
              <TaskListPagination {...pagination} autoLoad={!query.trim() && picked === 0} />
            </>
          )}
        </div>
      </Page>
      <FloatSheet
        open={asking}
        onOpenChange={setAsking}
        title="Mark all as read?"
        done="Mark all"
        ready={unreadIds.length > 0}
        onDone={() => { setAsking(false); mine.markRead(unreadIds); }}
      >
        <p className="ft-ask">This will mark {unreadIds.length} unread {unreadIds.length === 1 ? "task" : "tasks"} as read.</p>
      </FloatSheet>
    </section>
  );
}

function TaskRow({ item, issue, linkState, archive, selected, onPoint, onHover, onEnter, onMarkRead }: {
  item: TaskListItem;
  issue: Issue;
  linkState: unknown;
  archive: IssueRowArchiveAction | undefined;
  /** The row the keys act on. */
  selected: boolean;
  onPoint?: () => void;
  onHover?: (here: boolean) => void;
  /** The keyboard has come into the row. */
  onEnter?: () => void;
  onMarkRead?: () => void;
}) {
  const { isMobile } = useSidebar();
  // The swiped row has folded itself. When the server says no, a new one takes its place.
  const [refused, setRefused] = useState(0);
  const touch = isMobile || (typeof window !== "undefined" && window.matchMedia?.("(hover: none)").matches);
  const path = issue.identifier ?? issue.id;
  const state = withIssueDetailHeaderSeed(linkState, issue);
  const name = item.assignee ?? (issue.assigneeAgentId ? "Unknown agent" : issue.assigneeUserId ? "User" : null);
  const picture = paperclipHumanAvatarUrl(item.assigneeUserAvatarUrl);
  const Icon = archive?.archived ? ArchiveRestore : Archive;
  const isUnread = item.unread || issue.isUnreadForMe;
  // As today's row: a task that needs recovery says so.
  const recovery = issue.activeRecoveryAction;
  const warning = recovery && !(issue.interruption?.responsibility === "system" && issue.interruption.state !== "resolved")
    && !requiresExecutionReconciliation(recovery.cause)
    ? renderRecoveryChip(recovery, false, { scheduledRetry: issue.scheduledRetry ?? null }) : null;
  const archiveButton = archive ? (
    <button
      type="button"
      className={touch ? "fl-round" : "fl-round ft-archive"}
      aria-label={archive.archived ? "Unarchive" : "Archive"}
      title={archive.archived ? "Unarchive" : "Archive"}
      disabled={archive.disabled}
      onClick={archive.onClick}
    >
      <Icon size={16} aria-hidden />
    </button>
  ) : null;
  const row = (
    <div className="fl-item-line" data-issue-row-details={issue.id}>
      <Link
        className="fl-row ft-row"
        to={createIssueDetailPath(path)}
        state={state}
        disableIssueQuicklook
        issuePrefetch={issue}
        onClickCapture={() => rememberIssueDetailLocationState(path, state)}
      >
        <span className="fl-row-icon ft-glyph"><StatusIcon {...taskStatusIconProps(issue)} size="md" /></span>
        <span className="fl-row-main">
          <b className={ANALYTICS_WORK_CONTENT_CLASS}>{isUnread ? <i className="ft-unread" role="img" aria-label="Unread" /> : null}{issue.title}</b>
          {warning || issue.project?.name ? <small>{warning}{warning ? " " : null}{issue.project?.name}</small> : null}
        </span>
        <span className="fl-row-end">
          {name ? (
            <span className="ft-who" title={name}>
              {issue.assigneeAgentId ? (
                <AgentAvatar agent={item.assigneeAgent ?? { id: issue.assigneeAgentId, name }} size={24} label={name} />
              ) : (
                <Avatar size="xs" aria-label={name}>
                  {picture ? <AvatarImage src={picture} alt="" /> : null}
                  <AvatarFallback>{deriveInitials(name)}</AvatarFallback>
                </Avatar>
              )}
            </span>
          ) : null}
          <time>{timeAgo(issueUpdatedTime(issue))}</time>
        </span>
        <ChevronRight className="fl-chev" size={16} aria-hidden />
      </Link>
      {/* The blue dot's place, over the row's left edge. */}
      {onMarkRead && isUnread ? <button type="button" className="ft-mark-read" aria-label="Mark as read" title="Mark as read" onClick={onMarkRead} /> : null}
      {/* A finger or a keyboard needs the button in sight, so on a phone it stands beside the row; large letters
          move it to a line of its own. A phone swipes the row away as well. */}
      {archive && touch ? <div className="fl-row-aside">{archiveButton}</div> : archiveButton}
    </div>
  );
  return (
    <div className="fl-item ft-item" data-open="false" data-ft-task={issue.id} data-selected={selected || undefined} onMouseMove={onPoint} onMouseEnter={() => onHover?.(true)} onMouseLeave={() => onHover?.(false)}
      onFocus={(event) => { if (event.target.matches(":focus-visible")) onEnter?.(); }}>
      {archive && touch && !archive.archived
        ? <SwipeToArchive key={refused} onArchive={() => void archive.submit().then((taken) => { if (taken === false) setRefused((times) => times + 1); })} disabled={archive.disabled}>{row}</SwipeToArchive>
        : row}
    </div>
  );
}
