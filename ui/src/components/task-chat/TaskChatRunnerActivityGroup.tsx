import { TaskChatAnswerSlot, TaskChatPlacedAnswer, taskChatAuthoredAt } from "./TaskChatAnswerPlacement";
import { useContext, useId, useState, type ReactNode } from "react";
import { completedActivitySummary } from "./completed-activity-summary";
import {
  Brain,
  ChevronDown,
  ChevronRight,
  BookOpen,
  CirclePause,
  Gauge,
  Search,
  ShieldX,
} from "lucide-react";
import { usePrefersReducedMotion } from "@/hooks/usePrefersReducedMotion";
import { TaskChatMessageBody } from "./TaskChatBubble";
import { MarkdownWordStreaming } from "../MarkdownWordStreaming";
import { cn } from "@/lib/utils";
import { ToolDisplayContext, useTaskChatExpansion } from "./expansion-state";
import type { TaskChatActivityPhaseItem, TaskChatAutoReview, TaskChatLookup } from "./task-chat-model";
import { AutoApprovedBadge, AutoReviewDetail } from "./TaskChatAutoReview";
import {
  protocolActivityIsRunning,
  protocolActivityLabel,
  protocolActivityPresentation,
} from "./task-chat-activity-presentation";
import {
  ResearchSourceStrip,
  TaskChatProtocolActivityDetails,
  WaitCountdown,
  hasTaskChatProtocolActivityDetails,
  verificationOutcome,
  verificationTone,
} from "./TaskChatProtocolActivityRow";
import { TaskChatUsageReadout } from "./TaskChatUsageReadout";
import { TaskChatReasoningSummary } from "./TaskChatReasoningSummary";
import { TaskChatThinking } from "./TaskChatThinking";
import { useInlineReasoning } from "./reasoning-display";
import { latestReasoningHeadline } from "./reasoning-summary";
import { readableSubject, retriedLabel, sentenceRowLabel, SUBJECT_FAMILIES, subjectRowLabel, toolActivityPresentation, type ToolIcon } from "./tool-taxonomy";
import { useTaskChatShimmer } from "./TaskChatShimmer";
import { useTaskChatSessionRun } from "./TaskChatSessionLog";
import { TaskChatDiffCounts, TaskChatDiffView } from "./TaskChatDiffView";
import { useTaskReferenceLabel, withTaskReference } from "./task-reference";
import { ANALYTICS_MASK_CLASS } from "@/lib/analytics/privacy";

type Activity = TaskChatActivityPhaseItem["items"][number];
type ToolActivity = Extract<Activity, { kind: "tool" }>;

const READ_RUN_MIN = 3;
const LOOKUP_RUN_MIN = 2;
const DISCLOSURE_CARET_CLASS =
  "tc-hover-disclosure-caret size-3.5 shrink-0 transition-[opacity,transform] duration-(--motion-duration-fast) ease-(--motion-ease-standard) motion-reduce:transition-none";

/** "120ms", "1.2s", "14s", "2m 03s". */
export function formatToolDuration(ms: number): string {
  if (ms < 1_000) return `${Math.max(0, Math.round(ms))}ms`;
  if (ms < 10_000) return `${(ms / 1_000).toFixed(1)}s`;
  const seconds = Math.round(ms / 1_000);
  if (seconds < 60) return `${seconds}s`;
  return `${Math.floor(seconds / 60)}m ${String(seconds % 60).padStart(2, "0")}s`;
}

function toolPresentation(item: ToolActivity) {
  // Classify by the native name only: a canonical operation is a weak guess
  // for MCP tools (Claude reports most of them as "execute").
  return toolActivityPresentation({
    name: item.rawName ?? item.name,
    target: item.target,
  });
}

/** Only file reads fold; Skill, LSP and task lookups are also "read" family. */
const FILE_READ_TOOLS = new Set(["read", "notebookread", "notebook_read"]);

function isReadTool(item: Activity): item is ToolActivity {
  return item.kind === "tool"
    && item.status === "completed"
    && !item.blockedReason
    && Boolean(item.target?.trim())
    && FILE_READ_TOOLS.has((item.rawName ?? item.name).trim().toLowerCase());
}

interface ActivityRowPresentation {
  icon: ToolIcon;
  label: string;
  target?: string;
  mono: boolean;
  running: boolean;
  /** Colors the leading icon, e.g. green or red for a verification check. */
  iconClassName?: string;
  /** Short plain-text outcome after the target, e.g. "6 tests passed". */
  trailing?: ReactNode;
  /** A governance row's reason, shown under the row when an action was stopped. */
  note?: string;
  /** Process exit code shown as a chip; null hides it. */
  exitCode?: number | null;
  /** Tool duration shown after the chip; null hides it. */
  durationMs?: number | null;
  /** Why a policy or rule refused the tool. */
  blocked?: string;
}

function providerTrailing(item: Extract<Activity, { kind: "protocol" }>): Pick<ActivityRowPresentation, "iconClassName" | "trailing"> {
  if (item.surface !== "provider_activity") return {};
  if (item.family === "verification") {
    return {
      iconClassName: verificationTone(item),
      trailing: verificationOutcome(item),
    };
  }
  if (item.family === "wait" && item.status === "running") {
    return { trailing: <WaitCountdown item={item} /> };
  }
  return {};
}

/** Ours: the look-up a row shows, if it is one (lookups.ts). */
function lookupOf(item: Activity): TaskChatLookup | undefined {
  return item.kind === "tool" || (item.kind === "protocol" && item.surface === "provider_activity") ? item.lookup : undefined;
}

/**
 * Ours: the rows to draw for these calls. A look-up is one row, so its other calls have none of their own. With "Show
 * tools: Full" every call keeps its row and its own words.
 */
export function shownActivities(activities: Activity[], full: boolean | undefined): Activity[] {
  if (full) return activities.map((item) => lookupOf(item) ? { ...item, lookup: undefined } : item);
  return activities.filter((item) => !(("partOfLookup" in item) && item.partOfLookup));
}

/**
 * Ours: the rows of one fold of a finished reply. A fold's line is named from all its calls, so it must not open to
 * nothing: when a look-up's row stands further down, because words or a thought came between its calls, this fold says
 * once that a look-up was started. How it ended is told only by the row itself.
 */
export function foldShownActivities(activities: Activity[], full: boolean | undefined): Activity[] {
  if (full) return shownActivities(activities, full);
  const rows = new Set(activities.map((item) => item.id));
  return shownActivities(activities.map((item) => {
    const row = "partOfLookup" in item ? item.partOfLookup : undefined;
    if (!row || rows.has(row)) return item;
    rows.add(row);
    const lookup = lookupOf(item)!;
    return { ...item, partOfLookup: undefined, lookup: { state: "started" as const, operation: lookup.operation } };
  }), full);
}

/**
 * Ours: what the live line shows. Calls can run side by side, so the row begun last can be finished while an earlier
 * look-up is still being fetched: that one is what the agent does now.
 */
function liveActivity(activities: Activity[]): Activity | undefined {
  const last = activities.at(-1);
  if (!last || presentation(last, true)?.running) return last;
  return activities.findLast((item) => lookupOf(item)?.state === "running") ?? last;
}

function lookupLabel(lookup: TaskChatLookup, retried: boolean): string {
  if (lookup.state === "failed") {
    const failed = "Looked something up · failed";
    return retried ? retriedLabel(failed) : failed;
  }
  if (lookup.state === "stopped") return "Stopped looking something up";
  if (lookup.state === "started") return "Started a look-up";
  // Only a run that goes on holds a running look-up, whether or not its row is the last one.
  return lookup.state === "running" ? "Looking something up" : "Looked something up";
}

function presentation(item: Activity, active: boolean, taskLabel?: string): ActivityRowPresentation | null {
  const lookup = lookupOf(item);
  if (lookup) {
    // One quiet line: no arguments and no file name. Inside an opened run, the operation tells the rows apart.
    return {
      icon: Search,
      label: lookupLabel(lookup, item.kind === "tool" && Boolean(item.retried)),
      target: lookup.named ? lookup.operation : undefined,
      mono: true,
      running: active && lookup.state === "running",
    };
  }
  if (item.kind === "tool") {
    const tool = toolPresentation(item);
    const running =
      active && (item.status === "pending" || item.status === "in_progress");
    const label =
      item.status === "failed"
        ? item.retried ? retriedLabel(tool.failedLabel) : tool.failedLabel
        : item.status === "interrupted"
          ? tool.interruptedLabel
          : running
            ? tool.runningLabel
            : tool.completedLabel;
    const terminal = tool.family === "terminal";
    const subject = withTaskReference(item.target?.trim() || undefined, taskLabel);
    // With a concrete subject, the verb alone reads better: "Read README.md".
    // A finished command needs no verb at all: the icon and "$" say it ran.
    // A failure keeps its marker ("Read · failed") unless an exit chip
    // already says how a command ended. A stopped command reads "Stopped"
    // even beside an exit code (130 for a killed shell). Live rows use the same helper.
    const verb = subject && tool.sentenceSubject
      ? sentenceRowLabel(label)
      : subject && SUBJECT_FAMILIES.has(tool.family)
        ? subjectRowLabel(label, terminal && !running && item.status !== "interrupted" && (item.status === "completed" || item.exitCode != null))
        : label;
    // Exit 0 is only news for commands; for reads and searches it is noise.
    const exitCode = item.exitCode ?? null;
    const shownExit = exitCode === 0 && !terminal ? null : exitCode;
    if (item.blockedReason) {
      return {
        icon: ShieldX,
        label: "Blocked",
        target: subject ? (terminal ? `$ ${subject}` : subject) : undefined,
        mono: true,
        running: false,
        blocked: item.blockedReason,
      };
    }
    return {
      icon: tool.icon,
      label: verb,
      target: subject ? (terminal ? `$ ${subject}` : subject) : undefined,
      mono: true,
      running,
      exitCode: running ? null : shownExit,
      // Codex reports 0 for calls it did not time; 0ms is never informative.
      durationMs: running || !item.durationMs ? null : item.durationMs,
    };
  }
  if (item.kind === "thinking") {
    const running = active && Boolean(item.streaming);
    return {
      icon: Brain,
      label: running ? "Thinking" : "Thought",
      target:
        latestReasoningHeadline(item.lines.join("\n")) ??
        item.lines
          .filter((line) => line.trim())
          .at(-1)
          ?.trim(),
      mono: false,
      running,
    };
  }
  if (item.kind === "protocol") {
    const protocol = protocolActivityPresentation(item);
    if (!protocol) return null;
    return {
      icon: protocol.icon,
      label: protocolActivityLabel(item, protocol),
      target: protocol.detail,
      mono: true,
      running: active && protocolActivityIsRunning(item),
      ...providerTrailing(item),
      ...(protocol.tone === "blocked" || protocol.tone === "failed" ? { iconClassName: "text-destructive" } : {}),
      note: protocol.note,
    };
  }
  if (item.kind === "marker")
    return {
      icon: CirclePause,
      label: item.label,
      target: item.detail,
      mono: false,
      running: false,
    };
  const { used, size, inputTokens, outputTokens, costUsd } = item.usage;
  const usage = [
    size > 0
      ? `${used.toLocaleString()}/${size.toLocaleString()} ctx`
      : undefined,
    inputTokens != null || outputTokens != null
      ? `↑${(inputTokens ?? 0).toLocaleString()} ↓${(outputTokens ?? 0).toLocaleString()}`
      : undefined,
    costUsd != null ? `$${costUsd.toFixed(4)}` : undefined,
  ]
    .filter(Boolean)
    .join(" · ");
  return {
    icon: Gauge,
    label: item.label ?? "Token usage",
    target: usage || item.detail,
    mono: false,
    running: false,
  };
}

/** Ours: the same activity as the one line of a folded group says it, in words. The opened list and "Full" keep what was sent. */
function inWords(item: Activity): Activity {
  if (lookupOf(item)) return item;
  if (item.kind === "tool") {
    return { ...item, rawName: item.appToolName ?? item.rawName ?? item.name,
      target: item.targetIsArguments ? undefined : readableSubject(item.target) };
  }
  if (item.kind !== "protocol" || item.surface !== "provider_activity" || item.family !== "tool_execution") return item;
  const name = item.details.find((entry) => entry.label === "Name")?.value;
  return { ...item, summary: item.summary === name ? undefined : readableSubject(item.summary), details: item.details.flatMap((entry) => {
    if (entry.label === "Name") return [{ ...entry, value: item.appToolName ?? entry.value }];
    if (entry.label === "Subject" && item.subjectIsArguments) return [];
    return ["Subject", "Target", "Progress"].includes(entry.label) && !readableSubject(entry.value) ? [] : [entry];
  }) };
}

function ActivityContent({
  item: source,
  active,
  folded = false,
}: {
  item: Activity;
  active: boolean;
  folded?: boolean;
}) {
  const item = folded ? inWords(source) : source;
  if (item.kind === "tool" && item.taskRefId) {
    return <TaskReferenceActivityContent item={item} taskRefId={item.taskRefId} active={active} folded={folded} />;
  }
  return <ActivityRowContent item={item} active={active} folded={folded} />;
}

/** A tool row about one task names it by identifier, resolved from its UUID. */
function TaskReferenceActivityContent({
  item,
  taskRefId,
  active,
  folded,
}: {
  item: Activity;
  taskRefId: string;
  active: boolean;
  folded: boolean;
}) {
  const taskLabel = useTaskReferenceLabel(taskRefId);
  return <ActivityRowContent item={item} active={active} taskLabel={taskLabel} folded={folded} />;
}

function ActivityRowContent({
  item,
  active,
  taskLabel,
  folded,
}: {
  item: Activity;
  active: boolean;
  taskLabel?: string;
  folded: boolean;
}) {
  const presented = presentation(item, active, taskLabel);
  const shimmer = useTaskChatShimmer(item.id);
  const dockRunId = useTaskChatSessionRun();
  if (!presented) return null;
  // The pinned line owns the live verb and motion; retain the icon and subject.
  const row = dockRunId && presented.running ? { ...presented, running: false,
    // Ours: on the folded line a file, command or search text ("Reading" and its subject) speaks for itself; other words stay.
    // A look-up keeps its words in the opened list too: a tool's name would tell a person nothing.
    label: lookupOf(item) || (folded && presented.label.includes(" ")) ? presented.label : presented.target ? ""
      : item.kind === "tool" ? item.rawName ?? item.name : "Activity" } : presented;
  const Icon = row.icon;
  const autoReview = itemAutoReview(item);
  const exitCode = "exitCode" in row ? row.exitCode : null;
  const durationMs = "durationMs" in row ? row.durationMs : null;
  const blocked = "blocked" in row ? row.blocked : undefined;
  return (
    <span
      className="flex min-w-0 flex-1 items-center gap-2"
      data-activity-row={item.id}
      data-activity-family={
        item.kind === "protocol"
          ? item.surface === "provider_activity"
            ? item.family
            : item.surface
          : undefined
      }
    >
      <span
        className="flex size-5 shrink-0 items-center justify-center"
        data-activity-icon
      >
        <Icon className={cn("size-3.5", row.iconClassName, blocked && "text-destructive")} aria-hidden="true" />
      </span>
      <span data-conversation-tool-running={row.running && shimmer && (item.kind === "tool" || (item.kind === "protocol" && item.surface === "provider_activity" && item.family === "tool_execution")) ? "true" : undefined} className="flex min-w-0 flex-1 items-center gap-2 overflow-hidden whitespace-nowrap">
        {row.label ? <span
          className={cn(
            "max-w-full shrink-0 truncate text-xs",
            row.running && "text-foreground",
            row.running && shimmer && item.kind === "thinking" && "shimmer-text",
          )}
        >
          {row.label}
        </span> : null}
        {row.target ? (
          <span
            title={row.target}
            className={cn(
              "truncate text-xs text-muted-foreground",
              row.mono && "font-mono",
            )}
          >
            {row.target}
          </span>
        ) : null}
        {blocked ? (
          <span title={blocked} className="min-w-0 truncate text-xs text-destructive" data-tool-blocked-reason>
            {blocked}
          </span>
        ) : null}
        {row.trailing ? (
          <span className="min-w-0 truncate text-xs text-muted-foreground" data-testid="task-chat-activity-trailing">
            {row.trailing}
          </span>
        ) : null}
      </span>
      {exitCode != null || durationMs != null ? (
        <span className="flex shrink-0 items-center gap-2 text-(length:--text-micro) tabular-nums" data-tool-outcome>
          {exitCode != null ? (
            <span
              className={cn(
                "rounded-sm px-1 font-mono leading-4",
                exitCode === 0 ? "bg-muted text-muted-foreground" : "bg-destructive/10 text-destructive",
              )}
              data-tool-exit-code={exitCode}
            >
              exit {exitCode}
            </span>
          ) : null}
          {durationMs != null ? (
            <span className="text-muted-foreground" data-tool-duration>{formatToolDuration(durationMs)}</span>
          ) : null}
        </span>
      ) : null}
      {item.kind === "tool" && item.diff && (item.diff.added > 0 || item.diff.removed > 0) ? (
        <TaskChatDiffCounts
          added={item.diff.added}
          removed={item.diff.removed}
          className="text-xs"
        />
      ) : null}
      {autoReview ? <AutoApprovedBadge review={autoReview} /> : null}
    </span>
  );
}

/** Only a new logical activity moves; token and status updates stay mounted. */
function RollingActivity({
  item,
  active,
}: {
  item: Activity;
  active: boolean;
}) {
  const reducedMotion = usePrefersReducedMotion();
  const [frame, setFrame] = useState({
    current: item,
    previous: null as Activity | null,
  });
  if (frame.current.id !== item.id)
    setFrame({ current: item, previous: reducedMotion ? null : frame.current });
  else if (frame.current !== item) setFrame({ ...frame, current: item });
  return (
    <span
      className="relative flex h-8 min-w-0 flex-1 items-center overflow-hidden"
      aria-live="polite"
      aria-atomic="true"
      data-testid="task-chat-activity-viewport"
    >
      {frame.previous && !reducedMotion ? (
        <span
          key={`exit-${item.id}`}
          className="runner-activity-roll-out absolute inset-0 flex items-center"
          aria-hidden="true"
          onAnimationEnd={() =>
            setFrame((current) =>
              current.current.id === item.id
                ? { ...current, previous: null }
                : current,
            )
          }
        >
          <ActivityContent item={frame.previous} active={false} folded />
        </span>
      ) : null}
      <span
        key={item.id}
        className={cn(
          "relative flex w-full min-w-0 items-center",
          frame.previous && !reducedMotion && "runner-activity-roll-in",
        )}
      >
        <ActivityContent item={item} active={active} folded />
      </span>
    </span>
  );
}

function itemAutoReview(item: Activity): TaskChatAutoReview | undefined {
  if (item.kind === "tool") return item.autoReview;
  if (item.kind === "protocol" && item.surface === "provider_activity") return item.autoReview;
  return undefined;
}

function ActivityDetails({ item }: { item: Activity }) {
  // Protocol rows render their review inside TaskChatProtocolActivityDetails.
  const autoReview = item.kind === "tool" ? item.autoReview : undefined;
  return (
    <>
      <ActivityDetailsBody item={item} />
      {autoReview ? <AutoReviewDetail review={autoReview} /> : null}
    </>
  );
}

/** Ours: an opened look-up says which operation was called and whether it worked. */
function LookupDetails({ lookup }: { lookup: TaskChatLookup }) {
  const outcome = lookup.state === "failed"
    ? `Failed${lookup.httpStatus ? ` (${lookup.httpStatus})` : ""}`
    : lookup.state === "running" ? "In progress" : lookup.state === "stopped" ? "Stopped"
      : lookup.state === "started" ? undefined : "Worked";
  return (
    <>
      {lookup.operation ? <p className="break-all font-mono">{lookup.operation}</p> : null}
      {outcome ? <p className={lookup.state === "failed" ? "text-destructive" : undefined}>{outcome}</p> : null}
    </>
  );
}

function ActivityDetailsBody({ item }: { item: Activity }) {
  const lookup = lookupOf(item);
  if (lookup) return <LookupDetails lookup={lookup} />;
  if (item.kind === "thinking")
    return <TaskChatReasoningSummary text={item.lines.join("\n")} streaming={Boolean(item.streaming)} />;
  if (item.kind === "usage") return <TaskChatUsageReadout item={item} />;
  if (item.kind === "protocol")
    return <TaskChatProtocolActivityDetails item={item} neutral />;
  if (item.kind === "marker")
    return (
      <p className="whitespace-pre-wrap break-words">
        {item.detail ?? item.label}
      </p>
    );
  if (item.diff?.lines?.length)
    return (
      <TaskChatDiffView lines={item.diff.lines} truncated={item.diff.truncated} />
    );
  return (
    <>
      {item.description ? <p>{item.description}</p> : null}
      {item.target ? (
        <p className="break-all font-mono">{item.target}</p>
      ) : null}
      {item.blockedReason ? <p className="text-destructive">Blocked: {item.blockedReason}</p> : null}
      {item.detail ? (
        <pre className={cn("whitespace-pre-wrap break-words font-mono", ANALYTICS_MASK_CLASS)}>
          {item.detail}
        </pre>
      ) : null}
      {item.decision ? <p>Permission {item.decision}</p> : null}
      {item.diff ? (
        <p className="break-all font-mono">
          {item.diff.path} · +{item.diff.added} −{item.diff.removed}
        </p>
      ) : null}
    </>
  );
}

function hasActivityDetails(item: Activity): boolean {
  if (lookupOf(item)) return true;
  if (itemAutoReview(item)) return true;
  if (item.kind === "protocol") return hasTaskChatProtocolActivityDetails(item);
  if (item.kind === "thinking") return item.lines.some((line) => line.trim());
  if (item.kind === "tool")
    return Boolean(
      item.target?.trim() || item.detail?.trim() || item.diff || item.decision || item.blockedReason || item.description,
    );
  if (item.kind === "marker") return Boolean(item.detail?.trim());
  return Boolean(
    item.detail ||
    item.usage.size > 0 ||
    item.usage.inputTokens != null ||
    item.usage.outputTokens != null ||
    item.usage.costUsd != null,
  );
}

export function ExpandedActivity({
  item,
  active,
  showDetails = false,
}: {
  item: Activity;
  active: boolean;
  showDetails?: boolean;
}) {
  const [open, setOpen] = useTaskChatExpansion(
    `runner-detail:${item.id}`,
    false,
  );
  const detailId = useId();
  const expandable = hasActivityDetails(item);
  const content = <ActivityContent item={item} active={active} />;
  const row = presentation(item, active);
  const note = row?.note;
  return (
    <li className="min-w-0" data-activity-item-id={item.id}>
      {expandable && !showDetails ? (
        <button
          type="button"
          className="group/activity-row flex h-8 w-full min-w-0 items-center gap-2 rounded-sm text-left text-muted-foreground hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          onClick={() => setOpen(!open)}
          aria-expanded={open}
          aria-controls={open ? detailId : undefined}
        >
          {content}
          <ChevronRight
            className={cn(
              DISCLOSURE_CARET_CLASS,
              "group-hover/activity-row:opacity-100 group-focus-visible/activity-row:opacity-100",
              open ? "rotate-90 opacity-80" : "opacity-0",
            )}
            aria-hidden="true"
            data-testid="task-chat-activity-row-caret"
          />
        </button>
      ) : (
        <div className="flex h-8 w-full min-w-0 items-center gap-2 text-muted-foreground">
          {content}
        </div>
      )}
      {note ? (
        <p
          className="-mt-1 mb-1 min-w-0 whitespace-pre-wrap break-words pl-7 text-xs text-muted-foreground"
          data-testid="task-chat-governance-note"
        >
          {note}
        </p>
      ) : null}
      {!open && item.kind === "protocol" && item.surface === "provider_activity" && item.family === "research" && item.status !== "running" ? (
        <ResearchSourceStrip item={item} />
      ) : null}
      {expandable && (showDetails || open) ? (
        <div
          id={detailId}
          className="flex min-w-0 flex-col gap-2 overflow-hidden rounded-md bg-muted/40 p-3 text-xs leading-relaxed text-muted-foreground"
          data-testid="task-chat-runner-activity-detail"
        >
          <ActivityDetails item={item} />
        </div>
      ) : null}
    </li>
  );
}

type HistoryRow = { kind: "single"; item: Activity; index: number }
  | { kind: "reads"; items: ToolActivity[]; index: number }
  | { kind: "lookups"; items: Activity[]; index: number };

/** A failed, running or stopped look-up keeps a row of its own. */
const isFinishedLookup = (item: Activity) => lookupOf(item)?.state === "done";

/** Ours: how many activities from `start` on belong to one run. */
function runEnd(activities: Activity[], start: number, belongs: (item: Activity) => boolean): number {
  let end = start;
  while (end < activities.length && belongs(activities[end]!)) end += 1;
  return end;
}

/** Fold runs of completed file reads and of look-ups into one row each; everything else stays one row per activity. */
export function foldReadRuns(activities: Activity[]): HistoryRow[] {
  const rows: HistoryRow[] = [];
  for (let index = 0; index < activities.length; ) {
    const reads = runEnd(activities, index, isReadTool);
    const lookups = runEnd(activities, index, isFinishedLookup);
    if (reads - index >= READ_RUN_MIN) {
      rows.push({ kind: "reads", items: activities.slice(index, reads) as ToolActivity[], index: reads - 1 });
      index = reads;
    } else if (lookups - index >= LOOKUP_RUN_MIN) {
      rows.push({ kind: "lookups", items: activities.slice(index, lookups), index: lookups - 1 });
      index = lookups;
    } else {
      rows.push({ kind: "single", item: activities[index]!, index });
      index += 1;
    }
  }
  return rows;
}

function readRunPreview(items: ToolActivity[]): string {
  const names = items.flatMap((item) => item.target?.trim() ? [item.target.trim().split("/").at(-1)!] : []);
  return names.length > 3 ? `${names.slice(0, 3).join(", ")} +${names.length - 3}` : names.join(", ");
}

/** One row for a run of like calls, which opens to the calls. */
function RunActivity({ id, icon: Icon, title, preview, listLabel, runAttributes, caretTestId, items }: {
  id: string;
  icon: ToolIcon;
  title: string;
  preview?: string;
  listLabel: string;
  runAttributes: Record<string, number>;
  caretTestId: string;
  items: Activity[];
}) {
  const [open, setOpen] = useTaskChatExpansion(id, false);
  const listId = useId();
  return (
    <li className="min-w-0" {...runAttributes}>
      <button
        type="button"
        className="group/read-run flex h-8 w-full min-w-0 items-center gap-2 rounded-sm text-left text-muted-foreground hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        onClick={() => setOpen(!open)}
        aria-expanded={open}
        aria-controls={open ? listId : undefined}
      >
        <span className="flex min-w-0 flex-1 items-center gap-2">
          <span className="flex size-5 shrink-0 items-center justify-center">
            <Icon className="size-3.5" aria-hidden="true" />
          </span>
          <span className="flex min-w-0 flex-1 items-center gap-2 overflow-hidden whitespace-nowrap">
            <span className="shrink-0 text-xs">{title}</span>
            {preview ? <span className="truncate font-mono text-xs text-muted-foreground">{preview}</span> : null}
          </span>
        </span>
        <ChevronRight
          className={cn(
            DISCLOSURE_CARET_CLASS,
            "group-hover/read-run:opacity-100 group-focus-visible/read-run:opacity-100",
            open ? "rotate-90 opacity-80" : "opacity-0",
          )}
          aria-hidden="true"
          data-testid={caretTestId}
        />
      </button>
      {open ? (
        <ol id={listId} className="ml-2.5 flex min-w-0 flex-col border-l border-border pl-2" aria-label={listLabel}>
          {items.map((item) => (
            <ExpandedActivity key={item.id} item={item} active={false} />
          ))}
        </ol>
      ) : null}
    </li>
  );
}

/** The rows of an opened history. */
export function HistoryRows({ rows, live }: { rows: HistoryRow[]; live: (row: HistoryRow) => boolean }) {
  return rows.map((row) =>
    row.kind === "reads" ? (
      <RunActivity key={row.items[0]!.id} id={`runner-reads:${row.items[0]!.id}`} icon={BookOpen} title={`Read ${row.items.length} files`}
        preview={readRunPreview(row.items)} listLabel="Files read" runAttributes={{ "data-activity-read-run": row.items.length }}
        caretTestId="task-chat-read-run-caret" items={row.items} />
    ) : row.kind === "lookups" ? (
      <RunActivity key={row.items[0]!.id} id={`runner-lookups:${row.items[0]!.id}`} icon={Search} title={`Looked up ${row.items.length} things`}
        listLabel="Things looked up" runAttributes={{ "data-activity-lookup-run": row.items.length }} caretTestId="task-chat-lookup-run-caret"
        items={row.items.map((item) => ({ ...item, lookup: { ...lookupOf(item)!, named: true as const } }) as Activity)} />
    ) : (
      <ExpandedActivity key={row.item.id} item={row.item} active={live(row)} />
    ),
  );
}

/** Keep reasoning in chronological prose while leaving tool history inspectable. */
export function TaskChatRunnerActivityGroup(props: {
  item: TaskChatActivityPhaseItem;
  defaultExpanded?: boolean;
  expanded?: boolean;
  onExpandedChange?: (expanded: boolean) => void;
}) {
  const inline = useInlineReasoning();
  const { item, expanded, onExpandedChange, ...foldProps } = props;
  const foldedProps = {
    ...foldProps,
    controlledExpanded: expanded,
    onExpandedChange,
  };
  if (!inline) return <FoldedActivityGroup {...foldedProps} item={item} />;
  // Keep the inline tree's shape when the first reasoning line arrives: same wrapper, same key as flush() gives.
  if (!item.items.some(activity => activity.kind === "thinking" && activity.lines.some(line => line.trim()))) {
    // The first group keeps one id for the phase's life: an id from its first tool would change when that tool
    // arrives, and the group (with the text being read) would be mounted again.
    const id = `${item.id}:commentary`;
    return <div className="flex min-w-0 flex-col gap-2"><FoldedActivityGroup key={id} {...foldedProps} item={{ ...item, id }} /></div>;
  }
  const rows: ReactNode[] = [];
  let pending: Activity[] = [];
  let interstitial = item.interstitial;
  const flush = () => {
    if (!pending.length && !interstitial) return;
    const id = rows.length === 0 ? `${item.id}:commentary` : `${item.id}:${pending[0]?.id ?? "commentary"}`;
    rows.push(<FoldedActivityGroup key={id} {...foldedProps} item={{ ...item, id, interstitial, items: pending,
      active: item.active && pending.at(-1) === item.items.at(-1) }} />);
    pending = [];
    interstitial = undefined;
  };
  for (const activity of item.items) {
    if (activity.kind === "thinking" && activity.lines.some(line => line.trim())) {
      flush();
      rows.push(<TaskChatThinking key={activity.id} item={activity} inline
        active={item.active && activity === item.items.at(-1) && Boolean(activity.streaming)} />);
    } else pending.push(activity);
  }
  flush();
  return <div className="flex min-w-0 flex-col gap-2">{rows}</div>;
}

export function ActivityDisclosureButton({ expanded, onToggle, controls, label, testId, children }: {
  expanded: boolean;
  onToggle: () => void;
  controls: string;
  label?: string;
  testId?: string;
  children: ReactNode;
}) {
  return (
    <button
      type="button"
      className="group/activity-phase flex min-h-8 w-full min-w-0 items-center gap-2 rounded-sm text-left text-muted-foreground hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
      data-testid={testId}
      onClick={onToggle}
      aria-expanded={expanded}
      aria-controls={expanded ? controls : undefined}
      aria-label={label}
    >
      {children}
      <ChevronRight
        className={cn(
          DISCLOSURE_CARET_CLASS,
          "group-hover/activity-phase:opacity-100 group-focus-visible/activity-phase:opacity-100",
          expanded ? "rotate-90 opacity-80" : "opacity-0",
        )}
        aria-hidden="true"
        data-testid="task-chat-activity-phase-caret"
      />
    </button>
  );
}

export function CompletedActivityLabel({ icon: Icon, label, title = label }: {
  icon: ToolIcon;
  label: string;
  title?: string;
}) {
  return (
    <span
      className="flex h-8 min-w-0 flex-1 items-center gap-2 text-xs"
      data-completed-summary
    >
      <span className="flex size-5 shrink-0 items-center justify-center">
        <Icon className="size-3.5" aria-hidden="true" />
      </span>
      <span className="truncate" title={title}>
        {label}
      </span>
    </span>
  );
}

/** One rolling activity between commentary messages, with persistent optional history. */
function FoldedActivityGroup({
  item,
  defaultExpanded = false,
  controlledExpanded,
  onExpandedChange,
}: {
  item: TaskChatActivityPhaseItem;
  defaultExpanded?: boolean;
  controlledExpanded?: boolean;
  onExpandedChange?: (expanded: boolean) => void;
}) {
  const [localExpanded, setLocalExpanded] = useTaskChatExpansion(
    item.id,
    defaultExpanded,
  );
  const full = useContext(ToolDisplayContext)?.full;
  const expanded = full || (controlledExpanded ?? localExpanded);
  const setExpanded = (value: boolean) => {
    if (controlledExpanded !== undefined) onExpandedChange?.(value);
    else setLocalExpanded(value);
  };
  const historyId = useId();
  const dockRunId = useTaskChatSessionRun();
  const activities = shownActivities(item.items, full).filter(
    (activity) => presentation(activity, false) !== null &&
      !(dockRunId && activity.kind === "thinking" && !activity.lines.some(line => line.trim())),
  );
  const latest = liveActivity(activities);
  // Whole prose can leave finished work in the trailing live phase. Its
  // expanded title still names that work; the collapsed live row is unchanged.
  const showSummary = !item.active || (expanded && !activities.some((activity) => presentation(activity, true)?.running));
  const summary = completedActivitySummary(activities);
  const SummaryIcon = summary.icon;
  const countLabel = `${activities.length} ${activities.length === 1 ? "activity" : "activities"}`;
  const editTotals = activities.reduce(
    (sum, activity) =>
      activity.kind === "tool" && activity.diff
        ? { added: sum.added + activity.diff.added, removed: sum.removed + activity.diff.removed }
        : sum,
    { added: 0, removed: 0 },
  );
  return (
    <section
      className="flex min-w-0 flex-col gap-2"
      data-testid="task-chat-activity-phase"
      data-activity-group={item.id}
      data-expanded={expanded}
    >
      {item.interstitial ? (
        <TaskChatPlacedAnswer itemId={item.interstitial.id} atMs={taskChatAuthoredAt(item.interstitial)}>
          <MarkdownWordStreaming.Provider value={Boolean(item.interstitial.streaming)}>
            <TaskChatMessageBody item={item.interstitial} testId="task-chat-phase-interstitial" />
          </MarkdownWordStreaming.Provider>
        </TaskChatPlacedAnswer>
      ) : null}
      <TaskChatAnswerSlot atMs={item.items.map(taskChatAuthoredAt).find(time => time !== undefined) ?? -Infinity} />
      {latest ? (
        <div className="min-w-0">
          {!full && <ActivityDisclosureButton
            expanded={expanded}
            controls={historyId}
            testId="task-chat-activity-phase-toggle"
            onToggle={() => setExpanded(!expanded)}
            label={`${expanded ? "Collapse" : "Expand"} ${showSummary ? `${summary.fullLabel.toLowerCase()} (${countLabel})` : countLabel}`}
          >
            {showSummary ? (
              <CompletedActivityLabel icon={SummaryIcon} label={summary.label} title={summary.fullLabel} />
            ) : expanded ? (
              <span className="flex min-h-8 flex-1 items-center gap-2 text-xs">
                <span className="flex size-5 shrink-0 items-center justify-center">
                  <ChevronDown className="size-3.5" aria-hidden="true" />
                </span>
                <span>{countLabel}</span>
              </span>
            ) : (
              <RollingActivity item={latest} active={item.active} />
            )}
            <span className="flex shrink-0 items-center gap-1 text-xs">
              {!item.active && (editTotals.added > 0 || editTotals.removed > 0) ? (
                <TaskChatDiffCounts
                  added={editTotals.added}
                  removed={editTotals.removed}
                  className="mr-1"
                />
              ) : null}
              {expanded ? countLabel : item.active ? activities.length : null}
            </span>
          </ActivityDisclosureButton>}
          {expanded ? (
            <ol
              id={historyId}
              className="flex min-w-0 flex-col gap-1"
              aria-label="Activity history"
              data-testid="task-chat-runner-activity-list"
            >
              <HistoryRows
                rows={full ? activities.map((item, index) => ({ kind: "single" as const, item, index })) : foldReadRuns(activities)}
                live={(row) => item.active && row.index === activities.length - 1}
              />
            </ol>
          ) : null}
        </div>
      ) : null}
    </section>
  );
}
