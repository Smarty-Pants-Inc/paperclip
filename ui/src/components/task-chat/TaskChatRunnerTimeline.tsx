import { useContext, useId, useMemo, type ReactNode } from "react";
import type { RunWorkMark } from "@/api/activity";
import { useNativeRunReasoning } from "@/components/transcript/useNativeRunReasoning";
import { useFinishedInlineReasoning } from "./reasoning-display";
import { TaskChatThinking } from "./TaskChatThinking";
import { Terminal } from "lucide-react";
import { ActivityDisclosureButton, CompletedActivityLabel, ExpandedActivity, foldReadRuns, foldShownActivities, HistoryRows } from "./TaskChatRunnerActivityGroup";
import { TaskChatExpansionState, ToolDisplayContext, useTaskChatExpansion } from "./expansion-state";
import { TaskChatMessageBody } from "./TaskChatBubble";
import { taskChatAuthoredEventSeq } from "./TaskChatAnswerPlacement";
import { humanizeToolName, isGenericToolName } from "./tool-taxonomy";
import { groupImageResources } from "./image-resources";
import type { TaskChatActivityPhaseItem, TaskChatThinkingItem, TaskChatTurnChildItem, TaskChatWorkHistory } from "./task-chat-model";

function isRunnerWorkRow(row: TaskChatTurnChildItem) {
  return row.kind === "activity_phase" || row.kind === "subagent_group";
}

type Activity = TaskChatActivityPhaseItem["items"][number];

function callName(item: Activity): string | undefined {
  if (item.kind === "tool") return item.appToolName || item.rawName || item.name;
  if (item.kind === "protocol" && item.surface === "provider_activity" && item.family === "tool_execution") {
    return item.details.find(detail => detail.label === "Name")?.value || item.title;
  }
}

/** Ours: here each call keeps its row, except look-ups in a row, which are one. */
function lookupRows(activities: Activity[]) {
  return foldReadRuns(activities).flatMap(row => row.kind === "reads"
    ? row.items.map((item, index) => ({ kind: "single" as const, item: item as Activity, index })) : [row]);
}

function commandLabel(count: number, name: string | null | undefined, checks: boolean) {
  if (!count || (count === 1 && (isGenericToolName(name) || name === "Unnamed tool"))) {
    return checks ? "Ran checks" : "Activity";
  }
  if (count === 1) return humanizeToolName(name);
  const number = ["", "", "two", "three", "four", "five"][count];
  return number ? `Ran ${number} commands` : "Ran commands";
}

export function compactWorkLabel(marks: readonly RunWorkMark[] | undefined, start = -Infinity, end = Infinity) {
  // A compaction divides the work, and an earlier answer is the agent's reply: neither is work of its own.
  return workLabel(marks?.filter(mark => mark.kind !== "compaction" && mark.kind !== "answer" &&
    Date.parse(mark.at) >= start && Date.parse(mark.at) < end));
}

function workLabel(work: readonly RunWorkMark[] | undefined) {
  if (!work?.length) return undefined;
  const tools = work.filter(mark => mark.kind === "tool");
  return commandLabel(tools.length, tools[0]?.name, work.some(mark => mark.kind === "check"));
}

function spanAnchor(eventSeq: number | undefined, fallback: string) {
  return eventSeq === undefined ? fallback : `seq:${eventSeq}`;
}

type CompactWorkRow = { kind: "work"; id: string; atMs: number; eventSeq?: number; anchor: string; label: string }
  | (TaskChatThinkingItem & { atMs: number; eventSeq: number });

/** A mounted reply hydrates only its marked run; folded views never subscribe. */
export function useTaskChatCompactWork(history: TaskChatWorkHistory | undefined, completed: boolean) {
  const inline = useFinishedInlineReasoning();
  const compact = inline && completed ? history?.compact : undefined;
  const { reasoning, pending } = useNativeRunReasoning(compact?.source);
  return useMemo(() => {
    if (!compact) return undefined;
    // While this span's reasoning is still being read, draw nothing: a fallback label would only be
    // replaced by the line. A failed or empty read keeps the ordinary disclosure, which opens the full history.
    if (pending) return compact.marks.some(mark => mark.kind === "reasoning" &&
      Date.parse(mark.at) >= compact.startMs && Date.parse(mark.at) < compact.endMs) ? [] : undefined;
    if (!reasoning?.length) return undefined;
    const marks = compact.marks.filter(mark => mark.kind !== "reasoning" && mark.kind !== "compaction" && mark.kind !== "answer");
    const thoughts = reasoning.map(({ text, ...position }) => ({
      ...position, kind: "thinking" as const, lines: text.split("\n"),
    }));
    const ordered = [...marks.map(mark => ({ mark, atMs: Date.parse(mark.at), eventSeq: mark.eventSeq })), ...thoughts]
      .filter(row => row.atMs >= compact.startMs && row.atMs < compact.endMs)
      // Older previews have no cursor; keep their timestamp order and reasoning-first ties.
      .sort((a, b) => a.atMs - b.atMs || (a.eventSeq ?? Infinity) - (b.eventSeq ?? Infinity));
    const rows: CompactWorkRow[] = [];
    let span: typeof marks = [];
    const flush = () => {
      const label = workLabel(span);
      const first = span[0];
      if (!label || !first) return;
      // As in the full fold, the first tool anchors inspection even if other work leads the span.
      const inspect = span.find(mark => mark.kind === "tool") ?? first;
      const anchor = spanAnchor(inspect.eventSeq, `time:${Date.parse(inspect.at)}`);
      rows.push({ id: `work:${anchor}`, kind: "work", atMs: Date.parse(first.at), eventSeq: first.eventSeq, anchor, label });
      span = [];
    };
    for (const entry of ordered) {
      if ("mark" in entry) span.push(entry.mark);
      else { flush(); rows.push(entry); }
    }
    flush();
    return rows;
  }, [compact, reasoning, pending]);
}

export function TaskChatCompactWorkRow({ row, turnId, history }: {
  row: CompactWorkRow;
  turnId: string;
  history: TaskChatWorkHistory;
}) {
  return row.kind === "thinking" ? <TaskChatThinking item={row} inline active={false} />
    : <RunnerWorkFold turnId={`${turnId}:${row.id}`} expansionKey={`${turnId}:span:${row.anchor}`} openedWith={`${turnId}:work`}
      rows={[]} completed history={{ ...history, label: row.label }} renderChild={() => null} />;
}

interface TimelineProps {
  turnId: string;
  rows: readonly TaskChatTurnChildItem[];
  completed: boolean;
  history?: TaskChatWorkHistory;
  renderChild: (row: TaskChatTurnChildItem) => ReactNode;
  /** Compact work marks and full activity meet at the same authored call. */
  spanScope?: string;
  expanded?: boolean;
  onExpandedChange?: (expanded: boolean) => void;
}

/** One settled owner for inline reasoning and the inspectable spans around it. */
export function TaskChatRunnerTimeline(props: TimelineProps) {
  const inline = useFinishedInlineReasoning();
  const fold = (rows: readonly TaskChatTurnChildItem[], id: string, history = props.history, inlineFragment = false) => {
    const items = props.spanScope ? rows.flatMap(row => row.kind === "activity_phase" ? row.items : []) : [];
    const anchor = items.find(item => callName(item)) ?? items[0];
    const expansionKey = anchor ? `${props.spanScope}:span:${spanAnchor(taskChatAuthoredEventSeq(anchor), `item:${anchor.id}`)}` : undefined;
    return <RunnerWorkFold {...props} key={id} turnId={id} rows={rows} history={history} inlineFragment={inlineFragment}
      expansionKey={expansionKey} openedWith={`${props.spanScope}:work`} expanded={expansionKey ? undefined : props.expanded} />;
  };
  if (!inline || !props.completed || !props.rows.some(row =>
    row.kind === "activity_phase" && row.items.some(item => item.kind === "thinking"))) return fold(props.rows, props.turnId);
  const content: ReactNode[] = [];
  // Labels describe the unsplit compact projection, not this full fragment.
  const history = props.history && { ...props.history, label: undefined };
  for (const row of props.rows) {
    if (row.kind !== "activity_phase") {
      content.push(fold([row], row.id, history));
      continue;
    }
    let items: Activity[] = [];
    let interstitial = row.interstitial;
    const flush = () => {
      if (!items.length && !interstitial) return;
      const id = `${row.id}:${items[0]?.id ?? "prose"}`;
      content.push(fold([{ ...row, id, items, interstitial }], `${props.turnId}:${id}`, history, true));
      items = [];
      interstitial = undefined;
    };
    for (const item of row.items) {
      if (item.kind !== "thinking") items.push(item);
      else if (item.lines.some(line => line.trim())) {
        flush();
        content.push(<TaskChatThinking key={item.id} item={item} inline active={false} />);
      }
    }
    flush();
  }
  return content.length ? <div className="flex min-w-0 flex-col gap-2">{content}</div> : null;
}

/** Plans, files and requests keep their slots; tool details still open on demand. */
function RunnerWorkFold({ turnId, rows, completed, history, renderChild, expanded: controlledExpanded, onExpandedChange, inlineFragment = false, expansionKey, openedWith }: TimelineProps & {
  inlineFragment?: boolean;
  expansionKey?: string;
  /** The whole-reply disclosure this span replaced: a span the person has not touched keeps that choice. */
  openedWith?: string;
}) {
  const memory = useContext(TaskChatExpansionState);
  const [localExpanded, setLocalExpanded] = useTaskChatExpansion(expansionKey ?? `${turnId}:work`,
    Boolean(expansionKey && openedWith && memory?.get(openedWith)));
  const full = useContext(ToolDisplayContext)?.full;
  const expanded = full || (controlledExpanded ?? localExpanded);
  const updateExpanded = (value: boolean) => {
    if (controlledExpanded !== undefined) onExpandedChange?.(value);
    else setLocalExpanded(value);
  };
  const controls = useId();
  const phases = rows.filter(row => row.kind === "activity_phase");
  const activities = phases.flatMap(phase => phase.items);
  const names = activities.map(callName).filter((name): name is string => Boolean(name));
  const checks = activities.some(item => item.kind === "protocol" && item.surface === "provider_activity" && item.family === "verification");
  const localLabel = phases.some(phase => (!inlineFragment && phase.interstitial) || phase.items.length) || rows.some(row => row.kind === "subagent_group")
    ? commandLabel(names.length, names[0], checks) : null;
  const label = history?.label ?? localLabel;
  const fold = completed && Boolean(label);
  const single = names.length === 1 || (!names.length && activities.length === 1);
  const historyMessage = history?.message;
  const drawn = new Map(foldShownActivities(activities, full).map(item => [item.id, item]));
  if (!rows.length && !fold) return null;
  return (
    <div className="flex min-w-0 flex-col gap-2" data-testid="task-chat-turn-timeline" data-work-disclosure={fold ? "" : undefined}>
      {fold && !full && <ActivityDisclosureButton expanded={expanded} controls={controls} onToggle={() => {
        updateExpanded(!expanded);
        if (!expanded) history?.inspect(history.runId);
      }}>
        <CompletedActivityLabel icon={Terminal} label={label!} />
      </ActivityDisclosureButton>}
      <div id={controls} className="contents">
        {expanded && historyMessage && <div role="status" className="text-xs text-muted-foreground">{historyMessage}</div>}
        {groupImageResources(rows).map(row => fold && !expanded && isRunnerWorkRow(row) ? null : (
          <div key={row.id} className="min-w-0" data-testid="task-chat-turn-timeline-row"
            data-timeline-row-id={row.id} data-thread-anchor={row.id}>
            {(fold || inlineFragment) && row.kind === "activity_phase" ? <>
              {row.interstitial && <TaskChatMessageBody item={row.interstitial} testId="task-chat-phase-interstitial" />}
              {expanded && (!inlineFragment || row.items.length > 0) && <ol className="flex min-w-0 flex-col gap-1 pl-2" aria-label="Activity history">
                {lookupRows(row.items.flatMap(item => drawn.get(item.id) ?? [])).map(entry => entry.kind === "single"
                  ? <ExpandedActivity key={entry.item.id} item={entry.item} active={false}
                      showDetails={!full && single && (Boolean(callName(entry.item)) || activities.length === 1)} />
                  : <HistoryRows key={entry.items[0]!.id} rows={[entry]} live={() => false} />)}
              </ol>}
            </> : renderChild(row)}
          </div>
        ))}
      </div>
    </div>
  );
}
