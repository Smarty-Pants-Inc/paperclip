import { useContext, useId, useMemo, type ReactNode } from "react";
import type { RunWorkMark } from "@/api/activity";
import { useNativeRunReasoning } from "@/components/transcript/useNativeRunReasoning";
import { useFinishedInlineReasoning } from "./reasoning-display";
import { TaskChatThinking } from "./TaskChatThinking";
import { Terminal } from "lucide-react";
import { ActivityDisclosureButton, CompletedActivityLabel, ExpandedActivity } from "./TaskChatRunnerActivityGroup";
import { TaskChatExpansionState, ToolDisplayContext, useTaskChatExpansion } from "./expansion-state";
import { TaskChatMessageBody } from "./TaskChatBubble";
import { taskChatAuthoredEventSeq } from "./TaskChatAnswerPlacement";
import { humanizeToolName } from "./tool-taxonomy";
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

function commandLabel(count: number, name?: string | null) {
  if (count === 1) return humanizeToolName(name);
  const number = ["", "", "two", "three", "four", "five"][count];
  return number ? `Ran ${number} commands` : "Ran commands";
}

export function compactWorkLabel(marks: readonly RunWorkMark[] | undefined, start = -Infinity, end = Infinity) {
  // A compaction divides the work; it is not work of its own.
  return workLabel(marks?.filter(mark => mark.kind !== "compaction" && Date.parse(mark.at) >= start && Date.parse(mark.at) < end));
}

function workLabel(work: readonly RunWorkMark[] | undefined) {
  if (!work?.length) return undefined;
  const tools = work.filter(mark => mark.kind === "tool");
  return tools.length ? commandLabel(tools.length, tools[0].name) : work.some(mark => mark.kind === "check") ? "Ran checks" : "Activity";
}

function spanAnchor(eventSeq: number | undefined, fallback: string) {
  return eventSeq === undefined ? fallback : `seq:${eventSeq}`;
}

type CompactWorkRow = { kind: "work"; id: string; atMs: number; eventSeq?: number; anchor: string; label: string }
  | (TaskChatThinkingItem & { atMs: number; eventSeq: number });

/** A mounted reply hydrates only its marked run; folded views never subscribe. */
export function useTaskChatCompactWork(history: TaskChatWorkHistory | undefined, completed: boolean) {
  const inline = useFinishedInlineReasoning();
  // Prose the run wrote between its steps cuts the work too, in either reasoning display.
  const proseBreaks = history?.proseBreaks;
  const compact = completed && (inline || proseBreaks) ? history?.compact : undefined;
  const reasoning = useNativeRunReasoning(inline ? compact?.source : undefined);
  return useMemo(() => {
    // Until the read has drawn a line, the ordinary disclosure stays: it still opens the full history.
    if (!compact || (!reasoning?.length && !proseBreaks)) return undefined;
    // Read reasoning lines replace the reasoning marks; without them, reasoning is still folded work.
    const marks = compact.marks.filter(mark => mark.kind !== "compaction" && (mark.kind !== "reasoning" || !reasoning?.length));
    const seqOf = (mark: RunWorkMark) => "eventSeq" in mark ? mark.eventSeq : undefined;
    const thoughts = (reasoning ?? []).map(({ text, ...position }) => ({
      ...position, kind: "thinking" as const, lines: text.split("\n"),
    }));
    // A cut sorts before work at its own instant: work stamped with the prose follows it.
    const cuts = (proseBreaks ?? []).map(atMs => ({ cut: true as const, atMs, eventSeq: Number.MIN_SAFE_INTEGER }));
    const ordered = [...marks.map(mark => ({ mark, atMs: Date.parse(mark.at), eventSeq: seqOf(mark) })), ...thoughts, ...cuts]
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
      const anchor = spanAnchor(seqOf(inspect), `time:${Date.parse(inspect.at)}`);
      rows.push({ id: `work:${anchor}`, kind: "work", atMs: Date.parse(first.at), eventSeq: seqOf(first), anchor, label });
      span = [];
    };
    for (const entry of ordered) {
      if ("mark" in entry) span.push(entry.mark);
      else if ("cut" in entry) flush();
      else { flush(); rows.push(entry); }
    }
    flush();
    return rows;
  }, [compact, reasoning, proseBreaks]);
}

export function TaskChatCompactWorkRow({ row, turnId, history, expanded, onExpandedChange }: {
  row: CompactWorkRow;
  turnId: string;
  history: TaskChatWorkHistory;
  /** The turn's own work state, when its loaded work must open where this span was opened. */
  expanded?: boolean;
  onExpandedChange?: (expanded: boolean) => void;
}) {
  return row.kind === "thinking" ? <TaskChatThinking item={row} inline active={false} />
    : <RunnerWorkFold turnId={`${turnId}:${row.id}`} expansionKey={`${turnId}:span:${row.anchor}`} openedWith={`${turnId}:work`}
      rows={[]} completed history={{ ...history, label: row.label }} renderChild={() => null}
      expanded={expanded} onExpandedChange={onExpandedChange} />;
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
  const localLabel = names.length ? commandLabel(names.length, names[0]) : checks ? "Ran checks"
    : phases.some(phase => (!inlineFragment && phase.interstitial) || phase.items.length) || rows.some(row => row.kind === "subagent_group") ? "Activity" : null;
  const label = history?.label ?? localLabel;
  const fold = completed && Boolean(label);
  const single = names.length === 1 || (!names.length && activities.length === 1);
  const historyMessage = history?.message;
  if (!rows.length && !fold) return null;
  return (
    <div className="flex min-w-0 flex-col gap-2" data-testid="task-chat-turn-timeline" data-work-disclosure={fold ? "" : undefined}>
      {fold && !full && <ActivityDisclosureButton expanded={expanded} controls={controls} onToggle={() => {
        updateExpanded(!expanded);
        if (!expanded) history?.inspect();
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
                {row.items.map(item => <ExpandedActivity key={item.id} item={item} active={false}
                  showDetails={!full && single && (Boolean(callName(item)) || activities.length === 1)} />)}
              </ol>}
            </> : renderChild(row)}
          </div>
        ))}
      </div>
    </div>
  );
}
