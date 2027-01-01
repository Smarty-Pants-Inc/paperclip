import { TaskChatCompactWorkRow, TaskChatRunnerTimeline, useTaskChatCompactWork } from "./TaskChatRunnerTimeline";
import { useTaskChatExpansion } from "./expansion-state";
import { groupImageResources } from "./image-resources";
import { RunnerReasoningDisplay } from "./reasoning-display";
import { useState, type ReactNode } from "react";
import { useAgentChatRead } from "@/hooks/useAgentChatRead";
import { cn } from "@/lib/utils";
import { TaskChatRunHealthBanner } from "./TaskChatRunHealthBanner";
import { useStreamlinedTaskChatPresentation } from "./presentation-mode";
import { Check, ChevronRight, X } from "lucide-react";
import type {
  TaskChatTurnItem,
  TaskChatTurnChildItem,
} from "./task-chat-model";
import { TaskChatStatusPill } from "./TaskChatStatusPill";
import { TaskChatAgentIdentity, TaskChatMessageBody } from "./TaskChatBubble";
import { useReportTaskStatus } from "./TaskChatStatusContext";
import { TaskChatAnswerFooter, answerEndState, answerCopyText } from "./TaskChatAnswerFooter";
import { TaskChatRunStatusScope, taskChatRunHasContent, useTaskChatSessionRun } from "./TaskChatSessionLog";

interface TaskChatTurnProps {
  item: TaskChatTurnItem;
  renderChild: (child: TaskChatTurnChildItem) => ReactNode;
  /**
   * When the settled turn is attached to its reply bubble (round 9), the
   * bubble's timestamp leads the summary line — "2:34 PM · ✓ Worked · 38s" —
   * always visible, in the slot the hover-only timestamp used to occupy.
   */
  timestampPrefix?: string;
  /**
   * Content rendered on the header row (PAP-413: the copy/👍/👎 action
   * cluster). The inspection caret and timestamp stay left; actions sit at the
   * stable right edge, outside the expandable fold.
   */
  leading?: ReactNode;
  hideFooter?: boolean;
  hideHeader?: boolean;
  footerRetry?: ReactNode;
}

/** Metric segments after the label: "38s · 3 tools · +34 −3 · 12.3k tokens". */
export function turnSummaryMetrics(
  summary: TaskChatTurnItem["summary"],
): string {
  const parts: string[] = [];
  if (summary.durationLabel) parts.push(summary.durationLabel);
  if (summary.toolCount > 0)
    parts.push(
      `${summary.toolCount} tool${summary.toolCount === 1 ? "" : "s"}`,
    );
  if (summary.added > 0 || summary.removed > 0)
    parts.push(`+${summary.added} −${summary.removed}`);
  if (summary.tokensLabel) parts.push(summary.tokensLabel);
  return parts.join(" · ");
}

/** "✓ Worked · 38s · 3 tools · +34 −3 · 12.3k tokens" (parts omitted when unknown). */
export function turnSummaryText(summary: TaskChatTurnItem["summary"]): string {
  const metrics = turnSummaryMetrics(summary);
  const label = answerEndState(summary);
  return metrics ? `${label} · ${metrics}` : label;
}

/**
 * One agent turn's activity behind a single expandable header row. Paperclip
 * Runner turns opt into the chronological-timeline branch below instead.
 *
 * While the turn is live and carries `liveStatus`, that status line (whimsy or
 * taxonomy gerund + elapsed + tokens) IS the turn: one parent row, collapsed
 * by default, owning all activity (PAP-354). Expanding nests the chronological
 * tool/thinking history underneath — each row keeping its own expand — and new
 * rows append live while open. On settle the header morphs in place into the
 * "✓ Worked · …" summary, preserving the expand state, so the running line
 * reads as being replaced by the summary in the same slot.
 *
 * Both directions of the fold reuse the .tc-turn-fold grid-rows motion
 * (--motion-turn-fold, zeroed under prefers-reduced-motion). The fold class
 * only transitions on state CHANGE, so first paint in the folded state (e.g. a
 * turn that loads already settled) never animates. A live turn without
 * `liveStatus` (harness fixtures) renders its children expanded with no header
 * and folds when it settles.
 */
export function TaskChatTurn(props: TaskChatTurnProps) {
  // Turn ids retain their originating run, including steered segments.
  return <TaskChatRunStatusScope runId={props.item.id.split(":turn")[0]}>
    <TaskChatTurnContent {...props} />
  </TaskChatRunStatusScope>;
}

function SavedWork({ item, completed }: { item: TaskChatTurnItem; completed: boolean }) {
  const rows = useTaskChatCompactWork(item.workHistory, item.settled && completed);
  // Inspection replaces this shell with a runner turn. Both read the turn's open state.
  const [expanded, onExpandedChange] = useTaskChatExpansion(`${item.id}:work`, false);
  const history = item.workHistory;
  if (!history) return null;
  if (!rows) return history.label ? <TaskChatRunnerTimeline turnId={item.id} rows={[]} completed={completed}
    history={history} renderChild={() => null} /> : null;
  return rows.length ? <div className="flex min-w-0 flex-col gap-2">
    {rows.map(row => <TaskChatCompactWorkRow key={row.id} row={row} turnId={item.id} history={history}
      expanded={item.summary.failed || row.kind === "work" && row.notes ? expanded : undefined} onExpandedChange={onExpandedChange} />)}
  </div> : null;
}

function TaskChatTurnContent({
  item,
  renderChild,
  timestampPrefix,
  leading,
  hideFooter = false,
  hideHeader = false,
  footerRetry,
}: TaskChatTurnProps) {
  const streamlined = useStreamlinedTaskChatPresentation();
  const currentRunId = useTaskChatSessionRun();
  const dockRunId = item.summary.failed || item.summary.personStopped ? null : currentRunId;
  const hasContent = taskChatRunHasContent(item.items) || Boolean(item.finalResponse?.text.trim()) || item.hasSavedReply ||
    Boolean(item.workHistory);
  const readRef = useAgentChatRead(item.finalResponse?.id ?? "", item.finalResponse?.createdAtIso,
    Boolean(item.standaloneHeader && item.finalResponse?.author === "agent" && !item.finalResponse.optimistic));
  const settledLabel = answerEndState(item.summary);
  const parentRow = !item.settled && item.liveStatus != null;
  const summaryCopy = item.standaloneHeader
    ? item.historical ? item.agentName ?? "" : `${item.agentName ?? ""}. ${item.continuedAfterSteering ? "Continued after steering · " : ""}${item.summary.durationLabel
      ? `${settledLabel} ${item.summary.failed ? "after" : "for"} ${item.summary.durationLabel}` : settledLabel}`
    : item.settled && (!item.historical || item.items.length > 0)
      ? item.historical ? "Activity" : turnSummaryText(item.summary) : "";
  useReportTaskStatus(summaryCopy, "footer");
  // Keep chronological phases and one ending; legacy turns keep the run-wide fold below.
  if (item.standaloneHeader) {
    const completed = Boolean(item.finalResponse || item.hasSavedReply) && !item.summary.failed;
    const continuation = Boolean(item.finalResponse?.fastReplyText);
    const answer = item.finalResponse ? (
      <div ref={readRef} className="w-full" data-testid="task-chat-final-response">
        <TaskChatMessageBody item={item.finalResponse} />
      </div>
    ) : null;
    return (
      <RunnerReasoningDisplay><div
        data-testid="task-chat-turn"
        data-settled={item.settled ? "true" : "false"}
      >
        {!hideHeader && !continuation && (item.agentName || !item.historical) && hasContent ? <div
          className="flex min-h-8 w-full min-w-0 items-center gap-2 pb-1 pt-1.5 text-sm text-muted-foreground"
          data-testid="task-chat-turn-summary"
          data-turn-position="identity"
        >
          {item.agentName ? (
            <TaskChatAgentIdentity
              agentName={item.agentName}
              agentIcon={item.agentIcon} agent={item.agent}
            />
          ) : null}
        </div> : null}
        <TaskChatRunHealthBanner failures={item.mcpStartupFailures ?? []} />
        {continuation && answer}
        {item.workHistory && <SavedWork item={item} completed={completed || (item.settled && item.summary.failed === true) || item.workOnly === true} />}
        {(continuation || hideHeader) && !item.workHistory ? (
          <TaskChatRunnerTimeline turnId={item.id} rows={item.items} completed={completed} renderChild={renderChild} />
        ) : item.items.length > 0 ? (
          <div
            className="flex min-w-0 flex-col gap-2 py-1"
            data-testid="task-chat-turn-timeline"
          >
            {groupImageResources(item.items).map((child) => (
              <div
                className="min-w-0"
                key={child.id}
                data-testid="task-chat-turn-timeline-row"
                data-timeline-row-id={child.id}
                data-thread-anchor={child.id}
              >
                {renderChild(child)}
              </div>
            ))}
          </div>
        ) : null}
        {!continuation && answer}
        {item.settled && !hideFooter && (!item.workOnly || (item.footerNotice?.kind === "message" && Boolean(item.footerNotice.endStateRunId))) && (item.finalResponse || item.summary.failed || item.summary.personStopped || item.waitingLabel || item.footerNotice) ? <TaskChatAnswerFooter runId={item.id.split(":turn")[0]} failed={item.summary.failed && !item.summary.personStopped} cancelled={item.summary.cancelled} waiting={Boolean(item.waitingLabel)}
          duration={item.summary.durationLabel}
          state={answerEndState({ ...item.summary, duration: item.summary.durationLabel, waitingLabel: item.waitingLabel })}
          endPending={item.finalResponse?.nativeEndPending}
          at={item.finishedAtMs ?? item.finalResponse?.createdAtIso ?? item.finalResponse?.atMs}
          timestamp={timestampPrefix ?? item.finalResponse?.timestamp} copyText={item.finalResponse?.text || answerCopyText(item.items)}
          actions={leading} notice={item.footerNotice} retry={footerRetry} /> : null}
      </div></RunnerReasoningDisplay>
    );
  }
  const persistentItems = item.settled
    ? item.items.filter(
        (child) =>
          child.kind === "protocol" && child.surface === "runtime_request",
      )
    : [];
  const persistentItemIds = new Set(persistentItems.map((child) => child.id));
  const foldedItems =
    persistentItems.length > 0
      ? item.items.filter((child) => !persistentItemIds.has(child.id))
      : item.items;
  // Parent-row live turns and settled turns start as their one-line header;
  // only the headerless legacy live turn starts expanded.
  const [open, setOpen] = useState(
    () => !item.settled && item.liveStatus == null,
  );
  // Historical folds can contain thousands of tool/reasoning rows. Mount them
  // on first inspection, then retain them for closing motion and child state.
  const [historyMounted, setHistoryMounted] = useState(open);
  if (open && !historyMounted) setHistoryMounted(true);
  const [prevSettled, setPrevSettled] = useState(item.settled);
  const [wasParentRow, setWasParentRow] = useState(parentRow);

  // Render-adjusted state (not effects) so transitions land in the same
  // commit — no flash of the wrong fold state.
  if (parentRow && !wasParentRow) setWasParentRow(true);
  // Live → settled while mounted: a parent-row turn keeps its expand state
  // (the header morphs in place); a headerless expanded turn folds (animated
  // via CSS unless reduced motion).
  if (item.settled !== prevSettled) {
    setPrevSettled(item.settled);
    if (item.settled && !wasParentRow) setOpen(false);
  }

  const expandable = foldedItems.length > 0;
  const folded = !dockRunId && (item.settled || parentRow) && !open;
  const SummaryIcon = item.summary.failed ? X : Check;

  const showSettledHeader = item.settled && !dockRunId && (!item.historical || expandable);
  const header = showSettledHeader ? (
    <button
      type="button"
      onClick={() => setOpen((o) => !o)}
      aria-expanded={open}
      className={cn(
        "group flex w-full items-center gap-2 px-1 text-muted-foreground transition-colors hover:text-foreground",
        item.standaloneHeader
          ? "border-b border-border/70 py-2 text-sm"
          : "py-0.5 text-xs",
        streamlined && "min-w-0",
      )}
      data-testid="task-chat-turn-summary"
    >
      {timestampPrefix ? (
        <>
          <span className="text-(length:--text-micro)">{timestampPrefix}</span>
          <span aria-hidden className="text-(length:--text-micro)">
            ·
          </span>
        </>
      ) : null}
      {!item.standaloneHeader && !item.historical ? (
        <SummaryIcon className="h-3.5 w-3.5 shrink-0" />
      ) : null}
      <span>
        {item.historical ? "Activity" : item.standaloneHeader && item.summary.durationLabel
          ? `${settledLabel} ${item.summary.failed ? "after" : "for"} ${item.summary.durationLabel}`
          : settledLabel}
      </span>
      {!item.standaloneHeader && turnSummaryMetrics(item.summary) ? (
        // Time/tools/tokens is demoted, not deleted (PAP-502): it stays in the
        // DOM (and the accessible tree) but fades in only on hover/focus so the
        // settled line reads as "2:34 PM · ✓ Worked" at rest. Revealed too when
        // the fold is open, so the metrics don't vanish while you read below.
        <span
          className="tc-turn-metrics"
          data-visible={open ? "true" : "false"}
        >
          <span className="min-w-0 overflow-hidden whitespace-nowrap font-mono text-(length:--text-micro)">
            {turnSummaryMetrics(item.summary)}
          </span>
        </span>
      ) : null}
      <ChevronRight
        className={cn(
          "h-3 w-3 shrink-0 transition-transform",
          item.standaloneHeader && "ml-auto",
          open ? "rotate-90" : null,
        )}
        aria-hidden
      />
    </button>
  ) : parentRow ? (
    // The pill renders the expand button itself, wrapped around only the
    // gerund status line — the interstitial row above stays outside the
    // hover/click target (PAP-376). Without activity there is no
    // chevron/button.
    <TaskChatStatusPill
      item={item.liveStatus!}
      chevronOpen={expandable ? open : undefined}
      onToggle={expandable ? () => setOpen((o) => !o) : undefined}
    />
  ) : null;

  return (
    <div
      data-testid="task-chat-turn"
      data-settled={item.settled ? "true" : "false"}
    >
      {leading ? (
        streamlined ? (
          <div className="flex w-full items-center justify-between gap-2">
            <div className="min-w-0">{header}</div>
            <div className="shrink-0">{leading}</div>
          </div>
        ) : (
          <div className="flex items-center gap-1">
            {leading}
            {header}
          </div>
        )
      ) : (
        header
      )}
      <TaskChatRunHealthBanner failures={item.mcpStartupFailures ?? []} />
      <div
        className="tc-turn-fold"
        data-folded={folded ? "true" : "false"}
        aria-hidden={folded}
      >
        <div>
          <div className="flex flex-col gap-2 pt-1">
            {historyMounted && groupImageResources(foldedItems).map((child) => (
              <div key={child.id}>{renderChild(child)}</div>
            ))}
          </div>
        </div>
      </div>
      {persistentItems.length > 0 ? (
        <div
          className="flex flex-col gap-2 pt-2"
          data-testid="task-chat-turn-persistent-history"
        >
          {persistentItems.map((child) => (
            <div key={child.id}>{renderChild(child)}</div>
          ))}
        </div>
      ) : null}
    </div>
  );
}
