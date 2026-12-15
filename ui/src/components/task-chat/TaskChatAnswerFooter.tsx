import { createContext, useContext, useEffect, useId, useRef, useState, type ReactNode } from "react";
import { AlertCircle, ChevronDown } from "lucide-react";
import { MarkdownBody } from "@/components/MarkdownBody";
import { SystemNoticeMetadataSections } from "@/components/SystemNotice";
import { mapCommentMetadataToSystemNoticeSections } from "@/lib/system-notice-comment";
import { humanizeSystemNotice } from "@/lib/system-notice-humanizer";
import { useProviderLimitMessage } from "@/hooks/useProviderLimitMessage";
import { CoordinatorRelativeTime } from "@/components/coordinator/CoordinatorRelativeTime";
import { Link } from "@/lib/router";
import { TaskChatBubbleActions } from "./TaskChatBubbleActions";
import { TaskChatPlacedGroup, useTaskChatAnswerQuestions, useTaskChatRunItemPlacement } from "./TaskChatAnswerPlacement";
import type { TaskChatItem, TaskChatMarkerItem, TaskChatMessageItem } from "./task-chat-model";
import { formatAnswerDuration, taskChatAnswerElapsed } from "./answer-clock";
import { useTaskChatSessionRun } from "./TaskChatSessionLog";

export type TaskChatAnswerNotice = TaskChatMarkerItem | TaskChatMessageItem;

/** Rich recovery notices retain their own wording/actions, but have one owner. */
export const TaskChatAnswerNoticeContext = createContext<{ runId: string; content: ReactNode } | null>(null);
const FooterQuestion = createContext<string | undefined>(undefined);

/** The existing rendered question is a footer destination, not an answer rule. */
export function TaskChatAnswerFooterScope({ questionId, children }: { questionId?: string; children: ReactNode }) {
  return <FooterQuestion.Provider value={questionId}>{children}</FooterQuestion.Provider>;
}

export { formatAnswerDuration };

export function answerEndState({ duration, failed, cancelled, personStopped, waitingLabel }: {
  duration?: string | null; failed?: boolean; cancelled?: boolean; personStopped?: boolean; waitingLabel?: string | null;
}) {
  if (!failed && !cancelled && !personStopped && waitingLabel != null) return waitingLabel;
  const label = personStopped ? "Stopped" : cancelled ? "Run cancelled" : failed ? "Couldn't finish" : "Worked";
  return duration ? `${label} ${personStopped || cancelled || failed ? "after" : "for"} ${duration}` : label;
}

/** Authored reply/progress text is copyable; tools and reasoning are not prose. */
export function answerCopyText(items: readonly TaskChatItem[]): string {
  return items.flatMap(item => item.kind === "message" && item.author === "agent" ? [item.text]
    : item.kind === "activity_phase" ? [item.interstitial?.text ?? "", answerCopyText(item.items)] : [])
    .filter(text => text.trim()).join("\n\n");
}

/** A sealed answer or a recovery notice owns its complete ending line. */
export function TaskChatAnswerFooter({ runId, answerId, failed = false, cancelled, waiting = false, state, duration, at, timestamp, copyText = "", actions, notice, retry, placedWithAnswer = false }: {
  runId?: string | null;
  answerId?: string;
  failed?: boolean;
  cancelled?: boolean;
  waiting?: boolean;
  state: string;
  duration?: string | null;
  at?: number | string | null;
  timestamp?: ReactNode;
  copyText?: string;
  actions?: ReactNode;
  notice?: TaskChatAnswerNotice;
  retry?: ReactNode;
  placedWithAnswer?: boolean;
}) {
  // A pending question survives independently; it cannot repaint a failed run.
  if (failed && waiting && !cancelled) state = answerEndState({ failed, duration });
  waiting = waiting && !failed;
  const placeAt = useTaskChatRunItemPlacement(runId, true);
  const recordedAtMs = at == null ? undefined : typeof at === "number" ? at : Date.parse(at);
  const questionId = useContext(FooterQuestion);
  const answerQuestions = useTaskChatAnswerQuestions();
  const placement = placeAt(recordedAtMs) ?? (answerQuestions && questionId
    ? { questionId, atMs: recordedAtMs ?? Number.MAX_SAFE_INTEGER, runId: runId ?? undefined } : undefined);
  const ownedNotice = useContext(TaskChatAnswerNoticeContext);
  const override = failed && !waiting && ownedNotice && ownedNotice.runId === runId ? ownedNotice.content : undefined;
  const [open, setOpen] = useState(false);
  const detailsId = useId();
  const message = notice?.kind === "message" ? notice : undefined;
  const marker = notice?.kind === "marker" ? notice : undefined;
  const humanized = message ? humanizeSystemNotice({ body: message.text, presentation: message.presentation }) : undefined;
  const noticeLabel = marker?.label ?? humanized?.title;
  const label = useProviderLimitMessage(waiting ? state : noticeLabel && failed && duration ? `${noticeLabel} after ${duration}` : noticeLabel ?? state);
  const detail = useProviderLimitMessage(marker?.detail ?? message?.text ?? "", open);
  const sections = message ? mapCommentMetadataToSystemNoticeSections(message.metadata, { runAgentId: message.runAgentId }) : [];
  const expandable = Boolean(detail || sections.length || marker?.runHref || marker?.planHref);
  const recordedAt = at == null ? null : typeof at === "number" ? new Date(at).toISOString() : at;
  const wrap = failed || waiting;
  const failedTone = failed && (!cancelled || noticeLabel != null || override !== undefined);
  const errorTone = waiting && state === "Paused." || !waiting && (marker?.tone === "error" || humanized?.tone === "danger" || failedTone);
  const alertIcon = errorTone ? <AlertCircle className="mr-1 inline size-3 shrink-0 align-text-bottom text-destructive" aria-hidden="true" /> : null;
  const labelClass = wrap ? "min-w-0 whitespace-normal break-words" : "min-w-0 truncate";
  // No padding-only ending or detached time line while the seal/time is absent.
  if (!state || (!failed && !waiting && state === "Worked")) return null;
  const footer = <div className="w-full min-w-0 pt-2 [&_[data-variant=outline]]:text-foreground" data-testid="task-chat-answer-footer" data-answer-id={answerId}>
    <div className={`flex w-full min-w-0 flex-nowrap ${wrap ? "items-baseline" : "items-center"} justify-between gap-2${wrap ? "" : " whitespace-nowrap"} px-1 text-xs text-muted-foreground`} data-testid="task-chat-answer-footer-line">
      <div className={`flex min-w-0 flex-1 gap-2${wrap ? " items-baseline flex-wrap whitespace-normal" : " items-center"}${errorTone ? " text-destructive" : ""}`}>
        <>{override !== undefined ? <div className="min-w-0 flex-1" data-testid="task-chat-answer-end-state">{override}</div> : expandable ? <button type="button" className={`flex min-w-0 items-center gap-1 rounded-md hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring${wrap ? " text-left" : ""}`} onClick={() => setOpen(value => !value)} aria-expanded={open} aria-controls={detailsId} title={wrap ? undefined : label}>
          <span className={labelClass} data-testid="task-chat-answer-end-state">{alertIcon}{label}</span><ChevronDown className={`size-3 shrink-0${open ? " rotate-180" : ""}`} aria-hidden />
        </button> : <span className={labelClass} title={wrap ? undefined : label} data-testid="task-chat-answer-end-state">{alertIcon}{label}</span>}
        {override !== undefined && duration ? <span className="shrink-0" aria-label={`Run length: ${duration}`}>{duration}</span> : null}
        {override === undefined && retry ? <span className="shrink-0">{retry}</span> : null}</>
      </div>
      <div className="flex shrink-0 flex-nowrap items-center gap-1 whitespace-nowrap" data-testid="task-chat-answer-footer-actions">
        {recordedAt ? <CoordinatorRelativeTime value={recordedAt} /> : timestamp}
        {copyText.trim() ? actions ?? <TaskChatBubbleActions copyText={copyText} /> : null}
      </div>
    </div>
    {override === undefined && open && expandable ? <div id={detailsId} className="mt-1 rounded-lg border border-border bg-muted/25 px-3 py-2 text-sm" data-testid="task-chat-answer-details">
      {detail ? <MarkdownBody softBreaks linkIssueReferences>{detail}</MarkdownBody> : null}
      {sections.length ? <SystemNoticeMetadataSections sections={sections} tone={humanized?.tone ?? "neutral"} /> : null}
      {marker?.runHref ? <Link to={marker.runHref}>View run</Link> : null}
      {marker?.planHref ? <Link to={marker.planHref}>View saved plan</Link> : null}
    </div> : null}
  </div>;
  // The answer-order renderer owns prose and work independently. Use its
  // existing chronological boundary for this end-state only, never its identity.
  return placement && !placedWithAnswer ? <TaskChatPlacedGroup header={null} identity={null}
    parts={[{ key: "answer-footer", placement, identity: false, content: footer }]} /> : footer;
}

export type TaskChatRunClock = { startedAtMs: number; finishedAtMs: number | null };

/** How long a finished answer's footer waits for its saved copy before it uses the native completion. */
export const SAVED_ANSWER_WAIT_MS = 2_000;

// Answers whose saved copy came late on this screen keep the native end they showed, through the
// copy's arrival and the run's settling, until the page reloads. Keyed by run and answer id; the
// footer that showed it carries the entry to the saved copy's id when that copy arrives.
const lateSaveEnds = new Map<string, number>();
const LATE_SAVE_ENDS_MAX = 200;

/** The saved/native final's own seal, never the newest answer in its run. */
export function TaskChatSealedAnswerFooter({ answer, runId, startedAtMs, runClock, endingOwnedByRun = false, awaitingSave = false }: {
  answer: TaskChatMessageItem;
  runId?: string | null;
  startedAtMs: number | null;
  runClock?: TaskChatRunClock;
  endingOwnedByRun?: boolean;
  /** Its saved copy, whose time every view uses, has not arrived yet. */
  awaitingSave?: boolean;
}) {
  // A drawn answer shows its final state at once: "Worked for N" from
  // the run's start to this answer's own end. Saving after the answer is not
  // work the person waits for, so the run's later finish never changes it, and
  // a missing terminal event cannot leave a working label under the answer.
  const currentRunId = useTaskChatSessionRun();
  // The wait for the saved copy is bounded: a late save (and a late run end) must never leave a
  // finished answer without its ending. Past the bound the native completion ends the clock, and
  // this screen keeps that number when the copy lands later; a reload reads the saved time.
  const ownEnd = answer.completedAtMs ?? (answer.createdAtIso ? Date.parse(answer.createdAtIso) : undefined);
  const lateSaveKey = runId ? `${runId}:${answer.id}` : null;
  const [, setLateSave] = useState(0);
  const shownLateSave = useRef<{ key: string; end: number } | null>(null);
  if (lateSaveKey && shownLateSave.current && shownLateSave.current.key !== lateSaveKey && !lateSaveEnds.has(lateSaveKey)) {
    lateSaveEnds.set(lateSaveKey, shownLateSave.current.end);
  }
  const lateSaveEnd = lateSaveKey ? lateSaveEnds.get(lateSaveKey) : undefined;
  shownLateSave.current = lateSaveKey && lateSaveEnd != null ? { key: lateSaveKey, end: lateSaveEnd } : null;
  useEffect(() => {
    if (!awaitingSave || !lateSaveKey || lateSaveEnd != null || ownEnd == null || !Number.isFinite(ownEnd)) return;
    const timer = window.setTimeout(() => {
      console.warn("[task-chat] saved answer copy not received in time; using its native completion", { runId, answerId: answer.id });
      if (lateSaveEnds.size >= LATE_SAVE_ENDS_MAX) lateSaveEnds.delete(lateSaveEnds.keys().next().value!);
      lateSaveEnds.set(lateSaveKey, ownEnd);
      setLateSave(value => value + 1);
    }, Math.max(0, ownEnd + SAVED_ANSWER_WAIT_MS - Date.now()));
    return () => window.clearTimeout(timer);
  }, [awaitingSave, lateSaveKey, lateSaveEnd, ownEnd, runId, answer.id]);
  const end = lateSaveEnd ?? (awaitingSave ? undefined : ownEnd);
  const duration = end == null ? null
    : formatAnswerDuration(taskChatAnswerElapsed({ startedAtMs: runClock?.startedAtMs ?? startedAtMs, finishedAtMs: end }));
  const sealed = end != null && Number.isFinite(end) && duration != null;
  return <div className="task-chat-answer-footer-slot" data-testid="task-chat-answer-footer-slot"
    data-status-pending={!sealed && currentRunId === runId || undefined}>
    {sealed && !endingOwnedByRun ? <TaskChatAnswerFooter key={answer.id} answerId={answer.id} runId={runId}
      placedWithAnswer state={answerEndState({ duration })} duration={duration}
      at={end} timestamp={answer.timestamp} copyText={answer.text} /> : null}
  </div>;
}
