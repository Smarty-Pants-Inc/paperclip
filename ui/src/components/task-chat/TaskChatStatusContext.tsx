import { createContext, useCallback, useContext, useLayoutEffect, useId, useMemo, useRef, useState, type ReactNode } from "react";
import type { IssueQueuedCommentQueue, IssueScheduledRetry, TaskInterruptionPresentation } from "@paperclipai/shared";
import { isContinuationWait } from "@/lib/run-wait-label";
import { isTerminalRunStatus } from "@/lib/heartbeat-run-cache";

/** Queue custody, not cached run status, determines whether a request is held. */
export function isRequestHeld(queue: Pick<IssueQueuedCommentQueue, "entries" | "executionWait"> | null | undefined, commentId?: string) {
  return Boolean(queue?.entries.length && queue.executionWait?.message.trim()
    && !["first_turn_pending", "interrupt_handoff"].includes(queue.executionWait.reason)
    && (!commentId || queue.entries.some(entry => entry.comment.id === commentId)));
}

export function statusSentences(text: string): string[] {
  const normalized = text.replace(/\s+/g, " ").trim();
  // Preserve dots inside filenames, URLs, versions and decimal counts.
  return normalized ? normalized.split(/(?<=[.!?…])\s+/u) : [];
}

/** An instruction belongs only beside an enabled action for this viewer.
 * Keep the server's cause and any non-instruction clauses verbatim. */
export function retryInstructionText(text: string, enabled: boolean) {
  if (enabled) return text;
  const retryInstruction = /\bretry\s+to\b|\b(?:press|click|choose|select|then)\s+retry\b/i;
  return statusSentences(text).flatMap(sentence => retryInstruction.test(sentence) ? sentence.split(/(?<=;)\s*/u) : [sentence]).map(part => {
    const instruction = retryInstruction.exec(part);
    if (!instruction) return part;
    const fact = part.slice(0, instruction.index)
      .replace(/(?:,?\s*\b(?:or|and|alternatively))?[,\s]*$/iu, "").trim();
    return fact ? /[.!?…]$/u.test(fact) ? fact : `${fact}.` : "";
  }).filter(Boolean).join(" ").trim();
}

export function statusSentenceKey(text: string) {
  return text.replace(/\s+/g, " ").trim().replace(/\p{P}+$/u, "").toLowerCase();
}

/** Only source copy is compared. This never decides capabilities or state. */
export function unshownStatusText(source: string, shown: string) {
  if (!shown.trim()) return source;
  // A server hold can append the saved-message receipt without punctuation.
  // Compare whole facts, never a phrase inside a longer explanation.
  const facts = (text: string) => statusSentences(text).flatMap(sentence => sentence.split(/\s+(?=Your message is saved\.$)/u));
  const owners = new Set(facts(shown).map(statusSentenceKey).filter(Boolean));
  const sentences = facts(source);
  const remaining = sentences.filter(sentence => !owners.has(statusSentenceKey(sentence)));
  return remaining.length === sentences.length ? source : remaining.join(" ");
}

type Place = "top" | "footer";
const TaskStatusPlace = createContext<Place>("top");
// Undefined outside a task thread; null when the thread has ruled out a continuation.
const ContinuationOwner = createContext<string | null | undefined>(undefined);
const ReportContinuation = createContext((_runId: string | null | undefined) => {});

/** Only the thread sees the full run chain and the viewer's receipts. Without it,
 * let the composer strip name a continuation supported by the compact read. */
export function useContinuationPlacement(
  runId: string | null | undefined,
  scheduled?: IssueScheduledRetry | null,
  interruption?: TaskInterruptionPresentation | null,
) {
  const owner = useContext(ContinuationOwner);
  if (!runId) return null;
  if (owner === runId) return "thread";
  if (scheduled?.runId !== runId) return null;
  const observed = interruption?.observedRunId === runId ? interruption : null;
  const parent = scheduled.retryOfRunId && interruption?.observedRunId === scheduled.retryOfRunId ? interruption : null;
  // A pause can replace the system wait with a user-owned Resume before the schedule clears.
  if (observed?.userAction === "resume" || observed?.observedRunPersonStopped || parent?.observedRunPersonStopped) {
    return isContinuationWait(scheduled, parent?.observedRunStatus) ? "hidden" : null;
  }
  if (owner !== undefined || !isContinuationWait(scheduled, parent?.observedRunStatus, observed)) return null;
  return isTerminalRunStatus(observed?.observedRunStatus) ? "hidden" : "strip";
}

export function useReportContinuation(runId: string | null) {
  const report = useContext(ReportContinuation);
  useLayoutEffect(() => {
    report(runId);
    return () => report(undefined);
  }, [report, runId]);
}

const TaskChatStatusContext = createContext({
  text: { top: "", footer: "" }, heldVisible: false, canRetry: undefined as boolean | undefined,
  report: (_place: Place, _owner: string, _text: string) => {},
  reportHeld: (_owner: string, _visible: boolean) => {},
});

/** Each task owns source strings selected by its mounted status presenters. */
export function TaskChatStatusProvider({ children, canRetry, taskId, draftTaskId }: {
  children: ReactNode; canRetry: boolean; taskId?: string; draftTaskId?: string;
}) {
  const [copies, setCopies] = useState<Record<string, { place: Place; text: string }>>({});
  const [heldOwners, setHeldOwners] = useState<Record<string, boolean>>({});
  const [continuation, setContinuation] = useState<string | null>();
  const previousTaskId = useRef(taskId);
  const [reportEpoch, setReportEpoch] = useState(0);
  useLayoutEffect(() => {
    const previous = previousTaskId.current;
    previousTaskId.current = taskId;
    // Persisting a draft gives this same chat an id, not a new surface.
    if (previous === taskId || previous === draftTaskId) return;
    setCopies({});
    setHeldOwners({});
    // Mounted presenters report again after the in-place reset.
    setReportEpoch(epoch => epoch + 1);
  }, [taskId, draftTaskId]);
  const heldVisible = Object.values(heldOwners).some(Boolean);
  const reportHeld = useCallback((owner: string, visible: boolean) => {
    setHeldOwners(current => Boolean(current[owner]) === visible ? current : { ...current, [owner]: visible });
  }, [reportEpoch]);
  const report = useCallback((place: Place, owner: string, text: string) => {
    setCopies(current => {
      if (current[owner]?.text === text && current[owner]?.place === place || !text && !current[owner]) return current;
      const next = { ...current };
      if (text) next[owner] = { place, text }; else delete next[owner];
      return next;
    });
  }, [reportEpoch]);
  const text = useMemo(() => ({
    top: Object.values(copies).filter(copy => copy.place === "top").map(copy => copy.text).join(" "),
    footer: Object.values(copies).filter(copy => copy.place === "footer").map(copy => copy.text).join(" "),
  }), [copies]);
  const value = useMemo(() => ({ text, heldVisible, canRetry, report, reportHeld }), [text, heldVisible, canRetry, report, reportHeld]);
  return <TaskChatStatusContext.Provider value={value}>
    <ReportContinuation.Provider value={setContinuation}>
      <ContinuationOwner.Provider value={continuation}>{children}</ContinuationOwner.Provider>
    </ReportContinuation.Provider>
  </TaskChatStatusContext.Provider>;
}

export const useTaskChatStatus = () => useContext(TaskChatStatusContext);

/** Change-keyed source reports; no DOM reads, cloning or streaming-render walk. */
export function useReportTaskStatus(text: string, place: Place) {
  const { report } = useTaskChatStatus();
  const owner = useId();
  useLayoutEffect(() => { report(place, owner, text); }, [text, place, owner, report]);
  useLayoutEffect(() => () => report(place, owner, ""), [place, owner, report]);
}

export function TaskStatusCopy({ text, children }: { text: string; children: ReactNode }) {
  const place = useContext(TaskStatusPlace);
  useReportTaskStatus(text, place);
  return children;
}

export function TaskStatusBoundary({ children, text, place = "top" }: { children: ReactNode; text?: string; place?: Place }) {
  return <TaskStatusPlace.Provider value={place}>{text === undefined ? children : <TaskStatusCopy text={text}>{children}</TaskStatusCopy>}</TaskStatusPlace.Provider>;
}
