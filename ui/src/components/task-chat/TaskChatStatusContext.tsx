import { createContext, useCallback, useContext, useLayoutEffect, useId, useMemo, useRef, useState, type ReactNode } from "react";
import type { IssueQueuedCommentQueue } from "@paperclipai/shared";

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
  const owners = statusSentences(shown).map(statusSentenceKey).filter(Boolean);
  const result = statusSentences(source).map(sentence => {
    let remaining = sentence;
    for (const owner of owners) {
      const key = statusSentenceKey(remaining);
      if (owner.includes(key)) return "";
      // Some server messages join a saved-input sentence without punctuation.
      // Retain their unshared words rather than dropping the longer message.
      const start = key.indexOf(owner);
      if (start >= 0 && (!start || /\s/.test(key[start - 1])) &&
        (start + owner.length === key.length || /[\s.!?…]/u.test(key[start + owner.length]))) {
        remaining = (remaining.slice(0, start) + remaining.slice(start + owner.length).replace(/^[.!?…]+/u, ""))
          .replace(/\s+/g, " ").trim();
      }
    }
    return remaining;
  }).filter(Boolean).join(" ");
  return result === statusSentences(source).join(" ") ? source : result;
}

type Place = "top" | "footer";
const TaskStatusPlace = createContext<Place>("top");
export type TerminalNotice = { runId: string; content: ReactNode };
/** The thread elects once; the page slot and every thread presenter obey it. */
export const TaskTerminalNoticeElection = createContext<ReadonlyMap<string, "page" | "notice">>(new Map());
export const TaskTerminalNoticePage = createContext({
  candidate: null as TerminalNotice | null,
  target: null as HTMLDivElement | null,
  mount: (_target: HTMLDivElement | null) => {},
});
export function TaskTerminalNoticeSlot() {
  return <div ref={useContext(TaskTerminalNoticePage).mount} />;
}
export const TaskStatusNoticeRun = createContext<string | null>(null);
const TaskChatStatusContext = createContext({
  provided: false,
  text: { top: "", footer: "" }, heldVisible: false, canRetry: undefined as boolean | undefined,
  noticeRunIds: new Set<string>() as ReadonlySet<string>,
  report: (_place: Place, _owner: string, _text: string, _runId?: string | null) => {},
  reportHeld: (_owner: string, _visible: boolean) => {},
});

/** Each task owns source strings selected by its mounted status presenters. */
export function TaskChatStatusProvider({ children, canRetry, taskId, draftTaskId, terminalNotice = null }: {
  children: ReactNode; canRetry: boolean; taskId?: string; draftTaskId?: string; terminalNotice?: TerminalNotice | null;
}) {
  const [target, mount] = useState<HTMLDivElement | null>(null);
  const page = useMemo(() => ({ candidate: terminalNotice, target, mount }), [terminalNotice, target]);
  const [copies, setCopies] = useState<Record<string, { place: Place; text: string; runId?: string | null }>>({});
  const [heldOwners, setHeldOwners] = useState<Record<string, boolean>>({});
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
  const report = useCallback((place: Place, owner: string, text: string, runId?: string | null) => {
    setCopies(current => {
      if (current[owner]?.text === text && current[owner]?.place === place && current[owner]?.runId === runId || !text && !current[owner]) return current;
      const next = { ...current };
      if (text) next[owner] = { place, text, runId }; else delete next[owner];
      return next;
    });
  }, [reportEpoch]);
  const text = useMemo(() => ({
    top: Object.values(copies).filter(copy => copy.place === "top").map(copy => copy.text).join(" "),
    footer: Object.values(copies).filter(copy => copy.place === "footer").map(copy => copy.text).join(" "),
  }), [copies]);
  // Only mounted copy reports ownership; a projection that returned null has none.
  const noticeRunIds = useMemo(() => new Set(Object.values(copies).flatMap(copy => copy.runId ? [copy.runId] : [])), [copies]);
  const value = useMemo(() => ({ provided: true, text, heldVisible, canRetry, noticeRunIds, report, reportHeld }), [text, heldVisible, canRetry, noticeRunIds, report, reportHeld]);
  return <TaskChatStatusContext.Provider value={value}><TaskTerminalNoticePage.Provider value={page}>{children}</TaskTerminalNoticePage.Provider></TaskChatStatusContext.Provider>;
}

export const useTaskChatStatus = () => useContext(TaskChatStatusContext);

/** Change-keyed source reports; no DOM reads, cloning or streaming-render walk. */
export function useReportTaskStatus(text: string, place: Place, noticeRunId?: string | null) {
  const { report } = useTaskChatStatus();
  const owner = useId();
  const contextRunId = useContext(TaskStatusNoticeRun);
  const runId = noticeRunId ?? contextRunId;
  useLayoutEffect(() => { report(place, owner, text, runId); }, [text, place, owner, report, runId]);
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
