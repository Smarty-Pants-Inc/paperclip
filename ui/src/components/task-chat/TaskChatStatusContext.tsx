import { createContext, useCallback, useContext, useLayoutEffect, useMemo, useRef, useState, type ReactNode, type RefObject } from "react";
import type { IssueQueuedCommentQueue } from "@paperclipai/shared";

/** Queue custody, not cached run status, determines whether a request is held. */
export function isRequestHeld(queue: Pick<IssueQueuedCommentQueue, "entries" | "executionWait"> | null | undefined, commentId?: string) {
  return Boolean(queue?.entries.length && queue.executionWait?.message.trim()
    && !["first_turn_pending", "interrupt_handoff"].includes(queue.executionWait.reason)
    && (!commentId || queue.entries.some(entry => entry.comment.id === commentId)));
}

export function statusSentences(text: string): string[] {
  const normalized = text.replace(/\s+/g, " ").trim();
  // Split at sentence boundaries without discarding dots inside filenames,
  // URLs, versions or decimal counts supplied by the server.
  return normalized ? normalized.split(/(?<=[.!?…])\s+/u) : [];
}

const TaskChatStatusContext = createContext({
  text: { top: "", footer: "" }, heldVisible: false, canRetry: undefined as boolean | undefined,
  report: (_place: "top" | "footer", _text: string) => {},
  reportHeld: (_owner: string, _visible: boolean) => {},
});

/** Each task owns its displayed status; no cross-task or transport state. */
export function TaskChatStatusProvider({ children, canRetry }: { children: ReactNode; canRetry: boolean }) {
  const [text, setText] = useState({ top: "", footer: "" });
  const [heldOwners, setHeldOwners] = useState<Record<string, boolean>>({});
  const heldVisible = Object.values(heldOwners).some(Boolean);
  const reportHeld = useCallback((owner: string, visible: boolean) => {
    setHeldOwners(current => Boolean(current[owner]) === visible ? current : { ...current, [owner]: visible });
  }, []);
  const report = useCallback((place: "top" | "footer", value: string) => {
    setText(current => current[place] === value ? current : { ...current, [place]: value });
  }, []);
  const value = useMemo(() => ({ text, heldVisible, canRetry, report, reportHeld }), [text, heldVisible, canRetry, report, reportHeld]);
  return <TaskChatStatusContext.Provider value={value}>{children}</TaskChatStatusContext.Provider>;
}

export const useTaskChatStatus = () => useContext(TaskChatStatusContext);

/** Observe only rendered status copy, never infer permission from its words. */
export function useReportTaskStatus(ref: RefObject<HTMLElement | null>, place: "top" | "footer", selector?: string) {
  const { report } = useTaskChatStatus();
  useLayoutEffect(() => {
    const nodes = selector ? [...(ref.current?.querySelectorAll(selector) ?? [])] : ref.current ? [ref.current] : [];
    const text = nodes.map(node => {
      const copy = node.cloneNode(true) as HTMLElement;
      copy.querySelectorAll('svg,.sr-only,[aria-hidden="true"],[hidden]').forEach(element => element.remove());
      copy.querySelectorAll('button').forEach(button => {
        if (/^(Retry|Retrying…|Retry delivery|Show details|Hide details)$/.test(button.textContent?.trim() ?? "")) button.remove();
      });
      copy.querySelectorAll('p,div,section,li,.block').forEach(block => { block.prepend(" "); block.append(" "); });
      return copy.textContent ?? "";
    }).join(" ").replace(/\s+/g, " ").trim();
    report(place, text);
  });
  useLayoutEffect(() => () => report(place, ""), [place, report]);
}

export function TaskStatusBoundary({ children }: { children: ReactNode }) {
  const ref = useRef<HTMLDivElement>(null);
  useReportTaskStatus(ref, "top");
  return <div ref={ref} className="contents">{children}</div>;
}
