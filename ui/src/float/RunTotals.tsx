import { createContext, useContext, useLayoutEffect, useRef, type ReactNode } from "react";
import type { ToolCallTotals } from "@paperclipai/shared/tool-call-totals";
import { isFloat } from "./float";
import "./live-activity.css";

/** What the tools of the run behind an answer did, or null where the page doesn't know it. */
export const RunTotals = createContext<(runId: string, answerId: string | undefined, answeredAtMs: number | null) => ToolCallTotals | null>(() => null);

/** The live activity that has just ended, and how high what goes with it was: the answer's totals take its place in the same moment. */
let ended: { runId: string; height: number; at: number } | null = null;
export const liveActivityEnded = (runId: string, height: number) => { ended = { runId, height, at: performance.now() }; };

export function formatTransferred(bytes: number): string {
  const kb = bytes / 1024;
  return kb < 1 ? `${bytes} bytes` : kb < 10 ? `${kb.toFixed(1)} KB` : kb < 1024 ? `${Math.round(kb)} KB` : `${(kb / 1024).toFixed(1)} MB`;
}

/** "Worked for", "Tools called", "Transferred": the same words in the same place while a turn works and when it's done. Each comes when there's something to say. */
export function Totals({ word = "Worked for", time, totals }: { word?: string; time: string | null; totals: ToolCallTotals | null }) {
  const parts: [string, string, string?][] = [];
  if (time) parts.push([word, time]);
  if (totals?.calls) parts.push(["Tools called", totals.calls.toLocaleString("en-US")]);
  if (totals?.bytes) parts.push(["Transferred", formatTransferred(totals.bytes), "What the tools sent back"]);
  return (
    <span className="fl-totals" data-many={parts.length > 1 || undefined} data-testid="live-activity-totals">
      {parts.map(([name, value, title]) => <span key={name} title={title}>{name} <b>{value}</b>{" "}</span>)}
    </span>
  );
}

/** Under a finished answer, in place of "Worked for 1m 22s": the same words with the two other totals. Without the Float look, `children` stays. */
export function FinishedTotals({ runId, answerId, at, duration, label, children }: {
  runId?: string | null; answerId?: string; at?: number | string | null; duration?: string | null; label: string; children: ReactNode;
}) {
  const totalsOf = useContext(RunTotals);
  const place = useRef<HTMLSpanElement>(null);
  useLayoutEffect(() => {
    if (!runId || ended?.runId !== runId || performance.now() - ended.at > 1_000 || window.matchMedia("(prefers-reduced-motion: reduce)").matches) return;
    const { height } = ended;
    ended = null;
    // What stood over the totals folds away above them.
    const footer = place.current?.closest<HTMLElement>('[data-testid="task-chat-answer-footer"]');
    footer?.animate([{ marginTop: `${height}px` }, { marginTop: "0px" }], { duration: 280, easing: "cubic-bezier(.2,.7,.2,1)" });
  }, [runId]);
  if (!isFloat() || !runId || !duration || !label.endsWith(duration)) return children;
  const answeredAtMs = at == null ? NaN : new Date(at).getTime();
  return <span ref={place}><Totals word={label.slice(0, -duration.length).trim()} time={duration}
    totals={totalsOf(runId, answerId, Number.isFinite(answeredAtMs) ? answeredAtMs : null)} /></span>;
}
