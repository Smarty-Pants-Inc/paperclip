import { AlertCircle } from "lucide-react";
import { createContext, useContext, useEffect, useLayoutEffect, useRef, useState } from "react";
import { cn } from "@/lib/utils";
import { WAIT_BEFORE_WRITING, type StopCard } from "@/lib/stop-card-17.fork";
import { Button } from "./ui/button";

/** Fork, build 17 only: the card of stop-card-17.fork.ts, in the shape of the page's own. */
export function StopCard17({ card, compact, className, canRetry, retryDisabled, onRetry }: { card: StopCard; compact?: boolean; className?: string; canRetry: boolean; retryDisabled: boolean; onRetry: () => void }) {
  return <div className={cn(!compact && "pt-4", className)}>
    <div role="status" aria-label="Task status" className={compact ? "flex min-w-0 flex-wrap items-center gap-2 text-xs text-destructive"
      : "flex items-center gap-3 rounded-lg bg-destructive/10 p-4 text-sm text-foreground"}>
      <AlertCircle className={compact ? "size-3 shrink-0 text-destructive" : "size-5 shrink-0 text-destructive"} aria-hidden="true" />
      <span className="min-w-0 flex-1">{card.words}</span>
      {card.kind === "retry" && canRetry && <Button variant="outline" size={compact ? "xs" : "sm"} className="shrink-0" disabled={retryDisabled || card.notYet} onClick={onRetry} data-testid="task-execution-retry">Retry</Button>}
    </div>
  </div>;
}

/** The page tells the message box, further down, which of these cards the task has now. */
export const StopCardOfTask17 = createContext<{ taskId: string; kind: StopCard["kind"] | null }>({ taskId: "", kind: null });

/** Directly above the message box: at once, long enough to be read, and then only while it is true. Another card ends it at once. */
export function WaitBeforeWriting17() {
  const { taskId, kind } = useContext(StopCardOfTask17);
  return kind && kind !== "wait" ? null : <Wait key={taskId} now={kind === "wait"} />;
}

export const READING_TIME_MS = 4_000;
function Wait({ now }: { now: boolean }) {
  const [reading, setReading] = useState(false), timer = useRef<ReturnType<typeof setTimeout> | null>(null);
  useLayoutEffect(() => {
    if (!now || timer.current) return;
    setReading(true);
    timer.current = setTimeout(() => { timer.current = null; setReading(false); }, READING_TIME_MS);
  }, [now]);
  useEffect(() => () => { if (timer.current) clearTimeout(timer.current); timer.current = null; }, []);
  return now || reading ? <p role="status" data-testid="wait-before-writing" className="mx-1 mb-2 flex items-center gap-2 rounded-lg border border-border bg-muted px-3 py-2 text-sm font-medium text-foreground">
    <AlertCircle className="size-4 shrink-0" aria-hidden="true" />{WAIT_BEFORE_WRITING}
  </p> : null;
}
