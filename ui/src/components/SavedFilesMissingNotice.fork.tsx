import { useId, useState } from "react";
import type { TaskInterruptionPresentation } from "@paperclipai/shared";
import { AlertCircle } from "lucide-react";
import { cn } from "../lib/utils";
import { TaskStatusCopy } from "./task-chat/TaskChatStatusContext";
import { formatTaskChatTimestamp } from "./task-chat/task-chat-adapter";
import { Button } from "./ui/button";

/** The task's saved files are missing. Two ways on, each named for what it does: only the second one gives the files up. */
export function SavedFilesMissingNotice({ missing, canRetry, warning, disabled, pending, takingLonger, onRetry, onGoOnWithout, compact, className }: {
  missing: NonNullable<TaskInterruptionPresentation["savedFilesMissing"]>;
  canRetry: boolean;
  warning?: string;
  /** Drawn but not enabled: the page still reads whether this run's Retry is current. */
  disabled: boolean;
  pending: boolean;
  takingLonger: boolean;
  onRetry: () => void;
  onGoOnWithout?: () => void;
  compact: boolean;
  className?: string;
}) {
  const [pressed, setPressed] = useState<"again" | "without" | null>(null);
  const lostId = useId();
  const waits = pending && !takingLonger;
  // Without the time a second look in vain would leave the page as it was, and the person would press in circles.
  const lookedAt = formatTaskChatTimestamp(missing.lookedAgainAt), still = missing.lookedAgainAt ? `Still not found${lookedAt ? `. Last looked at ${lookedAt}` : ""}.` : "";
  const slow = takingLonger ? "Taking longer than usual…" : "";
  const button = { type: "button", variant: "outline", size: "sm", disabled: disabled || waits, className: "text-foreground max-sm:h-11 max-sm:w-full" } as const;
  return <TaskStatusCopy text={[`${missing.title}.`, still, missing.message, slow].filter(Boolean).join(" ")}>
    <div className={cn(!compact && "pt-4", className)}>
      <div className="flex items-start gap-3 rounded-lg bg-destructive/10 p-4 text-sm text-foreground" data-testid="task-saved-files-missing">
        <AlertCircle className="size-5 shrink-0 text-destructive" aria-hidden="true" />
        <div className="min-w-0 flex-1">
          <div role="status" aria-label="Task status">
            <p className="font-medium">{missing.title}</p>
            {still ? <p>{still}</p> : null}
            <p className="break-words">{missing.message}</p>
            {slow ? <p className="text-muted-foreground">{slow}</p> : null}
          </div>
          {canRetry ? <div className="mt-3 flex flex-col items-start gap-3">
            {warning && <p data-testid="retry-conversation">{warning}</p>}
            <Button {...button} data-testid="task-execution-retry" onClick={() => { setPressed("again"); onRetry(); }}>
              {waits && pressed === "again" ? "Trying…" : "Try again"}</Button>
            {onGoOnWithout ? <div className="max-sm:w-full">
              <Button {...button} aria-describedby={lostId} data-testid="task-go-on-without-saved-files" onClick={() => { setPressed("without"); onGoOnWithout(); }}>
                {waits && pressed === "without" ? "Going on…" : "Go on without the saved files"}</Button>
              <p id={lostId} className="mt-1 text-xs">{missing.lost}</p>
            </div> : null}
          </div> : null}
        </div>
      </div>
    </div>
  </TaskStatusCopy>;
}
