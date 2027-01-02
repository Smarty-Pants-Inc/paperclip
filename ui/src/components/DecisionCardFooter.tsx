import type { ReactNode } from "react";
import { createPortal } from "react-dom";
import { useTaskChatComposerTakeoverActions } from "./task-chat/TaskChatComposerTakeoverContext";
import { cn } from "@/lib/utils";
import { HeldInstead } from "@/float/answer-hold";

/** Keeps a decision's task reference and its existing controls in one wrapping row. */
export function DecisionCardFooter({ leading, children, className }: {
  leading?: ReactNode;
  children?: ReactNode;
  className?: string;
}) {
  const slot = useTaskChatComposerTakeoverActions()?.questionFooterSlot;
  const footer = (
    <div data-decision-footer className={cn("flex flex-wrap items-center justify-between gap-x-4 gap-y-3", className)}>
      {leading ? <div className="min-w-0 flex-1 basis-48">{leading}</div> : null}
      {children ? <div data-decision-actions className="ml-auto flex min-w-0 max-w-full flex-wrap items-center justify-end gap-1.5 *:max-w-full"><HeldInstead />{children}</div> : null}
    </div>
  );
  return slot ? createPortal(footer, slot) : footer;
}
