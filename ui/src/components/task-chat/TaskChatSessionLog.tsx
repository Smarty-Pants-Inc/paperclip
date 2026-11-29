import { createContext, useContext, type ReactNode } from "react";
import type { TaskChatItem } from "./task-chat-model";

/** undefined = standalone renderer; null = session history without a current
 * dock status; a run id = the run whose status the dock actually shows.
 * Session headers are identity-only; terminal state belongs to the footer. */
export const TaskChatSessionLogContext = createContext<string | null | undefined>(undefined);
export const useTaskChatSessionRun = () => useContext(TaskChatSessionLogContext);

/** Historical activity must not inherit the current run's presentation policy. */
export function TaskChatRunStatusScope({ runId, children }: { runId?: string | null; children: ReactNode }) {
  const current = useTaskChatSessionRun();
  return <TaskChatSessionLogContext.Provider value={current === undefined ? undefined : current && current === runId ? current : null}>
    {children}
  </TaskChatSessionLogContext.Provider>;
}

/** Startup receipts and empty reasoning deltas are not an agent response. */
export function taskChatRunHasContent(items: readonly TaskChatItem[]): boolean {
  return items.some(item => item.kind === "message" ? Boolean(item.text.trim())
    : item.kind === "thinking" ? item.lines.some(line => line.trim())
    : item.kind === "tool" || item.kind === "interaction" || (item.kind === "protocol" && (item.surface === "runtime_request" || item.surface === "provider_activity" && item.family === "tool_execution")) ? true
    : item.kind === "activity_phase" ? taskChatRunHasContent(item.items) || Boolean(item.interstitial?.text.trim())
    : false);
}
