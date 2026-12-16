import { useEffect, useState } from "react";
import { formatTaskChatTimestamp } from "./task-chat/task-chat-adapter";

/** A saved-work recovery's retry window as the server gives it: when it ends (a time still ahead), or overdue; and the
 * recovery action, run and recovery generation it belongs to. */
export type RecoveryWindow = { waitUntil?: string; overdue?: true; recoveryActionId?: string; runId?: string; generationId?: string };

/** The line after a saved-work recovery in progress once its retry window has passed. */
export const RECOVERY_TAKING_LONGER = "This is taking longer than expected.";

/**
 * True once a saved-work recovery's retry window (`waitUntil`, ISO time) has passed. A timer redraws the caller at
 * that moment, and once passed it stays passed for that time.
 */
export function useRecoveryWindowPassed(waitUntil: string | undefined) {
  const endsAt = Date.parse(waitUntil ?? "");
  const [passed, setPassed] = useState<string | null>(null);
  useEffect(() => {
    if (!waitUntil || !Number.isFinite(endsAt) || passed === waitUntil) return;
    const remaining = endsAt - Date.now();
    if (remaining <= 0) { setPassed(waitUntil); return; }
    const timer = setTimeout(() => setPassed(waitUntil), Math.min(remaining, 2_147_483_647));
    return () => clearTimeout(timer);
  }, [waitUntil, endsAt, passed]);
  return Boolean(waitUntil) && (passed === waitUntil || (Number.isFinite(endsAt) && endsAt <= Date.now()));
}

/** When the retry window ends, for display, or undefined once it has passed (or when no time is known). */
export function recoveryWindowEnds(waitUntil: string | undefined, passed: boolean): string | undefined {
  const endsAt = Date.parse(waitUntil ?? "");
  return Number.isFinite(endsAt) && !passed && endsAt > Date.now() ? formatTaskChatTimestamp(new Date(endsAt)) : undefined;
}
