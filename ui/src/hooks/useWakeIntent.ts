import { useCallback, useEffect, useRef } from "react";
import { api, ApiError } from "@/api/client";

const TYPING_INTERVAL_MS = 60_000;
// Shared by every composer for a target, including across unmounts.
const lastTypingSent = new Map<string, number>();
const unavailableAgents = new Set<string>();
// A missing or disabled speculative route stays off for this task until reload,
// including when its thread unmounts and opens again.
const unavailableWakeIntents = new Set<string>();

/** Speculative warm-up only: a missing route or failed request must never affect chat. */
async function wakeIssue(issueId: string, reason: "open" | "typing"): Promise<void> {
  if (unavailableWakeIntents.has(issueId)) return;
  try {
    const result = await api.post<{ outcome?: string } | undefined>(`/issues/${issueId}/wake-intent`, { reason });
    if (result?.outcome === "disabled") unavailableWakeIntents.add(issueId);
  } catch (error) {
    if (error instanceof ApiError && error.status === 404) unavailableWakeIntents.add(issueId);
    console.debug("Wake intent unavailable", error);
  }
}

async function wakeAgent(agentId: string, reason: "open" | "typing") {
  if (unavailableAgents.has(agentId)) return;
  try {
    const result = await api.post<{ outcome?: string } | undefined>(`/agents/${agentId}/wake-intent`, { reason });
    if (result?.outcome === "disabled") unavailableAgents.add(agentId);
  } catch (error) {
    if (error instanceof ApiError && error.status === 404) unavailableAgents.add(agentId);
  }
}

function isVisible() {
  return typeof document !== "undefined" && document.visibilityState !== "hidden";
}

export function useWakeIntent(issueId: string | null | undefined, { enabled, agentId }: {
  enabled: boolean;
  agentId?: string | null;
}) {
  const target = issueId ? `issues/${issueId}` : agentId ? `agents/${agentId}` : null;
  const openedTarget = useRef<string | null>(null);
  const wake = useCallback((reason: "open" | "typing") => {
    if (issueId) void wakeIssue(issueId, reason);
    else if (agentId) void wakeAgent(agentId, reason);
  }, [issueId, agentId]);
  useEffect(() => {
    if (!enabled || !target) {
      openedTarget.current = null;
      return;
    }
    // Saving the draft retains this hook's mount. Its agent open already
    // announced this visit; transfer the receipt instead of opening the issue.
    if (issueId && agentId && openedTarget.current === `agents/${agentId}`) openedTarget.current = target;
    const noteOpen = () => {
      if (!isVisible() || openedTarget.current === target) return;
      openedTarget.current = target;
      wake("open");
    };
    noteOpen();
    document.addEventListener("visibilitychange", noteOpen);
    return () => document.removeEventListener("visibilitychange", noteOpen);
  }, [target, issueId, agentId, enabled, wake]);

  const noteTyping = useCallback(() => {
    if (!enabled || !target || !isVisible()) return;
    const now = Date.now();
    const previous = lastTypingSent.get(target);
    if (previous !== undefined && now - previous < TYPING_INTERVAL_MS) return;
    lastTypingSent.set(target, now);
    wake("typing");
  }, [target, enabled, wake]);

  return { noteTyping };
}
