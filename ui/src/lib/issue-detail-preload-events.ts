import type { BoardBootstrapSession, InstanceExperimentalSettingsWithManaged } from "@paperclipai/shared";
import type { HealthStatus } from "../api/health";

export const TASK_COLLECTION_PAINTED_EVENT = "paperclip:task-collection-painted";

/** Window property holding a hard load's early chat bootstrap fetch: `{ ref, promise }`. */
export const EARLY_CHAT_BOOTSTRAP_GLOBAL = "__PAPERCLIP_EARLY_CHAT_BOOTSTRAP__";

/** Window property holding a hard load's early agent chat bootstrap fetch: `{ prefix, agentRef, startedAt, promise }`. */
export const EARLY_AGENT_CHAT_BOOTSTRAP_GLOBAL = "__PAPERCLIP_EARLY_AGENT_CHAT_BOOTSTRAP__";

/** Window property holding a hard load's early Mine snapshot fetch: `{ prefix, startedAt, promise }`. */
export const EARLY_MINE_BOOTSTRAP_GLOBAL = "__PAPERCLIP_EARLY_MINE_BOOTSTRAP__";

/** The HTML starts the normal reads. Each consumer takes its own promise once. */
export const EARLY_AGENT_CHAT_GLOBAL = "__PAPERCLIP_EARLY_AGENT_CHAT__";
export interface EarlyAgentChat {
  current(): boolean;
  discard(): void;
  session?: Promise<BoardBootstrapSession | undefined>;
  verified: Promise<boolean>;
  acceptSession(): void;
  health?: Promise<HealthStatus | undefined>;
  experimental?: Promise<InstanceExperimentalSettingsWithManaged | undefined>;
}

declare global {
  interface Window {
    [EARLY_AGENT_CHAT_GLOBAL]?: EarlyAgentChat;
  }
}

export function earlyAgentChat() {
  const load = typeof window !== "undefined" && window[EARLY_AGENT_CHAT_GLOBAL];
  return load && load.current() ? load : undefined;
}

/** Allow a response queued behind bundle evaluation to finish parsing. Never
 * wait out the entire document lease on a stalled speculative request. */
export async function takeEarlyShellRead<K extends "health" | "experimental">(key: K) {
  const load = earlyAgentChat();
  if (!load) return;
  const pending = load[key];
  delete load[key];
  let timeout: number | undefined;
  try {
    const deadline = new Promise<undefined>((resolve) => {
      timeout = window.setTimeout(resolve, 200);
    });
    // The settings response can beat session validation. Share the existing
    // deadline rather than treating that ordering as a failed read.
    const result = await Promise.race([Promise.all([pending, load.verified]), deadline]);
    if (result?.[1] && load.current()) return result[0];
  } finally {
    window.clearTimeout(timeout);
  }
}
