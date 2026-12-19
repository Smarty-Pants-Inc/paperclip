import type { BoardBootstrapSession, Company, InstanceExperimentalSettingsWithManaged, Issue } from "@paperclipai/shared";
import type { HealthStatus } from "../api/health";
import type { QueryClient } from "@tanstack/react-query";
import { hasUnverifiedSession } from "./cached-session";
import { queryKeys } from "./queryKeys";
import type { IssueChatBootstrapEntry } from "./issueChatBootstrapCache";

export const TASK_COLLECTION_PAINTED_EVENT = "paperclip:task-collection-painted";

/** Window property holding a hard load's early chat bootstrap fetch: `{ ref, promise }`. */
export const EARLY_CHAT_BOOTSTRAP_GLOBAL = "__PAPERCLIP_EARLY_CHAT_BOOTSTRAP__";

/** Window property holding a hard load's early Mine snapshot fetch: `{ prefix, startedAt, promise }`. */
export const EARLY_MINE_BOOTSTRAP_GLOBAL = "__PAPERCLIP_EARLY_MINE_BOOTSTRAP__";

/** The HTML starts the normal reads. Each consumer takes its own promise once. */
export const EARLY_AGENT_CHAT_GLOBAL = "__PAPERCLIP_EARLY_AGENT_CHAT__";
export interface EarlyAgentChat {
  current(): boolean;
  discard(): void;
  agentRef: string;
  session?: Promise<BoardBootstrapSession | undefined>;
  account?: BoardBootstrapSession["session"];
  health?: Promise<HealthStatus | undefined>;
  experimental?: Promise<InstanceExperimentalSettingsWithManaged | undefined>;
  companies?: Promise<Company[] | undefined>;
  companyId?: string;
  socketOpenedAt?: number;
  chat?: Promise<Issue | null | undefined>;
  bootstrap?: { startedAt: number; promise: Promise<IssueChatBootstrapEntry | undefined> };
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
    const answer = await Promise.race([pending, deadline]);
    if (load.account && load.current()) return answer;
  } finally {
    window.clearTimeout(timeout);
  }
}

/** Only the session actually adopted by this QueryClient can use the dependent reads. */
export function earlyAgentChatFor(client: QueryClient, companyId: string, agentRef: string) {
  const load = earlyAgentChat();
  if (!load?.account || load.companyId !== companyId || load.agentRef !== agentRef) return;
  const state = client.getQueryState<BoardBootstrapSession | null>(queryKeys.auth.session);
  if (state?.status !== "success" || state.isInvalidated || hasUnverifiedSession(client)
    || state.data?.user.id !== load.account.userId || state.data.session.id !== load.account.id) return;
  return load;
}
