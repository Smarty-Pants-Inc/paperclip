import type { TranscriptEntry } from "@/adapters/types";
import type { IssueChatComment } from "@/lib/issue-chat-messages";

const NOTICE_KEY = "stalled-turn-notice:"; // As the server writes it (services/stalled-turn.fork.ts).

/** Runs whose turn made no progress, so that Paperclip stopped it: the thread's own notice names each of them in its key. */
export function stalledTurnRunIds(comments: readonly Pick<IssueChatComment, "authorType" | "clientRequestId">[]): ReadonlySet<string> {
  return new Set(comments.flatMap(({ authorType, clientRequestId }) =>
    authorType === "system" && clientRequestId?.startsWith(NOTICE_KEY) ? [clientRequestId.slice(NOTICE_KEY.length)] : []));
}

/** Nobody pressed Stop on such a turn, and nothing is finished. The provider still ends it with "Stopped.", alone or below what the agent
 * had written, and the run's result repeats that as its summary. Only the agent's own words are drawn. The notice says the rest. */
export function withoutStoppedByNobody(transcripts: Map<string, TranscriptEntry[]>, stalled: ReadonlySet<string>): Map<string, TranscriptEntry[]> {
  const ours = [...stalled].filter(runId => transcripts.has(runId));
  if (!ours.length) return transcripts;
  const result = new Map(transcripts);
  for (const runId of ours) result.set(runId, transcripts.get(runId)!.flatMap(entry => {
    if (entry.kind === "run_result") return [];
    if (entry.kind !== "assistant" || entry.channel !== "final" || entry.delta) return [entry];
    const text = entry.text === "Stopped." ? "" : entry.text.replace(/\n\nStopped\.$/, "");
    return !text ? [] : text === entry.text ? [entry] : [{ ...entry, text }];
  }));
  return result;
}
