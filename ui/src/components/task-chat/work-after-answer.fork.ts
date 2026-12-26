import type { TranscriptEntry } from "@/adapters/types";
import { transcriptToTaskChatItems } from "./transcript-adapter";
import { taskChatActivityLabel } from "./TaskChatStatusLine";

/** The agent's reports about its reply. They end it, and are no new work. */
const REPORTS = new Set(["paperclip_finish", "paperclip_block"]);

/**
 * What the agent has begun in this run since its last finished answer: words, thoughts or a step. Null while there is nothing, so an answer that is
 * only being saved never reads as work that the person would wait for.
 */
export function workAfterAnswer(entries: readonly TranscriptEntry[], runId: string): { label: string | undefined; answeredAtMs: number } | null {
  const last = entries.findLastIndex(entry => entry.kind === "assistant" && entry.channel === "final" && !entry.delta);
  const answer = entries[last];
  if (answer?.kind !== "assistant") return null;
  const items = transcriptToTaskChatItems(entries.slice(last + 1).filter(entry => !(entry.kind === "assistant" && entry.itemId && entry.itemId === answer.itemId)),
    { runId, running: true });
  const begun = items.some(item => item.kind === "tool" ? !REPORTS.has((item.rawName ?? item.name).replaceAll("-", "_").toLowerCase())
    : item.kind === "message" ? item.author === "agent" && Boolean(item.text.trim())
      : item.kind === "subagent_group" || (item.kind === "thinking" && (item.streaming || item.lines.some(line => line.trim()))));
  // Words between two steps are no answer being written.
  const label = taskChatActivityLabel(items.filter(item => item.kind !== "message" || item.channel === "final"));
  return begun ? { label, answeredAtMs: Date.parse(answer.completedAt ?? answer.ts) } : null;
}
