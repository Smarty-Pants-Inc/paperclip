import { useContext } from "react";
import { QueryClient, QueryClientContext, useQueries, type UseQueryOptions } from "@tanstack/react-query";
import type { HeartbeatRunEvent } from "@paperclipai/shared";
import { errorRetryAfterMs } from "@/api/errors";
import { heartbeatsApi } from "@/api/heartbeats";
import { nativeRunEventsToTranscript } from "./native-run-events";
import { readTranscriptRequest } from "./read-transcript-request";
import { historyReadTurn, holdHistoryReads } from "./history-read-queue";

const PAGE_SIZE = 200;
let detachedClient: QueryClient | undefined;

export interface NativeRunReasoningSource {
  companyId: string;
  viewerId: string;
  runId: string;
  /** An inspection already in progress can keep using the cached compact view. */
  read: boolean;
  /** Fork: when the run began. Its turn among the page's history reads goes by it, as its answer's does. */
  startedAt?: number;
}

interface AuthoredReasoning {
  id: string;
  text: string;
  atMs: number;
  eventSeq: number;
  channel?: "summary" | "detail" | "unknown";
}

function settledReasoning(rows: HeartbeatRunEvent[], runId: string): AuthoredReasoning[] {
  // Reuse canonical identity, completion-text and envelope checks. Omitting
  // deltas here anchors the whole summary at its first lifecycle boundary.
  const lifecycle = rows.filter(row => row.runId === runId &&
    (row.eventType === "item.started" || row.eventType === "item.completed"));
  const items = new Map<string, AuthoredReasoning>();
  for (const entry of nativeRunEventsToTranscript(lifecycle)) {
    if (entry.kind !== "thinking" || !entry.itemId || !entry.completedAt || entry.eventSeq == null) continue;
    const prior = items.get(entry.itemId);
    if (prior) prior.text += entry.text;
    else items.set(entry.itemId, {
      id: `${runId}:think:${entry.itemId}:${entry.eventSeq}`,
      text: entry.text,
      atMs: Date.parse(entry.ts),
      eventSeq: entry.eventSeq,
      channel: entry.channel,
    });
  }
  return [...items.values()].filter(item => item.text.trim() && Number.isFinite(item.atMs));
}

/**
 * This cache cannot satisfy a conversation/full read, or trigger log fallback.
 * `pending` holds while an enabled read has neither its reasoning nor an error.
 */
export function useNativeRunReasoning(source: NativeRunReasoningSource | undefined) {
  const client = useContext(QueryClientContext);
  const queries: UseQueryOptions<AuthoredReasoning[]>[] = client && source ? [{
    queryKey: ["native-run-reasoning", source.companyId, source.viewerId, source.runId],
    enabled: source.read,
    queryFn: async ({ signal }) => {
      const { runId } = source;
      const events: HeartbeatRunEvent[] = [];
      let cursor = 0;
      // Fork: these reads take turns with the page's other history reads.
      const release = await historyReadTurn(source.startedAt ?? 0, signal);
      if (!release) throw new DOMException("History read cancelled", "AbortError");
      try {
        for (;;) {
          const afterSeq = cursor;
          const page = await readTranscriptRequest(signal => heartbeatsApi.reasoningEvents(runId, afterSeq, PAGE_SIZE, { signal }), signal);
          for (const row of page) {
            if (row.seq <= cursor) continue;
            events.push(row);
            cursor = row.seq;
          }
          if (page.length < PAGE_SIZE || cursor === afterSeq) break;
        }
      } catch (error) {
        const retryAfterMs = signal.aborted ? null : errorRetryAfterMs(error);
        if (retryAfterMs !== null) holdHistoryReads(retryAfterMs);
        throw error;
      } finally {
        release();
      }
      return settledReasoning(events, runId);
    },
    // A finished run's reasoning never changes; a failed read follows the app's retry and refetch policy.
    staleTime: Infinity,
  }] : [];
  const result = useQueries({ queries }, client ?? (detachedClient ??= new QueryClient()))[0];
  return { reasoning: result?.data, pending: result?.isLoading === true };
}
