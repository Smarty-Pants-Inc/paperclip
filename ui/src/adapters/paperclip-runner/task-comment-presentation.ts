import { useLayoutEffect, useMemo, useRef } from "react";
import type { TranscriptEntry } from "../types";
import { paperclipRunnerFinalResponse, transcriptToTaskChatItems } from "@/components/task-chat/transcript-adapter";

export function usePaperclipRunnerTaskCommentPresentation(input: {
  runId: string | null;
  provider: unknown;
  entries: TranscriptEntry[] | undefined;
  terminalHydrated: boolean;
  awaitingContinuation: boolean;
  waitSummary: string | null;
}) {
  const { runId, provider, entries, awaitingContinuation, waitSummary } = input;
  const requireMatchingFinalText = runId !== null && provider === "grok_bot";
  const { observedFinalText, canRetainFinal } = useMemo(() => {
    const yielded = requireMatchingFinalText && (awaitingContinuation || entries?.some((entry) =>
      entry.kind === "run_result" && entry.disposition === "yielded",
    ));
    if (yielded && runId) {
      const items = transcriptToTaskChatItems(entries ?? [], { runId, running: false });
      const final = paperclipRunnerFinalResponse(items, { allowFallback: false, yielded: true, waitSummary });
      return { observedFinalText: final?.text ?? null, canRetainFinal: false };
    }
    const final = entries?.findLast((entry) =>
      entry.kind === "assistant" && entry.channel === "final" && entry.text.trim(),
    );
    return {
      observedFinalText: final?.kind === "assistant" ? final.text : null,
      canRetainFinal: requireMatchingFinalText,
    };
  }, [awaitingContinuation, entries, requireMatchingFinalText, runId, waitSummary]);

  // A replay can briefly return just the beginning of a transcript. Keep the
  // same source for segment placement and comment deduplication: holding only
  // the text hides the saved copy while the controlled turn has no final.
  const lastFinal = useRef<{ runId: string; text: string; entries: TranscriptEntry[] } | null>(null);
  const previous = canRetainFinal && !input.terminalHydrated && lastFinal.current?.runId === runId ? lastFinal.current : null;
  // The first replay frame may have no map entry at all, before even row zero arrives.
  const prefix = entries ?? [];
  const replay = previous && prefix.length < previous.entries.length &&
    previous.text.length > (observedFinalText?.length ?? 0) &&
    prefix.every((entry, i) => entry === previous.entries[i] || JSON.stringify(entry) === JSON.stringify(previous.entries[i]))
    ? previous : null;
  const finalText = replay?.text ?? observedFinalText;
  const displayedEntries = replay?.entries ?? entries;
  useLayoutEffect(() => {
    lastFinal.current = canRetainFinal && runId && finalText && displayedEntries
      ? { runId, text: finalText, entries: displayedEntries } : null;
  }, [canRetainFinal, finalText, displayedEntries, runId]);

  return { finalText, requireMatchingFinalText, replayEntries: replay?.entries };
}
