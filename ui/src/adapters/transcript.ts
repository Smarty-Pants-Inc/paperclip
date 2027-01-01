import { redactHomePathUserSegments, redactTranscriptEntryPaths } from "@paperclipai/adapter-utils";
import type { TranscriptEntry, StdoutLineParser, TranscriptParserSource } from "./types";

export type RunLogChunk = { ts: string; stream: "stdout" | "stderr" | "system"; chunk: string; seq?: number };
type TranscriptBuildOptions = { censorUsernameInLogs?: boolean };
type RedactionOptions = { enabled: boolean };

function resolveStdoutParser(source: StdoutLineParser | TranscriptParserSource) {
  if (typeof source === "function") {
    return { parseLine: source, reset: null as (() => void) | null };
  }
  if (source.createStdoutParser) {
    const parser = source.createStdoutParser();
    return { parseLine: parser.parseLine, reset: parser.reset };
  }
  return { parseLine: source.parseStdoutLine, reset: null as (() => void) | null };
}

// One streamed item can carry several provider messages. The message an assistant row ends with, and the message a
// held tail (text settled after it was safe to show) belongs to: the tail joins that message's last row, where the
// message stands, and no other row of the item. Kept beside the rows, so their shape is unchanged.
const rowMessages = new WeakMap<TranscriptEntry, string>();
const heldTails = new WeakMap<TranscriptEntry, string>();

export function markTranscriptMessage<T extends TranscriptEntry>(entry: T, message: string): T {
  rowMessages.set(entry, message);
  return entry;
}

export function markHeldTail<T extends TranscriptEntry>(entry: T, message: string | undefined): T {
  if (message !== undefined) heldTails.set(entry, message);
  return entry;
}

export function heldTailMessage(entry: TranscriptEntry): string | undefined {
  return heldTails.get(entry);
}

/** `to` (a copy of `from`) with `from`'s message marks. */
function withMessageMarks(from: TranscriptEntry, to: TranscriptEntry): TranscriptEntry {
  const message = rowMessages.get(from);
  if (message !== undefined) rowMessages.set(to, message);
  const tail = heldTails.get(from);
  if (tail !== undefined) heldTails.set(to, tail);
  return to;
}

export function appendTranscriptEntry(entries: TranscriptEntry[], entry: TranscriptEntry) {
  const tailOf = heldTails.get(entry);
  if (tailOf !== undefined && entry.kind === "assistant") {
    const at = entries.findLastIndex(row => row.kind === "assistant" && rowMessages.get(row) === tailOf);
    const row = at >= 0 ? entries[at] : undefined;
    if (row?.kind === "assistant") {
      row.text += entry.text;
      // A message held whole had a row of no item: it is now its item's text, which a completion replaces.
      if (!row.itemId && entry.itemId) row.itemId = entry.itemId;
      return;
    }
  }
  // Completion carries the authoritative text and channel for a streamed item.
  if (entry.kind === "assistant" && !entry.delta && entry.itemId) {
    const ofItem = (item: TranscriptEntry) => item.kind === "assistant" && item.itemId === entry.itemId;
    // One item can carry several provider messages: a completion replaces only its own message's rows (the item's
    // latest message when it names none), never an earlier message's.
    const latest = entries.findLast(ofItem);
    const message = rowMessages.get(entry) ?? (latest ? rowMessages.get(latest) : undefined);
    const matches = (item: TranscriptEntry) => ofItem(item) && (message === undefined || rowMessages.get(item) === message);
    const first = entries.findIndex(matches);
    if (first >= 0) {
      entries[first] = entry;
      if (message !== undefined) rowMessages.set(entry, message);
      for (let index = entries.length - 1; index > first; index -= 1) {
        if (matches(entries[index]!)) entries.splice(index, 1);
      }
      return;
    }
  }
  if ((entry.kind === "thinking" || entry.kind === "assistant") && entry.delta) {
    const last = entries[entries.length - 1];
    if (
      last &&
      last.kind === entry.kind &&
      last.delta &&
      last.itemId === entry.itemId &&
      last.channel === entry.channel
    ) {
      last.text += entry.text;
      last.ts = entry.ts;
      last.contentVersion = entry.contentVersion;
      const message = rowMessages.get(entry);
      if (message !== undefined) rowMessages.set(last, message);
      return;
    }
  }
  entries.push(entry);
}

export function appendTranscriptEntries(entries: TranscriptEntry[], incoming: TranscriptEntry[]) {
  for (const entry of incoming) {
    appendTranscriptEntry(entries, entry);
  }
}

function truncateTranscriptLine(line: string, maxLength = 160) {
  if (line.length <= maxLength) return line;
  return `${line.slice(0, maxLength - 3)}...`;
}

function formatTranscriptParserError(error: unknown) {
  if (error instanceof Error && error.message) return error.message;
  if (typeof error === "string" && error) return error;
  try {
    return JSON.stringify(error);
  } catch {
    return String(error);
  }
}

function createTranscriptParseErrorEntry(
  line: string,
  ts: string,
  error: unknown,
  redactionOptions: RedactionOptions,
): TranscriptEntry {
  const errorText = formatTranscriptParserError(error) || "unknown parser error";
  const preview = truncateTranscriptLine(line);
  return {
    kind: "result",
    ts,
    text: redactHomePathUserSegments(
      `Chat transcript error: ${errorText}. Falling back for line: ${preview}`,
      redactionOptions,
    ),
    inputTokens: 0,
    outputTokens: 0,
    cachedTokens: 0,
    costUsd: 0,
    subtype: "transcript_parse_error",
    isError: true,
    errors: [],
  };
}

function appendParsedTranscriptLine(args: {
  entries: TranscriptEntry[];
  line: string;
  ts: string;
  parseLine: (line: string, ts: string) => TranscriptEntry[];
  reset: (() => void) | null;
  redactionOptions: RedactionOptions;
}) {
  const { entries, line, ts, parseLine, reset, redactionOptions } = args;
  try {
    appendTranscriptEntries(
      entries,
      parseLine(line, ts).map((entry) => withMessageMarks(entry, redactTranscriptEntryPaths(entry, redactionOptions))),
    );
  } catch (error) {
    reset?.();
    appendTranscriptEntry(entries, createTranscriptParseErrorEntry(line, ts, error, redactionOptions));
  }
}

export function buildTranscript(
  chunks: RunLogChunk[],
  parserSource: StdoutLineParser | TranscriptParserSource,
  opts?: TranscriptBuildOptions,
): TranscriptEntry[] {
  const entries: TranscriptEntry[] = [];
  let stdoutBuffer = "";
  const redactionOptions = { enabled: opts?.censorUsernameInLogs ?? false };
  const { parseLine, reset } = resolveStdoutParser(parserSource);

  for (const chunk of chunks) {
    if (chunk.stream === "stderr") {
      entries.push({ kind: "stderr", ts: chunk.ts, text: redactHomePathUserSegments(chunk.chunk, redactionOptions) });
      continue;
    }
    if (chunk.stream === "system") {
      entries.push({ kind: "system", ts: chunk.ts, text: redactHomePathUserSegments(chunk.chunk, redactionOptions) });
      continue;
    }

    const combined = stdoutBuffer + chunk.chunk;
    const lines = combined.split(/\r?\n/);
    stdoutBuffer = lines.pop() ?? "";
    for (const line of lines) {
      const trimmed = line.trim();
      if (!trimmed) continue;
      appendParsedTranscriptLine({
        entries,
        line: trimmed,
        ts: chunk.ts,
        parseLine,
        reset,
        redactionOptions,
      });
    }
  }

  const trailing = stdoutBuffer.trim();
  if (trailing) {
    const ts = chunks.length > 0 ? chunks[chunks.length - 1]!.ts : new Date().toISOString();
    appendParsedTranscriptLine({
      entries,
      line: trailing,
      ts,
      parseLine,
      reset,
      redactionOptions,
    });
  }

  reset?.();

  return entries;
}
