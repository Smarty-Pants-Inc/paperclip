import { LIMITS } from "./spec.js";

/** One passage line from the trace reader (the shared NDJSON contract). */
export type Passage = {
  /** The reader's vector key, used verbatim: <run_id>#<seq> or <run_id>#<seq>.<k> for a split piece. */
  id: string;
  run_id: string;
  session_id?: string | null;
  company_id: string;
  agent_id?: string | null;
  agent_name?: string | null;
  /** The first entry of the passage (the reader packs short entries of one turn). */
  seq: number;
  /** The last entry packed into this passage, when the reader packed several. */
  seq_end?: number | null;
  part_index?: number | null;
  entry_type?: string | null;
  ts?: string | null;
  /** First and last entry times of a packed passage (ISO-8601); ts when absent. */
  ts_start?: string | null;
  ts_end?: string | null;
  role?: string | null;
  tool?: string | null;
  text: string;
  /** The reader's own bge token count (special tokens included). */
  tokens?: number | null;
  /** The packed entries: [{seq, ts, part, bytes}], from the reader. */
  entries?: unknown;
  link?: string | null;
  source?: unknown;
  part?: unknown;
  sealed?: boolean | null;
  client?: unknown;
};

export type PassageParse =
  | { kind: "passage"; passage: Passage }
  | { kind: "client" }
  | { kind: "empty" }
  | { kind: "invalid"; reason: string };

const str = (value: unknown) => typeof value === "string" && value.length > 0 ? value : null;

/** Parse one NDJSON line. Client lines are dropped by contract; blank text has nothing to search. */
export function parsePassageLine(line: string): PassageParse {
  const trimmed = line.trim();
  if (!trimmed) return { kind: "empty" };
  let value: unknown;
  try { value = JSON.parse(trimmed); }
  catch { return { kind: "invalid", reason: "json" }; }
  if (!value || typeof value !== "object" || Array.isArray(value)) return { kind: "invalid", reason: "not_object" };
  const row = value as Record<string, unknown>;
  if (row.client !== undefined && row.client !== null && row.client !== false) return { kind: "client" };
  if (!str(row.run_id)) return { kind: "invalid", reason: "run_id" };
  // The key is the reader's full id, split suffix included; never derived here (pieces would overwrite each other).
  if (typeof row.id !== "string" || !row.id.startsWith(`${row.run_id}#`)) return { kind: "invalid", reason: "id" };
  if (!str(row.company_id)) return { kind: "invalid", reason: "company_id" };
  if (typeof row.seq !== "number" || !Number.isInteger(row.seq) || row.seq < 0) return { kind: "invalid", reason: "seq" };
  if (typeof row.text !== "string") return { kind: "invalid", reason: "text" };
  if (!row.text.trim()) return { kind: "empty" };
  return { kind: "passage", passage: row as unknown as Passage };
}

/** Idempotent key: the reader's id, verbatim. A re-ingest of the same passage replaces it. */
export function passageKey(passage: Pick<Passage, "id">): string {
  return passage.id;
}

/** Cut a string to at most `maxBytes` of UTF-8 without splitting a character. */
export function truncateUtf8(value: string, maxBytes: number): string {
  if (Buffer.byteLength(value, "utf8") <= maxBytes) return value;
  const bytes = Buffer.from(value, "utf8").subarray(0, maxBytes);
  // Drop a trailing partial character (continuation bytes 10xxxxxx and its lead byte).
  let end = bytes.length;
  while (end > 0 && (bytes[end - 1]! & 0xc0) === 0x80) end--;
  if (end > 0 && bytes[end - 1]! >= 0xc0) end--;
  return bytes.subarray(0, end).toString("utf8");
}

const filterable = (value: unknown) => {
  const text = str(value);
  return text === null ? undefined : truncateUtf8(text, LIMITS.filterableStringBytes);
};

/**
 * Compact source for citation only: the part after the run's own path segment
 * (for example receipt.json#261762-301835). Company, agent and run are already in
 * the metadata, so the shared prefix is not stored on every vector.
 */
export function compactSource(passage: Pick<Passage, "source" | "run_id">): string | undefined {
  if (passage.source === undefined || passage.source === null) return undefined;
  const source = typeof passage.source === "string" ? passage.source : JSON.stringify(passage.source);
  const marker = `/${passage.run_id}/`;
  const at = source.lastIndexOf(marker);
  return at >= 0 ? source.slice(at + marker.length) : source;
}

/**
 * Logical size of one vector's metadata as this package counts it everywhere (ingest
 * batching and reports, and the measure command): each key name plus its value, in
 * UTF-8 bytes, with numbers counted as their decimal digits. No JSON punctuation or
 * escaping. A model of what S3 Vectors bills, not its meter.
 */
export function metadataLogicalBytes(metadata: Record<string, string | number>): number {
  let bytes = 0;
  for (const [key, value] of Object.entries(metadata)) bytes += Buffer.byteLength(key) + Buffer.byteLength(String(value));
  return bytes;
}

/** Metadata for one vector. Keys must match the index's non-filterable list (spec.ts). */
export function passageMetadata(passage: Passage): Record<string, string | number> {
  const epoch = (value: string | null | undefined) => value ? Date.parse(value) : Number.NaN;
  const start = epoch(passage.ts_start ?? passage.ts), end = epoch(passage.ts_end ?? passage.ts_start ?? passage.ts);
  const metadata: Record<string, string | number | undefined> = {
    // Filterable.
    run_id: filterable(passage.run_id),
    session_id: filterable(passage.session_id),
    agent_id: filterable(passage.agent_id),
    role: filterable(passage.role),
    tool: filterable(passage.tool),
    entry_type: filterable(passage.entry_type),
    // Epoch milliseconds, filterable for since/until.
    ts_start: Number.isFinite(start) ? start : undefined,
    ts_end: Number.isFinite(end) ? end : undefined,
    // Non-filterable (text is the BM25 field).
    text: truncateUtf8(passage.text, LIMITS.fullTextFieldBytes),
    // Citation only; never returned to agents. Everything else the tool shows is derived at
    // query time: the time from ts_start, the agent name and link from agent_id and run_id,
    // and seq and part from the key.
    source: compactSource(passage),
  };
  return Object.fromEntries(Object.entries(metadata).filter((entry): entry is [string, string | number] => entry[1] !== undefined));
}
