import type { TranscriptContentVersion } from "../types";

type JsonRecord = Record<string, unknown>;

type RunnerItemChannel = "progress" | "final" | "summary" | "detail" | "unknown";

// PRP permits channel on either the payload or its nested item. Both readers
// must also retain the last channel when a partial update omits it.
export function canonicalRunnerChannel(payload: JsonRecord, fallback: RunnerItemChannel = "unknown"): RunnerItemChannel {
  const channel = text(payload.channel) || text(record(payload.item).channel);
  if ((!channel || channel === "unknown") && record(payload.update).channel === "progress") return "progress";
  return channel === "progress" || channel === "final" || channel === "summary" || channel === "detail" || channel === "unknown"
    ? channel
    : fallback;
}

export function suppressStructuredFinalDelta(value: string, channel: RunnerItemChannel, id: string, structuredIds: Set<string>): boolean {
  if (channel !== "final" || (!structuredIds.has(id) && !value.trimStart().startsWith("{"))) return false;
  structuredIds.add(id);
  return true;
}

export function structuredResultSummary(value: string): string | null {
  if (!value.trimStart().startsWith("{")) return null;
  try {
    const parsed = record(JSON.parse(value));
    return text(parsed.schema) === "paperclip.run_result.v1" && text(parsed.summary)
      ? text(parsed.summary)
      : null;
  } catch {
    return null;
  }
}

function record(value: unknown): JsonRecord {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? value as JsonRecord
    : {};
}

function text(value: unknown, fallback = ""): string {
  return typeof value === "string" ? value : fallback;
}

function stringify(value: unknown): string {
  if (typeof value === "string") return value;
  if (value === undefined || value === null) return "";
  try {
    return JSON.stringify(value, null, 2);
  } catch {
    return String(value);
  }
}

export function canonicalRunnerItemText(payload: JsonRecord): string {
  const item = record(payload.item ?? payload);
  const direct = text(item.text, text(payload.text));
  if (direct) return direct;
  const summary = Array.isArray(item.summary) ? item.summary : [];
  return summary
    .map((part) => text(record(part).text, text(part)))
    .filter(Boolean)
    .join("\n");
}

function normalizedItemType(item: JsonRecord, payload: JsonRecord): string {
  return text(item.type, text(payload.kind)).replaceAll("_", "").toLowerCase();
}

// Both native history and PRP log projection use this identity precedence.
// A source event can identify an unkeyed snapshot; prose and receipt time cannot.
export function canonicalRunnerItemId(event: JsonRecord, payload: JsonRecord, sourceEventId?: unknown): string | null {
  const item = record(payload.item ?? payload);
  // A result's own id identifies the receipt, not the call it completes.
  const callId = normalizedItemType(item, payload) === "toolresult" ? text(item.tool_use_id) : "";
  return text(event.itemId) || text(payload.itemId) || callId || text(item.id) || text(event.sourceEventId) || text(sourceEventId) || null;
}

export function canonicalRunnerToolResult(item: JsonRecord): string | undefined {
  if (!Object.prototype.hasOwnProperty.call(item, "result")) {
    const content = item.content ?? item.output ?? item.error;
    return content === undefined ? undefined : stringify(content);
  }
  try { return JSON.stringify(item.result) ?? ""; }
  catch { return "Tool result could not be serialized"; }
}

// Use the PRP identity, never the native/log transport cursor or receipt time.
export function canonicalRunnerEventId(event: JsonRecord, ts: string): string {
  return JSON.stringify([event.turnId ?? null, event.sequence ?? event.sourceEventId ?? event.emittedAt ?? ts]);
}

// Content freshness is independent of first-painted placement and log receipt time.
// Source sequences are comparable only within their producer (legacy: turn).
export function canonicalRunnerContentVersion(event: JsonRecord): TranscriptContentVersion | undefined {
  const at = text(event.emittedAt);
  const sequence = event.sourceSeq ?? event.sequence;
  const sequenced = typeof sequence === "number" && Number.isSafeInteger(sequence) && sequence >= 0;
  if (!at && !sequenced) return undefined;
  return {
    at,
    ...(event.eventType === "item.completed" && typeof event.sourceEventId === "string" ? { sourceEventId: event.sourceEventId } : {}),
    ...(sequenced ? { sequence, scope: JSON.stringify([event.sourceInstanceId ?? event.normalizedSessionId ?? null, event.sourceSeq === undefined ? event.turnId ?? null : null]) } : {}),
    completed: /\.(completed|failed|cancelled|interrupted|closed)$/.test(text(event.eventType)),
  };
}

export type { JsonRecord };
export { normalizedItemType, record, stringify, text };
