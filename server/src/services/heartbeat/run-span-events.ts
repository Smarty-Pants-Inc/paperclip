import { heartbeatRuns, type heartbeatRunEvents } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { HttpError } from "../../errors.js";
import { getRunLogStore, type RunLogStore } from "../run-log-store.js";
import { RUN_CONTENT_DELETED_MARKER } from "../tool-access/connections/run-session-reset.js";

export const runSpanEventSnapshotColumns = {
  id: heartbeatRuns.id,
  companyId: heartbeatRuns.companyId,
  agentId: heartbeatRuns.agentId,
  logStore: heartbeatRuns.logStore,
  logRef: heartbeatRuns.logRef,
  logSpanIndex: heartbeatRuns.logSpanIndex,
  nextEventSeq: heartbeatRuns.nextEventSeq,
  // A run without a span index has no archived spans, so it skips the result read.
  contentDeletedAt: sql<string | null>`case when ${heartbeatRuns.logSpanIndex} is not null
    then ${heartbeatRuns.resultJson}->>${RUN_CONTENT_DELETED_MARKER} end`,
};

export type RunSpanEventSnapshot = Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "agentId" | "logStore" | "logRef" | "logSpanIndex" | "nextEventSeq"
> & { contentDeletedAt: string | null };

type RunEventRow = typeof heartbeatRunEvents.$inferSelect;
type SpanRange = NonNullable<RunSpanEventSnapshot["logSpanIndex"]>["ranges"][number];
type SpanReader = Pick<RunLogStore, "read">;
type SpanPage = { afterSeq?: number; throughSeq?: number; limit?: number; signal?: AbortSignal; store?: SpanReader };
type SpanSlice = { range: SpanRange; first: number; end: number };

const MAX_SPAN_RECORD_BYTES = 256 * 1024;
const MAX_SPANS_PER_RECORD = 32;

export function runEventPageLimit(limit = 200) {
  return Number.isFinite(limit) ? Math.max(1, Math.min(Math.trunc(limit), 1000)) : 200;
}

function spansUnavailable() {
  return new HttpError(503, "Archived run events are unavailable", { code: "run_span_events_unavailable" });
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isIntegerAtLeast(value: unknown, minimum: number): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= minimum;
}

function indexedRanges(run: RunSpanEventSnapshot): readonly SpanRange[] {
  const index: unknown = run.logSpanIndex;
  if (index === null || run.contentDeletedAt) return [];
  if (!isRecord(index) || (index.attemptId !== null && typeof index.attemptId !== "string") ||
      !Array.isArray(index.ranges) || !isIntegerAtLeast(run.nextEventSeq, 1)) {
    throw spansUnavailable();
  }
  let byteEnd = 0;
  let seqEnd = 1;
  for (const range of index.ranges) {
    if (!isRecord(range) || !isIntegerAtLeast(range.offset, byteEnd) ||
        !isIntegerAtLeast(range.length, 1) || range.length >= MAX_SPAN_RECORD_BYTES ||
        !isIntegerAtLeast(range.firstSeq, seqEnd) || !isIntegerAtLeast(range.count, 1) ||
        range.count > MAX_SPANS_PER_RECORD) {
      throw spansUnavailable();
    }
    byteEnd = range.offset + range.length;
    seqEnd = range.firstSeq + range.count;
    if (!Number.isSafeInteger(byteEnd) || !Number.isSafeInteger(seqEnd) || seqEnd > run.nextEventSeq) {
      throw spansUnavailable();
    }
  }
  return index.ranges;
}

function decodeSpanRange(run: RunSpanEventSnapshot, range: SpanRange, text: string): RunEventRow[] {
  if (!text.endsWith("\n") || text.indexOf("\n") !== text.length - 1) throw spansUnavailable();
  let record: unknown;
  try {
    record = JSON.parse(text);
  } catch {
    throw spansUnavailable();
  }
  if (!isRecord(record) || record.stream !== "system" || record.chunk !== "" || typeof record.ts !== "string" ||
      !Array.isArray(record.spanEvents) || record.spanEvents.length !== range.count) {
    throw spansUnavailable();
  }
  const createdAt = new Date(record.ts);
  if (!Number.isFinite(createdAt.getTime())) throw spansUnavailable();

  return record.spanEvents.map((span: unknown, position): RunEventRow => {
    if (!isRecord(span) || (span.message !== null && typeof span.message !== "string") || !isRecord(span.payload)) {
      throw spansUnavailable();
    }
    const seq = range.firstSeq + position;
    return {
      id: -seq,
      seq,
      companyId: run.companyId,
      runId: run.id,
      agentId: run.agentId,
      eventType: "run.performance.span",
      stream: "system",
      level: "info",
      color: null,
      message: span.message,
      payload: span.payload,
      sourceInstanceId: null,
      sourceEventId: null,
      sourceSeq: null,
      sourcePayloadSha256: null,
      protocolSchemaVersion: null,
      createdAt,
    };
  });
}

async function readSpanSlices(run: RunSpanEventSnapshot, slices: readonly SpanSlice[], { signal, store }: SpanPage) {
  if (!slices.length) return [];
  const logRef = `${run.companyId}/${run.agentId}/${run.id}`;
  if (run.logStore !== "s3_segments" || run.logRef !== logRef) throw spansUnavailable();

  const events: RunEventRow[] = [];
  for (let start = 0; start < slices.length;) {
    const firstRange = slices[start]!.range;
    const offset = firstRange.offset;
    let byteEnd = offset + firstRange.length;
    let end = start + 1;
    while (end < slices.length) {
      const next = slices[end]!.range;
      if (next.offset !== byteEnd || next.offset + next.length - offset > MAX_SPAN_RECORD_BYTES) break;
      byteEnd += next.length;
      end++;
    }

    let bytes: Buffer;
    try {
      const { content, nextOffset } = await (store ??= getRunLogStore()).read({ store: "s3_segments", logRef }, {
        offset,
        limitBytes: byteEnd - offset,
        ...(signal ? { signal } : {}),
      });
      bytes = Buffer.from(content, "utf8");
      if (bytes.length !== byteEnd - offset || (nextOffset !== undefined && nextOffset !== byteEnd)) {
        throw spansUnavailable();
      }
    } catch {
      throw spansUnavailable();
    }
    for (; start < end; start++) {
      const { range, first, end: endSeq } = slices[start]!;
      const begin = range.offset - offset;
      const text = bytes.toString("utf8", begin, begin + range.length);
      const batch = decodeSpanRange(run, range, text);
      events.push(...batch.slice(first - range.firstSeq, endSeq - range.firstSeq));
    }
  }
  return events;
}

export function readRunSpanEvents(run: RunSpanEventSnapshot, page: SpanPage = {}): Promise<RunEventRow[]> {
  return mergeRunSpanEvents(run, [], page);
}

export async function mergeRunSpanEvents(
  run: RunSpanEventSnapshot,
  orderedDatabaseEvents: readonly RunEventRow[],
  page: SpanPage = {},
): Promise<RunEventRow[]> {
  const { afterSeq = 0, throughSeq = Infinity, limit } = page;
  const pageLimit = runEventPageLimit(limit);
  const firstPageSeq = Math.floor(afterSeq) + 1;
  const lastPageSeq = Math.min(Math.floor(throughSeq), run.nextEventSeq - 1);
  const dbEvents = orderedDatabaseEvents.filter(({ seq }) => seq >= firstPageSeq && seq <= lastPageSeq);
  const slices: SpanSlice[] = [];
  let spanCount = 0;
  let dbIndex = 0;
  for (const range of indexedRanges(run)) {
    const first = Math.max(range.firstSeq, firstPageSeq);
    const last = Math.min(range.firstSeq + range.count - 1, lastPageSeq);
    if (first > last) continue;

    while (dbIndex < dbEvents.length && dbEvents[dbIndex]!.seq < first && dbIndex + spanCount < pageLimit) dbIndex++;
    if (dbIndex + spanCount === pageLimit) break;

    const end = Math.min(last + 1, first + pageLimit - dbIndex - spanCount);
    if (dbIndex < dbEvents.length && dbEvents[dbIndex]!.seq < end) throw spansUnavailable();
    slices.push({ range, first, end });
    spanCount += end - first;
    if (dbIndex + spanCount === pageLimit) break;
  }
  const spans = await readSpanSlices(run, slices, page);
  return dbEvents.slice(0, pageLimit - spanCount).concat(spans).sort((a, b) => a.seq - b.seq);
}
