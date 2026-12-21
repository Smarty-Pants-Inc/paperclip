import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { heartbeatRunEvents, issueComments, type Db } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";

/**
 * One steered input of a run, in the same read order the task thread uses.
 * `readMs` is when the run's session read the input (or its stored ACK cursor
 * time for an older run). `atMs` is when the person sent it.
 */
export interface RunSteeringSlot {
  id: string;
  atMs?: number;
  readMs: number;
  afterEventSeq?: number;
}

function finiteMs(value: unknown): number | undefined {
  if (typeof value === "number") return Number.isFinite(value) ? value : undefined;
  if (typeof value !== "string" || !value.trim()) return undefined;
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : undefined;
}

function eventMs(row: { createdAt: unknown }, prp: Record<string, unknown>): number | undefined {
  return finiteMs(prp.emittedAt) ?? finiteMs(row.createdAt instanceof Date ? row.createdAt.toISOString() : row.createdAt);
}

/**
 * Reads a run's heard steering slots from its durable stream and ACK receipts.
 * Mirrors the thread's read-time boundary: an input event names when the session
 * read the steer; a run with no input events uses its stored ACK receipt.
 */
export async function readRunSteeringSlots(
  executor: Pick<Db, "select">,
  input: { companyId: string; runId: string; resultJson: unknown },
): Promise<RunSteeringSlot[]> {
  const result = parseObject(input.resultJson);
  const acknowledgements = Object.entries(parseObject(result.queuedSteeringAcknowledgements));
  if (acknowledgements.length === 0) return [];

  const [events, sentComments] = await Promise.all([
    executor.select({
      seq: heartbeatRunEvents.seq,
      eventType: heartbeatRunEvents.eventType,
      payload: heartbeatRunEvents.payload,
      createdAt: heartbeatRunEvents.createdAt,
    }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, input.companyId),
      eq(heartbeatRunEvents.runId, input.runId),
      inArray(heartbeatRunEvents.eventType, ["item.started", "item.completed"]),
      sql`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,kind}' in ('userMessage', 'steering_acknowledgement')`,
    )).orderBy(asc(heartbeatRunEvents.seq)).limit(500),
    executor.select({ id: issueComments.id, createdAt: issueComments.createdAt })
      .from(issueComments)
      .where(and(
        eq(issueComments.companyId, input.companyId),
        inArray(issueComments.id, acknowledgements.map(([id]) => id)),
      )),
  ]);

  const sentAtById = new Map(sentComments.map(comment => [comment.id, finiteMs(
    comment.createdAt instanceof Date ? comment.createdAt.toISOString() : comment.createdAt,
  )]));
  const inputsById = new Map<string, { atMs?: number; afterEventSeq: number }>();
  let hasInputs = false;
  for (const row of events) {
    const prp = parseObject(parseObject(row.payload).prpEvent);
    const payload = parseObject(prp.payload);
    if (payload.kind !== "userMessage") continue;
    if (row.eventType !== "item.started" && row.eventType !== "item.completed") continue;
    const itemId = typeof prp.itemId === "string" ? prp.itemId : "";
    if (!itemId || inputsById.has(itemId)) continue;
    // A slash command is control evidence, not a person's question read.
    if (typeof payload.text === "string" && /^\/compact(?:\s|$)/.test(payload.text.trim())) continue;
    hasInputs = true;
    inputsById.set(itemId, { atMs: eventMs(row, prp), afterEventSeq: row.seq });
  }

  const slots: RunSteeringSlot[] = [];
  for (const [id, value] of acknowledgements) {
    const ack = parseObject(value);
    const turnId = typeof ack.turnId === "string" ? ack.turnId : "";
    const input = inputsById.get(`${turnId}:input:${id}`);
    let readMs: number | undefined;
    let afterEventSeq: number | undefined;
    if (input) {
      readMs = input.atMs;
      afterEventSeq = input.afterEventSeq;
    } else if (!hasInputs) {
      readMs = finiteMs(ack.acknowledgedAt);
      afterEventSeq = typeof ack.afterEventSeq === "number" && Number.isSafeInteger(ack.afterEventSeq)
        ? ack.afterEventSeq : undefined;
    }
    slots.push({
      id,
      ...(sentAtById.get(id) === undefined ? {} : { atMs: sentAtById.get(id)! }),
      readMs: readMs ?? Number.POSITIVE_INFINITY,
      ...(afterEventSeq === undefined ? {} : { afterEventSeq }),
    });
  }
  return slots.sort((a, b) =>
    (a.afterEventSeq ?? Number.POSITIVE_INFINITY) - (b.afterEventSeq ?? Number.POSITIVE_INFINITY)
    || a.readMs - b.readMs
    || (a.atMs ?? Number.POSITIVE_INFINITY) - (b.atMs ?? Number.POSITIVE_INFINITY)
    || a.id.localeCompare(b.id));
}

/** The comment's heard steering slot: count the read boundaries it was saved after. */
export function steeringSlotForCommentTime(
  createdAt: string | Date | null | undefined,
  slots?: readonly RunSteeringSlot[] | null,
): number | undefined {
  if (!slots?.length) return 0;
  const ms = createdAt instanceof Date ? createdAt.getTime()
    : typeof createdAt === "string" ? Date.parse(createdAt) : Number.NaN;
  if (!Number.isFinite(ms)) return undefined;
  let slot = 0;
  for (const steer of slots) {
    const boundary = Number.isFinite(steer.readMs)
      ? steer.readMs
      : steer.atMs !== undefined && Number.isFinite(steer.atMs) ? steer.atMs : Number.POSITIVE_INFINITY;
    if (Number.isFinite(boundary) && boundary <= ms) slot += 1;
  }
  return slot;
}

/** The final's steering slot, by the same read cursor the thread's segments use. */
export function steeringSlotForRunEvent(
  event: { seq?: number; atMs?: number },
  slots?: readonly RunSteeringSlot[] | null,
): number {
  if (!slots?.length) return 0;
  let slot = 0;
  for (const steer of slots) {
    const before = steer.afterEventSeq !== undefined && event.seq !== undefined
      ? event.seq <= steer.afterEventSeq
      : event.atMs !== undefined && Number.isFinite(steer.readMs)
        ? event.atMs < steer.readMs
        : true;
    if (!before) slot += 1;
  }
  return slot;
}
