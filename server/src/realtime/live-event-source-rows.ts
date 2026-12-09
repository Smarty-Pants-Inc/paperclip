import { heartbeatRunEvents, type Db } from "@paperclipai/db";
import type { LiveEvent } from "@paperclipai/shared";
import { sql } from "drizzle-orm";
import type { LiveEventSource } from "../services/live-events.js";

const runFields = {
  runId: "run_id", agentId: "agent_id", seq: "seq", eventType: "event_type",
  stream: "stream", level: "level", color: "color", message: "message", payload: "payload",
} as const;
const activityFields = {
  actorType: "actor_type", actorId: "actor_id", action: "action", entityType: "entity_type", entityId: "entity_id",
  agentId: "agent_id", runId: "run_id", responsibleUserId: "responsible_user_id", details: "details",
} as const;

const knownRunFields = Object.keys(runFields) as (keyof typeof runFields)[];
const hasMessage = 1 << knownRunFields.length;
const hasPayload = hasMessage << 1;
export const MAX_RUN_SOURCE_FLAGS = (hasPayload << 1) - 1;
export type LiveEventEntry =
  | ["f", LiveEvent]
  | ["r", string, number, number, string, number, Record<string, unknown>]
  | ["a", string, string, number, string, unknown]
  | ["g"];
type RowEntry = Extract<LiveEventEntry, ["r" | "a", ...unknown[]]>;

export function liveEventEntry(event: LiveEvent, source?: LiveEventSource): LiveEventEntry {
  if (event.type === "activity.logged" && source && "activityId" in source) {
    return ["a", event.companyId, source.activityId, event.id, event.createdAt, event.payload.issueId];
  }
  if (event.type === "heartbeat.run.event" && source && "runEventId" in source) {
    let fields = 0;
    for (const [index, key] of knownRunFields.entries()) {
      if (Object.hasOwn(event.payload, key)) fields |= 1 << index;
    }
    if (event.payload.message != null) fields |= hasMessage;
    if (event.payload.payload != null) fields |= hasPayload;
    const extras = Object.fromEntries(Object.entries(event.payload).filter(([key]) => !Object.hasOwn(runFields, key)));
    return ["r", event.companyId, source.runEventId, event.id, event.createdAt, fields, extras];
  }
  return ["f", event];
}

type SourceRow = { kind: "r" | "a"; company_id: string; id: string; row: Record<string, unknown> };
const rowKey = (kind: string, companyId: string, id: number | string) => `${kind}:${companyId}:${id}`;

export async function readLiveEventSourceRows(db: Db, entries: RowEntry[]) {
  if (entries.length === 0) return new Map<string, SourceRow>();
  const runs = [], activity = [];
  for (const [kind, company_id, id] of entries) {
    if (kind === "r") runs.push({ company_id, id });
    else activity.push({ company_id, id });
  }
  const selectRuns = sql`select 'r' as kind, event.company_id, event.id::text as id, to_jsonb(event) as row
    from jsonb_to_recordset(${JSON.stringify(runs)}::jsonb) as key(company_id uuid, id bigint)
    join heartbeat_run_events event on event.company_id = key.company_id and event.id = key.id`;
  const selectActivity = sql`select 'a' as kind, event.company_id, event.id::text as id, to_jsonb(event) as row
    from jsonb_to_recordset(${JSON.stringify(activity)}::jsonb) as key(company_id uuid, id uuid)
    join activity_log event on event.company_id = key.company_id and event.id = key.id`;
  const rows = await db.execute<SourceRow>(runs.length && activity.length ? sql`${selectRuns} union all ${selectActivity}`
    : runs.length ? selectRuns : selectActivity);
  return new Map(rows.map(row => [rowKey(row.kind, row.company_id, row.id), row]));
}

export function materializeLiveEvent(entry: RowEntry, rows: ReadonlyMap<string, SourceRow>): LiveEvent | undefined {
  const [kind, companyId, rowId, id, createdAt] = entry;
  const stored = rows.get(rowKey(kind, companyId, rowId))?.row;
  if (!stored) return undefined;
  if (entry[0] === "a") {
    const payload = Object.fromEntries(Object.entries(activityFields).map(([key, column]) => [key, stored[column]]));
    return { id, companyId, createdAt, type: "activity.logged", payload: { ...payload, issueId: entry[5] } };
  }
  if (((entry[5] & hasMessage) && stored.message == null) || ((entry[5] & hasPayload) && stored.payload == null)) return undefined;
  const payload = { ...entry[6] };
  for (const [index, field] of knownRunFields.entries()) {
    if (!(entry[5] & (1 << index))) continue;
    const value = stored[runFields[field]];
    payload[field] = field === "payload" && value != null
      ? heartbeatRunEvents.payload.mapFromDriverValue(value as string)
      : value;
  }
  return { id, companyId, createdAt, type: "heartbeat.run.event", payload };
}
