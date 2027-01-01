import { activityLog, heartbeatRunEvents, type Db } from "@paperclipai/db";
import { isUuidLike, type LiveEvent } from "@paperclipai/shared";
import { sql, type SQL } from "drizzle-orm";
import { withoutHeldOutput } from "../redaction.js";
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
  | ["g", companies?: string[]];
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

type SourceRow = { kind: "r" | "a" | "s"; company_id: string; id: string; row: Record<string, unknown> };
export type LiveEventSourceRows = ReadonlyMap<string, SourceRow>;
const rowKey = (kind: string, companyId: string, id: number | string) => `${kind}:${companyId}:${id}`;

function statusRunId(entry: LiveEventEntry) {
  if (entry[0] !== "f" || entry[1].type !== "heartbeat.run.status") return undefined;
  const { runId } = entry[1].payload;
  return typeof runId === "string" && isUuidLike(runId) ? runId : undefined;
}

export function needsLiveEventSourceRow(entry: LiveEventEntry) {
  return entry[0] === "a" || entry[0] === "r" || statusRunId(entry) !== undefined;
}

export async function readLiveEventSourceRows(db: Db, entries: readonly LiveEventEntry[]) {
  const runs = [], activity = [], statuses = [];
  for (const entry of entries) {
    if (entry[0] === "r") runs.push({ company_id: entry[1], id: entry[2] });
    else if (entry[0] === "a") activity.push({ company_id: entry[1], id: entry[2] });
    else if (entry[0] === "f") {
      const id = statusRunId(entry);
      if (id) statuses.push({ company_id: entry[1].companyId, id });
    }
  }
  const selects: SQL[] = [];
  if (runs.length) selects.push(sql`select 'r' as kind, event.company_id, event.id::text as id, to_jsonb(event) as row
    from jsonb_to_recordset(${JSON.stringify(runs)}::jsonb) as key(company_id uuid, id bigint)
    join heartbeat_run_events event on event.company_id = key.company_id and event.id = key.id`);
  if (activity.length) selects.push(sql`select 'a' as kind, event.company_id, event.id::text as id, to_jsonb(event) as row
    from jsonb_to_recordset(${JSON.stringify(activity)}::jsonb) as key(company_id uuid, id uuid)
    join activity_log event on event.company_id = key.company_id and event.id = key.id`);
  if (statuses.length) selects.push(sql`select 's' as kind, run.company_id, run.id::text as id, jsonb_build_object('status', run.status) as row
    from jsonb_to_recordset(${JSON.stringify(statuses)}::jsonb) as key(company_id uuid, id uuid)
    join heartbeat_runs run on run.company_id = key.company_id and run.id = key.id`);
  if (selects.length === 0) return new Map<string, SourceRow>();
  const rows = await db.transaction(async tx => {
    await tx.execute(sql`select set_config('statement_timeout', '2000', true)`);
    return tx.execute<SourceRow>(sql.join(selects, sql` union all `));
  }, { accessMode: "read only" });
  return new Map(rows.map(row => [rowKey(row.kind, row.company_id, row.id), row]));
}

export function supersededRunStatus(event: LiveEvent, rows: LiveEventSourceRows) {
  if (event.type !== "heartbeat.run.status" || typeof event.payload.runId !== "string") return false;
  const stored = rows.get(rowKey("s", event.companyId, event.payload.runId))?.row;
  return stored !== undefined && stored.status !== event.payload.status;
}

export function materializeLiveEvent(entry: RowEntry, rows: LiveEventSourceRows): LiveEvent | undefined {
  const [kind, companyId, rowId, id, createdAt] = entry;
  const stored = rows.get(rowKey(kind, companyId, rowId))?.row;
  if (!stored) return undefined;
  if (entry[0] === "a") {
    const payload = Object.fromEntries(Object.entries(activityFields).map(([key, column]) => [key, stored[column]]));
    if (payload.details != null) payload.details = activityLog.details.mapFromDriverValue(payload.details);
    return { id, companyId, createdAt, type: "activity.logged", payload: { ...payload, issueId: entry[5] } };
  }
  if (((entry[5] & hasMessage) && stored.message == null) || ((entry[5] & hasPayload) && stored.payload == null)) return undefined;
  const payload = { ...entry[6] };
  for (const [index, field] of knownRunFields.entries()) {
    if (!(entry[5] & (1 << index))) continue;
    const value = stored[runFields[field]];
    // A stored native event's held output is the control plane's recovery state, never delivered.
    payload[field] = field === "payload" && value != null
      ? withoutHeldOutput(heartbeatRunEvents.payload.mapFromDriverValue(value as string))
      : value;
  }
  return { id, companyId, createdAt, type: "heartbeat.run.event", payload };
}
