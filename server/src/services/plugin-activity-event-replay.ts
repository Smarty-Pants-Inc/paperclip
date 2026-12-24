import { createHash } from "node:crypto";
import { and, asc, desc, eq, inArray, isNull, or, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { activityLog, pluginState } from "@paperclipai/db";
import type { EventFilter, PluginEvent } from "@paperclipai/plugin-sdk";
import {
  activityActionsMatchingPluginEventPattern,
  activityEventCursorFor,
  activityLogCursorCreatedAtSql,
  buildPluginEventForActivityRow,
  compareActivityEventCursors,
  type ActivityEventCursor,
  type ActivityLogPluginEventRow,
} from "./activity-log.js";
import { pluginEventPassesFilter } from "./plugin-event-bus.js";

const CURSOR_NAMESPACE = "paperclip.activity_event_cursor";
const REPLAY_BATCH_SIZE = 200;

interface CursorStateValue {
  initialized: true;
  createdAt: string | null;
  id: string | null;
}

function cursorStateKey(eventPattern: string, filter: EventFilter | null): string {
  const digest = createHash("sha256")
    .update(JSON.stringify([eventPattern, filter ?? null]))
    .digest("hex");
  return `activity-event:${digest}`;
}

async function readCursorState(
  db: Db,
  pluginId: string,
  stateKey: string,
): Promise<{ initialized: boolean; cursor: ActivityEventCursor | null }> {
  const [row] = await db
    .select({ valueJson: pluginState.valueJson })
    .from(pluginState)
    .where(and(
      eq(pluginState.pluginId, pluginId),
      eq(pluginState.scopeKind, "instance"),
      isNull(pluginState.scopeId),
      eq(pluginState.namespace, CURSOR_NAMESPACE),
      eq(pluginState.stateKey, stateKey),
    ));
  if (!row) return { initialized: false, cursor: null };
  const value = row.valueJson as Partial<CursorStateValue> | null;
  return {
    initialized: value?.initialized === true,
    cursor: typeof value?.createdAt === "string" && typeof value?.id === "string"
      ? { createdAt: value.createdAt, id: value.id }
      : null,
  };
}

async function writeCursorState(
  db: Db,
  pluginId: string,
  stateKey: string,
  cursor: ActivityEventCursor | null,
): Promise<void> {
  const valueJson: CursorStateValue = {
    initialized: true,
    createdAt: cursor?.createdAt ?? null,
    id: cursor?.id ?? null,
  };
  const now = new Date();
  await db
    .insert(pluginState)
    .values({
      pluginId,
      scopeKind: "instance",
      scopeId: null,
      namespace: CURSOR_NAMESPACE,
      stateKey,
      valueJson,
      updatedAt: now,
    })
    .onConflictDoUpdate({
      target: [
        pluginState.pluginId,
        pluginState.scopeKind,
        pluginState.scopeId,
        pluginState.namespace,
        pluginState.stateKey,
      ],
      set: { valueJson, updatedAt: now },
    });
}

async function latestActivityCursor(db: Db): Promise<ActivityEventCursor | null> {
  const [row] = await db
    .select({
      id: activityLog.id,
      createdAtCursor: activityLogCursorCreatedAtSql().as("created_at_cursor"),
    })
    .from(activityLog)
    .orderBy(desc(activityLog.createdAt), desc(activityLog.id))
    .limit(1);
  return row ? { id: row.id, createdAt: row.createdAtCursor } : null;
}

async function fetchPendingActivityRows(
  db: Db,
  actions: { direct: string[]; normalized: string[] },
  cursor: ActivityEventCursor | null,
): Promise<ActivityLogPluginEventRow[]> {
  if (actions.direct.length === 0 && actions.normalized.length === 0) return [];
  const actionCondition = or(
    actions.direct.length > 0 ? inArray(activityLog.action, actions.direct) : undefined,
    actions.normalized.length > 0
      ? inArray(sql<string>`replace(${activityLog.action}, '.', '_')`, actions.normalized)
      : undefined,
  );
  const afterCursor = cursor
    ? sql`(${activityLog.createdAt} > ${cursor.createdAt}::timestamptz OR (${activityLog.createdAt} = ${cursor.createdAt}::timestamptz AND ${activityLog.id} > ${cursor.id}::uuid))`
    : undefined;
  return db
    .select({
      id: activityLog.id,
      companyId: activityLog.companyId,
      actorType: activityLog.actorType,
      actorId: activityLog.actorId,
      action: activityLog.action,
      entityType: activityLog.entityType,
      entityId: activityLog.entityId,
      agentId: activityLog.agentId,
      runId: activityLog.runId,
      responsibleUserId: activityLog.responsibleUserId,
      details: activityLog.details,
      createdAtCursor: activityLogCursorCreatedAtSql().as("created_at_cursor"),
    })
    .from(activityLog)
    .where(and(actionCondition, afterCursor))
    .orderBy(asc(activityLog.createdAt), asc(activityLog.id))
    .limit(REPLAY_BATCH_SIZE);
}

export interface PluginActivityEventSubscription {
  deliverLive(event: PluginEvent): Promise<void>;
  replay(): Promise<void>;
}

/**
 * Durable activity_log.id cursor for one plugin subscription: each derived
 * event keeps a stable eventId (the activity row id) and is delivered once per
 * subscription across restarts.
 */
export function createPluginActivityEventSubscription(options: {
  db: Db;
  pluginId: string;
  eventPattern: string;
  filter: EventFilter | null;
  notify: (event: PluginEvent) => void | Promise<void>;
}): PluginActivityEventSubscription {
  const actions = activityActionsMatchingPluginEventPattern(options.eventPattern);
  const stateKey = cursorStateKey(options.eventPattern, options.filter);
  let cursor: ActivityEventCursor | null = null;
  let stateLoaded = false;
  let queue: Promise<void> = Promise.resolve();

  async function ensureStateLoaded(): Promise<void> {
    if (stateLoaded) return;
    const state = await readCursorState(options.db, options.pluginId, stateKey);
    if (state.initialized) {
      cursor = state.cursor;
      stateLoaded = true;
      return;
    }
    // A new subscription starts at the current end of the log so a newly
    // installed add-on does not receive old history; a restart reuses the
    // durable cursor and replays everything committed after it.
    cursor = await latestActivityCursor(options.db);
    await writeCursorState(options.db, options.pluginId, stateKey, cursor);
    stateLoaded = true;
  }

  function runExclusive<T>(task: () => Promise<T>): Promise<T> {
    const result = queue.then(task, task);
    queue = result.then(() => undefined, () => undefined);
    return result;
  }

  async function deliverNow(event: PluginEvent): Promise<void> {
    const eventCursor = activityEventCursorFor(event);
    if (!eventCursor) {
      await options.notify(event);
      return;
    }
    if (cursor && compareActivityEventCursors(eventCursor, cursor) <= 0) return;
    await options.notify(event);
    cursor = eventCursor;
    await writeCursorState(options.db, options.pluginId, stateKey, cursor);
  }

  return {
    async deliverLive(event: PluginEvent): Promise<void> {
      if (!activityEventCursorFor(event)) {
        await options.notify(event);
        return;
      }
      await ensureStateLoaded();
      await runExclusive(() => deliverNow(event));
    },

    async replay(): Promise<void> {
      if (actions.direct.length === 0 && actions.normalized.length === 0) return;
      await ensureStateLoaded();
      await runExclusive(async () => {
        while (true) {
          const rows = await fetchPendingActivityRows(options.db, actions, cursor);
          if (rows.length === 0) break;
          for (const row of rows) {
            const event = buildPluginEventForActivityRow(row);
            const rowCursor = { id: row.id, createdAt: row.createdAtCursor };
            if (!event || !pluginEventPassesFilter(event, options.filter)) {
              if (!cursor || compareActivityEventCursors(rowCursor, cursor) > 0) {
                cursor = rowCursor;
                await writeCursorState(options.db, options.pluginId, stateKey, cursor);
              }
              continue;
            }
            await deliverNow(event);
            if (!cursor || compareActivityEventCursors(rowCursor, cursor) > 0) {
              cursor = rowCursor;
              await writeCursorState(options.db, options.pluginId, stateKey, cursor);
            }
          }
        }
      });
    },
  };
}
