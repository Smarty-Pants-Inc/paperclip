import { isDashboardActivity } from "./responsibility-privacy.js";
import { notifyActiveRunSilence } from "./live-run-recovery-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { isReadableEventHint } from "./public-mcp/event-hints.js";
import { beginRunPhase } from "./execution-preparation-timing.js";
import { retryTransientLockContention } from "./transient-lock-contention.js";
import type { ActivityPublication } from "../types/activity-publication.js";
export type { ActivityPublication } from "../types/activity-publication.js";
import { randomUUID } from "node:crypto";
import { and, eq, is, sql } from "drizzle-orm";
import { PgTransaction } from "drizzle-orm/pg-core";
import type { Db } from "@paperclipai/db";

/** Activity persistence needs query/transaction capability, not a pool client. */
type ActivityDb = Pick<Db, "select" | "insert" | "update" | "transaction">;
import { activityLog, afterTransactionCommit, agentApiKeys, companies, heartbeatRuns, issues } from "@paperclipai/db";
import { isUuidLike, PLUGIN_EVENT_TYPES, type PluginEventType } from "@paperclipai/shared";
import type { PluginEvent } from "@paperclipai/plugin-sdk";
import { publishLiveEvent } from "./live-events.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { redactCurrentUserValue } from "../log-redaction.js";
import { sanitizeRecord } from "../redaction.js";
import { storableJson } from "./storable-json.fork.js";
import { logger } from "../middleware/logger.js";
import { matchesPluginEventPattern, type PluginEventBus } from "./plugin-event-bus.js";
import { instanceSettingsService } from "./instance-settings.js";

const PLUGIN_EVENT_SET: ReadonlySet<string> = new Set(PLUGIN_EVENT_TYPES);
const ACTIVITY_ACTION_TO_PLUGIN_EVENT: Readonly<Record<string, PluginEventType>> = {
  // Child creation routes (POST /issues/:id/children, accepted-plan
  // decompositions) log only `issue.child_created`. Bridge it so plugins
  // subscribed to `issue.created` observe every new issue, not just top-level
  // creations. The activity row carries entityType "issue" and the new child
  // issue id, so the bridged payload matches a top-level creation.
  issue_child_created: "issue.created",
  issue_comment_added: "issue.comment.created",
  issue_comment_created: "issue.comment.created",
  issue_document_created: "issue.document.created",
  issue_document_updated: "issue.document.updated",
  issue_document_deleted: "issue.document.deleted",
  issue_blockers_updated: "issue.relations.updated",
  issue_recovery_action_created: "issue.recovery.assigned",
  issue_execution_recovery_handed_off: "issue.recovery.assigned",
  approval_approved: "approval.decided",
  approval_rejected: "approval.decided",
  approval_revision_requested: "approval.decided",
  budget_soft_threshold_crossed: "budget.incident.opened",
  budget_hard_threshold_crossed: "budget.incident.opened",
  budget_incident_resolved: "budget.incident.resolved",
};

let _pluginEventBus: PluginEventBus | null = null;

/** Wire the plugin event bus so domain events are forwarded to plugins. */
export function setPluginEventBus(bus: PluginEventBus): void {
  if (_pluginEventBus) {
    logger.warn("setPluginEventBus called more than once, replacing existing bus");
  }
  _pluginEventBus = bus;
}

export function eventTypeForActivityAction(action: string): PluginEventType | null {
  if (PLUGIN_EVENT_SET.has(action)) return action as PluginEventType;
  return ACTIVITY_ACTION_TO_PLUGIN_EVENT[action.replaceAll(".", "_")] ?? null;
}

/**
 * Activity actions whose derived plugin event matches the subscription pattern:
 * `direct` are exact PLUGIN_EVENT_TYPES actions, while `normalized` are
 * ACTIVITY_ACTION_TO_PLUGIN_EVENT keys matched after dots become underscores.
 */
export function activityActionsMatchingPluginEventPattern(eventPattern: string): {
  direct: string[];
  normalized: string[];
} {
  const direct = PLUGIN_EVENT_TYPES.filter((eventType) =>
    matchesPluginEventPattern(eventType, eventPattern));
  const normalized = Object.entries(ACTIVITY_ACTION_TO_PLUGIN_EVENT)
    .filter(([, eventType]) => matchesPluginEventPattern(eventType, eventPattern))
    .map(([action]) => action);
  return { direct, normalized };
}

/** Exact UTC text for a durable activity_log.id cursor key (created_at, id). */
export function activityLogCursorCreatedAtSql() {
  return sql<string>`to_char(${activityLog.createdAt} AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`;
}

export interface ActivityEventCursor {
  createdAt: string;
  id: string;
}

const ACTIVITY_EVENT_CURSOR = Symbol("paperclip.activityEventCursor");

function attachActivityEventCursor(event: PluginEvent, cursor: ActivityEventCursor): PluginEvent {
  Object.defineProperty(event, ACTIVITY_EVENT_CURSOR, {
    value: cursor,
    enumerable: false,
    configurable: true,
  });
  return event;
}

export function activityEventCursorFor(event: PluginEvent): ActivityEventCursor | null {
  const raw = (event as unknown as Record<symbol, unknown>)[ACTIVITY_EVENT_CURSOR];
  if (!raw || typeof raw !== "object") return null;
  const cursor = raw as Partial<ActivityEventCursor>;
  return typeof cursor.createdAt === "string" && typeof cursor.id === "string"
    ? { createdAt: cursor.createdAt, id: cursor.id }
    : null;
}

export function compareActivityEventCursors(a: ActivityEventCursor, b: ActivityEventCursor): number {
  if (a.createdAt !== b.createdAt) return a.createdAt < b.createdAt ? -1 : 1;
  if (a.id !== b.id) return a.id < b.id ? -1 : 1;
  return 0;
}

export interface ActivityLogPluginEventRow {
  id: string;
  companyId: string;
  actorType: string;
  actorId: string;
  action: string;
  entityType: string;
  entityId: string;
  agentId: string | null;
  runId: string | null;
  responsibleUserId: string | null;
  details: Record<string, unknown> | null;
  createdAtCursor: string;
}

export function buildPluginEventForActivityRow(row: ActivityLogPluginEventRow): PluginEvent | null {
  const eventType = eventTypeForActivityAction(row.action);
  if (!eventType) return null;
  const event: PluginEvent = {
    eventId: row.id,
    eventType,
    occurredAt: row.createdAtCursor,
    actorId: row.actorId,
    actorType: row.actorType as PluginEvent["actorType"],
    entityId: row.entityId,
    entityType: row.entityType,
    companyId: row.companyId,
    payload: {
      ...(row.details ?? {}),
      agentId: row.agentId ?? null,
      runId: row.runId ?? null,
      responsibleUserId: row.responsibleUserId ?? null,
    },
  };
  return attachActivityEventCursor(event, { id: row.id, createdAt: row.createdAtCursor });
}

export function publishPluginDomainEvent(event: PluginEvent): void {
  if (!_pluginEventBus) return;
  void _pluginEventBus.emit(event).then(({ errors }) => {
    for (const { pluginId, error } of errors) {
      logger.warn({ pluginId, eventType: event.eventType, err: error }, "plugin event handler failed");
    }
  }).catch(() => {});
}

export interface LogActivityInput {
  companyId: string;
  actorType: "agent" | "user" | "system" | "plugin";
  actorId: string;
  action: string;
  entityType: string;
  entityId: string;
  agentId?: string | null;
  runId?: string | null;
  agentApiKeyId?: string | null;
  issueId?: string | null;
  details?: Record<string, unknown> | null;
  responsibleUserIdOverride?: string | null;
  authorization?: { action: string; operation: string; reason: string };
}


export type ActivityDetailsRedactor = (
  details: Record<string, unknown> | null,
) => Record<string, unknown> | null;

export interface PersistActivityOptions {
  redactor?: ActivityDetailsRedactor;
}

export async function createActivityDetailsRedactor(db: ActivityDb): Promise<ActivityDetailsRedactor> {
  const currentUserRedactionOptions = {
    enabled: (await instanceSettingsService(db).getGeneral()).censorUsernameInLogs,
  };
  return (details: Record<string, unknown> | null) => (
    details ? redactCurrentUserValue(sanitizeRecord(storableJson(details)), currentUserRedactionOptions) : null
  );
}

export async function redactActivityDetails(db: ActivityDb, details: Record<string, unknown> | null) {
  if (!details) return null;
  return (await createActivityDetailsRedactor(db))(details);
}

function readNonEmptyString(value: unknown) {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : null;
}

export async function resolveResponsibleUserIdForActivity(db: ActivityDb, input: LogActivityInput) {
  if (input.responsibleUserIdOverride !== undefined) {
    return readNonEmptyString(input.responsibleUserIdOverride);
  }
  if (input.actorType === "user") return readNonEmptyString(input.actorId);

  const runId = readNonEmptyString(input.runId);
  if (runId && isUuidLike(runId)) {
    const run = await db
      .select({ responsibleUserId: heartbeatRuns.responsibleUserId })
      .from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, runId)))
      .then((rows) => rows[0] ?? null);
    const runResponsibleUserId = readNonEmptyString(run?.responsibleUserId);
    if (runResponsibleUserId) return runResponsibleUserId;
  }

  const issueIdCandidate = readNonEmptyString(input.issueId)
    ?? (input.entityType === "issue" ? readNonEmptyString(input.entityId) : null);
  const issueId = isUuidLike(issueIdCandidate) ? issueIdCandidate : null;
  if (issueId) {
    const issue = await db
      .select({
        responsibleUserId: issues.responsibleUserId,
        createdByUserId: issues.createdByUserId,
      })
      .from(issues)
      .where(and(eq(issues.companyId, input.companyId), eq(issues.id, issueId)))
      .then((rows) => rows[0] ?? null);
    const issueResponsibleUserId = readNonEmptyString(issue?.responsibleUserId)
      ?? readNonEmptyString(issue?.createdByUserId);
    if (issueResponsibleUserId) return issueResponsibleUserId;
  }

  const agentApiKeyId = readNonEmptyString(input.agentApiKeyId);
  const agentId = readNonEmptyString(input.agentId);
  if (agentApiKeyId && isUuidLike(agentApiKeyId)) {
    const apiKey = await db
      .select({ responsibleUserId: agentApiKeys.responsibleUserId })
      .from(agentApiKeys)
      .where(and(
        eq(agentApiKeys.companyId, input.companyId),
        eq(agentApiKeys.id, agentApiKeyId),
        ...(agentId && isUuidLike(agentId) ? [eq(agentApiKeys.agentId, agentId)] : []),
      ))
      .then((rows) => rows[0] ?? null);
    const apiKeyResponsibleUserId = readNonEmptyString(apiKey?.responsibleUserId);
    if (apiKeyResponsibleUserId) return apiKeyResponsibleUserId;
  }

  const company = await db
    .select({ defaultResponsibleUserId: companies.defaultResponsibleUserId })
    .from(companies)
    .where(eq(companies.id, input.companyId))
    .then((rows) => rows[0] ?? null);
  return readNonEmptyString(company?.defaultResponsibleUserId);
}

// Fork: audit rows that are saved but never sent to live sockets. A run page lists provider traces every 3 seconds while the
// run is queued or running, and each list call writes one of these rows. Sent live, each row reaches every open page of the
// company, and each page then refetches the company list. The row stays as it was; the activity feed shows it on its next fetch.
// An agent's tool calls each write three or four such rows. The change a call makes has its own live event, and the reply shows
// the call itself; the row of a call that went well only records it. One that was refused, failed or is not known to have
// worked is sent live, whatever its action is called.
function isRowOnlyActivity({ action, details }: Record<string, unknown>): boolean {
  const { decision, outcome, operationId } = (details ?? {}) as Record<string, unknown>;
  switch (action) {
    case "provider_trace.metadata_listed":
      return true;
    case "tool_gateway.discovery":
    case "tool_gateway.call_allowed":
    case "tool_gateway.call_completed":
      return decision === "allow";
    case "runner.artifact_install":
      return outcome === "started" || outcome === "completed";
    case "runner.api_called":
      // Sent live: the receipt of a change to a task, other than a comment on it. While a reply runs, the task's open page
      // leaves the task's own event for later and reads the new title, status or owner on this one; a chat marks a deleted task.
      return outcome === "succeeded" && !/ \/api\/issues\/\{\w+\}(?!\/comments)/.test(String(operationId));
    default:
      return false;
  }
}

export function publishActivity(publication: ActivityPublication) {
  const finish = beginRunPhase("execution.realtime");
  try {
    // Fork: see isRowOnlyActivity. No plugin event maps to these actions, so there is nothing else to send.
    if (isRowOnlyActivity(publication.payload)) return;
    if (isDashboardActivity(publication.payload.entityType)) {
      // The company bus carries only an invalidation. Each viewer fetches their own data.
      publishLiveEvent({
        companyId: publication.companyId,
        type: "activity.logged",
        payload: { action: "responsibility.dashboard_changed", entityType: "responsibility" },
      });
      return;
    }
    // Fork: a refused call is recorded with the id its caller used, which can be a task's number. No page can open that
    // task, and the check of who may see it fails for every open page, which makes each of them load everything again.
    const { entityType, entityId } = publication.payload;
    if (entityType !== "issue" || isReadableEventHint(`task:${entityId}`)) publishLiveEvent({
      companyId: publication.companyId,
      type: "activity.logged",
      payload: publication.payload,
    }, crossProcessWorkEnabled() && publication.activityId ? { activityId: publication.activityId } : undefined);
    if (publication.pluginEvent) publishPluginDomainEvent(publication.pluginEvent);
  } finally { finish(); }
}

function buildRawActivityDetails(input: LogActivityInput): Record<string, unknown> | null {
  return input.authorization
    ? {
        ...input.details,
        permissionDecision: input.authorization,
        ...(input.agentApiKeyId ? { agentApiKeyId: input.agentApiKeyId } : {}),
      }
    : (input.details ?? null);
}

async function prepareActivityRows(
  db: ActivityDb,
  inputs: readonly LogActivityInput[],
  options?: PersistActivityOptions,
) {
  if (inputs.length === 0) return [];
  const rawDetailsList = inputs.map(buildRawActivityDetails);
  const needsRedactor = rawDetailsList.some((raw) => raw !== null);
  const [redactor, responsibleUserIds] = await Promise.all([
    needsRedactor
      ? (options?.redactor
          ? Promise.resolve(options.redactor)
          : createActivityDetailsRedactor(db))
      : Promise.resolve<ActivityDetailsRedactor | null>(null),
    Promise.all(inputs.map((input) => resolveResponsibleUserIdForActivity(db, input))),
  ]);
  return inputs.map((input, index) => {
    const rawDetails = rawDetailsList[index]!;
    if (rawDetails !== null && !redactor) {
      throw new Error("Activity details redactor is required for non-null activity details");
    }
    return {
      input,
      redactedDetails: rawDetails === null ? null : redactor!(rawDetails),
      responsibleUserId: responsibleUserIds[index]!,
    };
  });
}

async function prepareActivityRow(
  db: ActivityDb,
  input: LogActivityInput,
  options?: PersistActivityOptions,
) {
  const [prepared] = await prepareActivityRows(db, [input], options);
  return prepared!;
}

async function notifyIssueActivitySideEffects(runner: Db, input: LogActivityInput) {
  if (input.entityType !== "issue") return;
  // Fork: a refused call is recorded with the id the caller used, which can be a task's number. The row stays; no
  // subscription can name that id, so there is nobody to notify.
  const hint = `task:${input.entityId}`;
  if (isReadableEventHint(hint)) await notifyDeliveryWork(runner, DELIVERY_QUEUES.mcpEvents, hint);
  if (
    input.runId &&
    input.action === "issue.updated" &&
    ["done", "cancelled"].includes(String(input.details?.status))
  ) {
    await notifyActiveRunSilence(runner, {
      companyId: input.companyId,
      runId: input.runId,
    });
  }
}

function buildActivityPublication(
  input: LogActivityInput,
  redactedDetails: Record<string, unknown> | null,
  responsibleUserId: string | null,
  activityId?: string,
  activityCreatedAt?: string,
): ActivityPublication {
  const payload = {
    issueId: input.issueId ?? (input.entityType === "issue" ? input.entityId : null),
    actorType: input.actorType,
    actorId: input.actorId,
    action: input.action,
    entityType: input.entityType,
    entityId: input.entityId,
    agentId: input.agentId ?? null,
    runId: input.runId ?? null,
    responsibleUserId,
    details: redactedDetails,
  };
  const pluginEventType = eventTypeForActivityAction(input.action);
  const pluginEvent: PluginEvent | null = pluginEventType
    ? (() => {
        const event: PluginEvent = {
          eventId: activityId ?? randomUUID(),
          eventType: pluginEventType,
          occurredAt: activityCreatedAt ?? new Date().toISOString(),
          actorId: input.actorId,
          actorType: input.actorType,
          entityId: input.entityId,
          entityType: input.entityType,
          companyId: input.companyId,
          payload: {
            ...redactedDetails,
            agentId: input.agentId ?? null,
            runId: input.runId ?? null,
            responsibleUserId,
          },
        };
        return activityId && activityCreatedAt
          ? attachActivityEventCursor(event, { id: activityId, createdAt: activityCreatedAt })
          : event;
      })()
    : null;
  const publication: ActivityPublication = { companyId: input.companyId, payload, pluginEvent };
  if (activityId) publication.activityId = activityId;
  return publication;
}

function buildActivityLogRow(
  prepared: Awaited<ReturnType<typeof prepareActivityRow>>,
  receipt?: { id: string },
) {
  const { input, redactedDetails, responsibleUserId } = prepared;
  return {
    ...(receipt ? { id: receipt.id } : {}),
    companyId: input.companyId,
    actorType: input.actorType,
    actorId: input.actorId,
    action: input.action,
    entityType: input.entityType,
    entityId: input.entityId,
    agentId: input.agentId ?? null,
    runId: input.runId ?? null,
    responsibleUserId,
    details: redactedDetails,
  };
}

// An activity insert takes foreign-key share locks on the referenced company,
// agent and run rows. A concurrent writer that holds one of those rows and then
// asks for another that this insert already share-locked makes Postgres abort
// one side with a deadlock (40P01). When this module owns the write, the
// rollback leaves nothing behind, so the write can safely run again. A
// caller-owned transaction is aborted as a whole, so only its owner can retry.
async function writeOwnedActivity<T>(
  db: ActivityDb,
  needsTransaction: boolean,
  write: (runner: Db) => Promise<T>,
): Promise<T> {
  if (is(db, PgTransaction)) return write(db as unknown as Db);
  return retryTransientLockContention(() =>
    needsTransaction
      ? db.transaction(async (tx) => write(tx as unknown as Db))
      : write(db as unknown as Db),
  );
}

export async function persistActivity(
  db: ActivityDb,
  input: LogActivityInput,
  receipt?: { id: string },
  options?: PersistActivityOptions,
) {
  const prepared = await prepareActivityRow(db, input, options);
  const insert = (runner: Pick<Db, "insert">) =>
    runner
      .insert(activityLog)
      .values(buildActivityLogRow(prepared, receipt))
      .returning({
        id: activityLog.id,
        createdAtCursor: activityLogCursorCreatedAtSql().as("created_at_cursor"),
      });
  const insertIssueActivity = async (runner: Db) => {
    await notifyIssueActivitySideEffects(runner, input);
    return insert(runner);
  };
  const [activity] =
    input.entityType === "issue"
      ? await writeOwnedActivity(db, true, insertIssueActivity)
      : await writeOwnedActivity(db, false, insert);

  return {
    activity,
    publication: buildActivityPublication(
      input,
      prepared.redactedDetails,
      prepared.responsibleUserId,
      activity?.id,
      activity?.createdAtCursor,
    ),
  };
}

export async function logActivity(
  db: ActivityDb,
  input: LogActivityInput,
  postCommitPublications?: ActivityPublication[],
  options?: PersistActivityOptions,
) {
  const { activity, publication } = await persistActivity(db, input, undefined, options);
  if (postCommitPublications) {
    postCommitPublications.push(publication);
  } else {
    publishActivity(publication);
  }
  return activity;
}

/** Fork: a person began a fresh session, for one task (`taskKey`) or for all of the agent's (null). It also lifts a refusal
 * (native-runtime/refused-conversation.fork.ts). */
export const SESSION_RESET_ACTION = "agent.runtime_session_reset";

/** Save in the caller's transaction, but tell viewers and plugins only after its outermost commit. */
export async function logActivityAfterCommit(tx: ActivityDb, input: LogActivityInput) {
  const { publication } = await persistActivity(tx, input);
  afterTransactionCommit(() => publishActivity(publication));
}

export async function logActivitiesBatch(
  db: Db,
  inputs: LogActivityInput[],
  postCommitPublications?: ActivityPublication[],
  options?: PersistActivityOptions,
) {
  if (inputs.length === 0) return [];
  if (inputs.length === 1) {
    const single = await logActivity(db, inputs[0]!, postCommitPublications, options);
    return single ? [single] : [];
  }

  const preparedRows = await prepareActivityRows(db, inputs, options);

  const activityIds = crossProcessWorkEnabled() ? preparedRows.map(() => randomUUID()) : undefined;
  const insertBatch = async (runner: Db) => {
    for (const { input } of preparedRows) {
      await notifyIssueActivitySideEffects(runner, input);
    }
    return runner
      .insert(activityLog)
      .values(activityIds
        ? preparedRows.map((prepared, index) => buildActivityLogRow(prepared, { id: activityIds[index]! }))
        : preparedRows.map(prepared => buildActivityLogRow(prepared)))
      .returning({
        id: activityLog.id,
        createdAtCursor: activityLogCursorCreatedAtSql().as("created_at_cursor"),
      });
  };

  const hasIssueEntity = preparedRows.some(({ input }) => input.entityType === "issue");
  const insertedActivities = await writeOwnedActivity(db, hasIssueEntity, insertBatch);

  let index = 0;
  for (const { input, redactedDetails, responsibleUserId } of preparedRows) {
    const inserted = insertedActivities[index];
    const activityId = inserted?.id ?? activityIds?.[index];
    index += 1;
    const publication = buildActivityPublication(
      input,
      redactedDetails,
      responsibleUserId,
      activityId,
      inserted?.createdAtCursor,
    );
    if (postCommitPublications) {
      postCommitPublications.push(publication);
    } else {
      publishActivity(publication);
    }
  }

  return insertedActivities;
}
