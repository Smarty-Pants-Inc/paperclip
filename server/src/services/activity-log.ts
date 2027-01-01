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
import type { PluginEventBus } from "./plugin-event-bus.js";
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

function eventTypeForActivityAction(action: string): PluginEventType | null {
  if (PLUGIN_EVENT_SET.has(action)) return action as PluginEventType;
  return ACTIVITY_ACTION_TO_PLUGIN_EVENT[action.replaceAll(".", "_")] ?? null;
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

export const CALL_ACTIVITY_ACTIONS: readonly string[] = ["board_api_key.called", "mcp.tool_called"];

// Call labels can identify the machine even if instance log censorship is off.
// Do not apply username substitution to route patterns or operation names.
const redactCallDetails: ActivityDetailsRedactor = details => {
  if (!details) return null;
  const safe = sanitizeRecord(details);
  for (const field of ["keyName", "connectionName", "clientName"]) {
    if (typeof safe[field] === "string") safe[field] = redactCurrentUserValue(safe[field]);
  }
  return safe;
};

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
    case "board_api_key.called":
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
  const pluginEventType = CALL_ACTIVITY_ACTIONS.includes(input.action) ? null : eventTypeForActivityAction(input.action);
  const pluginEvent: PluginEvent | null = pluginEventType
    ? {
        eventId: randomUUID(),
        eventType: pluginEventType,
        occurredAt: new Date().toISOString(),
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
      }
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
  const prepared = await prepareActivityRow(db, input,
    CALL_ACTIVITY_ACTIONS.includes(input.action) ? { redactor: redactCallDetails } : options);
  const insert = (runner: Pick<Db, "insert">) =>
    runner
      .insert(activityLog)
      .values(buildActivityLogRow(prepared, receipt))
      .returning({ id: activityLog.id });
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
      crossProcessWorkEnabled() ? activity?.id : undefined,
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

/** A company that a call may have made its actor a member of. */
export type CallJoining = {
  companyId: string;
  /**
   * The transaction that makes it a member. Without one, the call has found the
   * membership, so any membership proves it, even one that has ended since.
   */
  transactionId?: string;
  /** The version of an earlier membership that it found there. Only a newer one can be its own. */
  found?: string | null;
};

export type CallTimeLimits = {
  /** For a lock that somebody else holds. */
  lockMs: number;
  /** For a whole statement, such a wait included. */
  statementMs: number;
};

/**
 * Sends the limits and the work on these values in one message, which the
 * database runs as one transaction. So a slow way to it costs one round trip, not one
 * for each step, and nothing stays open if an answer gets lost or an attempt fails.
 */
async function briefly(db: Db, { lockMs, statementMs }: CallTimeLimits, values: object[], statement: (values: string) => string) {
  // Only a message without parameters can hold two statements. In E'' nothing but these two has a meaning.
  const literal = `E'${JSON.stringify(values).replace(/['\\]/g, "$&$&")}'`;
  // Before the server stops, it leaves a slow write to the database. That must go on even if it checks for clients that have left.
  const results = await db.execute(sql.raw(`select set_config('lock_timeout', '${lockMs}', true), set_config('statement_timeout', '${statementMs}', true),
      set_config('client_connection_check_interval', '0', true);
    ${statement(literal)}`));
  return results[results.length - 1] as unknown as Record<string, unknown>[];
}

/**
 * Tells for each call whether its actor did join, or undefined while that isn't
 * decided. Asks the database, not the request: a membership can be saved
 * although its answer got lost, even some time later, and it can have ended since.
 */
export async function callsThatJoined(db: Db, calls: { actorId: string; joining: CallJoining }[], limits: CallTimeLimits) {
  const outcomes = await briefly(db, limits, calls.map(({ actorId, joining }, index) => ({ index, actorId, ...joining })), values => `
    select call.index, case
      when member.status = 'active' then 'joined'
      when call."transactionId" is null then case when member.id is not null then 'joined' end
      -- After a failover, the database may not know the transaction, and asking for it would fail.
      -- Or it has given its number to another one, which hasn't touched the membership.
      when call."transactionId" < pg_current_xact_id() then case
        when not pg_visible_in_snapshot(call."transactionId", pg_current_snapshot()) then 'in progress'
        when member.id is not null and member.xmin::text is distinct from call.found then pg_xact_status(call."transactionId")
      end
    end as outcome
    from jsonb_to_recordset(${values}) as call (index int, "actorId" text, "companyId" uuid, "transactionId" xid8, found text)
    left join company_memberships member on member.company_id = call."companyId"
      and member.principal_type = 'user' and member.principal_id = call."actorId"`);
  const byIndex = new Map(outcomes.map(row => [row.index, row.outcome]));
  return calls.map((_, index) => {
    const outcome = byIndex.get(index);
    return outcome === "in progress" ? undefined : outcome === "joined" || outcome === "committed";
  });
}

/** Saves rows about calls, which reach no viewer or plugin live. A row whose ID is already saved is left as it is. */
export async function saveCallActivities(
  db: Db,
  calls: { id: string; row: LogActivityInput }[],
  limits: CallTimeLimits & { budgetMs: number; lockWaits: number },
) {
  const prepared = await prepareActivityRows(db, calls.map(call => call.row), { redactor: redactCallDetails });
  // Keep data outside the dollar-quoted program. Decode the fields inside each
  // savepoint, so a bad value can't keep the whole batch from being read.
  const [answer] = await briefly(db, limits, prepared.map((row, index) => buildActivityLogRow(row, { id: calls[index]!.id })), values => `
    select set_config('paperclip.call_rows', ${values}, true) is not null;
    do $write$
    declare
      batch json[] := array(select json_array_elements(current_setting('paperclip.call_rows')::json));
      last_row int := cardinality(batch);
      outcomes text[] := array_fill(null::text, array[last_row]);
      deadline timestamptz := clock_timestamp() + interval '${limits.budgetMs} milliseconds';
      saved_any boolean := false;
      locks int := 0;
      whole int4range := int4range(1, last_row, '[]');
      pending int4range[] := array[whole];
      part int4range;
      lo int;
      hi int;
      mid int;
    begin
      set constraints all immediate;
      while cardinality(pending) > 0 loop
        part := pending[1];
        pending := pending[2:];
        lo := lower(part);
        hi := upper(part) - 1;
        begin
          insert into "activity_log" (id, company_id, actor_type, actor_id, action, entity_type, entity_id, responsible_user_id, details)
          select id, "companyId", "actorType", "actorId", action, "entityType", "entityId", "responsibleUserId", details
          from unnest(batch[lo:hi]) item, json_to_record(item) as call (id uuid, "companyId" uuid, "actorType" text,
            "actorId" text, action text, "entityType" text, "entityId" text, "responsibleUserId" text, details jsonb)
          on conflict (id) do nothing;
          outcomes[lo:hi] := array_fill('saved'::text, array[hi - lo + 1]);
          exit when part = whole;
          -- The fault may be over. Try one insert instead of many; saved IDs are skipped.
          if not saved_any and cardinality(pending) > 2 then
            pending := whole || pending;
          end if;
          saved_any := true;
        exception when others or assert_failure then
          -- Even an internal error can come from a trigger on just one row.
          if sqlstate = '55P03' then
            locks := locks + 1;
            if locks = 1 then perform set_config('lock_timeout', '10ms', true); end if;
          elsif sqlstate ~ '^(08|25|28|3D|40|53|57|58)' then
            raise;
          end if;
          if lo = hi then
            outcomes[lo] := sqlstate;
          elsif part <> whole or not saved_any then
            -- Leave the bigger parts ahead of these halves. A second try of
            -- the whole batch already has its remaining parts in the queue.
            mid := (lo + hi) / 2;
            pending := pending || array[int4range(lo, mid, '[]'), int4range(mid + 1, hi, '[]')];
          end if;
        end;
        -- Always try the original batch, even with no time for smaller parts.
        exit when not saved_any and locks > ${limits.lockWaits};
        exit when clock_timestamp() >= deadline;
      end loop;
      perform set_config('paperclip.call_outcomes', json_build_object('rows', outcomes, 'locked', locks > 0)::text, true);
    end $write$;
    select current_setting('paperclip.call_outcomes')::json as outcomes`);
  // "saved" includes a retry whose original answer was lost. Null means we hit a limit.
  return answer!.outcomes as { rows: (string | null)[]; locked: boolean };
}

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
      .returning({ id: activityLog.id });
  };

  const hasIssueEntity = preparedRows.some(({ input }) => input.entityType === "issue");
  const insertedActivities = await writeOwnedActivity(db, hasIssueEntity, insertBatch);

  let index = 0;
  for (const { input, redactedDetails, responsibleUserId } of preparedRows) {
    const publication = buildActivityPublication(
      input,
      redactedDetails,
      responsibleUserId,
      activityIds?.[index++],
    );
    if (postCommitPublications) {
      postCommitPublications.push(publication);
    } else {
      publishActivity(publication);
    }
  }

  return insertedActivities;
}
