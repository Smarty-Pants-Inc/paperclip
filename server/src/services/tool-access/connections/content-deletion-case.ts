import { createHmac, randomUUID, timingSafeEqual } from "node:crypto";
import { and, asc, desc, eq, notExists, notInArray, sql } from "drizzle-orm";
import { alias, type AnyPgColumn } from "drizzle-orm/pg-core";
import { activityLog, afterTransactionCommit, agents, issues, type Db } from "@paperclipai/db";
import { getAgentWorkEligibility, type ToolConnectionContentDeletionReason } from "@paperclipai/shared";
import { logger } from "../../../middleware/logger.js";
import { logActivity, type ActivityPublication } from "../../activity-log.js";
import { resolveDecisionSigningSecret } from "../../decision-signing.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../../delivery-work-notifications.js";
import { notifyIssueRecovery } from "../../issue-recovery-notifications.js";
import type { ContentDeletionActor } from "./content-deletion-request.js";
import {
  CONNECTION_CONTENT_DELETION_CASE_AGENTS_VARIABLE, CONNECTION_CONTENT_DELETION_VARIABLE, contentDeletionCaseAgentIds,
} from "./content-deletion-policy.js";

// While deletion is switched off (content-deletion-policy.ts), a start of a deletion deletes nothing. It is raised
// instead as one task per event, for the agent named in the setting, who takes the case to the product owner the same
// hour. The task and its wake are how the case is handed on; they do not by themselves guarantee the hour.
//
// One case per connection and start while it is open. A start that repeats for a connection (Delete data asked
// again, another grant revoked, the enrollment page reloaded after Paperclip Cloud reported this instance removed)
// raises no second task while the first case of that start is owed or its task is still open; it is recorded on the
// connection as repeated, with the open case's key. A different start is a different fact for the product owner (a
// request is not an access end), so it is raised as its own task, through the same creation and wake as every case.
// instance_removed happens once for an instance, so it is raised once for each connection, ever: it only ever opens a
// case of its own. Once a case's task is closed, a new event of that start raises a new task.
//
// The task names the connection only by the first 8 characters of its id: the task is visible to the whole company,
// and a connection's name and full id are not (a draft connection is shown only to those who manage it).
//
// Two steps keep the case durable:
// 1. recordContentDeletionCase adds one "owed" activity row, and a notification of this queue, to the access change's
//    own transaction. It takes a transaction lock on the connection and start, so that two access changes at once
//    record one case. It is part of that transaction: if a write fails, the access change fails with it and its
//    caller reports the error. Nothing is caught, so no access change commits without its owed case.
// 2. The connection content deletion queue's worker (tool-connection-content-deletion-work.ts) turns each owed row
//    into its task, in a transaction of its own, and records it as raised. Each pass walks every owed row once, in
//    order. A write that fails, or that waits on a lock longer than LOCK_TIMEOUT, ends with an error; that case is
//    retried after RETRY_MS and the pass goes on, so it never holds back the cases after it. A server that stopped
//    before a task was written writes it when it starts again.

// The case rows are keyed by the connection's id but are not connection activity: their own entity type keeps them,
// with the id they carry and the task they link to, out of the company activity feed and the agents' activity
// summaries (activity.ts, agent-activity-summary.ts), and they are never published live.
export const CONTENT_DELETION_CASE_ENTITY = "connection_content_deletion_case";
// Every case row (owed, repeated, raised) is written by the server as this actor, with the requester in its details.
// The case is read only from rows written so: a row posted as company activity or by a plugin cannot raise a task or
// hide a case (the company activity route also refuses this entity type and these actions).
export const CONTENT_DELETION_CASE_ACTOR_ID = "connection-content-deletion";
const isCaseRow = (row: { entityType: AnyPgColumn; actorType: AnyPgColumn; actorId: AnyPgColumn }) => and(
  eq(row.entityType, CONTENT_DELETION_CASE_ENTITY), eq(row.actorType, "system"), eq(row.actorId, CONTENT_DELETION_CASE_ACTOR_ID));

// The fields above say who wrote a row only from now on: an earlier version accepted any of them as posted company
// activity, so rows of this shape may already be in the history. An owed row therefore carries a seal, an HMAC under
// this instance's stable signing key (the decision signing key, kept across restarts and upgrades), over the fields
// that make it a case. Only a sealed owed row opens a case, stands for an open case or raises a task.
const CASE_SEAL_VERSION = "connection-content-deletion-case-seal";
type SealedFields = { companyId: string; connectionId: string; reason?: unknown; caseKey?: unknown;
  requestedByActorType?: unknown; requestedByActorId?: unknown };
function caseSeal(fields: SealedFields) {
  const key = createHmac("sha256", resolveDecisionSigningSecret()).update(CASE_SEAL_VERSION).digest();
  const sealed = JSON.stringify([fields.companyId, fields.connectionId, fields.reason, fields.caseKey,
    fields.requestedByActorType ?? null, fields.requestedByActorId ?? null]);
  return `${CASE_SEAL_VERSION}.${createHmac("sha256", key).update(sealed).digest("hex")}`;
}
type OwedDetails = { reason?: unknown; caseKey?: unknown; requestedByActorType?: unknown; requestedByActorId?: unknown; caseSeal?: unknown } | null;
function isSealed(row: { companyId: string; connectionId: string; details: OwedDetails }) {
  const seal = row.details?.caseSeal;
  if (typeof seal !== "string" || typeof row.details?.caseKey !== "string") return false;
  const expected = Buffer.from(caseSeal({ companyId: row.companyId, connectionId: row.connectionId, ...row.details }));
  const actual = Buffer.from(seal);
  return expected.length === actual.length && timingSafeEqual(expected, actual);
}
export const CONTENT_DELETION_CASE_OWED = "tool_connection.content_deletion_case_owed";
export const CONTENT_DELETION_CASE_RAISED = "tool_connection.content_deletion_case_raised";
export const CONTENT_DELETION_CASE_REPEATED = "tool_connection.content_deletion_case_repeated";
const RETRY_MS = 30_000;
const LOCK_TIMEOUT = "10s";
const BATCH = 25;

const START_TEXT: Record<ToolConnectionContentDeletionReason, string> = {
  requested: "someone asked to delete the data read through it (Delete data)",
  access_revoked: "an access grant to it was revoked",
  connection_removed: "the connection was removed",
  member_removed: "a member who held access to it was removed from the company",
  instance_removed: "this Paperclip instance was removed",
  provider_access_ended: "Google reported that its access ended",
};

type OwedCase = {
  id: string;
  caseKey: string;
  companyId: string;
  connectionId: string;
  createdAt: Date;
  // createdAt in the database's full precision, for the scan's cursor.
  at: string;
  details: OwedDetails;
};

const OPEN_CASE_CANDIDATES = 100;

/** The open case of this connection and start, if any: owed, or raised with its task not closed (any, for instance_removed). */
async function openCase(tx: Db, connection: { id: string; companyId: string }, start: ToolConnectionContentDeletionReason) {
  const raised = alias(activityLog, "content_deletion_case_raised");
  const candidates = await tx.select({
    caseKey: sql<string>`${activityLog.details} ->> 'caseKey'`,
    details: activityLog.details,
  }).from(activityLog)
    .leftJoin(raised, and(
      eq(raised.companyId, activityLog.companyId),
      isCaseRow(raised),
      eq(raised.entityId, activityLog.entityId),
      eq(raised.action, CONTENT_DELETION_CASE_RAISED),
      sql`${raised.details} ->> 'caseKey' = ${activityLog.details} ->> 'caseKey'`,
    ))
    .leftJoin(issues, and(eq(issues.companyId, activityLog.companyId), sql`${issues.id}::text = ${raised.details} ->> 'caseTaskId'`))
    .where(and(
      eq(activityLog.companyId, connection.companyId),
      isCaseRow(activityLog),
      eq(activityLog.entityId, connection.id),
      eq(activityLog.action, CONTENT_DELETION_CASE_OWED),
      sql`${activityLog.details} ->> 'reason' = ${start}`,
      start === "instance_removed"
        ? undefined
        : sql`(${raised.id} is null or (${issues.id} is not null and ${issues.hiddenAt} is null and ${issues.status} not in ('done', 'cancelled')))`,
    ))
    .orderBy(desc(activityLog.createdAt))
    .limit(OPEN_CASE_CANDIDATES);
  // The newest sealed one; an unsealed row of this shape stands for nothing.
  const open = candidates.find((candidate) =>
    isSealed({ companyId: connection.companyId, connectionId: connection.id, details: candidate.details as OwedDetails }));
  return open ? { caseKey: open.caseKey } : null;
}

/**
 * Records one owed case inside the caller's transaction and wakes its delivery when that transaction commits. If this
 * connection already has an open case of this start, records the event as repeated on that case instead.
 */
export async function recordContentDeletionCase(
  tx: Db,
  connection: { id: string; companyId: string },
  start: ToolConnectionContentDeletionReason,
  actor: ContentDeletionActor,
): Promise<string> {
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`connection-content-deletion-start:${connection.companyId}:${connection.id}:${start}`}, 0))`);
  const publications: ActivityPublication[] = [];
  const open = await openCase(tx, connection, start);
  if (open) {
    await logActivity(tx, {
      companyId: connection.companyId,
      actorType: "system",
      actorId: CONTENT_DELETION_CASE_ACTOR_ID,
      action: CONTENT_DELETION_CASE_REPEATED,
      entityType: CONTENT_DELETION_CASE_ENTITY,
      entityId: connection.id,
      details: { reason: start, caseKey: open.caseKey, requestedByActorType: actor.actorType, requestedByActorId: actor.actorId },
    }, publications);
    return open.caseKey;
  }
  const caseKey = randomUUID();
  await logActivity(tx, {
    companyId: connection.companyId,
    actorType: "system",
    actorId: CONTENT_DELETION_CASE_ACTOR_ID,
    action: CONTENT_DELETION_CASE_OWED,
    entityType: CONTENT_DELETION_CASE_ENTITY,
    entityId: connection.id,
    details: { reason: start, caseKey, requestedByActorType: actor.actorType, requestedByActorId: actor.actorId,
      caseSeal: caseSeal({ companyId: connection.companyId, connectionId: connection.id, reason: start, caseKey,
        requestedByActorType: actor.actorType, requestedByActorId: actor.actorId }) },
  }, publications);
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.toolConnectionContentDeletion);
  return caseKey;
}

/** Records a refused Delete data request as a case, in a transaction of its own. */
export async function recordRequestedContentDeletionCase(db: Db, connection: { id: string; companyId: string }, actor: ContentDeletionActor) {
  return db.transaction(async (tx) => recordContentDeletionCase(asDb(tx), connection, "requested", actor));
}

// The connection's id prefix only; see the note on disclosure at the top.
const connectionRef = (connectionId: string) => `connection ${connectionId.slice(0, 8)}`;

function caseTitle(connectionId: string, start: ToolConnectionContentDeletionReason) {
  return start === "requested"
    ? `Delete data is off: a deletion was asked for ${connectionRef(connectionId)}`
    : `Delete data is off: access ended for ${connectionRef(connectionId)}, ${start}`;
}

function caseDescription(connectionId: string, start: ToolConnectionContentDeletionReason, at: Date) {
  return [
    `Deletion of what agents read through connections is switched off on this server (\`${CONNECTION_CONTENT_DELETION_VARIABLE}\`), so nothing was deleted and no deletion was queued.`,
    "",
    `- Connection: the one whose id starts \`${connectionId.slice(0, 8)}\` (those who manage connections can open it)`,
    `- Start: \`${start}\`: ${START_TEXT[start]}`,
    `- At: ${at.toISOString()}`,
    "",
    "What was read through this connection stays in the run transcripts, tool results and records until the product owner decides.",
    "This case goes to the product owner the same hour. Do not turn deletion on, and do not remove or revoke the connection, without the product owner's word.",
  ].join("\n");
}

/** A transaction handle as the services' Db type, which a transaction provides. */
function asDb(tx: object): Db {
  return tx as Db;
}

/** An error's class and database code, never its message or query. */
function boundedError(error: unknown) {
  const cause = error instanceof Error && error.cause instanceof Error ? error.cause : null;
  const code = (value: unknown) => {
    const found = value && typeof value === "object" && "code" in value ? value.code : undefined;
    return typeof found === "string" && /^[0-9A-Z]{5}$/.test(found) ? found : undefined;
  };
  return {
    errorName: (error instanceof Error ? error.name : typeof error).slice(0, 80),
    causeName: cause?.name.slice(0, 80),
    sqlState: code(error) ?? code(cause),
  };
}

function isStart(value: unknown): value is ToolConnectionContentDeletionReason {
  return typeof value === "string" && Object.prototype.hasOwnProperty.call(START_TEXT, value);
}

export function createContentDeletionCaseDelivery(db: Db) {
  // One identity per owed row, used by the scan, the writer's re-check and the raised row alike. A row with no
  // caseKey (none is written so; this guards hand-made rows) is keyed by its own id.
  const owedKey = sql<string>`coalesce(${activityLog.details} ->> 'caseKey', ${activityLog.id}::text)`;
  const raised = alias(activityLog, "content_deletion_case_raised");
  const notRaised = notExists(db.select({ one: sql`1` }).from(raised).where(and(
    eq(raised.companyId, activityLog.companyId),
    isCaseRow(raised),
    eq(raised.entityId, activityLog.entityId),
    eq(raised.action, CONTENT_DELETION_CASE_RAISED),
    sql`${raised.details} ->> 'caseKey' = ${owedKey}`,
  )));
  const owedWhere = and(isCaseRow(activityLog), eq(activityLog.action, CONTENT_DELETION_CASE_OWED), notRaised);

  /** One page of owed rows after the cursor, in (createdAt, id) order, committed no later than the pass began. */
  async function owedPage(after: { at: string; id: string } | null, until: string): Promise<OwedCase[]> {
    const rows = await db.select({
      id: activityLog.id, caseKey: owedKey, companyId: activityLog.companyId, connectionId: activityLog.entityId,
      createdAt: activityLog.createdAt, at: sql<string>`${activityLog.createdAt}::text`, details: activityLog.details,
    }).from(activityLog).where(and(
      owedWhere,
      sql`${activityLog.createdAt} <= ${until}::timestamptz`,
      after ? sql`(${activityLog.createdAt}, ${activityLog.id}) > (${after.at}::timestamptz, ${after.id}::uuid)` : undefined,
    )).orderBy(asc(activityLog.createdAt), asc(activityLog.id)).limit(BATCH);
    return rows as OwedCase[];
  }

  async function raise(row: OwedCase) {
    const { caseKey } = row;
    if (!isSealed(row)) return null;
    const start = isStart(row.details?.reason) ? row.details.reason : "requested";
    return db.transaction(async (rawTx) => {
      const tx = asDb(rawTx);
      // A write held up by a lock fails after LOCK_TIMEOUT rather than holding up the pass.
      await tx.execute(sql.raw(`set local lock_timeout = '${LOCK_TIMEOUT}'`));
      // One writer per case across processes; the re-check makes a retry after a commit a no-op.
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`connection-content-deletion-case:${caseKey}`}, 0))`);
      const [done] = await tx.select({ id: activityLog.id }).from(activityLog).where(and(
        eq(activityLog.companyId, row.companyId), isCaseRow(activityLog), eq(activityLog.entityId, row.connectionId),
        eq(activityLog.action, CONTENT_DELETION_CASE_RAISED), sql`${activityLog.details} ->> 'caseKey' = ${caseKey}`,
      )).limit(1);
      if (done) return null;
      // The first agent named in the setting that belongs to this company and can be assigned work and run now (not
      // terminated, pending approval or paused, with a sound reporting chain), in the setting's order. A named agent
      // that cannot is skipped with a warning; the task is never held back by it.
      const caseAgentIds = contentDeletionCaseAgentIds();
      const companyAgents = caseAgentIds.length === 0 ? [] : await tx.select({
        id: agents.id, companyId: agents.companyId, name: agents.name, status: agents.status, reportsTo: agents.reportsTo,
      }).from(agents).where(eq(agents.companyId, row.companyId));
      const candidates = caseAgentIds.map((id) => companyAgents.find((candidate) => candidate.id === id)).filter((found) => found !== undefined);
      // Assignable by task assignment's own rule, and invokable: a paused agent may be assigned work, but its runs do
      // not start, so the case would wait on it.
      const unassignable = candidates.filter((candidate) => {
        const eligibility = getAgentWorkEligibility({ agent: candidate, agents: companyAgents });
        return !(eligibility.assignable && eligibility.invokable);
      });
      const agent = candidates.find((candidate) => !unassignable.includes(candidate)) ?? null;
      const requestedBy = row.details?.requestedByActorType;
      const requestedById = typeof row.details?.requestedByActorId === "string" ? row.details.requestedByActorId : null;
      // Loaded here, not at module load: the task service's import graph reaches the access services that record cases.
      const { issueService } = await import("../../issues.js");
      const issue = await issueService(tx).create(row.companyId, {
        title: caseTitle(row.connectionId, start),
        description: caseDescription(row.connectionId, start, row.createdAt),
        status: "todo",
        priority: "high",
        assigneeAgentId: agent?.id ?? null,
        // One task per event: the key is this event's own, so only a retry of the same event meets it.
        idempotencyKey: `connection-content-deletion-case:${caseKey}`,
        createdByUserId: requestedBy === "user" ? requestedById : null,
        createdByAgentId: requestedBy === "agent" ? requestedById : null,
      }, tx as never);
      // No assigner sends a wake here: once this commits, the recovery sweep starts the assignee after its short wait for one.
      await notifyIssueRecovery(tx, { companyId: row.companyId, issueId: issue.id });
      const publications: ActivityPublication[] = [];
      await logActivity(tx, {
        companyId: row.companyId,
        actorType: "system",
        actorId: CONTENT_DELETION_CASE_ACTOR_ID,
        action: CONTENT_DELETION_CASE_RAISED,
        entityType: CONTENT_DELETION_CASE_ENTITY,
        entityId: row.connectionId,
        // "caseTaskId", not "issueId": the task's own wake diagnostics read activity rows by details.issueId.
        details: { reason: start, caseKey, caseTaskId: issue.id, assigneeAgentId: agent?.id ?? null },
      }, publications);
      // Logged once this transaction commits, naming the agent the task was actually assigned to (or none).
      afterTransactionCommit(() => {
        logger.info({ companyId: row.companyId, connectionId: row.connectionId, caseKey, issueId: issue.id, start, assigneeAgentId: agent?.id ?? null },
          "Connection content deletion case raised");
        if (unassignable.length > 0) {
          logger.warn({ companyId: row.companyId, connectionId: row.connectionId, caseKey, skippedAgentIds: unassignable.map((skipped) => skipped.id), assigneeAgentId: agent?.id ?? null },
            `An agent named in ${CONNECTION_CONTENT_DELETION_CASE_AGENTS_VARIABLE} could not be assigned work and was skipped`);
        }
        if (agent && candidates.length - unassignable.length > 1) {
          logger.warn({ companyId: row.companyId, connectionId: row.connectionId, caseKey, assigneeAgentId: agent.id },
            `More than one assignable agent of this company is named in ${CONNECTION_CONTENT_DELETION_CASE_AGENTS_VARIABLE}; the case went to the first of them in the setting's order`);
        }
        if (!agent) {
          logger.warn({ companyId: row.companyId, connectionId: row.connectionId, caseKey, issueId: issue.id, start, assigneeAgentId: null },
            `Connection content deletion case raised with no assignee; name one assignable agent of this company in ${CONNECTION_CONTENT_DELETION_CASE_AGENTS_VARIABLE} and assign the task by hand`);
        }
      });
      return issue.id;
    });
  }

  // Owed rows whose last write failed, by row id, with the time they are next tried. Kept in memory: a server that
  // starts again tries every owed row at once.
  const retryAt = new Map<string, number>();
  // Owed rows found unsealed, by row id: never written by this server, so never raised. Kept in memory, so each is
  // logged once per server start and does not keep the worker busy.
  const unsealed = new Set<string>();

  /** Writes the task of every owed case once. A case whose write fails or times out on a lock stays owed and waits RETRY_MS; the pass goes on. */
  async function deliverPending(signal: AbortSignal) {
    const now = Date.now();
    for (const [id, at] of retryAt) if (at <= now) retryAt.delete(id);
    // The pass's bound, read from the database's clock, which stamps the owed rows.
    const [bound] = await db.execute<{ until: string }>(sql`select clock_timestamp()::text as until`);
    const until = bound!.until;
    let cursor: { at: string; id: string } | null = null;
    for (;;) {
      const page = await owedPage(cursor, until);
      for (const row of page) {
        if (signal.aborted) return;
        cursor = { at: row.at, id: row.id };
        if (retryAt.has(row.id) || unsealed.has(row.id)) continue;
        if (!isSealed(row)) {
          unsealed.add(row.id);
          // Only the row's own id and company: its entity id and details were written by whoever posted it, unverified.
          logger.error({ companyId: row.companyId, rowId: row.id },
            "An owed connection content deletion case row is not sealed by this server; it raises no task");
          continue;
        }
        try {
          await raise(row);
        } catch (error) {
          retryAt.set(row.id, Date.now() + RETRY_MS);
          // Bounded fields only: a failed query's message carries its parameters, the task's own text among them.
          logger.error({ ...boundedError(error), companyId: row.companyId, connectionId: row.connectionId, caseKey: row.caseKey },
            "Could not write the connection content deletion case; it stays owed and is retried");
        }
      }
      if (page.length < BATCH) return;
    }
  }

  /** Now, while an owed case is not waiting out a failure; else when the first failed one is next tried. */
  async function nextDeadline(): Promise<number | null> {
    const now = Date.now();
    const waiting = [...retryAt].filter(([, at]) => at > now);
    const skipped = [...waiting.map(([id]) => id), ...unsealed];
    const [due] = await db.select({ id: activityLog.id }).from(activityLog)
      .where(and(owedWhere, skipped.length > 0 ? notInArray(activityLog.id, skipped) : undefined)).limit(1);
    if (due) return now;
    return waiting.length > 0 ? Math.min(...waiting.map(([, at]) => at)) : null;
  }

  return { deliverPending, nextDeadline };
}
