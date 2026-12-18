import { randomUUID } from "node:crypto";
import { and, asc, desc, eq, exists, inArray, ne, notExists, notInArray, or, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { activityLog, afterTransactionCommit, agents, issues, type Db } from "@paperclipai/db";
import type { ToolConnectionContentDeletionReason } from "@paperclipai/shared";
import { logger } from "../../../middleware/logger.js";
import { logActivity, publishActivity, type ActivityPublication } from "../../activity-log.js";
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
// One case per connection while it is open. Any start for a connection whose case is owed or whose task is still open
// (Delete data asked again, a grant revoked, the enrollment page reloaded after Paperclip Cloud reported this instance
// removed) raises no second task; it is recorded on the connection as repeated, with the open case's key. A repeated
// start that differs from the case's own is added to the open case's task as a comment by the worker, so that one
// task names every start. instance_removed happens once for an instance, so it is raised once for each connection,
// ever. Once a case's task is closed, a new event raises a new task.
//
// The task names the connection only by the first 8 characters of its id: the task is visible to the whole company,
// and a connection's name and full id are not (a draft connection is shown only to those who manage it).
//
// Two steps keep the case durable:
// 1. recordContentDeletionCase adds one "owed" activity row, and a notification of this queue, to the access change's
//    own transaction. It takes a transaction lock on the connection, so that two access changes at once record one
//    case. It is part of that transaction: if a write fails, the access change fails with it and its
//    caller reports the error. Nothing is caught, so no access change commits without its owed case.
// 2. The connection content deletion queue's worker (tool-connection-content-deletion-work.ts) turns each owed row
//    into its task, in a transaction of its own, and records it as raised. Each pass walks every owed row once, in
//    order. A write that fails, or that waits on a lock longer than LOCK_TIMEOUT, ends with an error; that case is
//    retried after RETRY_MS and the pass goes on, so it never holds back the cases after it. A server that stopped
//    before a task was written writes it when it starts again.

export const CONTENT_DELETION_CASE_OWED = "tool_connection.content_deletion_case_owed";
export const CONTENT_DELETION_CASE_RAISED = "tool_connection.content_deletion_case_raised";
export const CONTENT_DELETION_CASE_REPEATED = "tool_connection.content_deletion_case_repeated";
export const CONTENT_DELETION_CASE_NOTED = "tool_connection.content_deletion_case_noted";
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
  details: { reason?: unknown; caseKey?: unknown; requestedByActorType?: unknown; requestedByActorId?: unknown } | null;
};

/** A case of this connection, if one is open: owed, or raised with its task neither closed nor hidden. */
async function openCase(tx: Db, connection: { id: string; companyId: string }, start: ToolConnectionContentDeletionReason) {
  const raised = alias(activityLog, "content_deletion_case_raised");
  const cases = (open: boolean, reason?: ToolConnectionContentDeletionReason) => tx.select({
    caseKey: sql<string>`${activityLog.details} ->> 'caseKey'`,
    reason: sql<string>`${activityLog.details} ->> 'reason'`,
  }).from(activityLog)
    .leftJoin(raised, and(
      eq(raised.companyId, activityLog.companyId),
      eq(raised.entityType, "tool_connection"),
      eq(raised.entityId, activityLog.entityId),
      eq(raised.action, CONTENT_DELETION_CASE_RAISED),
      sql`${raised.details} ->> 'caseKey' = ${activityLog.details} ->> 'caseKey'`,
    ))
    .leftJoin(issues, and(eq(issues.companyId, activityLog.companyId), sql`${issues.id}::text = ${raised.details} ->> 'issueId'`))
    .where(and(
      eq(activityLog.companyId, connection.companyId),
      eq(activityLog.entityType, "tool_connection"),
      eq(activityLog.entityId, connection.id),
      eq(activityLog.action, CONTENT_DELETION_CASE_OWED),
      reason ? sql`${activityLog.details} ->> 'reason' = ${reason}` : undefined,
      open
        ? sql`(${raised.id} is null or (${issues.id} is not null and ${issues.hiddenAt} is null and ${issues.status} not in ('done', 'cancelled')))`
        : undefined,
    ))
    .orderBy(desc(activityLog.createdAt))
    .limit(1);
  const [open] = await cases(true);
  if (open) return open;
  // The instance was removed once: its case stays the case, also once its task is closed.
  const [removed] = start === "instance_removed" ? await cases(false, "instance_removed") : [];
  return removed ?? null;
}

/**
 * Records one owed case inside the caller's transaction and wakes its delivery when that transaction commits. If this
 * connection already has an open case, records the event as repeated on that case instead.
 */
export async function recordContentDeletionCase(
  tx: Db,
  connection: { id: string; companyId: string },
  start: ToolConnectionContentDeletionReason,
  actor: ContentDeletionActor,
): Promise<string> {
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`connection-content-deletion-start:${connection.companyId}:${connection.id}`}, 0))`);
  const publications: ActivityPublication[] = [];
  const open = await openCase(tx, connection, start);
  if (open) {
    await logActivity(tx, {
      companyId: connection.companyId,
      actorType: actor.actorType,
      actorId: actor.actorId ?? "connection-content-deletion",
      action: CONTENT_DELETION_CASE_REPEATED,
      entityType: "tool_connection",
      entityId: connection.id,
      details: { reason: start, caseKey: open.caseKey, caseReason: open.reason, requestedByActorType: actor.actorType, requestedByActorId: actor.actorId },
    }, publications);
    afterTransactionCommit(() => { for (const publication of publications) publishActivity(publication); });
    // Another start: the worker adds it to the open case's task.
    if (open.reason !== start) await notifyDeliveryWork(tx, DELIVERY_QUEUES.toolConnectionContentDeletion);
    return open.caseKey;
  }
  const caseKey = randomUUID();
  await logActivity(tx, {
    companyId: connection.companyId,
    actorType: actor.actorType,
    actorId: actor.actorId ?? "connection-content-deletion",
    action: CONTENT_DELETION_CASE_OWED,
    entityType: "tool_connection",
    entityId: connection.id,
    details: { reason: start, caseKey, requestedByActorType: actor.actorType, requestedByActorId: actor.actorId },
  }, publications);
  afterTransactionCommit(() => { for (const publication of publications) publishActivity(publication); });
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
    "Any other start for this connection while this task is open is added here as a comment, not raised as another task.",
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

function noteText(start: ToolConnectionContentDeletionReason, at: Date) {
  return [
    `Another start for this connection, added to this case: \`${start}\`: ${START_TEXT[start]}.`,
    `- At: ${at.toISOString()}`,
    "",
    "Nothing was deleted. This start goes to the product owner with this case, the same hour.",
  ].join("\n");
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
    eq(raised.entityType, "tool_connection"),
    eq(raised.entityId, activityLog.entityId),
    eq(raised.action, CONTENT_DELETION_CASE_RAISED),
    sql`${raised.details} ->> 'caseKey' = ${owedKey}`,
  )));
  const owedWhere = and(eq(activityLog.entityType, "tool_connection"), eq(activityLog.action, CONTENT_DELETION_CASE_OWED), notRaised);

  // Repeated rows of another start than their case's, whose case is raised and which are not yet on its task.
  const noted = alias(activityLog, "content_deletion_case_noted");
  const caseRaised = alias(activityLog, "content_deletion_case_raised_for_note");
  const noteWhere = and(
    eq(activityLog.entityType, "tool_connection"),
    eq(activityLog.action, CONTENT_DELETION_CASE_REPEATED),
    sql`${activityLog.details} ->> 'reason' <> ${activityLog.details} ->> 'caseReason'`,
    notExists(db.select({ one: sql`1` }).from(noted).where(and(
      eq(noted.companyId, activityLog.companyId),
      eq(noted.entityType, "tool_connection"),
      eq(noted.entityId, activityLog.entityId),
      eq(noted.action, CONTENT_DELETION_CASE_NOTED),
      sql`${noted.details} ->> 'repeatId' = ${activityLog.id}::text`,
    ))),
    exists(db.select({ one: sql`1` }).from(caseRaised).where(and(
      eq(caseRaised.companyId, activityLog.companyId),
      eq(caseRaised.entityType, "tool_connection"),
      eq(caseRaised.entityId, activityLog.entityId),
      eq(caseRaised.action, CONTENT_DELETION_CASE_RAISED),
      sql`${caseRaised.details} ->> 'caseKey' = ${activityLog.details} ->> 'caseKey'`,
    ))),
  );

  /** One page of owed (or, with `notes`, repeated) rows after the cursor, in (createdAt, id) order, committed no later than the pass began. */
  async function owedPage(after: { at: string; id: string } | null, until: string, notes = false): Promise<OwedCase[]> {
    const rows = await db.select({
      id: activityLog.id, caseKey: owedKey, companyId: activityLog.companyId, connectionId: activityLog.entityId,
      createdAt: activityLog.createdAt, at: sql<string>`${activityLog.createdAt}::text`, details: activityLog.details,
    }).from(activityLog).where(and(
      notes ? noteWhere : owedWhere,
      sql`${activityLog.createdAt} <= ${until}::timestamptz`,
      after ? sql`(${activityLog.createdAt}, ${activityLog.id}) > (${after.at}::timestamptz, ${after.id}::uuid)` : undefined,
    )).orderBy(asc(activityLog.createdAt), asc(activityLog.id)).limit(BATCH);
    return rows as OwedCase[];
  }

  async function raise(row: OwedCase) {
    const { caseKey } = row;
    const start = isStart(row.details?.reason) ? row.details.reason : "requested";
    return db.transaction(async (rawTx) => {
      const tx = asDb(rawTx);
      // A write held up by a lock fails after LOCK_TIMEOUT rather than holding up the pass.
      await tx.execute(sql.raw(`set local lock_timeout = '${LOCK_TIMEOUT}'`));
      // One writer per case across processes; the re-check makes a retry after a commit a no-op.
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`connection-content-deletion-case:${caseKey}`}, 0))`);
      const [done] = await tx.select({ id: activityLog.id }).from(activityLog).where(and(
        eq(activityLog.companyId, row.companyId), eq(activityLog.entityType, "tool_connection"), eq(activityLog.entityId, row.connectionId),
        eq(activityLog.action, CONTENT_DELETION_CASE_RAISED), sql`${activityLog.details} ->> 'caseKey' = ${caseKey}`,
      )).limit(1);
      if (done) return null;
      // The first agent named in the setting that belongs to this company and is not terminated, in the setting's order.
      const caseAgentIds = contentDeletionCaseAgentIds();
      const candidates = caseAgentIds.length === 0 ? [] : await tx.select({ id: agents.id }).from(agents)
        .where(and(eq(agents.companyId, row.companyId), inArray(agents.id, caseAgentIds), ne(agents.status, "terminated")));
      const agent = caseAgentIds.map((id) => candidates.find((candidate) => candidate.id === id)).find(Boolean) ?? null;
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
      // Wakes the assignee once this transaction commits.
      await notifyIssueRecovery(tx, { companyId: row.companyId, issueId: issue.id });
      const publications: ActivityPublication[] = [];
      await logActivity(tx, {
        companyId: row.companyId,
        actorType: "system",
        actorId: "connection-content-deletion",
        action: CONTENT_DELETION_CASE_RAISED,
        entityType: "tool_connection",
        entityId: row.connectionId,
        details: { reason: start, caseKey, issueId: issue.id, assigneeAgentId: agent?.id ?? null },
      }, publications);
      afterTransactionCommit(() => {
        for (const publication of publications) publishActivity(publication);
        logger.info({ companyId: row.companyId, connectionId: row.connectionId, caseKey, issueId: issue.id, start },
          "Connection content deletion case raised");
      });
      if (candidates.length > 1) {
        logger.warn({ companyId: row.companyId, connectionId: row.connectionId, caseKey },
          `More than one agent of this company is named in ${CONNECTION_CONTENT_DELETION_CASE_AGENTS_VARIABLE}; the case went to the first named`);
      }
      if (!agent) {
        logger.warn({ companyId: row.companyId, connectionId: row.connectionId, caseKey, issueId: issue.id, start },
          `Connection content deletion case raised with no assignee; name one agent of this company in ${CONNECTION_CONTENT_DELETION_CASE_AGENTS_VARIABLE} and assign the task by hand`);
      }
      return issue.id;
    });
  }

  /** Adds a repeated row's start to its raised case's task, once, as a system comment. */
  async function note(row: OwedCase) {
    const start = isStart(row.details?.reason) ? row.details.reason : "requested";
    const { caseKey } = row;
    return db.transaction(async (rawTx) => {
      const tx = asDb(rawTx);
      await tx.execute(sql.raw(`set local lock_timeout = '${LOCK_TIMEOUT}'`));
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`connection-content-deletion-note:${row.id}`}, 0))`);
      const [done] = await tx.select({ id: activityLog.id }).from(activityLog).where(and(
        eq(activityLog.companyId, row.companyId), eq(activityLog.entityType, "tool_connection"), eq(activityLog.entityId, row.connectionId),
        eq(activityLog.action, CONTENT_DELETION_CASE_NOTED), sql`${activityLog.details} ->> 'repeatId' = ${row.id}`,
      )).limit(1);
      if (done) return null;
      const [raisedCase] = await tx.select({ issueId: sql<string>`${activityLog.details} ->> 'issueId'` }).from(activityLog).where(and(
        eq(activityLog.companyId, row.companyId), eq(activityLog.entityType, "tool_connection"), eq(activityLog.entityId, row.connectionId),
        eq(activityLog.action, CONTENT_DELETION_CASE_RAISED), sql`${activityLog.details} ->> 'caseKey' = ${caseKey}`,
      )).limit(1);
      if (!raisedCase?.issueId) return null;
      const { issueService } = await import("../../issues.js");
      await issueService(tx).addComment(raisedCase.issueId, noteText(start, row.createdAt), {}, { authorType: "system" }, tx);
      await notifyIssueRecovery(tx, { companyId: row.companyId, issueId: raisedCase.issueId });
      const publications: ActivityPublication[] = [];
      await logActivity(tx, {
        companyId: row.companyId,
        actorType: "system",
        actorId: "connection-content-deletion",
        action: CONTENT_DELETION_CASE_NOTED,
        entityType: "tool_connection",
        entityId: row.connectionId,
        details: { reason: start, caseKey, repeatId: row.id, issueId: raisedCase.issueId },
      }, publications);
      afterTransactionCommit(() => {
        for (const publication of publications) publishActivity(publication);
        logger.info({ companyId: row.companyId, connectionId: row.connectionId, caseKey, issueId: raisedCase.issueId, start },
          "Connection content deletion start added to its case");
      });
      return raisedCase.issueId;
    });
  }

  // Owed rows whose last write failed, by row id, with the time they are next tried. Kept in memory: a server that
  // starts again tries every owed row at once.
  const retryAt = new Map<string, number>();

  /** Writes the task of every owed case once. A case whose write fails or times out on a lock stays owed and waits RETRY_MS; the pass goes on. */
  async function deliverPending(signal: AbortSignal) {
    const now = Date.now();
    for (const [id, at] of retryAt) if (at <= now) retryAt.delete(id);
    // The pass's bound, read from the database's clock, which stamps the owed rows.
    const [bound] = await db.execute<{ until: string }>(sql`select clock_timestamp()::text as until`);
    const until = bound!.until;
    // Cases first, then the other starts added to raised cases (a case raised in this pass takes its notes too).
    for (const notes of [false, true]) {
      let cursor: { at: string; id: string } | null = null;
      for (;;) {
        const page = await owedPage(cursor, until, notes);
        for (const row of page) {
          if (signal.aborted) return;
          cursor = { at: row.at, id: row.id };
          if (retryAt.has(row.id)) continue;
          try {
            await (notes ? note(row) : raise(row));
          } catch (error) {
            retryAt.set(row.id, Date.now() + RETRY_MS);
            // Bounded fields only: a failed query's message carries its parameters, the task's own text among them.
            logger.error({ ...boundedError(error), companyId: row.companyId, connectionId: row.connectionId, caseKey: row.caseKey },
              notes ? "Could not add a start to its connection content deletion case; it is retried"
                : "Could not write the connection content deletion case; it stays owed and is retried");
          }
        }
        if (page.length < BATCH) break;
      }
    }
  }

  /** Now, while an owed case is not waiting out a failure; else when the first failed one is next tried. */
  async function nextDeadline(): Promise<number | null> {
    const now = Date.now();
    const waiting = [...retryAt].filter(([, at]) => at > now);
    const [due] = await db.select({ id: activityLog.id }).from(activityLog)
      .where(and(or(owedWhere, noteWhere), waiting.length > 0 ? notInArray(activityLog.id, waiting.map(([id]) => id)) : undefined)).limit(1);
    if (due) return now;
    return waiting.length > 0 ? Math.min(...waiting.map(([, at]) => at)) : null;
  }

  return { deliverPending, nextDeadline };
}
