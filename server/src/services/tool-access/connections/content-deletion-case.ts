import { randomUUID } from "node:crypto";
import { and, asc, eq, inArray, ne, notExists, notInArray, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { activityLog, afterTransactionCommit, agents, toolConnections, type Db } from "@paperclipai/db";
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
// Two steps keep the case durable:
// 1. recordContentDeletionCase adds one "owed" activity row, and a notification of this queue, to the access change's
//    own transaction. It takes no lock of its own, but it is part of that transaction: if either write fails, the
//    access change fails with it and its caller reports the error. Nothing is caught, so no access change commits
//    without its owed case.
// 2. The connection content deletion queue's worker (tool-connection-content-deletion-work.ts) turns each owed row
//    into its task, in a transaction of its own, and records it as raised. Each pass walks every owed row once, in
//    order. A write that fails, or that waits on a lock longer than LOCK_TIMEOUT, ends with an error; that case is
//    retried after RETRY_MS and the pass goes on, so it never holds back the cases after it. A server that stopped
//    before a task was written writes it when it starts again.

export const CONTENT_DELETION_CASE_OWED = "tool_connection.content_deletion_case_owed";
export const CONTENT_DELETION_CASE_RAISED = "tool_connection.content_deletion_case_raised";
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

/** Records one owed case inside the caller's transaction and wakes its delivery when that transaction commits. */
export async function recordContentDeletionCase(
  tx: Db,
  connection: { id: string; companyId: string },
  start: ToolConnectionContentDeletionReason,
  actor: ContentDeletionActor,
): Promise<string> {
  const caseKey = randomUUID();
  const publications: ActivityPublication[] = [];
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

function caseTitle(connection: { id: string; name: string }, start: ToolConnectionContentDeletionReason) {
  const named = `"${connection.name}" (${connection.id.slice(0, 8)})`;
  return start === "requested"
    ? `Delete data is off: a deletion was asked for ${named}`
    : `Delete data is off: access ended for ${named}, ${start}`;
}

function caseDescription(connection: { id: string; name: string }, start: ToolConnectionContentDeletionReason, at: Date) {
  return [
    `Deletion of what agents read through connections is switched off on this server (\`${CONNECTION_CONTENT_DELETION_VARIABLE}\`), so nothing was deleted and no deletion was queued.`,
    "",
    `- Connection: ${connection.name} (\`${connection.id}\`)`,
    `- Start: \`${start}\`: ${START_TEXT[start]}`,
    `- At: ${at.toISOString()}`,
    "",
    "What was read through this connection stays in the run transcripts, tool results and records until the product owner decides.",
    "This case goes to the product owner the same hour. Do not turn deletion on, and do not remove or revoke the connection, without the product owner's word.",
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
    const start = isStart(row.details?.reason) ? row.details.reason : "requested";
    return db.transaction(async (rawTx) => {
      const tx = rawTx as unknown as Db;
      // A write held up by a lock fails after LOCK_TIMEOUT rather than holding up the pass.
      await tx.execute(sql.raw(`set local lock_timeout = '${LOCK_TIMEOUT}'`));
      // One writer per case across processes; the re-check makes a retry after a commit a no-op.
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`connection-content-deletion-case:${caseKey}`}, 0))`);
      const [done] = await tx.select({ id: activityLog.id }).from(activityLog).where(and(
        eq(activityLog.companyId, row.companyId), eq(activityLog.entityType, "tool_connection"), eq(activityLog.entityId, row.connectionId),
        eq(activityLog.action, CONTENT_DELETION_CASE_RAISED), sql`${activityLog.details} ->> 'caseKey' = ${caseKey}`,
      )).limit(1);
      if (done) return null;
      const [connection] = await tx.select({ id: toolConnections.id, name: toolConnections.name }).from(toolConnections)
        .where(and(eq(toolConnections.id, row.connectionId), eq(toolConnections.companyId, row.companyId)));
      // The first agent named in the setting that belongs to this company and is not terminated, in the setting's order.
      const caseAgentIds = contentDeletionCaseAgentIds();
      const candidates = caseAgentIds.length === 0 ? [] : await tx.select({ id: agents.id }).from(agents)
        .where(and(eq(agents.companyId, row.companyId), inArray(agents.id, caseAgentIds), ne(agents.status, "terminated")));
      const agent = caseAgentIds.map((id) => candidates.find((candidate) => candidate.id === id)).find(Boolean) ?? null;
      const named = { id: row.connectionId, name: connection?.name ?? row.connectionId };
      const requestedBy = row.details?.requestedByActorType;
      const requestedById = typeof row.details?.requestedByActorId === "string" ? row.details.requestedByActorId : null;
      // Loaded here, not at module load: the task service's import graph reaches the access services that record cases.
      const { issueService } = await import("../../issues.js");
      const issue = await issueService(tx).create(row.companyId, {
        title: caseTitle(named, start),
        description: caseDescription(named, start, row.createdAt),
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

  // Owed rows whose last write failed, by row id, with the time they are next tried. Kept in memory: a server that
  // starts again tries every owed row at once.
  const retryAt = new Map<string, number>();

  /** Writes the task of every owed case once. A case whose write fails or times out on a lock stays owed and waits RETRY_MS; the pass goes on. */
  async function deliverPending(signal: AbortSignal) {
    const now = Date.now();
    for (const [id, at] of retryAt) if (at <= now) retryAt.delete(id);
    // The pass's bound, read from the database's clock, which stamps the owed rows.
    const [{ until }] = await db.execute(sql`select clock_timestamp()::text as until`) as unknown as Array<{ until: string }>;
    let cursor: { at: string; id: string } | null = null;
    for (;;) {
      const page = await owedPage(cursor, until);
      for (const row of page) {
        if (signal.aborted) return;
        cursor = { at: row.at, id: row.id };
        if (retryAt.has(row.id)) continue;
        try {
          await raise(row);
        } catch (error) {
          retryAt.set(row.id, Date.now() + RETRY_MS);
          logger.error({ err: error, companyId: row.companyId, connectionId: row.connectionId, caseKey: row.caseKey },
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
    const [due] = await db.select({ id: activityLog.id }).from(activityLog)
      .where(and(owedWhere, waiting.length > 0 ? notInArray(activityLog.id, waiting.map(([id]) => id)) : undefined)).limit(1);
    if (due) return now;
    return waiting.length > 0 ? Math.min(...waiting.map(([, at]) => at)) : null;
  }

  return { deliverPending, nextDeadline };
}
