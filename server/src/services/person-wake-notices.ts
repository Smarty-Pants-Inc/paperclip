import { and, inArray, sql } from "drizzle-orm";
import { agentWakeupRequests, issues, type Db } from "@paperclipai/db";
import { insertIssueComment } from "./issue-comment-writes.js";
import { personMessageWakeRequestSql } from "./person-own-wake.js";

type WriteDb = Db | Parameters<Parameters<Db["transaction"]>[0]>[0];

/**
 * A wake that carries a person's message: a person's own waiting wake, or another message a
 * person's Stop re-admitted, naming the comment (or chat receipt) it carries.
 */
export const carriesPersonMessageSql = sql`(${personMessageWakeRequestSql} and (
  coalesce(${agentWakeupRequests.idempotencyKey}, '') like 'chat-inbound:%'
  or coalesce(jsonb_array_length(case when jsonb_typeof(${agentWakeupRequests.payload} #> '{_paperclipWakeContext,wakeCommentIds}') = 'array'
    then ${agentWakeupRequests.payload} #> '{_paperclipWakeContext,wakeCommentIds}' end), 0) > 0
  or coalesce(${agentWakeupRequests.payload} #>> '{_paperclipWakeContext,wakeCommentId}', ${agentWakeupRequests.payload}->>'wakeCommentId',
    ${agentWakeupRequests.payload}->>'commentId') is not null))`;

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function issueIdFromWakePayload(payload: unknown): string | null {
  if (payload === null || typeof payload !== "object" || Array.isArray(payload)) return null;
  const record = payload as Record<string, unknown>;
  const context = record._paperclipWakeContext;
  const contextIssueId = context !== null && typeof context === "object" && !Array.isArray(context)
    ? (context as Record<string, unknown>).issueId
    : null;
  const issueId = typeof record.issueId === "string" ? record.issueId
    : typeof contextIssueId === "string" ? contextIssueId : null;
  return issueId !== null && UUID_RE.test(issueId) ? issueId : null;
}

export function personWakeNotDeliveredNoticeBody(count: number, reason: string) {
  return count === 1
    ? `A person's message was not delivered to the agent: ${reason}`
    : `${count} person messages were not delivered to the agent: ${reason}`;
}

/**
 * A cancelled person-message wake has no one left to run it, so tell the person on the task:
 * one system comment per task whose person message was not delivered, with the cancellation reason.
 */
export async function notifyCancelledPersonMessageWakes(
  tx: WriteDb,
  wakes: ReadonlyArray<{ companyId: string; payload: unknown }>,
  reason: string,
): Promise<number> {
  const byTask = new Map<string, { companyId: string; issueId: string; count: number }>();
  for (const wake of wakes) {
    const issueId = issueIdFromWakePayload(wake.payload);
    if (!issueId) continue;
    const key = `${wake.companyId}:${issueId}`;
    const current = byTask.get(key);
    if (current) current.count += 1;
    else byTask.set(key, { companyId: wake.companyId, issueId, count: 1 });
  }
  if (byTask.size === 0) return 0;

  const groups = [...byTask.values()];
  const existingRows = await tx
    .select({ id: issues.id, companyId: issues.companyId })
    .from(issues)
    .where(and(
      inArray(issues.companyId, [...new Set(groups.map(group => group.companyId))]),
      inArray(sql<string>`${issues.id}::text`, [...new Set(groups.map(group => group.issueId))]),
    ));
  const existing = new Set(existingRows.map(row => `${row.companyId}:${row.id}`));

  let posted = 0;
  for (const group of groups) {
    if (!existing.has(`${group.companyId}:${group.issueId}`)) continue;
    await insertIssueComment(tx, {
      companyId: group.companyId,
      issueId: group.issueId,
      authorType: "system",
      authorAgentId: null,
      authorUserId: null,
      body: personWakeNotDeliveredNoticeBody(group.count, reason),
    });
    posted += 1;
  }
  return posted;
}
