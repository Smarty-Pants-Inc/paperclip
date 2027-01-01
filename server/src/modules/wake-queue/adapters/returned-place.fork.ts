import { sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";

/**
 * Messages that a chat turn gave back wait on one request, at the place of the first of them (steered-wake-release.ts). Once that one is
 * answered late or discarded, the request moves back to the place of the next: a text the person wrote in between goes first.
 * It never moves forward. True when it moved, so that the line has to be read again.
 */
export async function moveToFirstReturnedMessage(tx: Pick<Db, "execute">, companyId: string, wakeId: string, commentIds: string[]) {
  if (!commentIds.length) return false;
  const moved = await tx.execute(sql`update agent_wakeup_requests wake set requested_at = first.at
    from (select min(message.created_at) as at from issue_comments message where message.company_id = ${companyId}::uuid
      and message.deleted_at is null and message.id::text = any(${sql.param(commentIds)}::text[])) first
    where wake.id = ${wakeId}::uuid and wake.company_id = ${companyId}::uuid and wake.status = 'deferred_issue_execution'
      and wake.idempotency_key like 'conversation-comment:%' and wake.payload->>'steeredWakeReleasedFromRun' is not null
      and wake.requested_at < first.at returning wake.id`);
  return moved.length > 0;
}
