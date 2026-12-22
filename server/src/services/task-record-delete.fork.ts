import { and, eq, or, sql } from "drizzle-orm";
import {
  heartbeatRuns, issueAttachments, issueComments, issueDocuments, issueThreadInteractions, issueWorkProducts, type Db,
} from "@paperclipai/db";
import { forbidden } from "../errors.js";

/**
 * Deleting a task erases its messages, question cards, files, documents and work products for good, and its runs lose
 * their task. An agent never erases that record: it can delete a task only while nothing is on it. Call this in the
 * delete's own transaction, after it has locked the task's row: a message or file that arrives meanwhile waits for it.
 */
export async function assertAgentDeletesNoTaskRecord(tx: Pick<Db, "select">, task: { id: string; companyId: string }) {
  const one = { one: sql<number>`1` };
  const runOfTask = and(
    eq(heartbeatRuns.companyId, task.companyId),
    or(eq(heartbeatRuns.issueId, task.id), sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${task.id}::text`),
  );
  const lookups = {
    messages: () => tx.select(one).from(issueComments).where(eq(issueComments.issueId, task.id)).limit(1),
    cards: () => tx.select(one).from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, task.id)).limit(1),
    files: () => tx.select(one).from(issueAttachments).where(eq(issueAttachments.issueId, task.id)).limit(1),
    documents: () => tx.select(one).from(issueDocuments).where(eq(issueDocuments.issueId, task.id)).limit(1),
    workProducts: () => tx.select(one).from(issueWorkProducts).where(eq(issueWorkProducts.issueId, task.id)).limit(1),
    runs: () => tx.select(one).from(heartbeatRuns).where(runOfTask).limit(1),
  };
  const kept: string[] = [];
  for (const [kind, lookup] of Object.entries(lookups)) if ((await lookup()).length > 0) kept.push(kind);
  if (kept.length === 0) return;
  throw forbidden(
    "An agent can't delete a task that already has messages, cards, files, documents, work products or runs, because that erases its record. Cancel the task instead: that keeps everything.",
    { code: "task_record_kept", kept },
  );
}
