import { and, eq, isNull, sql, type SQL } from "drizzle-orm";
import { unionAll } from "drizzle-orm/pg-core";
import {
  heartbeatRuns, issueAttachments, issueComments, issueDocuments, issueThreadInteractions, issueWorkProducts, type Db,
} from "@paperclipai/db";
import { forbidden } from "../errors.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";

/**
 * Deleting a task erases its messages, question cards, files, documents and work products for good, and its runs lose
 * their task. An agent never erases that record: it can delete a task only while nothing is on it. Call this in the
 * delete's own transaction, after it has locked the task's row: a message or file that arrives meanwhile waits for it.
 */
export async function assertAgentDeletesNoTaskRecord(tx: Pick<Db, "select">, task: { id: string; companyId: string }) {
  const one = { one: sql<number>`1` };
  // Probe the indexed columns first, but keep the exact binding (precedence and text equality) on every branch.
  const run = (key: SQL | undefined) => tx.select(one).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, task.companyId), key, eq(boundRunIssueIdSql(), task.id),
  )).limit(1);
  // A link can cascade on issue_id alone. Even a mismatched company must still block deletion.
  const link = (table: typeof issueAttachments | typeof issueDocuments) => unionAll(
    tx.select(one).from(table).where(and(eq(table.companyId, task.companyId), eq(table.issueId, task.id))).limit(1),
    tx.select(one).from(table).where(eq(table.issueId, task.id)).limit(1),
  ).limit(1);
  const lookups = {
    messages: () => tx.select(one).from(issueComments).where(eq(issueComments.issueId, task.id)).limit(1),
    cards: () => tx.select(one).from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, task.id)).limit(1),
    files: () => link(issueAttachments),
    documents: () => link(issueDocuments),
    workProducts: () => tx.select(one).from(issueWorkProducts).where(eq(issueWorkProducts.issueId, task.id)).limit(1),
    runs: () => unionAll(
      run(eq(heartbeatRuns.nativeIssueId, task.id)),
      run(eq(heartbeatRuns.issueId, task.id)),
      // Imported rows can lack both columns. Neither scope_kind nor an untrimmed JSON key can rule them out.
      run(and(isNull(heartbeatRuns.nativeIssueId), isNull(heartbeatRuns.issueId))),
    ).limit(1),
  };
  const kept: string[] = [];
  for (const [kind, lookup] of Object.entries(lookups)) if ((await lookup()).length > 0) kept.push(kind);
  if (kept.length === 0) return;
  throw forbidden(
    "An agent can't delete a task that already has messages, cards, files, documents, work products or runs, because that erases its record. Cancel the task instead: that keeps everything.",
    { code: "task_record_kept", kept },
  );
}
