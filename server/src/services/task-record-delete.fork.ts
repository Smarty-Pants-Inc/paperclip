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

/** Check the persisted creator after the task lock and hold the product through deletion, even against a board edit. */
export async function assertAgentDeletesOwnWorkProduct(
  tx: Pick<Db, "select">,
  product: { id: string; companyId: string; issueId: string },
  agentId: string,
) {
  const [owned] = await tx.select({ id: issueWorkProducts.id }).from(issueWorkProducts)
    .innerJoin(heartbeatRuns, and(
      eq(heartbeatRuns.id, issueWorkProducts.createdByRunId),
      eq(heartbeatRuns.companyId, issueWorkProducts.companyId),
      eq(heartbeatRuns.agentId, agentId),
    ))
    .where(and(eq(issueWorkProducts.id, product.id), eq(issueWorkProducts.companyId, product.companyId),
      eq(issueWorkProducts.issueId, product.issueId)))
    .for("update", { of: issueWorkProducts });
  if (owned) return;
  throw forbidden(
    "This work product isn't attributed to one of your runs; a person can remove it.",
    { code: "work_product_kept" },
  );
}

/**
 * Deleting a file erases its bytes for good. An agent may do that only to a file that an agent made: what a person uploaded, and what came in
 * by mail or chat (which records no uploader), is part of the task's record. Call this before anything of the file is withdrawn or removed.
 */
export function assertAgentDeletesOnlyAgentsFile(file: { createdByAgentId: string | null }) {
  if (file.createdByAgentId) return;
  throw forbidden(
    "An agent can't delete a file that a person put on the task, because that erases it for good. A person can remove it.",
    { code: "person_file_kept" },
  );
}
