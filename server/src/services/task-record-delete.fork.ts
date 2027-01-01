import { and, eq, sql } from "drizzle-orm";
import {
  heartbeatRuns, issueAttachments, issueComments, issueDocuments, issueThreadInteractions, issueWorkProducts, type Db,
} from "@paperclipai/db";
import { forbidden } from "../errors.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";

/**
 * Deleting a task erases its messages, question cards, files, documents and work products for good, and its runs lose
 * their task. Only a person's own click erases that record (persons-own-click.fork.ts). An agent, also one that works
 * with a person's API key or a service account, can delete a task only while nothing is on it. Call this in the delete's
 * own transaction, after it has locked the task's row: a message or file that arrives meanwhile waits for it.
 */
export async function assertAgentDeletesNoTaskRecord(tx: Pick<Db, "select">, task: { id: string; companyId: string }) {
  const one = { one: sql<number>`1` };
  // Every way a run names its task, older rows included (heartbeat_runs_company_bound_issue_updated_idx).
  const runOfTask = and(eq(heartbeatRuns.companyId, task.companyId), eq(boundRunIssueIdSql(), task.id));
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
    "Only a person who is signed in can delete a task that already has messages, cards, files, documents, work products or runs, because that erases its record. Cancel the task instead: that keeps everything.",
    { code: "task_record_kept", kept },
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
