// Fork: a save of the task's files that left something out is never silent. In the transaction that commits the save, or
// right after the merge, the workspace keeps the names for the agent's next turn, the run gets an event, and the person
// reads one line in the task. The last two never hold a name.
import { executionWorkspaces, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { and, eq, sql } from "drizzle-orm";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { insertIssueComment } from "./issue-comment-writes.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { readClosedEntries, unreadableFilesNotice, UNREADABLE_FILES_KEY, type ClosedEntry } from "./unreadable-files.fork.js";

const names = (entries: readonly ClosedEntry[]) => JSON.stringify(entries.map(entry => entry.path).sort());

export async function recordUnreadableFiles(db: Db, input: { companyId: string; runId: string; workspaceId: string;
  /** The task, where the caller has it. Else the run's own. */
  issueId?: string | null; entries: readonly ClosedEntry[] }): Promise<void> {
  const workspaceScope = and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, input.workspaceId));
  if (!input.entries.length) {
    await db.update(executionWorkspaces).set({ metadata: sql`${executionWorkspaces.metadata} - ${UNREADABLE_FILES_KEY}::text` })
      .where(and(workspaceScope, sql`${executionWorkspaces.metadata} -> ${UNREADABLE_FILES_KEY}::text is not null`));
    return;
  }
  await db.transaction(async tx => {
    const ofRun = and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId));
    const [bound] = input.issueId !== undefined ? [] : await tx.select({ nativeIssueId: heartbeatRuns.nativeIssueId, issueId: heartbeatRuns.issueId })
      .from(heartbeatRuns).where(ofRun);
    const issueId = input.issueId ?? bound?.nativeIssueId ?? bound?.issueId;
    // The task, the run, the workspace: the order in which every save locks them.
    const [issue] = issueId ? await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, input.companyId),
      eq(issues.id, issueId))).for("update") : [];
    const [run] = await tx.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId }).from(heartbeatRuns).where(ofRun).for("update");
    if (!run) throw new Error("workspace_unreadable_files_run_missing");
    const [workspace] = await tx.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces).where(workspaceScope).for("update");
    const known = names(readClosedEntries(workspace?.metadata?.[UNREADABLE_FILES_KEY]));
    await tx.update(executionWorkspaces).set({ metadata: sql`coalesce(${executionWorkspaces.metadata}, '{}'::jsonb)
      || jsonb_build_object(${UNREADABLE_FILES_KEY}::text, ${JSON.stringify(input.entries)}::jsonb)` }).where(workspaceScope);
    const count = input.entries.length, one = count === 1;
    const message = `Saving this task's files left out ${count} ${one ? "file or folder" : "files or folders"} that the save is not allowed to read. All other files are saved.`;
    await appendHeartbeatRunEvent(tx as unknown as Db, { companyId: input.companyId, runId: run.id, agentId: run.agentId,
      eventType: "workspace.unreadable_files_left_out", stream: "system", level: "warn", message, payload: { count } });
    // The same entries as at the last save: the person has read of them.
    if (!issue || known === names(input.entries)) return;
    await insertIssueComment(tx, { companyId: input.companyId, issueId: issue.id, authorType: "system",
      body: `${message} The agent hears which ${one ? "one" : "ones"} on its next turn.`,
      presentation: systemNoticePresentation({ tone: "warning", title: "Some files were not saved" }) });
  });
}

/** The text for the agent, straight from the row: the workspace that the services hand out never has the names. */
export async function readUnreadableFilesNotice(db: Db, companyId: string, workspaceId: string): Promise<string | null> {
  const [row] = await db.select({ entries: sql<unknown>`${executionWorkspaces.metadata} -> ${UNREADABLE_FILES_KEY}::text` }).from(executionWorkspaces)
    .where(and(eq(executionWorkspaces.companyId, companyId), eq(executionWorkspaces.id, workspaceId)));
  return unreadableFilesNotice(readClosedEntries(row?.entries));
}
