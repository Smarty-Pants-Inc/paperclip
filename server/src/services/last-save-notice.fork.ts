// Fork: where Retry goes on in the task's own folder from its last save, although the last run's files could not be recovered,
// the card says so before, the notice after it, and the agent hears it in that turn.
import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { CONTINUED_FROM_LAST_SAVE_NOTICE, UNRECOVERED_FILES_NOTICE_KIND } from "@paperclipai/shared";
import { RETRY_FROM_LAST_SAVE_KEY, savedFilesUnrecoverable, type SystemRecoveryState } from "./system-recovery-state.js";
import type { WorkspaceRecoverySourceIdentity } from "./workspace-recovery-source.js";

/** Whether a Retry now would go on from the task's last save, decided as its admission decides it. For the card only. */
export async function retryContinuesFromLastSave(db: Db, source: WorkspaceRecoverySourceIdentity, state: SystemRecoveryState): Promise<Record<string, boolean>> {
  if (!savedFilesUnrecoverable(state)) return {};
  const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, source.companyId), eq(heartbeatRuns.id, source.runId)));
  if (!run) return {};
  const { ownSavedRemoteWorkspace } = await import("./fresh-workspace-continuation.js");
  const own = await ownSavedRemoteWorkspace(db, { companyId: source.companyId, issueId: source.issueId, agentId: run.agentId, runId: run.id, source: run });
  const { heldSourceEpoch } = await import("./fresh-continuation-fallback.js");
  return { [RETRY_FROM_LAST_SAVE_KEY]: own !== null && (own.writerRunId !== run.id || await heldSourceEpoch(db, run) !== null) };
}

/** What the agent hears in the turn that the notice is about, also when a first start of that turn failed. */
export async function filesNotBroughtOver(db: Pick<Db, "select">, input: { companyId: string; issueId: string; context: Record<string, unknown> }): Promise<string | null> {
  const from = (input.context.explicitUserContinuation as { previousRunId?: unknown } | null | undefined)?.previousRunId;
  if (typeof from !== "string") return null;
  const [notice] = await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, input.companyId),
    eq(issueComments.issueId, input.issueId), eq(issueComments.authorType, "system"), eq(issueComments.body, CONTINUED_FROM_LAST_SAVE_NOTICE),
    sql`${issueComments.metadata}->>'kind' = ${UNRECOVERED_FILES_NOTICE_KIND} and ${issueComments.metadata}->>'sourceRunId' = ${from}`)).limit(1);
  return notice ? "The files changed after the last save were not brought over; do again what you need." : null;
}
