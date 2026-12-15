import { and, eq } from "drizzle-orm";
import { environmentLeases, type Db } from "@paperclipai/db";

/** The person's next action when the computer running the task was lost (a deleted box): its unsaved files went with
 * it, so nothing is "kept" to put back, and the task continues from the last saved version. */
export const SANDBOX_LOST_NEXT_ACTION = "The computer running this task was lost, together with any files the last run had "
  + "not yet saved. Paperclip continues from the last saved version.";

export const SANDBOX_LOST_FALLBACK_TEXT = "The computer running the previous run was lost, together with its unsaved files, "
  + "so the task continues from the last saved version.";

/** Whether this run's box was lost: the transport's typed loss, or a lease the provider proved absent (a stop or
 * absence check found the box gone, environment_leases.failure_reason workspace_source_unavailable). */
export async function runLostItsSandbox(db: Pick<Db, "select">, run: { companyId: string; id: string; errorCode?: string | null }) {
  if (run.errorCode === "runner_sandbox_lost") return true;
  const [lease] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, run.companyId), eq(environmentLeases.heartbeatRunId, run.id),
    eq(environmentLeases.failureReason, "workspace_source_unavailable"))).limit(1);
  return Boolean(lease);
}
