import { and, eq } from "drizzle-orm";
import { environmentLeases, executionWorkspaces, heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { readNativeWorkspaceCopyBack } from "./native-workspace-copy-back.js";
import { readNativeWorkspaceSyncReference } from "./native-workspace-sync.js";

/** A captured turn no longer owns the issue execution lock. Its immutable copy
 * still belongs to the original result, workspace and source allocation. Call
 * under coordinator -> issue -> run locks (and the physical copy-owner fence).
 * SAVED is allowed only for an already-claimed worker's final ownership check.
 * This is not admission for a synchronous export or an incomplete capture. */
export async function capturedNativeWorkspaceRecoveryResult(db: Db, input: {
  companyId: string;
  issue: typeof issues.$inferSelect;
  run: typeof heartbeatRuns.$inferSelect;
  coordinator: typeof nativeRunFinalizations.$inferSelect;
}, allowSaved = false) {
  const { companyId, issue, run, coordinator } = input;
  const copy = readNativeWorkspaceCopyBack(run.runnerProfileJson?.nativeWorkspaceCopyBack);
  const reference = readNativeWorkspaceSyncReference(run.runnerProfileJson?.nativeWorkspaceSync);
  if (issue.companyId !== companyId || run.companyId !== companyId || coordinator.companyId !== companyId
    || run.nativeIssueId !== issue.id || coordinator.issueId !== issue.id || coordinator.runId !== run.id
    || run.runtimeMode !== "native" || !coordinator.resultId || !run.completionContractId
    || !["result_accepted", "workspace_finalizing", "retryable_failure", "committed"].includes(coordinator.phase)
    || (run.status !== "running" && !(coordinator.phase === "committed"
      && ["succeeded", "failed", "interrupted", "cancelled", "timed_out"].includes(run.status)))
    || !copy || (copy.state !== "pending" && !(allowSaved && copy.state === "saved")) || copy.runId !== run.id
    || !reference?.copyBackCaptured || reference.schema !== "paperclip.native-workspace-sync/v3"
    || reference.workspaceId !== copy.workspaceId || reference.leaseId !== copy.leaseId
    || reference.providerLeaseId !== copy.providerLeaseId
    || (reference.predecessorRunId ?? null) !== copy.predecessorRunId) return null;
  const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.id, coordinator.resultId), eq(nativeRunResults.companyId, companyId),
    eq(nativeRunResults.issueId, issue.id), eq(nativeRunResults.runId, run.id),
    eq(nativeRunResults.schemaStatus, "accepted"), eq(nativeRunResults.completionContractId, run.completionContractId),
  ));
  if (!result) return null;
  const [source] = await db.select({ id: environmentLeases.id }).from(environmentLeases)
    .innerJoin(executionWorkspaces, and(eq(executionWorkspaces.companyId, environmentLeases.companyId),
      eq(executionWorkspaces.id, environmentLeases.executionWorkspaceId)))
    .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, copy.leaseId),
      eq(environmentLeases.heartbeatRunId, run.id), eq(environmentLeases.issueId, issue.id),
      eq(environmentLeases.executionWorkspaceId, copy.workspaceId),
      eq(environmentLeases.providerLeaseId, copy.providerLeaseId)));
  // Logical lease expiry is expected when a successor reuses this allocation.
  // Neither that successor nor the current assignee can rebind the frozen copy.
  return source ? result : null;
}
