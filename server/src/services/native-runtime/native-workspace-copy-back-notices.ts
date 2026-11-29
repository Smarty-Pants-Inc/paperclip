import { and, eq, inArray, sql } from "drizzle-orm";
import { heartbeatRuns, issues, issueRecoveryActions, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { readNativeWorkspaceCopyBack } from "./native-workspace-copy-back.js";
import { readNativeWorkspaceSyncReference } from "./native-workspace-sync.js";
import { resolveCommittedNativeRecoveryNotices } from "./native-recovery-notices.js";

/** The pin's result-commit resolver assumes copyback is already finished. Our
 * captured-copy consumer must retain its owner-stop hold until the separate
 * file obligation is SAVED. Keep the pin unchanged and delegate only under the
 * same coordinator -> issue -> run -> action locks as that resolver. */
export async function resolveCapturedNativeRecoveryNotices(db: Db,
  scope: { companyId: string; issueId: string; runId: string }, onlyWhenSettled = false) {
  return db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.companyId, scope.companyId), eq(nativeRunFinalizations.issueId, scope.issueId),
      eq(nativeRunFinalizations.runId, scope.runId))).for("update");
    await tx.select({ id: issues.id }).from(issues).where(and(
      eq(issues.companyId, scope.companyId), eq(issues.id, scope.issueId))).for("update");
    const [run] = await tx.select({ profile: heartbeatRuns.runnerProfileJson })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.id, scope.runId),
        eq(heartbeatRuns.nativeIssueId, scope.issueId))).for("update");
    const reference = run?.profile?.nativeWorkspaceSync as Record<string, unknown> | undefined;
    if (run?.profile?.nativeWorkspaceCopyBack != null || reference?.copyBackCaptured === true) {
      const [hold] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
        eq(issueRecoveryActions.companyId, scope.companyId), eq(issueRecoveryActions.sourceIssueId, scope.issueId),
        eq(issueRecoveryActions.kind, "active_run_watchdog"),
        eq(issueRecoveryActions.cause, "native_workspace_finalization_owner_unverified"),
        inArray(issueRecoveryActions.status, ["active", "escalated"]),
        sql`${issueRecoveryActions.evidence}->>'runId' = ${scope.runId}`)).for("update");
      if (hold) {
        const copy = readNativeWorkspaceCopyBack(run.profile?.nativeWorkspaceCopyBack);
        const sync = readNativeWorkspaceSyncReference(reference);
        // SAVED is the authoritative file barrier: both ordinary finalization
        // and incomplete-copy replay/full export write it after fenced I/O.
        // Full export drops copyBackCaptured; it can discharge older copies
        // without an operation receipt or finalizing each older sync reference.
        // Retain the exact original run/workspace/source-allocation binding.
        if (copy?.state !== "saved" || copy.runId !== scope.runId || !sync
          || copy.workspaceId !== sync.workspaceId || copy.leaseId !== sync.leaseId
          || copy.providerLeaseId !== sync.providerLeaseId) return;
      }
    }
    return resolveCommittedNativeRecoveryNotices(tx, scope, onlyWhenSettled);
  });
}
