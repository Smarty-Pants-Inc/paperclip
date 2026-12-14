import { and, eq, sql } from "drizzle-orm";
import {
  environmentLeases, environments, executionWorkspaceSnapshots, executionWorkspaces, heartbeatRunEvents,
  nativeRunFinalizations, sandboxCreationOperations, type Db,
} from "@paperclipai/db";
import { notifyEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { nativeRunHasNoProviderWork } from "./native-runtime/native-session-resume.js";
import { nativeRunFailureCheck } from "./native-runtime/native-run-trace.js";
import { findClaimedReplacement, lockReplacementLease, writeOperatorReplacement } from "./operator-replacement.js";
import { preparingReplacementOwner } from "./operator-replacement-claim.js";
import {
  distinctReplacementTarget, lockReplacementTask, lockUnpublishedPair, replacementCreationKey,
} from "./operator-replacement-acquisition.js";
import { executionStartedEventPredicate } from "./pre-dispatch-execution-evidence.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "./reusable-sandbox-kept-marker.js";

type Run = { companyId: string; runId: string };

/** The refused check for the receipt: the error's own failureCheck, else its
 * code before ": ", else "unclassified". Free text may carry identities, so it
 * is never recorded or logged. */
export function replacementFailedCheck(error: unknown) {
  const code = (error instanceof Error ? error.message : String(error)).split(": ", 1)[0]!;
  return nativeRunFailureCheck(error) ?? (/^[a-z][a-z0-9_]{2,95}$/.test(code) ? code : "unclassified");
}

/** The live caller may reserve again only after the same preparing owner won
 * this transaction. Recovery never grants permission to dispatch or retry. */
export function abortUnpublishedReplacement(db: Db, input: Run, failedCheck?: string) {
  return settleUnpublished(db, input, true, failedCheck);
}

export function reconcileUnpublishedReplacement(db: Db, input: Run) {
  return settleUnpublished(db, input, false);
}

async function settleUnpublished(db: Db, { companyId, runId }: Run, live: boolean, failedCheck?: string): Promise<boolean> {
  const expected = await findClaimedReplacement(db, companyId, runId);
  if (!expected || expected.workspacePublished) return false;
  return db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    await lockReplacementTask(tx, expected);
    await tx.select({ id: environments.id }).from(environments).where(eq(environments.id, expected.environmentId)).for("update");
    const [operation] = expected.creationOperationId ? await tx.select().from(sandboxCreationOperations)
      .where(eq(sandboxCreationOperations.id, expected.creationOperationId)).for("update") : [];
    if (expected.creationOperationId && (!operation || operation.companyId !== companyId || operation.runId !== runId
      || operation.issueId !== expected.issueId || operation.originalEnvironmentId !== expected.environmentId
      || operation.executionWorkspaceId !== expected.workspaceId || operation.requestKey !== replacementCreationKey(expected.requestId))) return false;
    const pair = await lockUnpublishedPair(tx, expected);
    if (!pair) return false;
    const { source, move, target, workspace, run } = pair;
    const owner = preparingReplacementOwner(move, runId);
    if (live) {
      const [current] = await tx.execute(sql`select 1 where ${owner}`);
      if (!current) return false;
    } else if (!run.finishedAt || !["failed", "cancelled", "interrupted", "timed_out"].includes(run.status)) {
      return false;
    }
    // A lost reply, partial restore or Stop is not evidence of non-dispatch.
    // The reservation and the saved source must both still be exactly ours.
    if (run.runtimeMode !== "legacy" || run.runnerProfileJson?.nativeExecutionInput != null || run.nativeSessionId
      || !await nativeRunHasNoProviderWork(tx, move, runId)) return false;
    const [started] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, runId), executionStartedEventPredicate())).limit(1);
    const [native] = await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
      .where(eq(nativeRunFinalizations.runId, runId)).limit(1);
    const [saved] = await tx.select({ id: executionWorkspaceSnapshots.id }).from(executionWorkspaceSnapshots)
      .where(and(eq(executionWorkspaceSnapshots.id, move.snapshotId), eq(executionWorkspaceSnapshots.companyId, companyId),
        eq(executionWorkspaceSnapshots.executionWorkspaceId, move.workspaceId), eq(executionWorkspaceSnapshots.status, "committed")));
    if (started || native || !saved) return false;
    const now = new Date();
    let current = source;
    if (target) {
      if (!operation || operation.state !== "attached" || operation.leaseId !== target.id || operation.provider !== target.provider
        || target.status !== "active" || target.metadata?.pendingCleanupInFlight || !target.providerLeaseId
        || operation.metadata.creationProviderLeaseId !== target.providerLeaseId
        || !await distinctReplacementTarget(tx, operation, target.providerLeaseId, target.id)) return false;
      // Never create a second lease against a run about to resume its source.
      // The operation retains the original run and provider correlation.
      await tx.update(environmentLeases).set({ heartbeatRunId: null, leasePolicy: "ephemeral", status: "pending_cleanup",
        failureReason: "unpublished_replacement", cleanupStatus: "failed", releasedAt: now, updatedAt: now,
      }).where(eq(environmentLeases.id, target.id));
      await tx.update(sandboxCreationOperations).set({ state: "cleanup_pending", updatedAt: now })
        .where(eq(sandboxCreationOperations.id, operation.id));
      await tx.update(environmentLeases).set({
        metadata: sql`${environmentLeases.metadata} - ${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}::text`,
      }).where(eq(environmentLeases.id, source.id));
      current = await lockReplacementLease(tx, companyId, source.id);
    } else if (operation) {
      if (operation.leaseId || operation.state === "attached") return false;
      // No returned allocation is inferred from a timeout. Existing creation
      // recovery owns inspection and any late, unattached provider reply.
      if (operation.state === "pending") await tx.update(sandboxCreationOperations).set({ nextAttemptAt: now, updatedAt: now })
        .where(eq(sandboxCreationOperations.id, operation.id));
    }
    await tx.update(executionWorkspaces).set({
      metadata: sql`jsonb_set(${executionWorkspaces.metadata}, '{remoteWorkspace,writerRunId}', 'null'::jsonb)`, updatedAt: now,
    }).where(eq(executionWorkspaces.id, workspace.id));
    await writeOperatorReplacement(tx, current, { ...move, phase: "blocked", reason: "unpublished_replacement",
      ...(failedCheck ? { failedCheck } : {}) }, live ? owner : undefined);
    await notifyEnvironmentCleanup(tx, { companyId, runId, leaseId: target?.id });
    return true;
  });
}
