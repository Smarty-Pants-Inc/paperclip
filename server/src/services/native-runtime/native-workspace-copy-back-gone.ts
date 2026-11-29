import { and, eq, sql } from "drizzle-orm";
import type { PluginEnvironmentResumeLeaseResult } from "@paperclipai/plugin-sdk";
import { environmentLeases, executionWorkspaces, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { resumeReplyConfirmsAbsence } from "../retained-sandbox-absent-error.js";
import { insertIssueComment } from "../issue-comment-writes.js";
import { notifyNativeWorkspaceFinalization } from "../native-workspace-finalization-notifications.js";
import { notifyNativeEnvironmentSettlement } from "../native-environment-settlement-notifications.js";
import { withNativeWorkspaceFinalizationOwnership, type NativeWorkspaceFinalizationOwnership } from "./native-workspace-finalization-ownership.js";
import { publicCopyBack, publishCopyBackRefresh, readNativeWorkspaceCopyBack } from "./native-workspace-copy-back.js";
import { readNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { verifyRecoverableNativeHarnessBackup } from "./native-harness-backup-storage.js";

export function nativeGoneCopyBackRecoveryNote(input: { savedAt?: string; lastWholeCopyAt: string }) {
  const save = input.savedAt ? `, at ${input.savedAt}` : " (save time unavailable)";
  return `The sandbox was deleted. The conversation continues from its last save${save}. Files changed in that sandbox after ${input.lastWholeCopyAt} could not be recovered.`;
}

/** Default OFF. Enable only with Boat's explicit absence replies (boat4 >=0.4.12). */
export function nativeCopyBackGoneContinuationEnabled() {
  return process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION === "true";
}
interface GoneInput {
  db: Db; companyId: string; workspaceId: string; issueId: string; leaseId: string; runId: string; reply: PluginEnvironmentResumeLeaseResult | undefined;
}

/** An expired reply also covers unrecorded/mismatched workspace sentinels on
 * LIVE boxes. Only explicit provider absence proof may release a copy-back pin. */
function resumeReplyProvesCopyBackAbsence(reply: PluginEnvironmentResumeLeaseResult | undefined) {
  if (!resumeReplyConfirmsAbsence(reply)) return false;
  const absence = reply?.metadata?.absence;
  return absence === "not_found_proven" || absence === "data_expired" || absence === "cancelled";
}

/** The caller already owns EVERY listed physical source copy fence (the F1
 * recovery road). Revalidate all bindings and publish notice + proof atomically. */
export async function recordProviderConfirmedGoneCopyBack(input: GoneInput & {
  ownership: NativeWorkspaceFinalizationOwnership; sourceIds: string[];
}) {
  if (!nativeCopyBackGoneContinuationEnabled() || !resumeReplyProvesCopyBackAbsence(input.reply)) return false;
  await input.ownership.assertHeld();
  const events: Array<{ workspaceId: string; state: "incomplete" }> = [];
  const recorded = await input.db.transaction(async tx => {
    // Queue admission binds the task's execution lock BEFORE acquisition;
    // runtime selection writes nativeIssueId only AFTER acquisition. Lock the
    // admitting task first, in the same issue-before-workspace order.
    const [admitted] = await tx.select({ executionRunId: issues.executionRunId }).from(issues)
      .where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).for("share");
    const [workspace] = await tx.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, input.workspaceId))).for("update");
    const [lease] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.id, input.leaseId)));
    const [successor] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
    const summary = workspace?.metadata?.copyBack as { runId?: string; lastWholeCopyAt?: string } | undefined;
    const backup = readNativeHarnessBackupStamp(lease?.metadata?.nativeHarnessBackup, lease?.providerLeaseId ?? "");
    if (!workspace || workspace.providerType !== "local_fs" || !workspace.cwd || !lease?.providerLeaseId
      || lease.executionWorkspaceId !== workspace.id || lease.issueId !== input.issueId || lease.metadata?.agentId !== successor?.agentId
      || !successor || admitted?.executionRunId !== successor.id || successor.contextSnapshot?.issueId !== input.issueId
      || (successor.nativeIssueId !== null && successor.nativeIssueId !== input.issueId)
      || (successor.issueId !== null && successor.issueId !== input.issueId)
      || !summary?.lastWholeCopyAt || !Number.isFinite(Date.parse(summary.lastWholeCopyAt)) || !backup) return false;
    // F1 can reach this recorder before its caller checks the backup. Verify
    // here too: no gone fact or continuation notice may precede that proof.
    if (!await verifyRecoverableNativeHarnessBackup({ db: tx as unknown as Db, companyId: input.companyId,
      stamp: lease.metadata?.nativeHarnessBackup, providerLeaseId: lease.providerLeaseId })) return false;
    let tail = null;
    const now = new Date().toISOString();
    for (const id of input.sourceIds) {
      const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, id))).for("update");
      const copy = readNativeWorkspaceCopyBack(run?.runnerProfileJson?.nativeWorkspaceCopyBack);
      const reference = run?.runnerProfileJson?.nativeWorkspaceSync as { copyBackCaptured?: unknown; leaseId?: unknown; providerLeaseId?: unknown; workspaceId?: unknown } | undefined;
      const [source] = copy ? await tx.select({ provider: environmentLeases.provider }).from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.id, copy.leaseId))) : [];
      const [commit] = await tx.select({ phase: nativeRunFinalizations.phase }).from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, id), eq(nativeRunFinalizations.issueId, input.issueId)));
      if (!run || !copy || copy.runId !== id || copy.workspaceId !== workspace.id || copy.providerLeaseId !== lease.providerLeaseId
        || source?.provider !== lease.provider || reference?.copyBackCaptured !== true || reference.leaseId !== copy.leaseId
        || reference.providerLeaseId !== copy.providerLeaseId || reference.workspaceId !== copy.workspaceId
        || run.agentId !== successor.agentId || run.nativeIssueId !== input.issueId || commit?.phase !== "committed"
        || !["succeeded", "failed", "cancelled", "timed_out"].includes(run.status)
        || copy.transferredAt || !["pending", "incomplete"].includes(copy.state)) throw new Error("native_workspace_copy_back_gone_binding_changed");
      const incomplete = { ...copy, state: "incomplete" as const, reason: "source_sandbox_gone", sourceGoneAt: copy.sourceGoneAt ?? now,
        finishedAt: copy.finishedAt ?? now, lastWholeCopyAt: summary.lastWholeCopyAt };
      delete incomplete.nextAttemptAt;
      await tx.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{nativeWorkspaceCopyBack}', ${JSON.stringify(incomplete)}::jsonb)` })
        .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, id)));
      await notifyNativeWorkspaceFinalization(tx, { companyId: input.companyId, runId: id });
      if (copy.state !== "incomplete") events.push({ workspaceId: workspace.id, state: "incomplete" });
      if (id === summary.runId) tail = incomplete;
    }
    if (!tail) throw new Error("native_workspace_copy_back_gone_tail_changed");
    const prior = workspace.metadata?.nativeWorkspaceCopyBackRecovery as { sourceRunId?: string; reason?: string } | undefined;
    const replay = prior?.sourceRunId === tail.runId && prior.reason === "source_sandbox_gone";
    if (!replay) await insertIssueComment(tx, { companyId: input.companyId, issueId: input.issueId, authorType: "system", createdByRunId: tail.runId,
      body: nativeGoneCopyBackRecoveryNote({ savedAt: backup.completedAt, lastWholeCopyAt: summary.lastWholeCopyAt }) });
    await tx.update(executionWorkspaces).set({ metadata: { ...workspace.metadata, copyBack: publicCopyBack(tail),
      nativeWorkspaceCopyBackRecovery: replay ? workspace.metadata!.nativeWorkspaceCopyBackRecovery : {
        sourceRunId: tail.runId, reason: "source_sandbox_gone", savedAt: backup.completedAt, lastWholeCopyAt: summary.lastWholeCopyAt,
      } }, updatedAt: new Date() }).where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, workspace.id)));
    // The allocation is proven absent: never resume it again or dispatch a
    // destructive RPC against a possibly recycled id. The durable source copy
    // keeps the backup/retry binding even if replacement creation fails.
    await tx.update(environmentLeases).set({ status: "expired", releasedAt: new Date(), updatedAt: new Date(), cleanupStatus: "success", failureReason: "source_sandbox_gone" })
      .where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.id, lease.id)));
    await notifyNativeEnvironmentSettlement(tx, { companyId: input.companyId });
    return true;
  });
  if (recorded) for (const event of events) publishCopyBackRefresh(input.companyId, input.issueId, event);
  return recorded;
}

/** The pending-copy resume boundary uses the same fences as synchronous repair.
 * No string matching or thrown RPC error can enter this decision. */
export async function abandonProviderConfirmedGoneCopyBack(input: Omit<GoneInput, "workspaceId" | "issueId" | "runId"> & {
  workspaceId: string | null; issueId: string | null; runId: string | null;
}) {
  if (!nativeCopyBackGoneContinuationEnabled() || !input.workspaceId || !input.issueId || !input.runId || !resumeReplyProvesCopyBackAbsence(input.reply)) return false;
  const [lease] = await input.db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.id, input.leaseId)));
  if (!lease?.providerLeaseId) return false;
  const sources = await input.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,workspaceId}' = ${input.workspaceId}`,
    sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,providerLeaseId}' = ${lease.providerLeaseId}`,
    sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,state}' in ('pending', 'incomplete')`,
    sql`exists (select 1 from environment_leases source where source.company_id = ${input.companyId} and source.provider = ${lease.provider}
      and source.id::text = ${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,leaseId}')`,
  )).orderBy(heartbeatRuns.id);
  if (!sources.length) return false;
  const owners: NativeWorkspaceFinalizationOwnership[] = [];
  const lock = async (index: number): Promise<boolean> => {
    if (index === sources.length) return recordProviderConfirmedGoneCopyBack({ ...input, workspaceId: input.workspaceId!, issueId: input.issueId!, runId: input.runId!,
      sourceIds: sources.map(source => source.id), ownership: { token: owners.map(owner => owner.token).join(":"), assertHeld: async () => { for (const owner of owners) await owner.assertHeld(); } } });
    const owned = await withNativeWorkspaceFinalizationOwnership({ db: input.db, companyId: input.companyId, runId: sources[index].id }, async ownership => {
      owners.push(ownership); try { return await lock(index + 1); } finally { owners.pop(); }
    });
    return owned.acquired && owned.value;
  };
  return lock(0);
}
