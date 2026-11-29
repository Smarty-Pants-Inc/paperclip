import { and, eq, sql } from "drizzle-orm";
import { executionWorkspaces, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { Environment, EnvironmentLease } from "@paperclipai/shared";
import type { EnvironmentRuntimeService } from "../environment-runtime.js";
import { environmentService } from "../environments.js";
import { resolveEnvironmentExecutionTarget } from "../environment-execution-target.js";
import { insertIssueComment } from "../issue-comment-writes.js";
import { executionStartedEventPredicate } from "../pre-dispatch-execution-evidence.js";
import { notifyNativeEnvironmentSettlement } from "../native-environment-settlement-notifications.js";
import { notifyNativeRecoveryNotices } from "../native-recovery-notice-notifications.js";
import { withNativeWorkspaceFinalizationOwnership, type NativeWorkspaceFinalizationOwnership } from "./native-workspace-finalization-ownership.js";
import { publicCopyBack, publishCopyBackRefresh, readNativeWorkspaceCopyBack, settleSynchronousWorkspaceCopyBack } from "./native-workspace-copy-back.js";
import { readNativeWorkspaceSyncReference, resumeNativeWorkspaceSync } from "./native-workspace-sync.js";
import { RetainedSandboxAbsentError } from "../retained-sandbox-absent-error.js";
import { nativeGoneCopyBackRecoveryNote, recordProviderConfirmedGoneCopyBack } from "./native-workspace-copy-back-gone.js";

const LOSS_KEY = "nativeWorkspaceCopyBackRecovery";
interface Recovery { sourceRunId: string; lastWholeCopyAt: string; savedAt?: string; reason: "source_unreachable" | "source_sandbox_gone"; notifiedRunId?: string }
function readRecovery(value: unknown): Recovery | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const v = value as Recovery;
  return typeof v.sourceRunId === "string" && ["source_unreachable", "source_sandbox_gone"].includes(v.reason)
    && typeof v.lastWholeCopyAt === "string" && Number.isFinite(Date.parse(v.lastWholeCopyAt))
    && (v.savedAt === undefined || typeof v.savedAt === "string" && Number.isFinite(Date.parse(v.savedAt)))
    && (v.notifiedRunId === undefined || typeof v.notifiedRunId === "string") ? v : null;
}
export function nativeCopyBackRecoveryNote(recovery: Pick<Recovery, "reason" | "lastWholeCopyAt" | "savedAt">) {
  if (recovery.reason === "source_sandbox_gone") return nativeGoneCopyBackRecoveryNote(recovery);
  const warning = "The files from your last turn are still on the previous sandbox, which is kept; they could not be copied here.";
  return `${warning} The workspace is at the last whole copy from ${recovery.lastWholeCopyAt}; redo any work from that turn that is not there.`;
}

/** A failed detached copy must not permanently block the conversation. Probe
 * only the exact source, at most three 18s calls. A refused probe never grants
 * teardown: the old allocation remains physically pinned as the file trace. */
export async function recoverIncompleteCopyBackForAdmission(input: {
  db: Db; runtime: EnvironmentRuntimeService; companyId: string; workspaceId: string | null;
  issueId: string | null; runId: string | null; agentId: string | null; environment: Environment;
}): Promise<{ sourceLease: EnvironmentLease; fallback: boolean; sourceGone?: true } | null> {
  if (!input.workspaceId || !input.issueId || !input.runId || !input.agentId || input.environment.driver !== "sandbox") return null;
  const [workspace] = await input.db.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, input.workspaceId)));
  const summary = workspace?.metadata?.copyBack as { runId?: string; state?: string; lastWholeCopyAt?: string } | undefined;
  if (summary?.state !== "incomplete" || !summary.runId) return null;
  const [run] = await input.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, summary.runId)));
  const copy = readNativeWorkspaceCopyBack(run?.runnerProfileJson?.nativeWorkspaceCopyBack);
  const sourceLease = copy && await environmentService(input.db).getLeaseById(copy.leaseId);
  if (!run || !copy || !sourceLease || sourceLease.companyId !== input.companyId || sourceLease.environmentId !== input.environment.id
    || sourceLease.executionWorkspaceId !== input.workspaceId || sourceLease.issueId !== input.issueId
    || sourceLease.providerLeaseId !== copy.providerLeaseId || run.agentId !== input.agentId || run.nativeIssueId !== input.issueId
    || workspace?.providerType !== "local_fs" || copy.workspaceId !== workspace.id || !copy.lastWholeCopyAt) {
    throw new Error("native_workspace_copy_back_recovery_binding_missing");
  }
  const sources = await input.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,workspaceId}' = ${workspace.id}`,
    sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,providerLeaseId}' = ${sourceLease.providerLeaseId}`,
    sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,state}' in ('pending', 'incomplete')`,
    sql`exists (select 1 from environment_leases source where source.company_id = ${input.companyId} and source.provider = ${sourceLease.provider}
      and source.id::text = ${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,leaseId}')`,
  )).orderBy(heartbeatRuns.id);
  const owners: NativeWorkspaceFinalizationOwnership[] = [];
  const withSourceOwners = async <T>(index: number, action: (ownership: NativeWorkspaceFinalizationOwnership) => Promise<T>): Promise<T> => {
    if (index === sources.length) return action({ token: owners.map(owner => owner.token).join(":"),
      assertHeld: async () => { for (const owner of owners) await owner.assertHeld(); } });
    const owned = await withNativeWorkspaceFinalizationOwnership({ db: input.db, companyId: input.companyId, runId: sources[index].id }, async ownership => {
      owners.push(ownership); try { return await withSourceOwners(index + 1, action); } finally { owners.pop(); }
    });
    if (!owned.acquired) throw new Error(`native_workspace_copy_back_recovery_${owned.reason}`);
    return owned.value;
  };
  return withSourceOwners(0, async ownership => {
    const [current] = await input.db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, run.id)));
    const currentCopy = readNativeWorkspaceCopyBack(current?.profile?.nativeWorkspaceCopyBack);
    for (const source of sources) {
      const [committed] = await input.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).innerJoin(nativeRunFinalizations,
        and(eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
        .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, source.id), eq(heartbeatRuns.agentId, input.agentId!),
          eq(heartbeatRuns.nativeIssueId, input.issueId!), eq(nativeRunFinalizations.phase, "committed"),
          sql`${heartbeatRuns.status} in ('succeeded', 'failed', 'cancelled', 'timed_out')`));
      if (!committed) throw new Error("native_workspace_copy_back_recovery_source_not_settled");
    }
    if (currentCopy?.state === "saved") return { sourceLease, fallback: false };
    if (!currentCopy || currentCopy.state !== "incomplete") throw new Error("native_workspace_copy_back_recovery_binding_changed");
    // A prior guarded decision is durable; disabling the switch forbids NEW
    // gone decisions, not resurrection of an already-proven absent allocation.
    if (currentCopy.reason === "source_sandbox_gone" && currentCopy.sourceGoneAt) return { sourceLease, fallback: true, sourceGone: true };
    // A failed merge can leave a per-file mixture on the host. Its durable
    // download must be replayed before that tree can be used as a WHOLE base;
    // provider unreachability is irrelevant once these bytes are local.
    const replay = [];
    for (const source of sources) {
      const [row] = await input.db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, source.id)));
      const checkpoint = readNativeWorkspaceCopyBack(row?.profile?.nativeWorkspaceCopyBack);
      if (checkpoint?.transferredAt && checkpoint.state !== "saved") replay.push(checkpoint);
    }
    replay.sort((a, b) => a.startedAt.localeCompare(b.startedAt));
    for (const checkpoint of replay) {
      const replayLease = await environmentService(input.db).getLeaseById(checkpoint.leaseId);
      const target = replayLease && await resolveEnvironmentExecutionTarget({ db: input.db, companyId: input.companyId, adapterType: "paperclip_runner",
        environment: input.environment, leaseId: replayLease.id, leaseMetadata: replayLease.metadata, lease: replayLease, environmentRuntime: input.runtime });
      if (!target) throw new Error("native_workspace_copy_back_local_replay_binding_missing");
      await resumeNativeWorkspaceSync({ db: input.db, runId: checkpoint.runId, target, assertOwnership: ownership.assertHeld });
      const now = new Date().toISOString();
      const saved = { ...checkpoint, state: "saved" as const, finishedAt: now, lastWholeCopyAt: now };
      delete saved.reason; delete saved.nextAttemptAt;
      await input.db.transaction(async tx => {
        const [locked] = await tx.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, workspace.id))).for("update");
        await tx.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{nativeWorkspaceCopyBack}', ${JSON.stringify(saved)}::jsonb)` }).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, checkpoint.runId)));
        await notifyNativeRecoveryNotices(tx, { companyId: input.companyId, runId: checkpoint.runId });
        const summary = locked?.metadata?.copyBack as Record<string, unknown> | undefined;
        await tx.update(executionWorkspaces).set({ metadata: { ...locked?.metadata, copyBack: checkpoint.runId === run.id ? publicCopyBack(saved) : { ...summary, lastWholeCopyAt: now } } }).where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, workspace.id)));
      });
      publishCopyBackRefresh(input.companyId, input.issueId, { workspaceId: workspace.id, state: "saved" });
      currentCopy.lastWholeCopyAt = now;
      if (checkpoint.runId === run.id) {
        // The complete local replay, not a timeout, authorizes ordinary old
        // allocation cleanup. Start a replacement from those verified bytes;
        // do not make provider reachability a new gate after recovery.
        await environmentService(input.db).releaseLease(sourceLease.id, "pending_cleanup", {
          failureReason: "copy_back_local_replay_complete", cleanupStatus: "failed",
        });
        return { sourceLease, fallback: true };
      }
    }
    let reachable = false;
    const deadline = Date.now() + 54_000;
    for (let attempt = 0; attempt < 3 && Date.now() < deadline; attempt++) {
      await ownership.assertHeld();
      try {
        const resumed = await input.runtime.resumeRunLease({ environment: input.environment, lease: sourceLease,
          timeoutMs: Math.min(18_000, Math.max(1, deadline - Date.now())) });
        reachable = resumed?.providerLeaseId === sourceLease.providerLeaseId;
        if (reachable) break;
      } catch (error) {
        if (error instanceof RetainedSandboxAbsentError && await recordProviderConfirmedGoneCopyBack({
          db: input.db, companyId: input.companyId, workspaceId: workspace.id, issueId: input.issueId!, runId: input.runId!,
          leaseId: sourceLease.id, reply: error.providerReply, sourceIds: sources.map(source => source.id), ownership,
        })) return { sourceLease, fallback: true, sourceGone: true };
        // An unknown answer is not proof of loss. Keep the physical pin.
      }
    }
    if (reachable) {
      const target = await resolveEnvironmentExecutionTarget({ db: input.db, companyId: input.companyId, adapterType: "paperclip_runner",
        environment: input.environment, leaseId: sourceLease.id, leaseMetadata: sourceLease.metadata, lease: sourceLease, environmentRuntime: input.runtime });
      if (target) {
        // Full export reads live source bytes, not the failed/missing frozen
        // capture. An actual host merge error is not an incomplete-copy gate.
        await resumeNativeWorkspaceSync({ db: input.db, runId: run.id, target, assertOwnership: ownership.assertHeld, fullExport: true });
        const now = new Date().toISOString(), savedTransitions: string[] = [];
        await input.db.transaction(async tx => {
          const [lockedWorkspace] = await tx.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, workspace.id))).for("update");
          for (const source of sources) {
            const [sourceRun] = await tx.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, source.id))).for("update");
            const priorCopy = readNativeWorkspaceCopyBack(sourceRun?.profile?.nativeWorkspaceCopyBack);
            if (!priorCopy) throw new Error("native_workspace_copy_back_recovery_binding_changed");
            if (priorCopy.state === "saved") continue;
            savedTransitions.push(source.id);
            const recovered = { ...priorCopy, state: "saved" as const, finishedAt: now, lastWholeCopyAt: now, transferredAt: now };
            delete recovered.reason; delete recovered.nextAttemptAt;
            await tx.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{nativeWorkspaceCopyBack}', ${JSON.stringify(recovered)}::jsonb)` }).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, source.id)));
            await notifyNativeRecoveryNotices(tx, { companyId: input.companyId, runId: source.id });
          }
          const recovered = { ...currentCopy, state: "saved" as const, finishedAt: now, lastWholeCopyAt: now };
          delete recovered.reason; delete recovered.nextAttemptAt;
          await tx.update(executionWorkspaces).set({ metadata: { ...lockedWorkspace?.metadata, copyBack: publicCopyBack(recovered),
            nativeWorkspaceCopyBackTail: { runId: run.id, synchronous: true } }, updatedAt: new Date() }).where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, workspace.id)));
          await notifyNativeEnvironmentSettlement(tx, { companyId: input.companyId });
        });
        for (const source of savedTransitions) publishCopyBackRefresh(input.companyId, input.issueId, { workspaceId: workspace.id, state: "saved" });
        // Ended logical owners become ordinary reusable candidates only after
        // the real synchronous export has completed.
        await environmentService(input.db).releaseLease(sourceLease.id, "retained", { cleanupStatus: "success" });
        return { sourceLease, fallback: false };
      }
    }
    await ownership.assertHeld();
    await input.db.transaction(async tx => {
      const [locked] = await tx.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, workspace.id))).for("update");
      const prior = readRecovery(locked?.metadata?.[LOSS_KEY]);
      const recovery: Recovery = prior?.sourceRunId === run.id ? prior : { sourceRunId: run.id, reason: "source_unreachable", lastWholeCopyAt: currentCopy.lastWholeCopyAt! };
      const incomplete = { ...currentCopy, reason: "source_unreachable" };
      await tx.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{nativeWorkspaceCopyBack}', ${JSON.stringify(incomplete)}::jsonb)` }).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, run.id)));
      await tx.update(executionWorkspaces).set({ metadata: { ...locked?.metadata, copyBack: publicCopyBack(incomplete), [LOSS_KEY]: recovery }, updatedAt: new Date() }).where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, workspace.id)));
      if (prior?.sourceRunId !== run.id) await insertIssueComment(tx, { companyId: input.companyId, issueId: input.issueId!, authorType: "system", createdByRunId: run.id,
        body: "Some files from the last turn are still on the previous sandbox, which is kept. They could not be copied here." });
    });
    return { sourceLease, fallback: true };
  });
}

/** A warned replacement may complete via ordinary synchronous export rather
 * than sparse capture. Advance only that new WHOLE workspace tail; the old run
 * remains incomplete and an unreachable source remains pinned. Otherwise the
 * next message would repair/re-export the obsolete source over newer work. */
export async function settleSynchronousCopyBackRecovery(db: Db, input: {
  companyId: string; workspaceId: string; runId: string; startedAt: string;
}) {
  const [workspace] = await db.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
    .where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, input.workspaceId))).limit(1);
  const recovery = readRecovery(workspace?.metadata?.[LOSS_KEY]);
  const summary = workspace?.metadata?.copyBack as { state?: string; runId?: string } | undefined;
  if (!recovery || summary?.state !== "incomplete" || summary.runId !== recovery.sourceRunId || recovery.sourceRunId === input.runId) return false;
  if (!await nativeCopyBackRecoveryWasAdmitted(db, input.companyId, input.workspaceId, input.runId)) return false;
  const [run] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).limit(1);
  const reference = readNativeWorkspaceSyncReference(run?.profile?.nativeWorkspaceSync);
  if (!reference || reference.state !== "finalized" || reference.copyBackCaptured || reference.workspaceId !== input.workspaceId || !reference.finalHostSha256) {
    throw new Error("native_workspace_copy_back_recovery_sync_not_finalized");
  }
  const lease = await environmentService(db).getLeaseById(reference.leaseId);
  const marker = lease?.metadata?.nativeWorkspaceCopyBackRecovery as { sourceLeaseId?: string; fallback?: boolean } | undefined;
  const [source] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, recovery.sourceRunId))).limit(1);
  const sourceCopy = readNativeWorkspaceCopyBack(source?.profile?.nativeWorkspaceCopyBack);
  // A finalized older run must not consume a NEWER loss fact on replay. Bind
  // this actual replacement to precisely the source it was admitted from.
  if (!sourceCopy || sourceCopy.state !== "incomplete" || sourceCopy.runId !== recovery.sourceRunId || sourceCopy.workspaceId !== input.workspaceId
    || marker?.fallback !== true || marker.sourceLeaseId !== sourceCopy.leaseId
    || lease?.companyId !== input.companyId || lease.executionWorkspaceId !== input.workspaceId
    || lease.heartbeatRunId !== input.runId || lease.providerLeaseId !== reference.providerLeaseId) return false;
  await settleSynchronousWorkspaceCopyBack(db, { ...input, predecessorRunId: recovery.sourceRunId });
  return true;
}

/** Assign the system note to the first successor which can actually dispatch.
 * Failed setup can retry without consuming it; a dispatched run consumes it. */
export async function claimNativeCopyBackRecoveryNote(db: Db, companyId: string, workspaceId: string, runId: string) {
  return db.transaction(async tx => {
    const [workspace] = await tx.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, companyId), eq(executionWorkspaces.id, workspaceId))).for("update");
    const recovery = readRecovery(workspace?.metadata?.[LOSS_KEY]);
    const summary = workspace?.metadata?.copyBack as { state?: string; runId?: string } | undefined;
    if (!recovery || summary?.state !== "incomplete" || summary.runId !== recovery.sourceRunId) return null;
    if (recovery.notifiedRunId && recovery.notifiedRunId !== runId) {
      if ((await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, recovery.notifiedRunId), executionStartedEventPredicate())).limit(1))[0]) return null;
      const [prior] = await tx.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, recovery.notifiedRunId)));
      if (prior && ["running", "queued"].includes(prior.status)) throw new Error("native_workspace_copy_back_recovery_note_pending");
    }
    await tx.update(executionWorkspaces).set({ metadata: { ...workspace!.metadata, [LOSS_KEY]: { ...recovery, notifiedRunId: runId } } }).where(and(eq(executionWorkspaces.companyId, companyId), eq(executionWorkspaces.id, workspaceId)));
    return nativeCopyBackRecoveryNote(recovery);
  });
}

export async function nativeCopyBackRecoveryWasAdmitted(db: Db, companyId: string, workspaceId: string, runId: string) {
  const [workspace] = await db.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, companyId), eq(executionWorkspaces.id, workspaceId)));
  const recovery = readRecovery(workspace?.metadata?.[LOSS_KEY]);
  if (!recovery?.notifiedRunId) return false;
  if (recovery.notifiedRunId !== runId) return Boolean((await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, recovery.notifiedRunId), executionStartedEventPredicate())).limit(1))[0]);
  const [run] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  const input = run?.profile?.nativeExecutionInput as { binding?: { runId?: string; executionWorkspaceId?: string }; task?: { prompt?: string }; continuationPrompt?: string } | undefined;
  const note = nativeCopyBackRecoveryNote(recovery);
  return input?.binding?.runId === runId && input.binding.executionWorkspaceId === workspaceId
    && typeof input.task?.prompt === "string" && input.task.prompt.includes(note) && (!input.continuationPrompt || input.continuationPrompt.includes(note));
}
