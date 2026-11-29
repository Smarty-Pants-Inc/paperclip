import { and, eq, sql } from "drizzle-orm";
import type { WorkspaceCopyBackCounts } from "@paperclipai/adapter-utils/workspace-copy-back";
import { environmentLeases, executionWorkspaces, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { notifyNativeWorkspaceFinalization } from "../native-workspace-finalization-notifications.js";
import { notifyNativeResultCommit } from "../native-result-commit-notifications.js";
import { notifyNativeRecoveryNotices } from "../native-recovery-notice-notifications.js";
import { notifyEnvironmentCleanup } from "../environment-cleanup-notifications.js";
import { notifyNativeEnvironmentSettlement } from "../native-environment-settlement-notifications.js";
import { insertIssueComment } from "../issue-comment-writes.js";
import { publishLiveEvent } from "../live-events.js";

export interface NativeWorkspaceCopyBack extends Partial<WorkspaceCopyBackCounts> {
  schema: "paperclip.native-workspace-copy-back.v1";
  state: "pending" | "saved" | "incomplete";
  runId: string;
  workspaceId: string;
  leaseId: string;
  providerLeaseId: string;
  predecessorRunId: string | null;
  startedAt: string;
  transferredAt?: string;
  /** Guarded provider absence, published under the physical copy-owner fences. */
  sourceGoneAt?: string;
  finishedAt?: string;
  lastWholeCopyAt?: string;
  reason?: string;
  attempt: number;
  nextAttemptAt?: string;
}

export function readNativeWorkspaceCopyBack(value: unknown): NativeWorkspaceCopyBack | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const v = value as NativeWorkspaceCopyBack;
  const date = (value: unknown) => typeof value === "string" && Number.isFinite(Date.parse(value));
  return v.schema === "paperclip.native-workspace-copy-back.v1" && ["pending", "saved", "incomplete"].includes(v.state)
    && [v.runId, v.workspaceId, v.leaseId, v.providerLeaseId].every(s => typeof s === "string" && s.length > 0)
    && (v.predecessorRunId === null || typeof v.predecessorRunId === "string") && date(v.startedAt)
    && [v.transferredAt, v.sourceGoneAt, v.finishedAt, v.lastWholeCopyAt, v.nextAttemptAt].every(d => d === undefined || date(d))
    && (v.reason === undefined || typeof v.reason === "string")
    && Number.isSafeInteger(v.attempt) && v.attempt >= 0 ? v : null;
}

export function publicCopyBack(copy: NativeWorkspaceCopyBack) {
  return { state: copy.state, runId: copy.runId, startedAt: copy.startedAt,
    ...(copy.finishedAt ? { finishedAt: copy.finishedAt } : {}),
    ...(copy.lastWholeCopyAt ? { lastWholeCopyAt: copy.lastWholeCopyAt } : {}),
    ...(copy.reason ? { reason: copy.reason } : {}) };
}

/** The compact task route exposes this whitelist, never arbitrary workspace metadata. */
export function readPublicNativeWorkspaceCopyBack(value: unknown) {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const v = value as Record<string, unknown>;
  const date = (value: unknown): value is string => typeof value === "string" && value.length <= 40 && Number.isFinite(Date.parse(value));
  if (!["pending", "saved", "incomplete"].includes(String(v.state)) || typeof v.runId !== "string"
    || !v.runId.length || v.runId.length > 128 || !date(v.startedAt)
    || (v.finishedAt !== undefined && !date(v.finishedAt))
    || (v.lastWholeCopyAt !== undefined && !date(v.lastWholeCopyAt))) return null;
  return { state: v.state as NativeWorkspaceCopyBack["state"], runId: v.runId, startedAt: v.startedAt,
    ...(date(v.finishedAt) ? { finishedAt: v.finishedAt } : {}),
    ...(date(v.lastWholeCopyAt) ? { lastWholeCopyAt: v.lastWholeCopyAt } : {}),
    ...(typeof v.reason === "string" && /^[a-z_]{1,80}$/.test(v.reason) ? { reason: v.reason } : {}) };
}

export function publishCopyBackRefresh(companyId: string, issueId: string | null, copy: Pick<NativeWorkspaceCopyBack, "workspaceId" | "state">) {
  if (issueId) publishLiveEvent({ companyId, type: "activity.logged", payload: {
    action: "issue.updated", entityType: "issue", entityId: issueId, actorType: "system", actorId: "workspace_copy_back",
    details: { executionWorkspaceId: copy.workspaceId, copyBackState: copy.state },
  } });
}

/** Capture is a workspace handoff, NOT a successful workspace_finalize receipt.
 * These checks bind the durable capture to its original run and allocation. */
function capturedCopyBackBindingCondition() {
  const profile = heartbeatRuns.runnerProfileJson;
  return sql`${profile}#>>'{nativeWorkspaceCopyBack,schema}' = 'paperclip.native-workspace-copy-back.v1'
    and ${profile}#>>'{nativeWorkspaceCopyBack,runId}' = ${heartbeatRuns.id}::text
    and ${profile}#>>'{nativeWorkspaceSync,copyBackCaptured}' = 'true'
    and ${profile}#>>'{nativeWorkspaceCopyBack,workspaceId}' = ${profile}#>>'{nativeWorkspaceSync,workspaceId}'
    and ${profile}#>>'{nativeWorkspaceCopyBack,leaseId}' = ${profile}#>>'{nativeWorkspaceSync,leaseId}'
    and ${profile}#>>'{nativeWorkspaceCopyBack,providerLeaseId}' = ${profile}#>>'{nativeWorkspaceSync,providerLeaseId}'`;
}

export function capturedCopyBackCondition() {
  return sql`coalesce(${capturedCopyBackBindingCondition()}
    and ${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,state}' in ('pending', 'saved', 'incomplete'), false)`;
}

export async function runHasCapturedCopyBack(db: Db, companyId: string, runId: string) {
  return Boolean((await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), capturedCopyBackCondition(),
  )).limit(1))[0]);
}

/** Durable capture publication is the handoff. No provider turn may be admitted
 * from a mere result row or a checkpoint process that has not returned. */
export async function publishNativeWorkspaceCopyBack(db: Db, input: {
  companyId: string; runId: string; workspaceId: string; leaseId: string; providerLeaseId: string;
  predecessorRunId: string | null; lastWholeCopyAt: string; counts?: WorkspaceCopyBackCounts;
}) {
  let changed = false, issueId: string | null = null;
  const published = await db.transaction(async tx => {
    const [workspace] = await tx.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
      .where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, input.workspaceId))).for("update");
    const [run] = await tx.select({ profile: heartbeatRuns.runnerProfileJson, issueId: heartbeatRuns.nativeIssueId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).for("update");
    const reference = run?.profile?.nativeWorkspaceSync as Record<string, unknown> | undefined;
    if (!workspace || reference?.copyBackCaptured !== true || reference.workspaceId !== input.workspaceId
      || reference.leaseId !== input.leaseId || reference.providerLeaseId !== input.providerLeaseId) {
      throw new Error("native_copy_back_capture_binding_missing");
    }
    const existing = readNativeWorkspaceCopyBack(run?.profile?.nativeWorkspaceCopyBack);
    if (existing) return existing;
    const previous = workspace.metadata?.copyBack as { lastWholeCopyAt?: string } | undefined;
    const copy: NativeWorkspaceCopyBack = { schema: "paperclip.native-workspace-copy-back.v1", state: "pending", attempt: 0,
      runId: input.runId, workspaceId: input.workspaceId, leaseId: input.leaseId, providerLeaseId: input.providerLeaseId,
      predecessorRunId: input.predecessorRunId, startedAt: new Date().toISOString(),
      lastWholeCopyAt: previous?.lastWholeCopyAt ?? input.lastWholeCopyAt,
      changedFiles: input.counts?.changedFiles ?? null, payloadBytes: input.counts?.payloadBytes ?? null,
      scannedFiles: input.counts?.scannedFiles ?? null };
    await notifyNativeWorkspaceFinalization(tx, { companyId: input.companyId, runId: input.runId });
    await notifyNativeResultCommit(tx, { companyId: input.companyId, runId: input.runId });
    await tx.update(heartbeatRuns).set({ runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb)
      || ${JSON.stringify({ nativeWorkspaceCopyBack: copy })}::jsonb` })
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
    await tx.update(executionWorkspaces).set({ metadata: { ...workspace.metadata, copyBack: publicCopyBack(copy),
      nativeWorkspaceCopyBackTail: { runId: input.runId } }, updatedAt: new Date() })
      .where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, input.workspaceId)));
    changed = true; issueId = run.issueId;
    return copy;
  });
  if (changed) publishCopyBackRefresh(input.companyId, issueId, published);
  return published;
}

/** The latest frozen END, even if its transfer won the race with next admission. */
export async function pendingWorkspaceCopyBack(db: Db, companyId: string, workspaceId: string) {
  const [workspace] = await db.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
    .where(and(eq(executionWorkspaces.companyId, companyId), eq(executionWorkspaces.id, workspaceId))).limit(1);
  const summary = workspace?.metadata?.copyBack as { state?: string; runId?: string } | undefined;
  if (!summary) return null;
  const tail = workspace?.metadata?.nativeWorkspaceCopyBackTail as { runId?: string; synchronous?: true } | undefined;
  if (!tail?.runId) throw new Error("native_workspace_copy_back_binding_missing");
  const [run] = await db.select({ id: heartbeatRuns.id, profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, tail.runId))).limit(1);
  if (tail.synchronous) {
    const reference = run?.profile?.nativeWorkspaceSync as Record<string, unknown> | undefined;
    if (summary.state !== "saved" || summary.runId !== run?.id || reference?.state !== "finalized"
      || reference.copyBackCaptured || reference.workspaceId !== workspaceId) throw new Error("native_workspace_copy_back_binding_missing");
    // A full-export successor was saved synchronously. Its ordinary verified
    // lease stamp/host baseline supersedes the older captured END.
    return null;
  }
  const copy = readNativeWorkspaceCopyBack(run?.profile?.nativeWorkspaceCopyBack);
  if (!run || !copy || copy.workspaceId !== workspaceId) throw new Error("native_workspace_copy_back_binding_missing");
  return { runId: run.id, copy, reference: run.profile?.nativeWorkspaceSync };
}

/** A sparse -> full-export -> sparse sequence must not reuse the first END
 * after the full export has already advanced both live and host workspaces. */
export async function settleSynchronousWorkspaceCopyBack(db: Db, input: {
  companyId: string; runId: string; workspaceId: string; predecessorRunId: string; startedAt: string;
}) {
  let changed = false, issueId: string | null = null;
  await db.transaction(async tx => {
    const [workspace] = await tx.select({ metadata: executionWorkspaces.metadata, issueId: executionWorkspaces.sourceIssueId }).from(executionWorkspaces)
      .where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, input.workspaceId))).for("update");
    const tail = workspace?.metadata?.nativeWorkspaceCopyBackTail as { runId?: string; synchronous?: true } | undefined;
    if (tail?.runId === input.runId && tail.synchronous) return;
    if (!workspace || tail?.runId !== input.predecessorRunId) throw new Error("native_workspace_copy_back_tail_changed");
    const now = new Date().toISOString();
    await tx.update(executionWorkspaces).set({ metadata: { ...workspace.metadata,
      copyBack: { state: "saved", runId: input.runId, startedAt: input.startedAt, finishedAt: now, lastWholeCopyAt: now },
      nativeWorkspaceCopyBackTail: { runId: input.runId, synchronous: true } }, updatedAt: new Date() })
      .where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, input.workspaceId)));
    changed = true; issueId = workspace.issueId;
  });
  if (changed) publishCopyBackRefresh(input.companyId, issueId, { workspaceId: input.workspaceId, state: "saved" });
}

export async function markNativeWorkspaceCopyBackTransferred(db: Db, companyId: string, runId: string) {
  await db.transaction(async tx => {
    const [run] = await tx.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId))).for("update");
    const copy = readNativeWorkspaceCopyBack(run?.profile?.nativeWorkspaceCopyBack);
    if (!copy || copy.transferredAt) return;
    // Notify the current allocation owner, not just the retired source lease.
    await notifyEnvironmentCleanup(tx, { companyId });
    await notifyNativeEnvironmentSettlement(tx, { companyId });
    await tx.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{nativeWorkspaceCopyBack}',
      ${JSON.stringify({ ...copy, transferredAt: new Date().toISOString() })}::jsonb)` })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  });
}

/** Pin the physical allocation across logical lease handoffs. */
export async function nativeCopyBackTransferPendingForLease(db: Db, companyId: string, leaseId: string) {
  const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId),
    sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,schema}' = 'paperclip.native-workspace-copy-back.v1'`,
    sql`exists (select 1 from environment_leases source
      join environment_leases allocation on allocation.company_id = source.company_id
        and allocation.provider = source.provider and allocation.provider_lease_id = source.provider_lease_id
      where allocation.company_id = ${companyId} and allocation.id = ${leaseId}
        and source.id::text = ${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,leaseId}'
        and source.provider_lease_id = ${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,providerLeaseId}')`,
    sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,state}' in ('pending', 'incomplete')`,
    sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,transferredAt}' is null`,
    sql`not coalesce(${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,reason}' = 'source_sandbox_gone'
      and ${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,sourceGoneAt}' is not null, false)`,
  )).limit(1);
  return Boolean(run);
}

/** Reuse ONLY the same allocation/task/agent, never replacement or cleanup. */
export async function capturedCopyBackLeaseMayContinue(db: Db, input: { companyId: string; leaseId: string; workspaceId: string | null; issueId: string | null; runId: string }) {
  if (!input.workspaceId || !input.issueId) return false;
  const [row] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), capturedCopyBackCondition(),
      sql`${heartbeatRuns.status} in ('succeeded', 'failed', 'cancelled', 'timed_out')`,
      eq(nativeRunFinalizations.phase, "committed"), eq(nativeRunFinalizations.issueId, input.issueId),
      sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,state}' in ('pending', 'saved')`,
      sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,workspaceId}' = ${input.workspaceId}`,
      sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,leaseId}' = ${input.leaseId}`,
      sql`exists (select 1 from heartbeat_runs successor where successor.id = ${input.runId}
        and successor.company_id = ${input.companyId} and successor.agent_id = ${heartbeatRuns.agentId}
        and coalesce(successor.native_issue_id::text, successor.issue_id::text, successor.context_snapshot->>'issueId') = ${input.issueId})`,
    )).limit(1);
  return Boolean(row);
}

/** Only EVERY matching capture being SAVED releases the gone guard, even when
 * its run failed before committing. Uncaptured runs contribute no row. Do not
 * filter copy states: a missing state must contribute false, not be ignored. */
export async function capturedCopyBackLeaseContinuationState(db: Db, input: Parameters<typeof capturedCopyBackLeaseMayContinue>[1]) {
  if (!input.workspaceId || !input.issueId) return null;
  const [row] = await db.select({ allSaved: sql<boolean | null>`bool_and(coalesce(
    ${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,state}' = 'saved', false))` }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), capturedCopyBackBindingCondition(),
      sql`${heartbeatRuns.id} <> ${input.runId}`,
      sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${input.issueId}`,
      sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,workspaceId}' = ${input.workspaceId}`,
      sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceCopyBack,leaseId}' = ${input.leaseId}`,
      sql`exists (select 1 from heartbeat_runs successor where successor.id = ${input.runId}
        and successor.company_id = ${input.companyId} and successor.agent_id = ${heartbeatRuns.agentId}
        and coalesce(successor.native_issue_id::text, successor.issue_id::text, successor.context_snapshot->>'issueId') = ${input.issueId})`,
    ));
  return row?.allSaved === true ? "saved" : row?.allSaved === false ? "not_saved" : null;
}

/** Only the oldest checkpoint may COPY. Message admission has no such gate. */
export async function nativeCopyBackPredecessorSaved(db: Db, companyId: string, copy: Pick<NativeWorkspaceCopyBack, "predecessorRunId">) {
  if (!copy.predecessorRunId) return true;
  const [previous] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, copy.predecessorRunId)));
  const predecessor = readNativeWorkspaceCopyBack(previous?.profile?.nativeWorkspaceCopyBack);
  if (!predecessor || predecessor.state === "incomplete") throw new Error("native_copy_back_predecessor_incomplete");
  return predecessor.state === "saved";
}

export async function settleNativeWorkspaceCopyBack(db: Db, companyId: string, runId: string, failure?: { reason: string; permanent?: boolean }) {
  let changed = false, issueId: string | null = null;
  const settled = await db.transaction(async tx => {
    // Same lock order as capture publication: workspace before run.
    const [binding] = await tx.select({ profile: heartbeatRuns.runnerProfileJson, issueId: heartbeatRuns.nativeIssueId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    const admitted = readNativeWorkspaceCopyBack(binding?.profile?.nativeWorkspaceCopyBack);
    if (!admitted) return null;
    const [workspace] = await tx.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
      .where(and(eq(executionWorkspaces.companyId, companyId), eq(executionWorkspaces.id, admitted.workspaceId))).for("update");
    const [run] = await tx.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId))).for("update");
    const current = readNativeWorkspaceCopyBack(run?.profile?.nativeWorkspaceCopyBack);
    if (!current || current.state !== "pending") return current;
    const now = new Date().toISOString();
    const attempt = failure ? current.attempt + 1 : current.attempt;
    const terminal = !failure || failure.permanent || attempt >= 3;
    // A predecessor may have completed after this checkpoint was captured.
    // An incomplete successor must report that newest WHOLE copy, not its
    // earlier publication-time timestamp.
    const whole = (workspace?.metadata?.copyBack as { lastWholeCopyAt?: string } | undefined)?.lastWholeCopyAt;
    const copy: NativeWorkspaceCopyBack = { ...current, ...(whole ? { lastWholeCopyAt: whole } : {}), attempt,
      state: !failure ? "saved" : terminal ? "incomplete" : "pending",
      ...(terminal ? { finishedAt: now } : {}),
      ...(!failure ? { lastWholeCopyAt: now } : { reason: failure.reason,
        ...(!terminal ? { nextAttemptAt: new Date(Date.now() + 30_000).toISOString() } : {}) }) };
    if (!failure) { delete copy.reason; delete copy.nextAttemptAt; }
    await notifyNativeWorkspaceFinalization(tx, { companyId });
    if (!failure) await notifyNativeRecoveryNotices(tx, { companyId, runId });
    await notifyNativeEnvironmentSettlement(tx, { companyId });
    await tx.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{nativeWorkspaceCopyBack}', ${JSON.stringify(copy)}::jsonb)` })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    if (workspace) {
      const existing = workspace.metadata?.copyBack as Record<string, unknown> | undefined;
      const summary = existing?.runId === runId || copy.state === "incomplete" ? publicCopyBack(copy)
        : { ...existing, ...(!failure ? { lastWholeCopyAt: now } : {}) };
      await tx.update(executionWorkspaces).set({ metadata: { ...workspace.metadata, copyBack: summary }, updatedAt: new Date() })
        .where(and(eq(executionWorkspaces.companyId, companyId), eq(executionWorkspaces.id, copy.workspaceId)));
    }
    if (copy.state === "incomplete" && binding?.issueId) {
      await insertIssueComment(tx, { companyId, issueId: binding.issueId, authorType: "system", createdByRunId: runId,
        body: "Some files from the last turn could not be saved." });
    }
    changed = copy.state !== current.state; issueId = binding?.issueId ?? null;
    return copy;
  });
  if (changed && settled) publishCopyBackRefresh(companyId, issueId, settled);
  return settled;
}
