import { notifyIssueGraphRecovery, notifyIssueRecovery } from "./issue-recovery-notifications.js";
import { logRecoveryAssignment } from "./issue-recovery-actions.js";
import { isSupersededConversationRun } from "./agent-conversations.js";
import { NATIVE_HANDOFF_CAUSES, NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-runtime/native-terminal-hold.js";
import { and, desc, eq, inArray, ne, sql } from "drizzle-orm";
import { agents, issues, heartbeatRuns, issueComments, issueRecoveryActions, type Db } from "@paperclipai/db";
import { writeExecutionControl } from "./execution-control-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { createSystemRecovery, exhaustedSystemRecoveryAction, readSystemRecovery, stopProofRearmPending, type SystemRecoveryState } from "./system-recovery-state.js";
import { workspaceRecoveryActionEligible, workspaceRecoveryAllowed, workspaceRecoverySourceEligible, workspaceSaveOwed, type WorkspaceRecoverySourceIdentity } from "./workspace-recovery-source.js";
import { capturePolicyRearmDueAt, capturePolicyRearmPendingCondition, retainedSourceFallbackDueAt,
  retainedSourceFallbackPendingCondition, stopProofRearmDueAt, stopProofRearmPendingCondition } from "./workspace-recovery-fallback-discovery.js";

export async function adoptSystemRecovery(db: Db, source: WorkspaceRecoverySourceIdentity) {
  return db.transaction(async tx => {
    const [existing] = await tx.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions)
      .where(and(eq(issueRecoveryActions.companyId, source.companyId), eq(issueRecoveryActions.id, source.actionId),
        eq(issueRecoveryActions.sourceIssueId, source.issueId), workspaceRecoveryActionEligible())).for("update");
    if (!existing || existing.evidence.systemRecovery) return;
    await notifyIssueRecovery(tx, { companyId: source.companyId });
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.workspaceRecovery);
    const state = createSystemRecovery(source.runId);
    // Atomic, once per source. An exhausted previous execution budget is history;
    // adoption grants only the explicitly versioned maintenance capability.
    const adopted = await tx.update(issueRecoveryActions).set({
      ownerType: "system", ownerAgentId: null, ownerUserId: null,
      evidence: sql`${issueRecoveryActions.evidence} || jsonb_build_object(
        'previousWorkspaceRecovery', ${issueRecoveryActions.evidence}->'workspaceRecovery',
        'systemRecovery', ${JSON.stringify(state)}::jsonb,
        'workspaceRecovery', ${JSON.stringify({
          schema: "paperclip.workspace-recovery.v1", runId: source.runId, status: "queued",
          stage: "verifying_stop", attempt: 0, attemptLimit: 6, requestIds: [],
        })}::jsonb)`,
      updatedAt: new Date(),
    }).where(and(eq(issueRecoveryActions.companyId, source.companyId), eq(issueRecoveryActions.id, source.actionId),
      eq(issueRecoveryActions.sourceIssueId, source.issueId),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${source.runId}`,
      sql`not (${issueRecoveryActions.evidence} ? 'systemRecovery')`))
      .returning({ id: issueRecoveryActions.id });
    if (!adopted.length) return;
    // Classify only notices emitted by the historical recovery producer, bound
    // to this exact source/action. Their content remains available in diagnostics;
    // neither user prose nor unrelated user-action notices are suppressed.
    await tx.update(issueComments).set({
      metadata: sql`${issueComments.metadata} || '{"recoveryResponsibility":"system"}'::jsonb`,
    }).where(and(eq(issueComments.companyId, source.companyId), eq(issueComments.issueId, source.issueId),
      eq(issueComments.authorType, "system"),
      sql`${issueComments.presentation}->>'kind' = 'system_notice'`,
      sql`${issueComments.metadata}->>'recoveryResponsibility' is null`,
      sql`${issueComments.metadata} @> ${JSON.stringify({ version: 1, sourceRunId: source.runId,
        sections: [{ rows: [{ type: "key_value", label: "Recovery action", value: source.actionId }] }] })}::jsonb`));
  });
}

export { exhaustedSystemRecoveryAction };

/** CAS protects a newer manual generation from an old worker's late write.
 * This is bookkeeping authority only; physical writes still require ownership. */
export async function updateSystemRecovery(db: Db, source: WorkspaceRecoverySourceIdentity,
  previous: SystemRecoveryState, next: SystemRecoveryState) {
  const status = next.state === "complete" ? "recovered" : next.state === "exhausted" ? "blocked"
    : next.state === "running" ? "recovering" : "queued";
  // A resolved action can still owe a file save. Check that obligation at
  // write time: a final disposition need not change the recovery revision.
  const exhausted = next.state === "exhausted";
  // Fork: the six attempts can expire before the system's stop checks are spent.
  const evidence = exhausted ? await loadActionEvidence(db, source) : null;
  const handoff = exhausted ? exhaustedSystemRecoveryAction(next, evidence) : null;
  const compatibility = {
    schema: "paperclip.workspace-recovery.v1", runId: source.runId, status,
    stage: next.phase === "verify_execution" ? "verifying_stop" : next.phase === "preserve_files" ? "restoring_files" : "saving_receipts",
    attempt: next.attempts, attemptLimit: 6, retryable: true, retryAt: next.nextAttemptAt ?? undefined,
    ...(handoff ? { message: handoff } : {}),
  };
  return writeExecutionControl(db, DELIVERY_QUEUES.workspaceRecovery, async tx => {
    // An exhausted save also decides its sibling hold below. Lock the task, then the run, before any hold: the
    // order of every pass that decides a task. The save's own row first would deadlock with them.
    const [task] = exhausted ? await tx.select().from(issues).where(and(
      eq(issues.companyId, source.companyId), eq(issues.id, source.issueId))).for("update") : [];
    const [run] = task ? await tx.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, source.companyId), eq(heartbeatRuns.id, next.sourceRunId))).for("update") : [];
    const [updated] = await tx.update(issueRecoveryActions).set({
      ownerType: exhausted && !stopProofRearmPending(next, evidence) ? "board" : "system", ownerAgentId: null, ownerUserId: null,
      ...(handoff ? { nextAction: handoff } : {}),
      evidence: sql`${issueRecoveryActions.evidence} || jsonb_build_object('systemRecovery', ${JSON.stringify(next)}::jsonb ||
        ${next.generationId === previous.generationId && next.intentId === previous.intentId
          ? sql`jsonb_build_object('intentId', ${issueRecoveryActions.evidence}#>'{systemRecovery,intentId}')`
          : sql`'{}'::jsonb`},
        'workspaceRecovery', ${JSON.stringify(compatibility)}::jsonb || jsonb_build_object('requestIds',
          coalesce(${issueRecoveryActions.evidence}#>'{workspaceRecovery,requestIds}', '[]'::jsonb)))`,
      updatedAt: new Date(),
    }).where(and(eq(issueRecoveryActions.companyId, source.companyId), eq(issueRecoveryActions.id, source.actionId),
      // Retry may still bind intent to an already completed snapshot.
      previous.state === "complete" && next.state === "complete" ? undefined : workspaceRecoveryActionEligible(),
      sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,generationId}' = ${previous.generationId}`,
      sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,revision}' = ${String(previous.revision)}`))
      .returning({ id: issueRecoveryActions.id });
    if (updated && exhausted) {
      // The save just handed back to the board. Its same-run continuation hold
      // (or restart hold) was only covered while the save could still act; hand
      // the newest one to the board once, with the assignment activity a person
      // is told by. A task that moved on is not handed a stale hold. The CAS on
      // owner_type keeps a replay from telling twice.
      if (task) {
        const [sibling] = await tx.select().from(issueRecoveryActions).where(and(
          eq(issueRecoveryActions.companyId, source.companyId),
          eq(issueRecoveryActions.sourceIssueId, source.issueId),
          eq(issueRecoveryActions.kind, "active_run_watchdog"),
          // Fork: not a crash. Its message goes on by itself, and its own bound of 30 minutes tells a person.
          inArray(issueRecoveryActions.cause, NATIVE_HANDOFF_CAUSES.filter(cause => cause !== NATIVE_PROVIDER_CRASH_HOLD_CAUSE)),
          sql`${issueRecoveryActions.evidence}->>'runId' = ${next.sourceRunId}`,
          inArray(issueRecoveryActions.status, ["active", "escalated"]),
          eq(issueRecoveryActions.ownerType, "system"),
          ne(issueRecoveryActions.id, source.actionId),
          sql`not (${issueRecoveryActions.evidence} ? 'systemRecovery')`,
        )).orderBy(desc(issueRecoveryActions.createdAt), desc(issueRecoveryActions.id)).limit(1).for("update");
        if (sibling && run && holdStillCurrent(task, run, sibling)) {
          const now = new Date();
          const [assigned] = await tx.update(issueRecoveryActions).set({ ownerType: "board", updatedAt: now })
            .where(and(eq(issueRecoveryActions.companyId, source.companyId), eq(issueRecoveryActions.id, sibling.id), eq(issueRecoveryActions.ownerType, "system"))).returning();
          if (assigned) {
            await notifyIssueGraphRecovery(tx, { companyId: source.companyId, issueId: source.issueId, runId: next.sourceRunId });
            await logRecoveryAssignment(tx, assigned, sibling, "recovery_exhausted");
          }
        }
      }
    }
    return Boolean(updated);
  }, { companyId: source.companyId });
}

/** Bookkeeping only: an action that was exhausted before the board handoff
 * existed still reaches the board. It grants no attempt and keeps the generation. */
export async function handOffExhaustedSystemRecovery(db: Db, source: WorkspaceRecoverySourceIdentity,
  state: SystemRecoveryState) {
  if (state.state !== "exhausted") return false;
  // Fork: a later pass during a lease or backoff must not undo system ownership.
  const evidence = await loadActionEvidence(db, source);
  if (stopProofRearmPending(state, evidence)) return false;
  const handoff = exhaustedSystemRecoveryAction(state, evidence);
  const [updated] = await db.update(issueRecoveryActions).set({
    ownerType: "board", ownerAgentId: null, ownerUserId: null, nextAction: handoff,
    evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{workspaceRecovery,message}', ${JSON.stringify(handoff)}::jsonb)`,
    updatedAt: new Date(),
  }).where(and(eq(issueRecoveryActions.companyId, source.companyId), eq(issueRecoveryActions.id, source.actionId),
    eq(issueRecoveryActions.sourceIssueId, source.issueId), eq(issueRecoveryActions.ownerType, "system"),
    workspaceRecoveryActionEligible(),
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'exhausted'`,
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,generationId}' = ${state.generationId}`,
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,revision}' = ${String(state.revision)}`,
    sql`jsonb_typeof(${issueRecoveryActions.evidence}->'workspaceRecovery') = 'object'`))
    .returning({ id: issueRecoveryActions.id });
  return Boolean(updated);
}

/** Same currency rule as handOffAgedNativeTerminalHolds: the stopped run still owns its task. */
function holdStillCurrent(task: typeof issues.$inferSelect, run: typeof heartbeatRuns.$inferSelect,
  action: typeof issueRecoveryActions.$inferSelect) {
  return !isSupersededConversationRun(task, run) &&
    !(run.status === "cancelled" && run.errorCode === "github_review_superseded") &&
    action.returnOwnerAgentId !== null && task.assigneeAgentId === action.returnOwnerAgentId &&
    !["done", "cancelled"].includes(task.status) &&
    (!task.executionRunId || task.executionRunId === run.id) &&
    (!task.checkoutRunId || task.checkoutRunId === run.id);
}

async function loadActionEvidence(db: Db, source: WorkspaceRecoverySourceIdentity) {
  const [row] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, source.companyId), eq(issueRecoveryActions.id, source.actionId)));
  return row?.evidence ?? null;
}

export async function loadSystemRecovery(db: Db, source: WorkspaceRecoverySourceIdentity) {
  const [row] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, source.companyId), eq(issueRecoveryActions.sourceIssueId, source.issueId),
    eq(issueRecoveryActions.id, source.actionId), workspaceRecoveryActionEligible()));
  return readSystemRecovery(row?.evidence);
}

const RUN_ID_UUID_PATTERN = "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$";

// The same guarded run lookup as the scheduler's below, for Resume.
function workspaceRecoveryRunId() {
  return sql`case when ${issueRecoveryActions.evidence}->>'runId' ~* ${RUN_ID_UUID_PATTERN}
    then (${issueRecoveryActions.evidence}->>'runId')::uuid end`;
}

/** Called under the company's Emergency Resume lock, before the worker wakes.
 * Move only the part of a live save's budget that overlapped this STOP. Do not
 * reset attempts, postpone an already due retry or shorten a provider cooldown.
 * Advancing the revision fences a stale worker's whole-generation write. */
export async function resumeWorkspaceRecoveryClocks(tx: Db, companyId: string, stoppedAt: Date, resumedAt: Date) {
  const start = stoppedAt.getTime(), end = resumedAt.getTime();
  if (end <= start) return;
  const recovery = sql`${issueRecoveryActions.evidence}->'systemRecovery'`;
  const time = (key: string) => sql`case when jsonb_typeof(${recovery}->${key}) = 'number'
    then (${recovery}->>${key})::numeric end`;
  const first = time("firstFailureAt"), deadline = time("deadlineAt"), revision = time("revision");
  const elapsed = sql`(${end}::numeric - greatest(${start}::numeric, ${first}))`;
  await tx.update(issueRecoveryActions).set({
    evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery}', ${recovery} || jsonb_build_object(
      'firstFailureAt', ${first} + ${elapsed}, 'deadlineAt', ${deadline} + ${elapsed}, 'revision', ${revision} + 1))`,
  }).where(and(
    eq(issueRecoveryActions.companyId, companyId),
    sql`${first} < ${end} and ${deadline} > ${start} and ${revision} >= 0`,
    sql`exists (select 1 from ${heartbeatRuns} where ${heartbeatRuns.companyId} = ${companyId}
      and ${heartbeatRuns.id} = ${workspaceRecoveryRunId()} and ${workspaceSaveOwed()})`,
  ));
}

export async function nextWorkspaceRecoveryAt(db: Db): Promise<number | null> {
  // Materialize the narrow set of pending/active/unsettled-exhausted recovery
  // actions before joining heartbeat_runs so completed historical rows never
  // evaluate the regex runId join or correlated lease/issue probes.
  const recoveryCandidates = db.$with("recovery_candidates").as(
    db.select({
      id: issueRecoveryActions.id,
      runId: sql<string>`case when ${issueRecoveryActions.evidence}->>'runId' ~* ${RUN_ID_UUID_PATTERN}
        then (${issueRecoveryActions.evidence}->>'runId')::uuid end`.as("run_id"),
    }).from(issueRecoveryActions).where(and(
      sql`${issueRecoveryActions.evidence} ? 'systemRecovery'`,
      sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,policyVersion}' = '1'`,
      sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,schema}' = 'paperclip.system-recovery.v1'`,
      sql`${issueRecoveryActions.evidence}#>>'{workspaceRecovery,schema}' = 'paperclip.workspace-recovery.v1'`,
      sql`${issueRecoveryActions.evidence}->>'runId' ~* ${RUN_ID_UUID_PATTERN}`,
      sql`(${issueRecoveryActions.evidence}->'workspaceRestoreRecovery'->>'schema' = 'paperclip.workspace-restore-recovery.v1'
        or ${issueRecoveryActions.evidence}->'historicalWorkspaceSource'->>'schema' = 'paperclip.historical-workspace-source.v1'
        or ${issueRecoveryActions.cause} in ('native_workspace_sync_out_unrecoverable', 'native_workspace_sync_out_retry_exhausted'))`,
      sql`(${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' in ('scheduled', 'running', 'awaiting_evidence')
        or (${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'exhausted'
          and ${issueRecoveryActions.evidence}->'retainedSourceFallback' is null
          and (${issueRecoveryActions.status} in ('active', 'escalated')
            or (${issueRecoveryActions.cause} in ('native_continuation_requires_reconciliation', 'legacy_execution_requires_reconciliation')
              and ${issueRecoveryActions.status} = 'resolved'
              and ${issueRecoveryActions.outcome} = 'blocked')))
        or (${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'complete'
          and ${issueRecoveryActions.evidence}->>'bootstrapPreparationSettledAt' is not null
          and coalesce(${issueRecoveryActions.evidence}->>'bootstrapPreparationContinuation', 'pending') = 'pending'))`,
    )).offset(0),
  );
  const rows = await db.with(recoveryCandidates).select({ at: sql<number>`case
    when ${retainedSourceFallbackPendingCondition()} then ${retainedSourceFallbackDueAt()}
    when ${stopProofRearmPendingCondition()} then ${stopProofRearmDueAt()}
    when ${capturePolicyRearmPendingCondition()} then ${capturePolicyRearmDueAt()}
    when jsonb_typeof(${issueRecoveryActions.evidence}#>'{systemRecovery,nextAttemptAt}') = 'number'
    then (${issueRecoveryActions.evidence}#>>'{systemRecovery,nextAttemptAt}')::bigint else 0 end` })
    .from(recoveryCandidates)
    .innerJoin(issueRecoveryActions, eq(issueRecoveryActions.id, recoveryCandidates.id))
    .innerJoin(heartbeatRuns, and(
      eq(heartbeatRuns.companyId, issueRecoveryActions.companyId),
      eq(heartbeatRuns.id, recoveryCandidates.runId),
      sql`${heartbeatRuns.status} in ('failed', 'interrupted', 'timed_out', 'cancelled', 'succeeded')`,
    )).where(and(
      workspaceRecoveryAllowed(), workspaceRecoverySourceEligible(true),
      sql`(${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' in ('scheduled', 'running', 'awaiting_evidence')
        or ${retainedSourceFallbackPendingCondition()}
        or ${stopProofRearmPendingCondition()}
        or ${capturePolicyRearmPendingCondition()}
        or (${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'complete'
          and ${issueRecoveryActions.evidence}->>'bootstrapPreparationSettledAt' is not null
          and coalesce(${issueRecoveryActions.evidence}->>'bootstrapPreparationContinuation', 'pending') = 'pending'
          and exists (select 1 from ${issues} inner join ${agents}
            on ${agents.id} = ${heartbeatRuns.agentId} and ${agents.companyId} = ${heartbeatRuns.companyId}
            where ${issues.id} = ${issueRecoveryActions.sourceIssueId} and ${issues.companyId} = ${heartbeatRuns.companyId}
              and ${issues.assigneeAgentId} = ${heartbeatRuns.agentId}
              and ${issues.status} in ('todo', 'in_progress', 'in_review')
              and ${issues.executionRunId} is null and ${issues.checkoutRunId} is null
              and ${agents.status} in ('idle', 'running', 'error'))))`,
    )).orderBy(sql`1`).limit(1);
  return rows.length ? Number(rows[0].at) : null;
}
