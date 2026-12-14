import { createHash } from "node:crypto";
import { environmentLeases, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { and, desc, eq, inArray, isNull, not, or, sql, type SQL } from "drizzle-orm";
import { remoteExecutionHasStopped } from "../remote-execution-termination.js";
import { readSystemRecovery } from "../system-recovery-state.js";
import { unlaunchedPortableTaskLease } from "../plugin-task-ownership.js";

type NativeRemoteExecutionScope = {
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "runnerProfileJson">;
  issueId: string;
};

export async function readNativeRemoteExecutionOwnershipForRuns(db: Db, inputs: readonly NativeRemoteExecutionScope[]) {
  const key = (companyId: string, issueId: string, runId: string) => `${companyId}:${issueId}:${runId}`;
  const leases = inputs.length ? await db.select({ id: environmentLeases.id, companyId: environmentLeases.companyId,
    issueId: environmentLeases.issueId, runId: environmentLeases.heartbeatRunId,
    unlaunchedPortable: unlaunchedPortableTaskLease(),
    metadata: sql<Record<string, unknown>>`jsonb_build_object('runnerTaskStartup', ${environmentLeases.metadata}->'runnerTaskStartup')`,
  }).from(environmentLeases).where(and(
    or(...inputs.map(input => and(eq(environmentLeases.companyId, input.run.companyId),
      eq(environmentLeases.issueId, input.issueId), eq(environmentLeases.heartbeatRunId, input.run.id)))),
    sql`${environmentLeases.metadata}->>'runnerTaskLease' = 'true'`,
  )).orderBy(desc(environmentLeases.createdAt)) : [];
  const byScope = new Map<string, typeof leases[number]>();
  for (const lease of leases) {
    const scope = key(lease.companyId, lease.issueId!, lease.runId!);
    if (!byScope.has(scope)) byScope.set(scope, lease);
  }
  return inputs.map(input => {
    const pluginTask = byScope.get(key(input.run.companyId, input.issueId, input.run.id));
    return { pluginTask, remoteProcess: input.run.runnerProfileJson?.nativeWorkspaceSync != null
      || input.run.runnerProfileJson?.remoteWorkspace != null || !!pluginTask };
  });
}

export async function readNativeRemoteExecutionOwnership(db: Db, input: NativeRemoteExecutionScope) {
  return (await readNativeRemoteExecutionOwnershipForRuns(db, [input]))[0]!;
}

export const nativeManualAdmissionOwnerColumns = {
  runId: nativeRunFinalizations.runId, companyId: nativeRunFinalizations.companyId,
  issueId: nativeRunFinalizations.issueId, phase: nativeRunFinalizations.phase,
  resultId: nativeRunFinalizations.resultId, failureCode: nativeRunFinalizations.failureCode,
  failureDetail: sql<Record<string, unknown>>`jsonb_build_object('systemRecovery', ${nativeRunFinalizations.failureDetail}->'systemRecovery')`,
};
type ManualAdmissionOwner = Pick<typeof nativeRunFinalizations.$inferSelect,
  "runId" | "companyId" | "issueId" | "phase" | "resultId" | "failureCode" | "failureDetail">;

export function nativeManualAdmissionHoldMatches(scope: { companyId: string; runId: string; issueId?: string },
  owner: Partial<ManualAdmissionOwner> | null | undefined): boolean {
  const policy = readSystemRecovery(owner?.failureDetail);
  return Boolean(owner?.runId === scope.runId && owner.companyId === scope.companyId &&
    (!scope.issueId || owner.issueId === scope.issueId) && owner.phase === "terminal_failure" && owner.resultId === null &&
    ["native_restart_recovery_blocked", "native_retry_cancelled"].includes(owner.failureCode ?? "") &&
    policy?.state === "exhausted" && policy.sourceRunId === scope.runId);
}

export async function nativeManualAdmissionHeldRunIds(
  db: Db,
  companyId: string,
  runIds: readonly string[],
  issueId?: string,
): Promise<Set<string>> {
  const uniqueIds = [...new Set(runIds)];
  const held = new Set<string>();
  if (uniqueIds.length === 0) return held;
  const candidates = await db.select(nativeManualAdmissionOwnerColumns).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId),
      eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.issueId, heartbeatRuns.nativeIssueId),
    ))
    .where(and(
      eq(heartbeatRuns.companyId, companyId),
      inArray(heartbeatRuns.id, uniqueIds),
      eq(heartbeatRuns.runtimeMode, "native"),
      issueId ? eq(heartbeatRuns.nativeIssueId, issueId) : undefined,
      eq(nativeRunFinalizations.phase, "terminal_failure"),
      inArray(nativeRunFinalizations.failureCode, ["native_restart_recovery_blocked", "native_retry_cancelled"]),
      isNull(nativeRunFinalizations.resultId),
    ));
  const matchedRunIds = [...new Set(
    candidates
      .filter((owner) => nativeManualAdmissionHoldMatches({ companyId, runId: owner.runId, issueId }, owner))
      .map((owner) => owner.runId),
  )];
  if (matchedRunIds.length === 0) return held;
  const stillHeld = await Promise.all(
    matchedRunIds.map(async (runId) => (await remoteExecutionHasStopped(db, companyId, runId)) ? null : runId),
  );
  for (const runId of stillHeld) {
    if (runId) held.add(runId);
  }
  return held;
}

export async function nativeManualAdmissionHoldsExecution(db: Db, scope: {
  companyId: string; runId: string; issueId?: string;
}): Promise<boolean> {
  return (await nativeManualAdmissionHeldRunIds(db, scope.companyId, [scope.runId], scope.issueId)).has(scope.runId);
}

/** A saved result whose finalization recorded an error: the committed decision
 * carries record_finalization_error with the coordinator's cause. Nothing
 * re-runs it (native-result-commit-work.ts reads the same shape), except the
 * workspace copy-back retry. */
export function recordedNativeFinalizationErrorCondition(): SQL {
  return sql`(${nativeRunFinalizations.phase} = 'retryable_failure'
    and ${nativeRunFinalizations.failureCode} is distinct from 'workspace_finalization_failed'
    and exists (select 1 from status_decisions recorded_decision
      join work_assessments recorded_assessment on recorded_assessment.id = recorded_decision.assessment_id
        and recorded_assessment.company_id = recorded_decision.company_id
        and recorded_assessment.issue_id = recorded_decision.issue_id
      where recorded_decision.id = ${nativeRunFinalizations.decisionId}
        and recorded_decision.company_id = ${nativeRunFinalizations.companyId}
        and recorded_decision.issue_id = ${nativeRunFinalizations.issueId}
        and recorded_decision.assessment_id = ${nativeRunFinalizations.assessmentId}
        and recorded_assessment.run_id = ${nativeRunFinalizations.runId}
        and recorded_assessment.result_id = ${nativeRunFinalizations.resultId}
        and recorded_decision.decision_json->'effects' @> jsonb_build_array(jsonb_build_object(
          'kind', 'record_finalization_error', 'cause', ${nativeRunFinalizations.failureCode}::text))))`;
}

/** The coordinator has a same-run retry that will actually run: a resume
 * (no saved result), or the re-run of a saved result's finalization that is
 * not a recorded finalization error, while the run still holds its task. */
export function nativeSameRunRetryPendingCondition(): SQL {
  return and(eq(nativeRunFinalizations.phase, "retryable_failure"), or(
    isNull(nativeRunFinalizations.resultId),
    and(not(recordedNativeFinalizationErrorCondition()), sql`exists (select 1 from issues retry_task
      where retry_task.id = ${nativeRunFinalizations.issueId} and retry_task.company_id = ${nativeRunFinalizations.companyId}
        and (retry_task.execution_run_id = ${nativeRunFinalizations.runId}
          or retry_task.checkout_run_id = ${nativeRunFinalizations.runId}))`),
  ))!;
}

/** A failed native run that waits for its own same-run retry still owns its
 * task. The wake hold (heartbeat/queue.ts), failRun, and the lock, stranded
 * and assigned-work sweeps apply this same test. */
export async function nativePendingResumeHoldsExecution(db: Db, scope: { companyId: string; runId: string }): Promise<boolean> {
  const [pending] = await db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, scope.companyId), eq(nativeRunFinalizations.runId, scope.runId),
      nativeSameRunRetryPendingCondition())).limit(1);
  return Boolean(pending);
}

export const NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE =
  "native_execution_ownership_unverified";
export const NATIVE_ADOPTED_RUNNER_AUTHENTICATION_TIMEOUT =
  "native_adopted_runner_authentication_timeout";

/** An unauthenticated retained process is not evidence that execution stopped. */
export class NativeRunnerOwnershipUnverifiedError extends Error {
  constructor(
    readonly reason:
      | "adopted_runner_authentication_timeout"
      | "native_chat_workspace_scope_mismatch" = "adopted_runner_authentication_timeout",
  ) {
    super(NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE);
    this.name = "NativeRunnerOwnershipUnverifiedError";
  }
}

export function isNativeRunnerOwnershipHeld(run: {
  runtimeMode?: string | null;
  status?: string | null;
  errorCode?: string | null;
  nativePhase?: string | null;
}): boolean {
  return (
    run.runtimeMode === "native" &&
    run.status === "running" &&
    ((run.errorCode === NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE &&
      run.nativePhase === "terminal_failure") ||
      run.errorCode === NATIVE_ADOPTED_RUNNER_AUTHENTICATION_TIMEOUT)
  );
}

/** Null-safe database counterpart, evaluated atomically by claims and writes. */
export function nativeRunnerOwnershipNotHeldCondition() {
  return sql`not coalesce(
    ${heartbeatRuns.runtimeMode} = 'native'
    and ${heartbeatRuns.status} = 'running'
    and (
      (${heartbeatRuns.errorCode} = ${NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE}
        and ${heartbeatRuns.nativePhase} = 'terminal_failure')
      or ${heartbeatRuns.errorCode} = ${NATIVE_ADOPTED_RUNNER_AUTHENTICATION_TIMEOUT}
    ), false
  )`;
}

/** Opaque binding for an operator's exact observed controller authority. Never
 * expose the token itself. expiryEpoch must come from Postgres numeric epoch
 * text, which is timezone independent and retains timestamp microseconds. */
export function nativeControllerAuthorityDigest(owner: Pick<typeof nativeRunFinalizations.$inferSelect,
  "companyId" | "issueId" | "runId" | "leaseOwner" | "controllerGeneration" | "controllerBootId" |
  "controllerHostHash" | "controllerPid" | "controllerProcessStartedAt">, expiryEpoch: string | null): string {
  return createHash("sha256").update(JSON.stringify([
    "paperclip.native-controller-authority.v1", owner.companyId, owner.issueId, owner.runId,
    owner.leaseOwner, owner.controllerGeneration, owner.controllerBootId, owner.controllerHostHash,
    owner.controllerPid, owner.controllerProcessStartedAt?.toISOString() ?? null, expiryEpoch,
  ])).digest("hex");
}
