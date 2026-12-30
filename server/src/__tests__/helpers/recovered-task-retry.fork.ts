import { randomUUID } from "node:crypto";
import type { Db } from "@paperclipai/db";

// The saved workspace, matching copy and finalization receipts are real rows. No provider or cloud storage needed.
// Bind serialized JSON as text: the standalone browser client and Drizzle configure JSON parameters differently.
export async function seedRecoveredTask(sql: Db["$client"], input: {
  companyId: string; issueId: string; agentId: string;
  status: "failed" | "timed_out"; checkpoint: boolean; heldForRecovery?: boolean;
}) {
  const { companyId, issueId, agentId, status, checkpoint } = input;
  const runId = randomUUID(), actionId = randomUUID(), workspaceId = randomUUID(), snapshotId = randomUUID();
  const leaseId = randomUUID(), providerLeaseId = randomUUID(), operationId = randomUUID();
  // A native binding alone is not a Pi checkpoint. Only the latter is restorable by task Retry.
  const sessionId = randomUUID();
  const sha256 = "c".repeat(64);
  const restore = { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [leaseId] };
  const remoteWorkspace = { schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId, providerLeaseId,
    remoteCwd: `/workspaces/${workspaceId}`, epoch: 2, state: "saved", snapshotId };
  const profile = { remoteWorkspace, ...(checkpoint ? { sessionCheckpoint: { identity: { runId, sessionId } } } : {}) };
  await sql`insert into execution_workspaces (id, company_id, source_issue_id, name, provider_type, mode, strategy_type, metadata)
    values (${workspaceId}, ${companyId}, ${issueId}, 'Task workspace', 'cloud_sandbox', 'isolated_workspace', 'project_primary',
      ${JSON.stringify({ remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 2, snapshotId,
        source: { kind: "empty" }, location: null, writerRunId: null, dirty: false } })}::text::jsonb)`;
  await sql`update issues set status = 'blocked', assignee_agent_id = ${agentId}, execution_workspace_id = ${workspaceId}
    where company_id = ${companyId} and id = ${issueId}`;
  await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, status, runtime_mode, error_code, error,
      created_at, started_at, finished_at, context_snapshot, runner_profile_json, result_json, native_issue_id, native_session_id, driver_kind)
    values (${runId}, ${companyId}, ${agentId}, ${issueId}, ${status}, 'native',
      'adapter_failed', 'The adapter stopped',
      now()-interval '3 minutes', now()-interval '2 minutes', now()-interval '1 minute', ${JSON.stringify({ issueId })}::text::jsonb,
      ${JSON.stringify(profile)}::text::jsonb, ${JSON.stringify({ stopReason: "adapter_failed", workspaceRestoreFailure: "restore_failed",
        workspaceRestoreRecovery: restore, systemRecoveryAdoption: { actionId, policyVersion: 1 } })}::text::jsonb,
      ${issueId}, ${sessionId}, 'pi_rpc')`;
  await sql`insert into execution_workspace_snapshots (id, company_id, execution_workspace_id, source_operation_id,
      source_run_id, generation, epoch, status, sha256)
    values (${snapshotId}, ${companyId}, ${workspaceId}, ${operationId}, ${runId}, 1, 2, 'committed', ${sha256})`;
  await sql`insert into workspace_operations (id, company_id, execution_workspace_id, heartbeat_run_id, issue_id, phase, status, metadata)
    values (${operationId}, ${companyId}, ${workspaceId}, ${runId}, ${issueId}, 'workspace_recovery', 'succeeded',
      ${JSON.stringify({ recoveryActionId: actionId, leaseId, providerLeaseId, snapshotId, sha256, generation: 1, epoch: 2, storage: "remote_workspace" })}::text::jsonb)`;
  await sql`insert into workspace_operations (company_id, heartbeat_run_id, issue_id, phase, status, metadata)
    values (${companyId}, ${runId}, ${issueId}, 'workspace_finalize', 'succeeded',
      ${JSON.stringify({ owningService: "workspace_recovery", preservationOperationIds: [operationId] })}::text::jsonb)`;
  if (checkpoint) {
    await sql`insert into agent_task_sessions (company_id, agent_id, adapter_type, task_key, session_params_json, last_run_id)
      values (${companyId}, ${agentId}, 'paperclip_runner', ${issueId}, ${JSON.stringify({ sessionId })}::text::jsonb, ${runId})`;
  }
  const evidence = { runId, workspaceRestoreFailure: "restore_failed", workspaceRestoreRecovery: restore,
    freshContinuationCheck: { kind: "person_owned", reason: "retry_needed", checkedAt: Date.now(), nextCheckAt: Date.now() + 3_600_000 },
    automaticRecovery: { runId, policy: "preserve_without_replay_v1", replay: "blocked", actionOutcome: "unknown" },
    systemRecovery: { schema: "paperclip.system-recovery.v1", policyVersion: 1, sourceRunId: runId, state: "complete",
      phase: "reconcile_effects", attempts: 1, preservationOperationIds: [operationId], revision: 1,
      generationId: randomUUID(), intentId: null, attemptId: null, retriesUsed: 0, firstFailureAt: null,
      nextAttemptAt: null, deadlineAt: null, providerCooldownAt: null, failure: null, freshAttemptRunId: null },
    workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "recovered", stage: "saving_receipts",
      attempt: 1, retryable: true, requestIds: [] },
    continuationDelivery: "invalidated",
  };
  // A user-owned hold is outside the held-recovery sweep. A system hold can
  // still be continued by the reconciler when the person asks for Retry.
  const held = input.heldForRecovery ?? !checkpoint;
  await sql`insert into issue_recovery_actions (id, company_id, source_issue_id, kind, status, owner_type, owner_user_id, outcome, cause,
      fingerprint, next_action, evidence, created_at, updated_at)
    values (${actionId}, ${companyId}, ${issueId}, 'active_run_watchdog', 'resolved',
      ${held ? "system" : "user"}, ${held ? null : "local-board"}, 'blocked',
      'native_continuation_requires_reconciliation', ${runId}, 'Saved work recovered.', ${JSON.stringify(evidence)}::text::jsonb,
      now()-interval '1 minute', now()-interval '1 minute')`;
  return runId;
}
