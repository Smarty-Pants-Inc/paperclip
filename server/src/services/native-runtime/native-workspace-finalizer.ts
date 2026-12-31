import { classifyNativeWorkspaceFailure } from "./native-workspace-failure.js";
import { committedRemoteWorkspaceFinalSave, readRemoteWorkspaceAuthority } from "../remote-workspaces.js";
import { saveWorkspaceAtTurnEnd } from "./turn-end-workspace-save.fork.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { remoteWorkspaceFailureCause, remoteWorkspaceSaveMetFullDisk } from "../remote-workspace-transport.js";
import { recordNativeFinalizationFailure } from "./native-run-finalizer.js";
import { inspectPluginWorkspaceForFinalization, isPluginWorkspaceFinalizationError } from "./native-plugin-workspace-finalization.js";
import { resolvePluginWorkspaceFinalization, type WorkspaceWorkers } from "../plugin-workspaces.js";
import { restoreNativeWorkspaceBestEffort } from "./native-workspace-best-effort.js";
import { heartbeatRunJsonKeys } from "../heartbeat/run-json-keys.js";
import { nativeRunHasNoWorkspaceAccess } from "../workspace-restore-recovery-state.js";
import { withNativeWorkspaceFinalizationOwnership, type NativeWorkspaceFinalizationOwnership } from "./native-workspace-finalization-ownership.js";
import { settleSupersededNativeWorkspaceFinalizations } from "./native-workspace-finalization-supersession.js";
import { logger } from "../../middleware/logger.js";
import fs from "node:fs/promises";
import { and, desc, eq, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { pluginWorkspaceParamsSchema } from "@paperclipai/plugin-sdk";
import {
  executionWorkspaces,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
  workspaceOperations,
} from "@paperclipai/db";
import { workspaceOperationService, WorkspaceOperationRefused } from "../workspace-operations.js";
import { inspectManagedGitWorktreeBranch } from "../workspace-runtime.js";
import { environmentService } from "../environments.js";
import type { EnvironmentRuntimeService } from "../environment-runtime.js";
import { resolveEnvironmentExecutionTarget } from "../environment-execution-target.js";
import { measureWorkspaceSyncPhase } from "../execution-preparation-timing.js";
import {
  readNativeWorkspaceSyncReference,
  resumeNativeWorkspaceSync,
} from "./native-workspace-sync.js";
import { readNativeReviewAssignmentContext } from "./native-review-participant.js";

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : {};
}

function readString(value: unknown) {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : null;
}

function workspaceSyncFailure(
  code: "workspace_sync_out_failed" | "workspace_sync_out_unrecoverable",
  cause?: string,
) {
  return {
    status: "failed" as const,
    exitCode: 1,
    stderr: cause ? `${code}\n${cause}\n` : `${code}\n`,
    metadata: { workspaceSync: cause ? { code, cause } : { code } },
  };
}

/**
 * Resume the real workspace-finalization action for a result-bearing native
 * run. Durable sandbox-backed runs export and merge the remote workspace;
 * older runs retain the local workspace validation path. The caller owns the
 * durable retry and failure policy.
 */
export async function attemptNativeWorkspaceFinalization(input: {
  db: Db;
  runId: string;
  environmentRuntime?: EnvironmentRuntimeService;
  pluginWorkerManager?: WorkspaceWorkers;
}) {
  const bound = await input.db.select({
    companyId: heartbeatRuns.companyId,
    agentId: heartbeatRuns.agentId,
    runtimeMode: heartbeatRuns.runtimeMode,
    driverKind: heartbeatRuns.driverKind,
    nativeIssueId: heartbeatRuns.nativeIssueId,
    contextSnapshot: heartbeatRunJsonKeys(heartbeatRuns.contextSnapshot, ["nativeReviewInteractionId", "nativeReviewDecisionId"]),
    // Every part of the profile read below and by nativeRunHasNoWorkspaceAccess.
    runnerProfileJson: heartbeatRunJsonKeys(heartbeatRuns.runnerProfileJson, ["nativeExecutionInput", "nativeWorkspaceSync"],
      { nativeExecutionInput: ["schema", "binding", "workspace", "provider"] }),
    issueId: nativeRunFinalizations.issueId,
    resultId: nativeRunFinalizations.resultId,
    issueWorkspaceId: issues.executionWorkspaceId,
  })
    .from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
    .innerJoin(issues, and(
      eq(issues.id, nativeRunFinalizations.issueId),
      eq(issues.companyId, heartbeatRuns.companyId),
    ))
    .where(eq(heartbeatRuns.id, input.runId))
    .limit(1)
    .then((rows) => rows[0] ?? null);
  if (!bound || bound.runtimeMode !== "native" || !bound.resultId) {
    throw new Error("native_workspace_finalization_binding_missing");
  }

  // An attempt interrupted by a controller crash stays `running`; once this
  // owner records a terminal attempt, settle the orphan under the same proof.
  const settleSuperseded = async (ownership: NativeWorkspaceFinalizationOwnership,
    superseding: { id: string; status: string }) => {
    try {
      await ownership.assertHeld();
      await settleSupersededNativeWorkspaceFinalizations(input.db, {
        companyId: bound.companyId, runId: input.runId, issueId: bound.issueId, superseding, ownerToken: ownership.token,
      });
    } catch (error) {
      // Settlement is bookkeeping; it must not change the finalization outcome.
      logger.warn({ runId: input.runId, error }, "Superseded workspace finalization could not be settled");
    }
  };
  const owned = await withNativeWorkspaceFinalizationOwnership({
    db: input.db, companyId: bound.companyId, runId: input.runId, recoverAcceptedRemoteSnapshot: true,
  }, async (ownership) => {
  // A sweep can be admitted before the live owner publishes a permanent
  // failure or retry delay, then acquire ownership after that owner releases.
  // Recheck admission inside the lock before any copyback or operation receipt.
  const admission = await input.db.select({
    phase: nativeRunFinalizations.phase,
    nextAttemptAt: nativeRunFinalizations.nextAttemptAt,
    resultId: nativeRunFinalizations.resultId,
  }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.runId, input.runId),
    eq(nativeRunFinalizations.companyId, bound.companyId),
    eq(nativeRunFinalizations.issueId, bound.issueId),
  )).limit(1).then((rows) => rows[0] ?? null);
  if (!admission || admission.resultId !== bound.resultId) {
    throw new Error("native_workspace_finalization_binding_missing");
  }
  if (admission.phase === "terminal_failure") return { kind: "inactive" } as const;
  if (admission.nextAttemptAt && admission.nextAttemptAt > new Date()) {
    return { kind: "retry", retryAt: admission.nextAttemptAt } as const;
  }
  const successful = await input.db.select().from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, bound.companyId),
    eq(workspaceOperations.heartbeatRunId, input.runId),
    eq(workspaceOperations.issueId, bound.issueId),
    eq(workspaceOperations.phase, "workspace_finalize"),
    eq(workspaceOperations.status, "succeeded"),
  )).orderBy(desc(workspaceOperations.createdAt)).limit(1).then((rows) => rows[0] ?? null);
  // A stale failure from a pre-fencing controller cannot invalidate exported work.
  if (successful) {
    await settleSuperseded(ownership, successful);
    return { kind: "completed", operation: successful } as const;
  }
  const previous = await input.db.select().from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, bound.companyId),
    eq(workspaceOperations.heartbeatRunId, input.runId),
    eq(workspaceOperations.issueId, bound.issueId),
    eq(workspaceOperations.phase, "workspace_finalize"),
  )).orderBy(desc(workspaceOperations.createdAt)).limit(1).then((rows) => rows[0] ?? null);

  const persistedInput = record(
    record(bound.runnerProfileJson).nativeExecutionInput,
  );
  const nativeWorkspaceSync = readNativeWorkspaceSyncReference(
    record(bound.runnerProfileJson).nativeWorkspaceSync,
  );
  const hasNoWorkspace = Boolean(nativeWorkspaceSync && nativeRunHasNoWorkspaceAccess({ ...bound, id: input.runId }));
  const binding = record(persistedInput.binding);
  const isNativeCompletionReview = readNativeReviewAssignmentContext(bound.contextSnapshot) !== null;
  const workspaceId = hasNoWorkspace
    ? null
    : isNativeCompletionReview
      ? previous?.executionWorkspaceId ?? readString(binding.executionWorkspaceId)
      : previous?.executionWorkspaceId
        ?? bound.issueWorkspaceId
        ?? readString(binding.executionWorkspaceId);
  const workspace = workspaceId
    ? await input.db.select().from(executionWorkspaces).where(and(
        eq(executionWorkspaces.id, workspaceId),
        eq(executionWorkspaces.companyId, bound.companyId),
      )).limit(1).then((rows) => rows[0] ?? null)
    : null;
  const cwd = workspace?.providerRef ?? workspace?.cwd ?? previous?.cwd ?? null;
  let pluginFinalizationPlan: Awaited<ReturnType<typeof resolvePluginWorkspaceFinalization>>;
  if (workspace && !nativeWorkspaceSync && !readRemoteWorkspaceAuthority(workspace.metadata)) {
    try {
      const taskLease = previous
        ? pluginWorkspaceParamsSchema.shape.taskLease.parse(previous.metadata?.pluginWorkspaceTaskLease) ?? null
        : undefined;
      pluginFinalizationPlan = await resolvePluginWorkspaceFinalization(input.db, workspace, {
        runId: input.runId, agentId: bound.agentId, taskLease,
      });
    } catch {
      await ownership.assertHeld();
      return { kind: "failed", operation: { stderrExcerpt: "plugin_workspace_inspection_failed" } } as const;
    }
  }
  const recordedTaskLease = pluginFinalizationPlan?.kind === "finalize" ? pluginFinalizationPlan.taskLease : undefined;

  const recorder = workspaceOperationService(input.db).createRecorder({
    companyId: bound.companyId,
    heartbeatRunId: input.runId,
    // The native binding also uses this field as a directory-only containment token.
    // Only attach it to the operation when it resolves to a company-owned row, because
    // workspace_operations.execution_workspace_id is a real execution-workspace FK.
    executionWorkspaceId: workspace?.id ?? null,
    issueId: bound.issueId,
  });
  // Several servers: the database confirms this attempt where it starts and where it ends, in the
  // operation's own transaction and before its write, with the coordinator, the issue and then the
  // run locked (the path's lock order), by its clock.
  const guard = crossProcessWorkEnabled() ? async (tx: Db, step: "start" | "finish") => {
    const [coordinator] = await tx.select({ resultId: nativeRunFinalizations.resultId, phase: nativeRunFinalizations.phase,
      nextAttemptAt: nativeRunFinalizations.nextAttemptAt }).from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.runId, input.runId), eq(nativeRunFinalizations.companyId, bound.companyId),
      eq(nativeRunFinalizations.issueId, bound.issueId))).for("share");
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, bound.issueId), eq(issues.companyId, bound.companyId)))
      .for("key share");
    const [run] = await tx.select({ owner: sql<string | null>`${heartbeatRuns.runnerProfileJson}->'nativeWorkspaceFinalizationOwner'->>'token'` })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, bound.companyId))).for("share");
    const [clock] = step === "start" ? await tx.execute<{ now: Date }>(sql`select clock_timestamp() as now`) : [];
    const refused = !coordinator || coordinator.resultId !== bound.resultId ? "result_changed"
      : run?.owner !== ownership.token ? "owner_replaced" : !clock ? null
      : coordinator.phase === "terminal_failure" ? "terminal_failure"
      : coordinator.nextAttemptAt && coordinator.nextAttemptAt > new Date(clock.now) ? "retry_not_due" : null;
    if (refused) throw new WorkspaceOperationRefused(`${step}:${refused}`);
  } : undefined;
  let operation: Awaited<ReturnType<typeof recorder.recordOperation>>;
  try { operation = await recorder.recordOperation({
    guard,
    phase: "workspace_finalize",
    cwd,
    metadata: {
      resumedFromOperationId: previous?.id ?? null,
      owningService: "native_workspace_finalizer",
      ...(recordedTaskLease ? { pluginWorkspaceTaskLease: recordedTaskLease } : {}),
      observation: hasNoWorkspace ? "no_workspace_access" : workspace?.strategyType === "git_worktree"
        ? "managed_git_worktree_branch"
        : "workspace_directory",
    },
    run: async () => {
      await ownership.assertHeld();
      if (hasNoWorkspace) return { status: "succeeded", exitCode: 0, system: "The external run had no workspace files to restore.\n" };
      const remoteAuthority = readRemoteWorkspaceAuthority(workspace?.metadata);
      if (remoteAuthority && workspace) {
        // A controller can stop after its final save committed and before this receipt, and cleanup
        // can then destroy the sandbox. That committed save needs no live allocation, with one
        // process or several: the next owner took this receipt by the same stop proof either way.
        const unrecoverable = async () => {
          const saved = await committedRemoteWorkspaceFinalSave(input.db,
            { companyId: bound.companyId, workspaceId: workspace.id, runId: input.runId });
          if (saved) await ownership.assertHeld();
          return saved ? { status: "succeeded" as const, exitCode: 0,
            system: "Native workspace files were already saved to durable storage.\n", metadata: { remoteWorkspace: saved } }
            : workspaceSyncFailure("workspace_sync_out_unrecoverable");
        };
        if (!input.environmentRuntime || !remoteAuthority.location) {
          return unrecoverable();
        }
        const location = remoteAuthority.location;
        const environmentsSvc = environmentService(input.db);
        const lease = await environmentsSvc.getLeaseById(location.leaseId);
        const environment = lease?.environmentId ? await environmentsSvc.getById(lease.environmentId) : null;
        if (!lease || !environment || lease.companyId !== bound.companyId
          || lease.heartbeatRunId !== input.runId || lease.executionWorkspaceId !== workspace.id
          || lease.providerLeaseId !== location.providerLeaseId || environment.id !== location.environmentId
          || ["expired", "failed", "pending_cleanup"].includes(lease.status)) {
          return unrecoverable();
        }
        const target = await resolveEnvironmentExecutionTarget({
          db: input.db, companyId: bound.companyId, adapterType: "paperclip_runner",
          environment, leaseId: lease.id, leaseMetadata: lease.metadata, lease,
          environmentRuntime: input.environmentRuntime,
        });
        if (!target) return unrecoverable();
        try {
          const saved = await saveWorkspaceAtTurnEnd({ db: input.db, companyId: bound.companyId, agentId: bound.agentId, runId: input.runId },
            { workspace, lease, target, assertOwned: ownership.assertHeld, ordinaryRunEnd: true });
          await ownership.assertHeld();
          return { status: "succeeded", exitCode: 0,
            system: "Native workspace files were saved to durable storage.\n",
            metadata: { remoteWorkspace: saved } };
        } catch (error) {
          await ownership.assertHeld();
          // Ours: a save that met the full sandbox disk marks the run, as a Runner that died on it does
          // (native-session-executor.ts), so an exhausted save names the full disk (native-run-finalizer.ts).
          if (remoteWorkspaceSaveMetFullDisk(error)) await input.db.update(heartbeatRuns).set({
            resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ sandboxDiskFull: { observedAt: new Date().toISOString() } })}::jsonb`,
          }).where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, bound.companyId),
            sql`not (coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ? 'sandboxDiskFull')`)).catch(() => undefined);
          // The code keeps the retry policy. The redacted remote cause (for
          // example a full sandbox disk or the failed capture step) is named on
          // the operation; other error text stays off the record.
          return workspaceSyncFailure(classifyNativeWorkspaceFailure(error).code === "workspace_sync_out_unrecoverable"
            ? "workspace_sync_out_unrecoverable" : "workspace_sync_out_failed", remoteWorkspaceFailureCause(error) ?? undefined);
        }
      }
      if (nativeWorkspaceSync) {
        if (!input.environmentRuntime) {
          return {
            status: "failed",
            exitCode: 1,
            stderr:
              "Native workspace finalization cannot access the environment runtime.\n",
          };
        }
        const environmentsSvc = environmentService(input.db);
        const lease = await environmentsSvc.getLeaseById(
          nativeWorkspaceSync.leaseId,
        );
        const environment = lease?.environmentId
          ? await environmentsSvc.getById(lease.environmentId)
          : null;
        if (
          !lease ||
          !environment ||
          lease.companyId !== bound.companyId ||
          environment.id !== lease.environmentId
        ) {
          return workspaceSyncFailure("workspace_sync_out_unrecoverable");
        }
        if (
          lease.status === "expired" ||
          lease.status === "failed" ||
          lease.status === "pending_cleanup" ||
          !lease.providerLeaseId ||
          lease.providerLeaseId !== nativeWorkspaceSync.providerLeaseId
        ) {
          return workspaceSyncFailure("workspace_sync_out_unrecoverable");
        }
        const target = await resolveEnvironmentExecutionTarget({
          db: input.db,
          companyId: bound.companyId,
          adapterType: "paperclip_runner",
          environment,
          leaseId: lease.id,
          leaseMetadata: lease.metadata,
          lease,
          environmentRuntime: input.environmentRuntime,
        });
        if (!target) {
          return {
            status: "failed",
            exitCode: 1,
            stderr: "Native workspace finalization target is unavailable.\n",
          };
        }
        try {
          const restored = await restoreNativeWorkspaceBestEffort({
            db: input.db,
            runId: input.runId,
            assertOwnership: ownership.assertHeld,
            restore: () => resumeNativeWorkspaceSync({
              db: input.db, runId: input.runId, target, assertOwnership: ownership.assertHeld,
              onPhase: measureWorkspaceSyncPhase,
            }),
          });
          await ownership.assertHeld();
          if (restored === false) {
            return workspaceSyncFailure("workspace_sync_out_unrecoverable");
          }
          return {
            status: "succeeded",
            exitCode: 0,
            system:
              restored
                ? "Native workspace finalization restored the remote workspace.\n"
                : "Unsafe workspace export omitted; finalization completed.\n",
            metadata: {
              workspaceSync: {
                schema: nativeWorkspaceSync.schema,
                workspaceId: nativeWorkspaceSync.workspaceId,
                leaseId: nativeWorkspaceSync.leaseId,
              },
            },
          };
        } catch (error) {
          await ownership.assertHeld();
          const code = classifyNativeWorkspaceFailure(error).code === "workspace_sync_out_unrecoverable"
            ? "workspace_sync_out_unrecoverable" : "workspace_sync_out_failed";
          return workspaceSyncFailure(code, remoteWorkspaceFailureCause(error) ?? undefined);
        }
      }
      let pluginWorkspace: Record<string, unknown> | null;
      try {
        pluginWorkspace = workspace
          ? await inspectPluginWorkspaceForFinalization(input.db, input.pluginWorkerManager, workspace, bound.agentId, input.runId, {
              taskLease: null,
              plan: pluginFinalizationPlan,
            })
          : null;
      } catch (error) {
        await ownership.assertHeld();
        const message = error instanceof Error ? error.message : null;
        const code = message === "plugin_workspace_branch_mismatch" || message === "plugin_workspace_owner_mismatch"
          ? message : "plugin_workspace_inspection_failed";
        return {
          status: "failed",
          exitCode: 1,
          stderr: `${code}\n`,
          ...(isPluginWorkspaceFinalizationError(error)
            ? { metadata: { pluginWorkspaceFailure: { code: error.code, ...error.details } } }
            : {}),
        };
      }
      await ownership.assertHeld();
      if (pluginWorkspace) return { status: "succeeded", exitCode: 0,
        system: "Native workspace finalization used the plugin workspace owner.\n",
        metadata: { pluginWorkspace } };
      if (!cwd) {
        return {
          status: "failed",
          exitCode: 1,
          stderr: "Native workspace finalization cannot resolve the persisted workspace path.\n",
        };
      }
      const isDirectory = await fs.stat(cwd).then((stat) => stat.isDirectory()).catch(() => false);
      await ownership.assertHeld();
      if (!isDirectory) {
        return {
          status: "failed",
          exitCode: 1,
          stderr: `Native workspace finalization could not access workspace directory ${cwd}.\n`,
        };
      }
      if (workspace?.strategyType === "git_worktree") {
        const inspection = await inspectManagedGitWorktreeBranch({
          worktreePath: cwd,
          expectedBranchName: workspace.branchName,
        });
        if (!inspection.valid) {
          return {
            status: "failed",
            exitCode: 1,
            stderr: `Managed git worktree validation failed: ${inspection.reason ?? "unknown failure"}.\n`,
            metadata: { managedGitWorktreeBranch: inspection },
          };
        }
        return {
          status: "succeeded",
          exitCode: 0,
          system: "Native workspace finalization validated the managed git worktree.\n",
          metadata: { managedGitWorktreeBranch: inspection },
        };
      }
      return {
        status: "succeeded",
        exitCode: 0,
        system: "Native workspace finalization validated the persisted workspace directory.\n",
        metadata: { observedWorkspacePath: cwd },
      };
    },
  }); } catch (error) {
    // This attempt lost its admission or its owner: it writes nothing more.
    if (error instanceof WorkspaceOperationRefused) return { kind: "inactive" } as const;
    throw error;
  }
  await settleSuperseded(ownership, operation);
  return { kind: "completed", operation } as const;
  });
  return owned.acquired ? owned.value : { kind: "waiting", reason: owned.reason } as const;
}



export async function resumeNativeWorkspaceFinalization(input: Parameters<typeof attemptNativeWorkspaceFinalization>[0]) {
  const result = await attemptNativeWorkspaceFinalization(input);
  return result.kind === "completed" ? result.operation : null;
}

export function recordNativeWorkspaceFinalizationFailure(db: Db, runId: string,
  operation: { stderrExcerpt: string | null; metadata?: Record<string, unknown> | null }) {
  const unrecoverable = operation.stderrExcerpt?.includes("workspace_sync_out_unrecoverable");
  const pluginFailure = operation.stderrExcerpt?.trim();
  const pluginRepair = pluginFailure === "plugin_workspace_branch_mismatch" || pluginFailure === "plugin_workspace_owner_mismatch";
  return recordNativeFinalizationFailure({
    db, runId,
    error: new Error(pluginRepair ? `native_${pluginFailure}` : unrecoverable
      ? "native_workspace_sync_out_unrecoverable" : "native_workspace_sync_out_failed"),
    projectRunStatus: true, failureScope: "workspace", permanent: unrecoverable,
    failureCause: readString(record(record(operation.metadata).workspaceSync).cause),
  });
}
