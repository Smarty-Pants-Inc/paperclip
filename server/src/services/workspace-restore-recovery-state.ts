import { sql, type SQL, type SQLWrapper } from "drizzle-orm";
import { heartbeatRuns } from "@paperclipai/db";
import { hasWorkspaceRestoreFailure, WORKSPACE_RESTORE_FAILURE_CODES } from "@paperclipai/shared";

export const LEGACY_WORKSPACE_RECOVERY_KEY = "workspaceRestoreRecovery";
export const LEGACY_WORKSPACE_RECOVERY_SCHEMA = "paperclip.workspace-restore-recovery.v1";
/** Lease metadata that replaces the hold marker once recovery saved the files
 * and returned the warm sandbox to reuse. It grants no recovery authority. */
export const SETTLED_WORKSPACE_RESTORE_HOLD_KEY = "workspaceRestoreRecoverySettled";

/** The admitted external contract can prohibit workspace access even though its
 * managed Runner has a synchronization descriptor for durable recovery. That
 * descriptor alone does not create a user-file export obligation. */
export function nativeRunHasNoWorkspaceAccess(run: Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "agentId" | "issueId" | "nativeIssueId" | "runtimeMode" | "driverKind" | "runnerProfileJson">): boolean {
  const input = run.runnerProfileJson?.nativeExecutionInput as Record<string, unknown> | undefined;
  if (run.runtimeMode !== "native" || !input || (input.schema !== "paperclip.native-execution-input.v6" && input.schema !== "paperclip.native-execution-input.v8")) return false;
  const binding = input.binding as Record<string, unknown> | undefined;
  const workspace = input.workspace as Record<string, unknown> | undefined;
  const provider = input.provider as Record<string, unknown> | undefined;
  const driver = input?.schema === "paperclip.native-execution-input.v8"
    ? provider?.kind === "muse" && provider.bridgeRevision === "muse-v1" ? "muse_external" : null
    : provider?.kind === "grok_bot" ? "grok_bot_mcp"
      : provider?.kind === "openai_dot" ? "openai_dot_mcp" : null;
  return driver !== null && run.driverKind === driver && workspace?.access === "none" && workspace.cwd === null
    && binding?.runId === run.id && binding.companyId === run.companyId && binding.agentId === run.agentId
    && binding.issueId === (run.nativeIssueId ?? run.issueId);
}

export function hasRequiredWorkspaceRecovery(result: Record<string, unknown> | null | undefined): boolean {
  const value = result?.[LEGACY_WORKSPACE_RECOVERY_KEY];
  return hasWorkspaceRestoreFailure(result) && !!value && typeof value === "object" && !Array.isArray(value)
    && (value as Record<string, unknown>).schema === LEGACY_WORKSPACE_RECOVERY_SCHEMA;
}

/**
 * A save of a run's files recorded after the run's result was stored (the durable preservation work,
 * its startup load, Retry and a person's message) never changes that stored result. Its retention facts
 * (`workspaceRestoreFailure`, `workspaceRestoreRecovery` and, once adopted, `systemRecoveryAdoption`)
 * live beside it, under this key of the run's runner profile, and in the hold's own evidence.
 */
export const WORKSPACE_RESTORE_RETENTION_KEY = "workspaceRestoreRetention";

/** Both columns are required, so a reader that selects only the result does not compile. */
type RunRecords = { resultJson: Record<string, unknown> | null | undefined; runnerProfileJson: Record<string, unknown> | null | undefined };

function readWorkspaceRestoreRetention(profile: Record<string, unknown> | null | undefined): Record<string, unknown> | null {
  const value = profile?.[WORKSPACE_RESTORE_RETENTION_KEY];
  return value && typeof value === "object" && !Array.isArray(value) && hasRequiredWorkspaceRecovery(value as Record<string, unknown>)
    ? value as Record<string, unknown> : null;
}

/**
 * What every reader of a run's file-retention facts reads: the stored result, with the facts of a save
 * recorded after it was stored. A result that carries its own retention (the save at failure) is read
 * as it is, and a restore failure code the result already names stays its code. Read only: never write
 * this value back as the run's result.
 */
export function workspaceRestoreResult(run: RunRecords | null | undefined): Record<string, unknown> | null | undefined {
  const result = run?.resultJson;
  const retention = readWorkspaceRestoreRetention(run?.runnerProfileJson);
  return !retention || hasRequiredWorkspaceRecovery(result) ? result : { ...result, ...retention,
    ...(hasWorkspaceRestoreFailure(result) ? { workspaceRestoreFailure: result!.workspaceRestoreFailure } : {}) };
}

/** A save recorded after the run's result was stored. */
export function hasLateWorkspaceRestoreRetention(run: RunRecords | null | undefined): boolean {
  return !hasRequiredWorkspaceRecovery(run?.resultJson) && readWorkspaceRestoreRetention(run?.runnerProfileJson) !== null;
}

function requiredWorkspaceRecoverySql(value: SQLWrapper): SQL {
  return sql`coalesce(${value}->'${sql.raw(LEGACY_WORKSPACE_RECOVERY_KEY)}'->>'schema' = ${LEGACY_WORKSPACE_RECOVERY_SCHEMA}
    and ${value}->>'workspaceRestoreFailure' in (${sql.join(WORKSPACE_RESTORE_FAILURE_CODES.map(code => sql`${code}`), sql`, `)}), false)`;
}

/**
 * `workspaceRestoreResult` in SQL, for a query that reads a run's retention facts from the database. The
 * columns default to `heartbeat_runs`; a query on an alias passes its own (`sql.raw("r.result_json")`).
 */
export function workspaceRestoreResultSql(result: SQLWrapper = heartbeatRuns.resultJson,
  profile: SQLWrapper = heartbeatRuns.runnerProfileJson): SQL<Record<string, unknown> | null> {
  const retention = sql`(${profile}->'${sql.raw(WORKSPACE_RESTORE_RETENTION_KEY)}')`;
  const codes = sql.join(WORKSPACE_RESTORE_FAILURE_CODES.map(code => sql`${code}`), sql`, `);
  return sql<Record<string, unknown> | null>`(case when jsonb_typeof(${retention}) = 'object' and ${requiredWorkspaceRecoverySql(retention)}
    and not ${requiredWorkspaceRecoverySql(result)} then coalesce(${result}, '{}'::jsonb) || ${retention}
      || case when ${result}->>'workspaceRestoreFailure' in (${codes})
        then jsonb_build_object('workspaceRestoreFailure', ${result}->'workspaceRestoreFailure') else '{}'::jsonb end
    else ${result} end)`;
}



/** Late adapter/projection writes cannot certify recovery or remove its pin. */
export function preserveWorkspaceRestoreRecoveryMetadata(
  current: Record<string, unknown> | null | undefined,
  incoming: Record<string, unknown> | null | undefined,
): Record<string, unknown> | null | undefined {
  return hasRequiredWorkspaceRecovery(current) ? { ...incoming,
    workspaceRestoreFailure: current!.workspaceRestoreFailure,
    workspaceRestoreRecovery: current!.workspaceRestoreRecovery,
  } : incoming;
}
