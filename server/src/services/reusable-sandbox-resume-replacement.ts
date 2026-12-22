import { and, eq, inArray, sql } from "drizzle-orm";
import { type EnvironmentRetryScope, isRetryableEnvironmentErrorCode, isRetryableEnvironmentHttpStatus, JsonRpcCallError, PLUGIN_RPC_ERROR_CODES, readEnvironmentResumeErrorDiagnostic } from "@paperclipai/plugin-sdk";
import type { Db } from "@paperclipai/db";
import { environmentLeases, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import type { EnvironmentLease } from "@paperclipai/shared";
import { persistActivity } from "./activity-log.js";
import { writeEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { verifyRecoverableNativeHarnessBackup } from "./native-runtime/native-harness-backup-storage.js";
import { findPluginWorkerUnavailableError } from "./plugin-worker-unavailable-error.js";
import { abandonedWorkspaceFilesHeldOnLeaseRowSql, ABANDONED_WORKSPACE_FILES_PARKED_KEY, ABANDONED_WORKSPACE_FILES_PARKED_REASON } from "./remote-workspace-abandoned-files-hold.js";
import { sandboxProviderFailureLabel } from "./remote-workspace-transport.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "./reusable-sandbox-kept-marker.js";
// Fork: the kept sandbox of an owner that ended without a result is stopped, not left running.
import { prepareKeptReplacedSandboxStop } from "./sandbox-stop-and-retain.js";

export {
  REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY,
  reusableSandboxKeptAfterReplacement,
  reusableSandboxNotKeptAfterReplacementSql,
} from "./reusable-sandbox-kept-marker.js";

/**
 * Total time one run spends resuming a preserved reusable sandbox, including
 * its in-run retries. A stopped Daytona sandbox resumes in seconds and an
 * archived one in under a minute, so this leaves headroom while keeping one
 * attempt from spending the provider's whole five-minute start deadline.
 */
export const REUSABLE_SANDBOX_RESUME_BUDGET_MS = 90_000;

export const REUSABLE_SANDBOX_IDLE_RESUME_BUDGET_MS = 330_000;

/** Failure reason recorded on a preserved lease retired in favor of a replacement. */
export const REUSABLE_SANDBOX_RESUME_REPLACED_REASON = "resume_failed";


export type ReusableSandboxReplacementPlan = "retire" | "keep";


/**
 * A provider refused to start a sandbox because it is still changing state,
 * for example auto-stopping or archiving after an idle period. Waiting can
 * resolve it, so it is retried like a 5xx.
 */
export function sandboxStateTransitionFailure(error: unknown): boolean {
  for (let cause = error, depth = 0; cause && depth < 4; cause = (cause as { cause?: unknown }).cause, depth++) {
    const message = cause instanceof Error ? cause.message : typeof cause === "string" ? cause : "";
    if (/state change in progress|\bis still [a-z_]+ at its start deadline\b|\bis still settling cancelled work\b/i.test(message)) return true;
  }
  return false;
}

export const RESUME_RETRY_FIRST_DELAY_MS = 250;
export const RESUME_RETRY_MAX_DELAY_MS = 5_000;

/** The jittered wait before the next resume attempt, from the current base delay. */
export function jitteredResumeRetryDelayMs(baseDelayMs: number): number {
  return Math.max(1, Math.round(baseDelayMs * (0.75 + Math.random() * 0.5)));
}

export function nextResumeRetryBaseDelayMs(baseDelayMs: number): number {
  return Math.min(baseDelayMs * 2, RESUME_RETRY_MAX_DELAY_MS);
}

export function isPluginRpcDeadline(error: unknown): boolean {
  return error instanceof JsonRpcCallError && error.code === PLUGIN_RPC_ERROR_CODES.TIMEOUT;
}

/**
 * Whether a refused resume may pass when repeated. Only structured evidence
 * counts: the provider status or errno (on the error or in the validated plugin
 * envelope), the plugin RPC deadline, or a sandbox still changing state. Free
 * text counts only for a few transport phrases. The status and errno policy is
 * the SDK's, shared with lease acquisition; `scope` says whether this run
 * already reached the host.
 */
export function transientSandboxResumeFailure(error: unknown, scope: EnvironmentRetryScope = "first_acquisition"): boolean {
  const candidate = error && typeof error === "object" ? error as Record<string, unknown> : {};
  if (isRetryableEnvironmentHttpStatus(candidate.status) || isRetryableEnvironmentHttpStatus(candidate.statusCode)) return true;
  const envelope = readEnvironmentResumeErrorDiagnostic(error);
  if (isRetryableEnvironmentHttpStatus(envelope?.httpStatus) || isRetryableEnvironmentErrorCode(envelope?.errorCode, scope)) return true;
  if (isPluginRpcDeadline(error)) return true;
  if (sandboxStateTransitionFailure(error)) return true;
  if (typeof candidate.code === "string" && isRetryableEnvironmentErrorCode(candidate.code.toUpperCase(), scope)) return true;
  const message = error instanceof Error ? error.message : String(error);
  return /\b(rate limit(ed)?|connection reset|socket hang up|service unavailable)\b/i.test(message);
}

/** Whether a refused resume was a transport deadline, from its failure label or its envelope errno. */
export function resumeFailureTimedOut(error: unknown): boolean {
  const code = readEnvironmentResumeErrorDiagnostic(error)?.errorCode;
  return sandboxProviderFailureLabel(error).label === "transport_timeout" || code === "ETIMEDOUT" || code === "UND_ERR_CONNECT_TIMEOUT";
}

/**
 * Resume the exact lease, repeating transient refusals. The first attempt keeps
 * the provider's configured start deadline. When it ran out that deadline, the
 * failure is final. Otherwise `budgetMs`, counted from the first failure, bounds
 * every later wait and call.
 */
export async function retryTransientResumeCall<T>(input: {
  budgetMs: number;
  scope: EnvironmentRetryScope;
  call: (timeoutMs: number | undefined) => Promise<T>;
  sleep?: (ms: number) => Promise<void>;
}): Promise<T> {
  const sleep = input.sleep ?? (ms => new Promise<void>(resolve => setTimeout(resolve, ms)));
  let deadline: number | null = null;
  let baseDelayMs = RESUME_RETRY_FIRST_DELAY_MS;
  while (true) {
    try {
      return await input.call(deadline === null ? undefined : Math.max(1, deadline - Date.now()));
    } catch (error) {
      if (!transientSandboxResumeFailure(error, input.scope) || (deadline === null && isPluginRpcDeadline(error))) throw error;
      deadline ??= Date.now() + input.budgetMs;
      const waitMs = jitteredResumeRetryDelayMs(baseDelayMs);
      if (Date.now() + waitMs >= deadline) throw error;
      await sleep(waitMs);
      baseDelayMs = nextResumeRetryBaseDelayMs(baseDelayMs);
    }
  }
}

export async function reusableSandboxLeaseIsIdle(input: {
  db: Db;
  lease: EnvironmentLease;
  companyId: string;
  heartbeatRunId: string | null;
}): Promise<boolean> {
  const { db, lease } = input;
  if (!input.heartbeatRunId || !lease.providerLeaseId || lease.companyId !== input.companyId) return false;
  if (lease.status !== "released" && lease.status !== "retained") return false;
  if (lease.heartbeatRunId && lease.heartbeatRunId !== input.heartbeatRunId) {
    const [owner] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, lease.heartbeatRunId)));
    if (owner && ["queued", "scheduled_retry", "running"].includes(owner.status)) return false;
  }
  return true;
}

/**
 * Decide whether a preserved reusable sandbox that could not be resumed may be
 * replaced, and what happens to it.
 *
 * Replacement is safe only when nothing lives solely on that sandbox:
 * - its last run has ended (released or retained, and no live run holds it);
 * - the task workspace is clean and its saved version is a committed snapshot,
 *   so a new sandbox restores exactly the same files;
 * - a native runner session has a verified, lease-bound harness backup, or the
 *   provider proved it cannot start the sandbox, which is then kept, not retired.
 * Anything else (unsaved work, a live owner, a legacy workspace with no saved
 * version, an access refusal) keeps the strict preserve-and-retry behavior.
 *
 * This only reads. The caller creates and records the replacement first, then
 * calls `retireReplacedReusableSandboxLease` or `keepReplacedReusableSandboxLease`,
 * so a failed creation or a restart in between leaves the preserved lease
 * eligible for the next attempt.
 */
export async function reusableSandboxReplacementPlan(input: {
  db: Db;
  lease: EnvironmentLease;
  companyId: string;
  heartbeatRunId: string | null;
  executionWorkspaceId: string | null;
  adapterType: string | null | undefined;
  cause: unknown;
  providerCannotStart?: boolean;
  /** The predecessor whose warm owner could not be retired on this sandbox (its replace-before-reuse marker). */
  unretiredOwnerRunId?: string | null;
  /** Called with the proof that authorized keeping the unretired owner's sandbox. */
  onKeepDecision?: (cause: "committed" | "terminal_failure") => void;
}): Promise<ReusableSandboxReplacementPlan | null> {
  const { db, lease } = input;
  if (!lease.providerLeaseId || !await reusableSandboxLeaseIsIdle(input)) return null;
  if (!input.executionWorkspaceId || lease.executionWorkspaceId !== input.executionWorkspaceId) return null;
  // A replacement cannot succeed where the resume was refused for access, and
  // an unavailable worker cannot create one either.
  if (findPluginWorkerUnavailableError(input.cause)) return null;
  const failure = sandboxProviderFailureLabel(input.cause);
  const status = failure.status ?? readEnvironmentResumeErrorDiagnostic(input.cause)?.httpStatus ?? null;
  if (failure.label === "provider_access_denied" || failure.label === "permission_denied"
    || status === 401 || status === 403) return null;

  const [workspace] = await db.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
    .where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, input.executionWorkspaceId)));
  let authority: ReturnType<typeof readRemoteWorkspaceAuthority>;
  try {
    authority = readRemoteWorkspaceAuthority(workspace?.metadata);
  } catch {
    return null;
  }
  if (!authority || authority.dirty || !authority.snapshotId) return null;
  if (authority.writerRunId !== null && authority.writerRunId !== input.heartbeatRunId) return null;
  if (authority.location && authority.location.providerLeaseId !== lease.providerLeaseId) return null;
  const [snapshot] = await db.select({ id: executionWorkspaceSnapshots.id }).from(executionWorkspaceSnapshots).where(and(
    eq(executionWorkspaceSnapshots.companyId, input.companyId),
    eq(executionWorkspaceSnapshots.executionWorkspaceId, input.executionWorkspaceId),
    eq(executionWorkspaceSnapshots.id, authority.snapshotId),
    eq(executionWorkspaceSnapshots.status, "committed"),
  ));
  if (!snapshot) return null;

  const scope = lease.metadata?.reusableSandboxLease as { adapterType?: unknown } | undefined;
  if ((input.adapterType === "paperclip_runner" || scope?.adapterType === "paperclip_runner")
    && !await verifyRecoverableNativeHarnessBackup({ db, companyId: lease.companyId,
      stamp: lease.metadata?.nativeHarnessBackup, providerLeaseId: lease.providerLeaseId })) {
    if (input.providerCannotStart === true) return "keep";
    // The unretired owner's close is what writes its harness backup, and that close is what keeps failing, so the
    // backup can never appear and every attempt resumed this sandbox into the same failure (#22613). When that owner's
    // result is committed, its last turn is saved; the sandbox is KEPT (never destroyed, so its Runner state stays for
    // collection) and the run starts on a fresh one restored from the committed workspace snapshot.
    if (input.unretiredOwnerRunId) {
      if (await committedNativeOwner(db, lease.companyId, input.unretiredOwnerRunId)) {
        input.onKeepDecision?.("committed");
        return "keep";
      }
      // A terminal_failure finalization has no committed result to lose: the owner's box is kept for custody and the
      // run starts fresh from the committed snapshot. Without that proof the sandbox is preserved as before.
      if (await terminalFailureNativeOwner(db, lease.companyId, input.unretiredOwnerRunId)) {
        input.onKeepDecision?.("terminal_failure");
        return "keep";
      }
    }
    return null;
  }

  return "retire";
}

async function committedNativeOwner(db: Db, companyId: string, runId: string): Promise<boolean> {
  const [row] = await db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId),
    eq(nativeRunFinalizations.phase, "committed"), sql`${nativeRunFinalizations.resultId} is not null`,
    sql`${nativeRunFinalizations.leaseOwner} is null`)).limit(1);
  return Boolean(row);
}

async function terminalFailureNativeOwner(db: Db, companyId: string, runId: string): Promise<boolean> {
  const [row] = await db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId),
    eq(nativeRunFinalizations.phase, "terminal_failure"), sql`${nativeRunFinalizations.resultId} is null`)).limit(1);
  return Boolean(row);
}

/**
 * Retire a preserved lease after its replacement lease is recorded. The old
 * sandbox is not destroyed here: a provider that cannot start it may also be
 * slow to delete it, and that must not delay this run's first turn. The
 * `pending_cleanup` row hands the destroy to the existing cleanup sweep. The
 * write is guarded, so a lease that another run resumed meanwhile is untouched.
 */
export async function retireReplacedReusableSandboxLease(input: {
  db: Db;
  lease: EnvironmentLease;
  companyId: string;
  heartbeatRunId: string;
}): Promise<boolean> {
  const { db, lease } = input;
  if (!lease.providerLeaseId) return false;
  const now = new Date();
  const held = abandonedWorkspaceFilesHeldOnLeaseRowSql();
  const [claimed] = await writeEnvironmentCleanup(db, tx => tx.update(environmentLeases).set({
    status: sql`case when ${held} then 'retained' else 'pending_cleanup' end`,
    cleanupStatus: "failed",
    failureReason: sql`case when ${held} then ${ABANDONED_WORKSPACE_FILES_PARKED_REASON} else ${REUSABLE_SANDBOX_RESUME_REPLACED_REASON} end`,
    releasedAt: now,
    lastUsedAt: now,
    updatedAt: now,
    metadata: sql`case when ${held} then coalesce(${environmentLeases.metadata}, '{}'::jsonb)
      || ${JSON.stringify({ [ABANDONED_WORKSPACE_FILES_PARKED_KEY]: { parkedAt: now.toISOString() } })}::jsonb
      else ${environmentLeases.metadata} end`,
  }).where(and(
    eq(environmentLeases.id, lease.id),
    eq(environmentLeases.companyId, input.companyId),
    eq(environmentLeases.providerLeaseId, lease.providerLeaseId!),
    inArray(environmentLeases.status, ["released", "retained"]),
    sql`coalesce(${environmentLeases.metadata}->>'pendingCleanupInFlight', 'false') != 'true'`,
    sql`NOT EXISTS (
      SELECT 1 FROM ${heartbeatRuns}
      WHERE ${heartbeatRuns.id} = ${environmentLeases.heartbeatRunId}
        AND ${heartbeatRuns.id} <> ${input.heartbeatRunId}
        AND ${heartbeatRuns.status} IN ('queued', 'scheduled_retry', 'running')
    )`,
  )).returning({ id: environmentLeases.id }), { companyId: input.companyId, runId: lease.heartbeatRunId ?? undefined });
  return Boolean(claimed);
}

export async function keepReplacedReusableSandboxLease(input: {
  db: Db;
  lease: EnvironmentLease;
  companyId: string;
  heartbeatRunId: string;
  replacementLeaseId: string;
  /** For a kept terminal_failure owner, record who owns the kept box and which predecessor ended.
   * Fork: this keep is also bounded. A box still running for reuse gets its stop in the same write as the marker, and
   * the marker names the owner, so the box ends as any other released one (`keptUnretiredOwnerRunId`). */
  keepActivity?: { predecessorRunId: string } | null;
}): Promise<boolean> {
  const { db, lease } = input;
  if (!lease.providerLeaseId) return false;
  const now = new Date();
  const marker = { [REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY]: {
    runId: input.heartbeatRunId, replacementLeaseId: input.replacementLeaseId, recordedAt: now.toISOString(),
    // Fork: names the owner that ended without a result.
    ...(input.keepActivity ? { unretiredOwnerRunId: input.keepActivity.predecessorRunId } : {}),
  } };
  // Fork: shared by the marker write and the stop; no live run may hold the box.
  const noLiveHolder = sql`NOT EXISTS (
        SELECT 1 FROM ${heartbeatRuns}
        WHERE ${heartbeatRuns.id} = ${environmentLeases.heartbeatRunId}
          AND ${heartbeatRuns.id} <> ${input.heartbeatRunId}
          AND ${heartbeatRuns.status} IN ('queued', 'scheduled_retry', 'running')
      )`;
  // Fork: `select` too, to read the row as it is now: the lease was read before the fresh sandbox was created.
  const write = async (runner: Pick<Db, "update" | "insert" | "select">) => {
    const [current] = input.keepActivity ? await runner.select().from(environmentLeases).where(and(
      eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, input.companyId),
      eq(environmentLeases.providerLeaseId, lease.providerLeaseId!))).for("update") : [];
    const stopping = current ? await prepareKeptReplacedSandboxStop(runner as unknown as Db, current, marker, noLiveHolder) : null;
    const [kept] = stopping ? [stopping] : await runner.update(environmentLeases).set({
      metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify(marker)}::jsonb`,
      updatedAt: now,
    }).where(and(
      eq(environmentLeases.id, lease.id),
      eq(environmentLeases.companyId, input.companyId),
      eq(environmentLeases.providerLeaseId, lease.providerLeaseId!),
      // Fork: a stop that began while the fresh sandbox was created must not make the box reusable again.
      inArray(environmentLeases.status, input.keepActivity ? ["released", "retained", "pending_cleanup"] : ["released", "retained"]),
      noLiveHolder,
    )).returning({ id: environmentLeases.id });
    if (!kept) return false;
    if (input.keepActivity) {
      await persistActivity(runner as unknown as Db, {
        companyId: input.companyId,
        actorType: "system",
        actorId: "environment-runtime",
        action: "environment.lease_replacement_kept",
        entityType: "environment_lease",
        entityId: lease.id,
        runId: input.heartbeatRunId,
        issueId: lease.issueId,
        details: {
          providerLeaseId: lease.providerLeaseId,
          predecessorRunId: input.keepActivity.predecessorRunId,
          replacementLeaseId: input.replacementLeaseId,
        },
      });
    }
    return true;
  };
  return input.keepActivity ? await db.transaction(write) : await write(db);
}
