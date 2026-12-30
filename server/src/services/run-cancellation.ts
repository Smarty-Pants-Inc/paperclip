import type { heartbeatRuns } from "@paperclipai/db";
import { sql, type SQLWrapper } from "drizzle-orm";

type Run = Pick<typeof heartbeatRuns.$inferSelect, "status" | "startedAt" | "finishedAt" | "runtimeMode" | "errorCode" | "error" | "resultJson">
  & Partial<Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "nativeIssueId">>;
const SOURCES = ["operator", "queued_message", "shutdown", "provider", "transport", "control_plane", "controller_lease", "unknown"] as const;
export type CancellationSource = typeof SOURCES[number];
export interface RunCancellation {
  source: CancellationSource;
  expected: boolean;
  initiator: { type: "user" | "agent" | "system" | "provider"; id?: string };
  reason: string;
  recordedAt: string;
}

/** Server-owned local evidence. Sentry receives only the closed labels below. */
export function readRunCancellation(result: Run["resultJson"] | undefined): RunCancellation | null {
  const value = result?.cancellation;
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const entry = value as Record<string, unknown>;
  const initiator = entry.initiator as Record<string, unknown> | undefined;
  if (!SOURCES.includes(entry.source as CancellationSource) || typeof entry.expected !== "boolean" ||
      !initiator || !["user", "agent", "system", "provider"].includes(initiator.type as string) ||
      typeof entry.reason !== "string" || typeof entry.recordedAt !== "string") return null;
  return { source: entry.source as CancellationSource, expected: entry.expected,
    initiator: { type: initiator.type as RunCancellation["initiator"]["type"],
      ...(typeof initiator.id === "string" ? { id: initiator.id } : {}) },
    reason: entry.reason.slice(0, 512), recordedAt: entry.recordedAt };
}

/** Fork: a run whose turn didn't end after a person's Stop is cancelled later. The Stop itself is what orders the messages around it. */
function stopTime(result: Run["resultJson"]): Date {
  const stopped = new Date(typeof result?.turnStoppedAt === "string" ? result.turnStoppedAt : Number.NaN), now = new Date();
  return stopped < now ? stopped : now;
}

export function requestedRunCancellation(result: Run["resultJson"], reason: string): RunCancellation {
  const queued = typeof result?.queuedCommentInterruptQueueId === "string";
  const actorType = result?.cancelledByActorType ?? result?.interruptedByActorType;
  const user = actorType === "user" || actorType === "board" || typeof result?.cancelledByUserId === "string";
  const agent = actorType === "agent";
  const actorId = result?.cancelledByUserId ?? result?.cancelledByAgentId ?? result?.interruptedByActorId;
  const source: CancellationSource = queued ? "queued_message" : user ? "operator" : "control_plane";
  return { source, expected: true, initiator: {
    type: user ? "user" : agent ? "agent" : "system",
    ...(typeof actorId === "string" ? { id: actorId } : {}),
  }, reason: reason.slice(0, 512), recordedAt: stopTime(result).toISOString() };
}

const LEGACY_CONTROLLER_LEASE_LOSS_CAUSES = ["renewal_rejected", "renewal_deadline", "renewal_error"] as const;
export type LegacyControllerLeaseLossCause = typeof LEGACY_CONTROLLER_LEASE_LOSS_CAUSES[number];
const controllerLeaseLossReason = (cause: LegacyControllerLeaseLossCause) => `Legacy controller lease lost (${cause})`;

/** The host aborted its own adapter after losing durable run ownership. */
export function controllerLeaseLossCancellation(cause: LegacyControllerLeaseLossCause): RunCancellation {
  return { source: "controller_lease", expected: false, initiator: { type: "system" },
    reason: controllerLeaseLossReason(cause), recordedAt: new Date().toISOString() };
}

/** Closed cause label for diagnostics; only the server-written reason matches. */
export function readControllerLeaseLossCause(cancellation: RunCancellation): LegacyControllerLeaseLossCause | null {
  if (cancellation.source !== "controller_lease") return null;
  return LEGACY_CONTROLLER_LEASE_LOSS_CAUSES.find(cause => cancellation.reason === controllerLeaseLossReason(cause)) ?? null;
}

/** Watchdog timings at the moment the lease was lost, in milliseconds. */
export interface LegacyControllerLeaseLossTiming {
  sinceRenewalMs: number;
  renewalPendingMs: number | null;
  deadlineLateMs: number | null;
  renewalCount: number;
}
/** Read-side record: a `null` timing is dropped, so every present timing is a number. */
export type LegacyControllerLeaseLoss = { cause: LegacyControllerLeaseLossCause }
  & Partial<Record<keyof LegacyControllerLeaseLossTiming, number>>;

const MAX_LEASE_LOSS_TIMING = 86_400_000;
const leaseLossTimingValue = (value: unknown) =>
  typeof value === "number" && Number.isFinite(value) && value >= 0
    ? Math.min(Math.round(value), MAX_LEASE_LOSS_TIMING) : undefined;

/** Closed cause and bounded counters only; unknown keys and values are dropped. */
export function readControllerLeaseLoss(value: unknown): LegacyControllerLeaseLoss | null {
  if (!value || typeof value !== "object") return null;
  const record = value as Record<string, unknown>;
  const cause = LEGACY_CONTROLLER_LEASE_LOSS_CAUSES.find(label => label === record.cause);
  if (!cause) return null;
  const loss: LegacyControllerLeaseLoss = { cause };
  for (const field of ["sinceRenewalMs", "renewalPendingMs", "deadlineLateMs", "renewalCount"] as const) {
    const timing = leaseLossTimingValue(record[field]);
    if (timing !== undefined) loss[field] = timing;
  }
  return loss;
}

/** A queue admission wait has no provider attempt to retry. Historical rows can
 * carry unknown cancellation provenance, so use the queue's original receipt. */
export function isQueuedDependencyWait(run: Pick<Run, "status" | "errorCode" | "resultJson"> & Partial<Pick<Run, "runtimeMode" | "startedAt">>): boolean {
  const source = run.resultJson?.timeoutSource;
  const queueReceipt = (source === "dependency_gate" && run.runtimeMode === "legacy") ||
    (source === "stale_queued_run_gate" && (run.runtimeMode === "legacy" || run.runtimeMode === "native"));
  // Preparation has a startedAt, even when the final gate never handed off
  // to a provider. Only that gate records this expected system wait.
  const cancellation = source === "dependency_handoff_gate" ? readRunCancellation(run.resultJson) : null;
  const handoffWait = cancellation?.source === "control_plane" && cancellation.expected && cancellation.initiator.type === "system";
  return run.status === "cancelled" && ((queueReceipt && run.startedAt === null) || handoffWait) &&
    run.errorCode === "issue_dependencies_blocked" && run.resultJson?.stopReason === run.errorCode &&
    run.resultJson?.timeoutFired !== true;
}

function objectValue(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

/** A demonstrated end to the run's provider work: a legacy execution receipt
 * or an audited native Stop acknowledgement that dispatched or fenced before a
 * provider turn. A bare no-op ack does not prove the work stopped. */
function hasConfirmedStopAcknowledgement(run: Run, result: Record<string, unknown>): boolean {
  if (objectValue(result.executionCancellation).state === "acknowledged") return true;
  const intent = objectValue(result.nativeCancellation);
  return intent.schema === "paperclip.native-cancellation.v1" && intent.scope === "run"
    && intent.reasonCode === "cancellation_run_only" && intent.dispatchState === "acknowledged"
    && (intent.dispatched === true || intent.beforeProviderTurn === true)
    && (run.id === undefined || intent.runId === run.id)
    && (run.companyId === undefined || intent.companyId === run.companyId)
    && (run.nativeIssueId === undefined || intent.issueId === run.nativeIssueId)
    && typeof intent.intentAuditId === "string" && intent.intentAuditId.length > 0
    && typeof intent.acknowledgementAuditId === "string" && intent.acknowledgementAuditId.length > 0;
}

/** Preserve recorded stop intent when adapter completion replaces resultJson. */
export function cancellationResultJson(run: Run, status: string, patch?: Run["resultJson"], errorCode?: string | null, error?: string | null): Run["resultJson"] {
  if (status !== "cancelled" && status !== "interrupted") return patch ?? run.resultJson;
  const result: Record<string, unknown> = { ...run.resultJson, ...patch };
  // A budget Stop committed while this Stop was in flight is authoritative on the
  // stored row, even when this writer read the run before the budget fence. Keep its
  // intent, and stamp its delivery receipt only with a confirmed Stop acknowledgement.
  if (status === "cancelled") {
    const intent = objectValue(objectValue(run.resultJson?.startupCancellation).budgetEnforcement);
    if (typeof intent.scopeType === "string" && intent.scopeType.length > 0) {
      const startup = objectValue(result.startupCancellation);
      // A queued or scheduled run that never started, with no native Stop intent,
      // has no provider work to stop: its terminal cancellation is the proof.
      const neverStarted = run.startedAt == null && (run.status === "queued" || run.status === "scheduled_retry")
        && !Object.hasOwn(result, "nativeCancellation");
      const confirmed = neverStarted || hasConfirmedStopAcknowledgement(run, result);
      const existingDeliveredAt = typeof intent.deliveredAt === "string" ? intent.deliveredAt
        : confirmed ? objectValue(startup.budgetEnforcement).deliveredAt : undefined;
      const deliveredAt = typeof existingDeliveredAt === "string" ? existingDeliveredAt
        : confirmed ? new Date().toISOString() : undefined;
      result.startupCancellation = { ...startup, budgetEnforcement: {
        ...intent, ...(deliveredAt ? { deliveredAt } : {}),
      } };
    }
  }
  const previous = readRunCancellation(run.resultJson);
  let cancellation = previous?.expected ? previous : readRunCancellation(patch) ?? previous;
  const code = errorCode ?? run.errorCode;
  if (!cancellation) {
    if (isQueuedDependencyWait({ ...run, status, errorCode: code, resultJson: result })) {
      cancellation = requestedRunCancellation(result, "Waiting for task dependencies to resolve");
    } else if (code === "server_shutdown_interrupted") {
      cancellation = { source: "shutdown", expected: true, initiator: { type: "system" },
        reason: "Server shutdown interrupted execution", recordedAt: new Date().toISOString() };
    } else if (result.cancelledByActorType || result.cancelledByUserId || result.interruptedByActorType || result.queuedCommentInterruptQueueId) {
      cancellation = requestedRunCancellation(result, error ?? run.error ?? "Execution stopped");
    } else {
      const source = code === "duplex_channel_lost" ? "transport" : result.status === "cancelled" ? "provider" : "unknown";
      const description = source === "provider" ? "Provider cancelled execution"
        : source === "transport" ? "Connection to the execution provider was lost"
        : "Execution stopped without a recorded cancellation request";
      const detail = error ?? run.error;
      cancellation = { source, expected: false, initiator: { type: source === "provider" ? "provider" : "system" },
        reason: (!detail || /^cancelled\.?$/i.test(detail) ? description : `${description}: ${detail}`).slice(0, 512),
        recordedAt: new Date().toISOString() };
    }
  }
  return { ...result, cancellation };
}

/** Eligibility only; admission still verifies process/lease shutdown and gates.
 * Historical ambiguous cancellations and outstanding tools stay held.
 */
export function canContinueCancelledRun(run: Run): boolean {
  const cancellation = readRunCancellation(run.resultJson);
  return run.status === "cancelled" && run.runtimeMode === "legacy" && Boolean(run.startedAt && run.finishedAt) &&
    cancellation?.expected === false && ["provider", "transport"].includes(cancellation.source) &&
    run.resultJson?.acpToolInventoryComplete === true && run.resultJson?.acpPendingToolCount === 0;
}

/** The user's recorded Stop or interrupt on a settled run. A stopped native
 * run whose runner was unreachable can settle as `failed` once its transport
 * fails closed; the user's Stop request still bounds which messages are new. */
export function recordedUserStop(run: Pick<Run, "status" | "resultJson">) {
  if (run.status !== "cancelled" && run.status !== "failed") return null;
  const cancellation = readRunCancellation(run.resultJson);
  return cancellation && cancellation.initiator.type === "user" &&
    ["operator", "queued_message"].includes(cancellation.source) ? cancellation : null;
}

/** A person's Stop on a run no executor ever claimed. Nothing ran, so the
 * Stop is confirmed with the same proof as a settled preparation; any other
 * cancellation keeps its recorded receipt. */
export function confirmNeverStartedUserStop(result: Record<string, unknown>, at: Date): Record<string, unknown> {
  const cancellation = readRunCancellation(result);
  const receipt = result.executionCancellation as Record<string, unknown> | undefined;
  if (cancellation?.source !== "operator" || cancellation.initiator.type !== "user" || !cancellation.expected
      || receipt?.state !== "requested") return result;
  return { ...result, executionCancellation: { ...receipt, state: "acknowledged", proof: "preparation_settled",
    acknowledgedAt: at.toISOString() } };
}

/** Proofs that a legacy Stop settled before or without provider work: the fork's settled
 * preparation, and upstream's acknowledgement of a run cancelled before it started. */
const LEGACY_USER_STOP_PROOFS = new Set(["preparation_settled", "cancelled_before_start"]);

/** Presentation of a settled operator Stop; this does not grant replay authority. */
export function isAcknowledgedLegacyUserStop(run: Pick<Run, "status" | "resultJson"> & Partial<Pick<Run, "runtimeMode" | "finishedAt">>): boolean {
  const cancellation = recordedUserStop(run);
  const receipt = run.resultJson?.executionCancellation as Record<string, unknown> | undefined;
  return run.status === "cancelled" && run.runtimeMode === "legacy" && Boolean(run.finishedAt)
    && cancellation?.source === "operator" && cancellation.expected
    && receipt?.state === "acknowledged" && typeof receipt.proof === "string" && LEGACY_USER_STOP_PROOFS.has(receipt.proof);
}

/** The same bounded Stop evidence from already-extracted `cancellation` and `executionCancellation` fields. */
export function runStopPresentationFieldsJson(cancellation: SQLWrapper, executionCancellation: SQLWrapper) {
  return sql<Record<string, unknown>>`jsonb_build_object(
    'cancellation', jsonb_build_object(
      'source', left(${cancellation}->>'source', 32),
      'expected', ${cancellation}->'expected',
      'initiator', jsonb_build_object('type', left(${cancellation}->'initiator'->>'type', 32)),
      'reason', left(${cancellation}->>'reason', 512),
      'recordedAt', left(${cancellation}->>'recordedAt', 64)),
    'executionCancellation', jsonb_build_object(
      'state', left(${executionCancellation}->>'state', 32),
      'proof', left(${executionCancellation}->>'proof', 64)))`;
}

/** The same bounded Stop evidence for both task-page projections. */
export function runStopPresentationJson(result: SQLWrapper) {
  return runStopPresentationFieldsJson(sql`${result}->'cancellation'`, sql`${result}->'executionCancellation'`);
}

/** When a user's Stop or interrupt took effect for message ordering. A native
 * run finishes only after its provider stop and workspace save settle, which
 * can take many seconds. A message written after the Stop request is a new
 * direction even when that settlement finished later, so compare against the
 * recorded request rather than `finishedAt`. Other cancellations keep
 * `finishedAt`. */
export function userStopBoundaryAt(run: Pick<Run, "status" | "finishedAt" | "resultJson">): Date | null {
  if (!run.finishedAt) return null;
  const cancellation = recordedUserStop(run);
  if (!cancellation) return run.finishedAt;
  const requestedAt = new Date(cancellation.recordedAt);
  return Number.isFinite(requestedAt.getTime()) && requestedAt < run.finishedAt ? requestedAt : run.finishedAt;
}

export function isUnexpectedRunCancellation(run: Run): boolean {
  const bootstrap = run.resultJson?.executionRecovery as Record<string, unknown> | undefined;
  return run.status === "cancelled" && Boolean(run.startedAt) &&
    !(bootstrap?.kind === "bootstrap" && bootstrap.providerWorkStarted === false) &&
    readRunCancellation(run.resultJson)?.expected !== true;
}
