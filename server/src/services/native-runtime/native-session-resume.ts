import { createHash, randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { logger } from "../../middleware/logger.js";
import { readNativeStartupCleanup } from "./native-startup-cleanup-marker.js";
import { OWN_PROCESS_START_EVENT_TYPES } from "../native-process-start-events.js";
import { and, desc, eq, exists, inArray, isNotNull, ne, not, notInArray, or, sql } from "drizzle-orm";
import {
  environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunnerCheckpoints, nativeRunResults, type Db,
} from "@paperclipai/db";
import type {
  NativeExecutionInput,
  PersistedNativeSession,
} from "../../vendor/paperclip-runner/index.js";
import { canonicalNativeRuntimeContextDigest, parseNativeExecutionInput, type NativeRuntimeContextSnapshot } from "../../vendor/paperclip-runner/index.js";
import { hasBoundRemoteStopReceipt } from "../remote-execution-termination.js";
import { hasNativeExecutionStartEvidence } from "./native-execution-start-evidence.js";
import { RUNNER_REVISION_MISMATCH_CODE } from "../runner-revision-mismatch.js";
import { NATIVE_PRE_DISPATCH_FAILURE_CODE } from "../heartbeat/run-failure-cause.js";
import { WORKSPACE_PROVIDER_FAILED_CODE, WORKSPACE_STORAGE_RETRY_CODES } from "../workspace-provider-failure.js";

export type NativeToolExecutionTargetKind = "local" | "remote";

/** TEST build only (smarty-dev#4605): no user text, paths or secrets, even on malformed inputs. */
export function warnNativeCheckpointNotAccepted(
  check: string, runId: string | undefined, priorNativeSessionId: string | null | undefined,
  expected: unknown, found: unknown,
): void {
  try {
    if (!priorNativeSessionId) return;
    const value = (raw: unknown): string => {
      if (raw === undefined) return "missing";
      if (raw === null) return "null";
      if (typeof raw === "boolean") return String(raw);
      if (typeof raw === "string" && (/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(raw) ||
        ["present", "missing", "unknown", "parseable", "invalid", "unavailable", "terminal", "native", "accepted", "rejected", "string", "undefined", "object"].includes(raw))) return raw;
      if (typeof raw === "string" && /^sha256:[a-f0-9]{64}$/i.test(raw)) return `${raw.slice(0, 23)}:len:${raw.length}`;
      const text = typeof raw === "string" ? raw : JSON.stringify(raw);
      return `sha256:${createHash("sha256").update(text ?? "undefined").digest("hex").slice(0, 16)}:len:${text?.length ?? 0}`;
    };
    const fields = { check, runId: value(runId), priorNativeSessionId: value(priorNativeSessionId), expected: value(expected), found: value(found) };
    // TEST build only (smarty-dev#4605).
    logger.warn(fields, `native_checkpoint_not_accepted [check=${fields.check} runId=${fields.runId} priorNativeSessionId=${fields.priorNativeSessionId} expected=${fields.expected} found=${fields.found}]`);
  } catch { /* measuring only */ }
}

/** Fence live ACPX owners when shared runtime semantics change, even if the
 * underlying native executable/profile did not change. Undefined preserves
 * the existing configuration digest for other provider transports.
 */
export function nativeRuntimeContractForProvider(
  provider: NativeExecutionInput["provider"],
): string | undefined {
  return provider.kind === "acpx" ? "paperclip.acpx-runtime-contract.v1" : undefined;
}

/**
 * Persisted provider threads retain their dynamic-tool declarations. This
 * fingerprint is part of checkpoint compatibility and must change whenever
 * the server-authorized native tool definitions or advertisement policy
 * changes. The execution target remains part of compatibility because local and
 * remote files use different server-bound readers.
 */
export function nativeToolContractFingerprintForTarget(
  executionTargetKind: NativeToolExecutionTargetKind,
  providerKind?: NativeExecutionInput["provider"]["kind"],
): string {
  return `sha256:${createHash("sha256")
    .update(
      JSON.stringify({
        schema: "paperclip.native-tool-contract.v20",
        executionTargetKind,
        advertisementPolicy: {
          // Direct provider threads retain declarations from thread/start.
          // Keep this explicit so changing a tool from conditional to stable
          // advertisement rotates checkpoints even when its schema is unchanged.
          readCurrentWakeComments: "always_advertised_binding_gated.v2",
          historicalChatAttachments:
            "always_advertised_conversation_binding_gated.v1",
          registerDeliverable: "verified_local_or_remote_workspace.v2",
          // Advertised only to Codex runs admitted on an OpenAI API-key
          // connection; the key stays in the server.
          generateImage: "codex_openai_api_key_connection_server_key.v1",
          readChatAttachment: "always_advertised_run_scope_local_staging.v2",
          structuredHumanInput:
            "always_advertised_run_issue_agent_binding_gated_current_task_description.v2",
          semanticCompletion: "finish_accessible_deliverable_evidence.v4",
          ...(providerKind === "opencode"
            ? { opencodeAssignedMcpTools: "server_gateway_prp_on_demand_exact_names.v2" }
            : {}),
          connectorTools: "assigned_resources_and_pinned_skill_bundle.v1",
          chatTaskTools: "durable_task_binding_and_accepted_origin.v1",
          githubResponses: "bound_working_comment_progress_and_final.v1",
          githubInstructionSkills: "trusted_configuration_native_selection.v1",
          assignedMcpTools: "codex_server_gateway_prp_relay.v1",
        },
        tools: [
          { name: "register_deliverable", version: 2 },
          { name: "generate_image", semanticContract: "paperclip.server-openai-image-generation.v1", version: 1 },
          {
            name: "read_current_wake_comments",
            semanticContract: "paperclip.server-current-wake-comments.v1",
            version: 1,
          },
          {
            name: "list_chat_attachments",
            semanticContract: "paperclip.server-chat-attachment-reuse.v1",
            version: 1,
          },
          {
            name: "reuse_chat_attachment",
            semanticContract: "paperclip.server-chat-attachment-reuse.v1",
            version: 1,
          },
          {
            name: "read_chat_attachment",
            semanticContract: "paperclip.server-chat-attachment-read.v1",
            version: 1,
          },
          { name: "request_human_input", version: 1 },
        ],
      }),
    )
    .digest("hex")}`;
}

/** Default local-target fingerprint retained for callers and test fixtures. */
export const NATIVE_TOOL_CONTRACT_FINGERPRINT =
  nativeToolContractFingerprintForTarget("local");

/** The runner proved that this run's saved provider session cannot be
 * restored by the current runner build. Its checkpoint is not resumable. */
export const NATIVE_PROVIDER_STATE_INCOMPATIBLE = "native_provider_state_incompatible";
/** The provider ended this run's session with a failed terminal. */
const NATIVE_PROVIDER_TERMINAL_FAILED = "native_provider_terminal_failed";

/** A stopped run that says its own session can never be loaded again: ONE list for the selector (such a run is a barrier, never skipped), the builder (it refuses to
 * resume such a run) and the keep rule (retry-keeps-session.ts). */
export const SESSION_CANNOT_CONTINUE_CODES: ReadonlySet<string> = new Set(["native_provider_state_incompatible", "native_provider_side_effect_pending",
  "native_session_cleanup_quarantined",
  // A typed stale-backup refusal (the executor records it as a replay conflict): the saved session was refused, board reconciliation may still deliver it.
  "native_event_replay_conflict",
  // A typed refusal of the exact resume (NATIVE_CHECKPOINT_RESUME_REFUSED): the saved session was refused.
  "native_checkpoint_resume_refused",
  // A typed admission refusal (account binding mismatch, session state unavailable): the saved session was refused by the runner.
  "runner_task_admission_rejected",
  // A typed session.open rejection that requires action (authentication, permission, invalid request): the provider refused to start a session; it needs a fresh one.
  "native_provider_startup_rejected",
  // The provider closed the session: the executor classifies it as needing a fresh one (native-session-executor.ts NATIVE_PROVIDER_SESSION_CLOSED).
  "native_provider_session_closed",
  // The provider process exited (its own code, recorded as the run's failure when nothing else classified it).
  "provider_process_exited", "provider_exited"]);

/** POSITIVE evidence that a provider-terminal run lost its box, not its session. All TYPED, none read from text:
 *  - the failure's own provider code (failureDetail.originalFailureCode, saved by the executor from the error) is `notification_transport_failed`: the notification stream
 *    broke under the run, the PROVIDER never reported its session ended (a provider-reported end carries the provider's own code);
 *  - the coordinator's recoveryMode is `exact_checkpoint_resume` (the executor's own verdict that the saved checkpoint is exactly resumable);
 *  - every remote lease of the run carries the bound stop receipt Paperclip wrote (`hasBoundRemoteStopReceipt`) confirmed no later than the follow-up's creation (the lease
 *    STATUS column lags the receipt and is not read; the receipt has no stop reason and may follow the failure by seconds, so its order against the failure is not used);
 *  - a Pi provider session was established (the exact-resume verdict above already excludes a recorded failed run terminal);
 *  - no provider-ended evidence on the run (nativeRunProviderEnded).
 * ONE predicate: the builder (rebindNativeSessionCheckpoint) and the keep rule both call it, on a run read through `withLostBoxEvidence`. Known gap: a follow-up created
 * BEFORE the receipt lands starts a new session. */
export const NATIVE_TRANSPORT_LOSS_CODE = "notification_transport_failed";
export function nativeRunLostItsBox(run: { errorCode?: string | null; lostBoxEvidence?: boolean; runnerProfileJson: unknown }): boolean {
  if (run.errorCode !== NATIVE_PROVIDER_TERMINAL_FAILED || run.lostBoxEvidence !== true) return false;
  const checkpoint = record(record(run.runnerProfileJson).sessionCheckpoint);
  // No failed run terminal is read here: the coordinator's exact_checkpoint_resume verdict above is the executor's own computation and already requires that
  // (native-session-executor.ts nativeProviderRecoveryEvidence), so the stored terminal state is never re-read by this predicate.
  return checkpoint.driverKind === "pi_rpc" && typeof checkpoint.providerSessionId === "string" && checkpoint.providerSessionId.length > 0;
}

/** PROVIDER-ENDED evidence on a run, whatever its outer failure code: the provider exited (a harness diagnostic naming provider_process_exited / provider_exited) or reported
 * its session failed with a cause of its own (a session.failed that is not the facade's own notification_transport_failed: the Codex-compatible facade emits that event itself
 * when the stream breaks, and it is the lost box's own event, not the provider's). A run with this evidence is not kept, however the failure later surfaced
 * (a transport loss, a runner exit) and whatever stop receipt teardown wrote. */
export async function nativeRunProviderEnded(db: Pick<Db, "select">, run: { id: string; companyId: string }): Promise<boolean> {
  // The TYPED code of the event (never the serialized text: a provider's message may mention another code): a session.failed carries it under error.code or at the top
  // level, a diagnostic at the top level or under the wrapped runner event.
  const failedCode = sql`coalesce(${heartbeatRunEvents.payload}#>>'{error,code}', ${heartbeatRunEvents.payload}->>'code', ${heartbeatRunEvents.payload}#>>'{prpEvent,payload,error,code}', ${heartbeatRunEvents.payload}#>>'{prpEvent,payload,code}', '')`;
  const diagnosticCode = sql`coalesce(${heartbeatRunEvents.payload}->>'code', ${heartbeatRunEvents.payload}#>>'{prpEvent,payload,code}', '')`;
  const [ended] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, run.companyId),
    eq(heartbeatRunEvents.runId, run.id), or(
      and(eq(heartbeatRunEvents.eventType, "session.failed"), sql`${failedCode} <> ${NATIVE_TRANSPORT_LOSS_CODE}`),
      and(eq(heartbeatRunEvents.eventType, "harness.diagnostic"), sql`${diagnosticCode} in ('provider_process_exited', 'provider_exited')`)))).limit(1);
  return Boolean(ended);
}

/** The selector's read is narrow (a pinned projection), so the one run the builder will judge gets its extra evidence read here, for that run only: provider-ended evidence
 * (any failure code) and, for a provider-terminal run, the lost-box evidence. Only a run that carries the keep rule's own stamp is shown it (the rule already said yes: Pi,
 * no chat unless a person's own release, every veto passed): ordinary selection never reuses a provider-terminal run and reads nothing here. */
export async function withLostBoxEvidence<T extends { id: string; companyId: string; errorCode?: string | null }>(db: Pick<Db, "select">, run: T | null,
  followUpCreatedAt: Date, options: { keptSession: boolean }): Promise<(T & { lostBoxEvidence?: boolean; providerEnded?: boolean }) | null> {
  if (!run || !options.keptSession) return run;
  const providerEnded = await nativeRunProviderEnded(db, run);
  if (providerEnded || run.errorCode !== NATIVE_PROVIDER_TERMINAL_FAILED) return { ...run, providerEnded, lostBoxEvidence: false };
  const [coordinator] = await db.select({ originalFailureCode: sql<string | null>`${nativeRunFinalizations.failureDetail}->>'originalFailureCode'`,
    recoveryMode: sql<string | null>`${nativeRunFinalizations.failureDetail}->>'recoveryMode'` }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id))).limit(1);
  if (coordinator?.originalFailureCode !== NATIVE_TRANSPORT_LOSS_CODE || coordinator.recoveryMode !== "exact_checkpoint_resume") return { ...run, providerEnded, lostBoxEvidence: false };
  const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, run.companyId), eq(environmentLeases.heartbeatRunId, run.id)));
  const remote = leases.filter(lease => lease.provider !== "local");
  const confirmed = (lease: typeof leases[number]) => {
    const at = Date.parse(String(record(record(lease.metadata).remoteExecutionTermination).confirmedAt));
    return hasBoundRemoteStopReceipt(lease) && Number.isFinite(at) && at <= followUpCreatedAt.getTime();
  };
  return { ...run, providerEnded, lostBoxEvidence: remote.length > 0 && remote.every(confirmed) };
}

/** The builder's own run-level refusals, as one question (rebindNativeSessionCheckpoint answers it with the same tests, in the same order): a provider session that
 * cannot be restored, an unsettled call, a failed provider terminal that did not lose its box, or provider state that was never saved. The keep rule asks it of the run
 * whose checkpoint a resume would load. */
export function nativeRunBlocksResume(run: { errorCode?: string | null; lostBoxEvidence?: boolean; providerEnded?: boolean; runnerProfileJson: unknown }): boolean {
  return run.providerEnded === true || run.errorCode === NATIVE_PROVIDER_STATE_INCOMPATIBLE || run.errorCode === NATIVE_PROVIDER_SIDE_EFFECT_PENDING
    || run.errorCode === NATIVE_PROVIDER_TERMINAL_FAILED && !nativeRunLostItsBox(run)
    || isNativeProviderStateUnsaved(run.runnerProfileJson);
}
/**
 * `runnerProfileJson` key on a run whose result was accepted but whose
 * provider state backup was not saved. Its per-turn sandbox is released after
 * the run, so that backup was the only copy of the provider session. The next
 * run on the session starts a fresh provider session instead of resuming.
 * Records without the key, including every record written before it existed,
 * keep the ordinary resume path.
 */
export const NATIVE_PROVIDER_STATE_UNSAVED_KEY = "nativeProviderStateUnsaved";

export function isNativeProviderStateUnsaved(profile: unknown): boolean {
  return record(record(profile)[NATIVE_PROVIDER_STATE_UNSAVED_KEY]).code === NATIVE_PROVIDER_STATE_INCOMPATIBLE;
}
/** The provider process crashed on a signal while it resumed the saved
 * session. The saved session was not replaced: the next run resumes it. A
 * second crash in a row on the same session allows replacement. */
export const NATIVE_PROVIDER_PROCESS_CRASHED = "native_provider_process_crashed";
/** The saved session owned a side-effecting call without a delivered result.
 * Recovery requires an explicit reconciliation of that action. */
export const NATIVE_PROVIDER_SIDE_EFFECT_PENDING = "native_provider_side_effect_pending";

function record(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

export function isNativeSessionId(value: unknown): value is string {
  return (
    typeof value === "string" &&
    /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(
      value,
    )
  );
}

const LEGACY_RETRY_SOURCE_TERMINAL_STATUSES = new Set([
  "succeeded",
  "interrupted",
  "failed",
  "cancelled",
  "timed_out",
]);

export type NativeSessionBootstrapState = {
  processPid: number | null;
  processGroupId: number | null;
  processStartedAt: Date | null;
  runnerProfileJson: unknown;
};

export function isUnusedNativeSessionBootstrap(
  run: NativeSessionBootstrapState,
  hasProviderEvents: boolean,
): boolean {
  return (
    run.processPid === null &&
    run.processGroupId === null &&
    run.processStartedAt === null &&
    record(run.runnerProfileJson).sessionCheckpoint == null &&
    !hasProviderEvents
  );
}

/** Newest-first rows for one exact task/session; never skip provider progress. */
export function selectNativeSessionResumeRun<
  T extends NativeSessionBootstrapState & {
    id: string;
    companyId: string;
    agentId: string;
    nativeIssueId: string | null;
    nativeSessionId: string | null;
    runtimeMode: string | null;
    status: string;
    createdAt: Date;
  },
>(input: {
  runs: readonly T[];
  companyId: string;
  agentId: string;
  issueId: string;
  normalizedSessionId: string;
  currentRunId: string;
  beforeCreatedAt: Date;
  providerEvidenceRunIds: ReadonlySet<string>;
}): T | null {
  for (const run of input.runs) {
    if (
      run.id === input.currentRunId ||
      run.companyId !== input.companyId ||
      run.agentId !== input.agentId ||
      run.nativeIssueId !== input.issueId ||
      run.nativeSessionId !== input.normalizedSessionId
    )
      continue;
    if (
      run.runtimeMode !== "native" ||
      !LEGACY_RETRY_SOURCE_TERMINAL_STATUSES.has(run.status)
    ) {
      // TEST build only (smarty-dev#4605).
      try {
        warnNativeCheckpointNotAccepted(run.runtimeMode !== "native" ? "resume_barrier_runtime_mode" : "resume_barrier_status",
          input.currentRunId, input.normalizedSessionId, run.runtimeMode !== "native" ? "native" : "terminal",
          run.runtimeMode !== "native" ? run.runtimeMode : run.status);
      } catch { /* measuring only */ }
      return null;
    }
    // Even an incompatible checkpoint is a progress barrier. The caller must
    // reject it or start a fresh session, not fall back to an older checkpoint.
    if (record(run.runnerProfileJson).sessionCheckpoint != null) {
      // TEST build only (smarty-dev#4605).
      try {
        if (run.createdAt > input.beforeCreatedAt) {
          warnNativeCheckpointNotAccepted("resume_barrier_creation_cutoff", input.currentRunId, input.normalizedSessionId,
            input.beforeCreatedAt.getTime(), run.createdAt.getTime());
        }
      } catch { /* measuring only */ }
      return run.createdAt > input.beforeCreatedAt ? null : run;
    }
    if (
      !isUnusedNativeSessionBootstrap(
        run,
        input.providerEvidenceRunIds.has(run.id),
      )
    ) {
      // TEST build only (smarty-dev#4605).
      try {
        warnNativeCheckpointNotAccepted("newest_progress_barrier_checkpoint", input.currentRunId, input.normalizedSessionId, "present", "missing");
      } catch { /* measuring only */ }
      return null;
    }
  }
  // TEST build only (smarty-dev#4605).
  try {
    warnNativeCheckpointNotAccepted("resume_candidates_exhausted", input.currentRunId, input.normalizedSessionId, "present", "missing");
  } catch { /* measuring only */ }
  return null;
}

export const NATIVE_SESSION_PROVIDER_EVENT_TYPES = [
  "harness.ready",
  "session.started",
  "session.resumed",
  "session.updated",
  "turn.started",
  "provider.event",
  "provider.rpc_result",
];

export async function nativeSessionProviderEvidence(
  db: Pick<Db, "select">,
  runIds: string[],
): Promise<Set<string>> {
  if (!runIds.length) return new Set();
  const rows = await db
    .select({ runId: heartbeatRunEvents.runId })
    .from(heartbeatRunEvents)
    .where(
      and(
        inArray(heartbeatRunEvents.runId, runIds),
        inArray(heartbeatRunEvents.eventType, NATIVE_SESSION_PROVIDER_EVENT_TYPES),
      ),
    )
    .groupBy(heartbeatRunEvents.runId);
  return new Set(rows.map((row) => row.runId));
}

type NativeSessionResumeSelection = {
  companyId: string;
  agentId: string;
  issueId: string;
  normalizedSessionId: string;
  currentRunId?: string;
  beforeCreatedAt: Date;
  /** Recovery discovery must retain an ineligible newest progress barrier. */
  includeProgressBarrier?: boolean;
  /** Search strictly older than this run (by created_at, id), as the keep rule asks for the run before a stopped follow-up. */
  olderThanRunId?: string;
};

const NATIVE_RESUME_CANDIDATE_WINDOW = 32;
/** Unstarted follow-ups skipped on the way to their source. */
const NATIVE_RESUME_SKIP_LIMIT = 256;
const INHERITED_CHECKPOINT_SOURCE_FIELDS = ["backendKind", "driverKind", "sessionId", "providerSessionId"] as const;

export async function findNativeSessionResumeRun(db: Db, input: NativeSessionResumeSelection) {
  if (!isNativeSessionId(input.normalizedSessionId)) {
    // TEST build only (smarty-dev#4605).
    try {
      warnNativeCheckpointNotAccepted("resume_session_id_valid", input.currentRunId, input.normalizedSessionId, true, false);
    } catch { /* measuring only */ }
    return null;
  }
  const barrier = await selectNativeSessionResumeBarrier(db, input, []);
  // A failed follow-up may have started a process/controller without a turn.
  // Select its inherited source only when every skipped run has no own
  // checkpoint, result or provider progress and inherited that exact session.
  const skipped: NonNullable<typeof barrier>[] = [];
  let selected = barrier;
  while (selected && skipped.length < NATIVE_RESUME_CANDIDATE_WINDOW &&
      await isUnstartedInheritedFollowUp(db, input, selected)) {
    skipped.push(selected);
    selected = await selectNativeSessionResumeBarrier(db, input, skipped.map(run => run.id));
  }
  if (!skipped.length) return selected;
  const source = record(selected?.runnerProfileJson.sessionCheckpoint);
  const inherited = selected !== null && typeof source.sessionId === "string" && skipped.every(run => {
    const checkpoint = record(run.runnerProfileJson.sessionCheckpoint);
    return INHERITED_CHECKPOINT_SOURCE_FIELDS.every(field => checkpoint[field] === source[field]) &&
      // A staged follower may inherit a non-null committed cursor. It is not
      // new progress, but it must still be the exact source cursor.
      (checkpoint.cursor == null || isDeepStrictEqual(checkpoint.cursor, source.cursor));
  });
  return inherited ? selected : barrier;
}

export async function findNativeSessionResumeRunForKeep(db: Db, input: NativeSessionResumeSelection) {
  if (!isNativeSessionId(input.normalizedSessionId)) {
    // TEST build only.
    try {
      warnNativeCheckpointNotAccepted("resume_session_id_valid", input.currentRunId, input.normalizedSessionId, true, false);
    } catch { /* measuring only */ }
    return null;
  }
  const barrier = await selectNativeSessionResumeBarrierForKeep(db, input, input.olderThanRunId ?? null);
  // A failed follow-up may have started a process/controller without a turn.
  // Select its inherited source only when every skipped run has no own
  // checkpoint, result or provider progress and inherited that exact session.
  // The search goes on strictly older than the last skipped run, so a long run of such
  // follow-ups does not hide the source behind them (the 32-run window is taken anew from each skipped run).
  const skipped: NonNullable<typeof barrier>[] = [];
  let selected = barrier;
  while (selected && skipped.length < NATIVE_RESUME_SKIP_LIMIT &&
      await isUnstartedInheritedFollowUpForKeep(db, input, selected)) {
    skipped.push(selected);
    selected = await selectNativeSessionResumeBarrierForKeep(db, input, selected.id);
  }
  // A search that ran out of its bound is not a proof that the source was found: a keep declines (ordinary selection, O2's function above, returns the newest barrier).
  if (selected && skipped.length >= NATIVE_RESUME_SKIP_LIMIT && await isUnstartedInheritedFollowUpForKeep(db, input, selected)) return null;
  if (!skipped.length) return selected;
  // Nothing selectable behind the skipped follow-ups, but a barrier may still lie there (a refusal without a checkpoint, a run the projection filters out): the search stops
  // there and starts a new session; it never falls back to the newest follower's rebindable copy of the session the barrier refused.
  if (selected === null && !input.includeProgressBarrier
      && await selectNativeSessionResumeBarrierForKeep(db, { ...input, includeProgressBarrier: true }, skipped[skipped.length - 1]!.id) !== null) return null;
  const source = record(selected?.runnerProfileJson.sessionCheckpoint);
  const inherited = selected !== null && typeof source.sessionId === "string" && skipped.every(run => {
    const checkpoint = record(run.runnerProfileJson.sessionCheckpoint);
    return INHERITED_CHECKPOINT_SOURCE_FIELDS.every(field => checkpoint[field] === source[field]) &&
      // A staged follower may inherit a non-null committed cursor. It is not
      // new progress, but it must still be the exact source cursor.
      (checkpoint.cursor == null || isDeepStrictEqual(checkpoint.cursor, source.cursor));
  });
  return inherited ? selected : barrier;
}

const PRE_TURN_UNSTARTED_FAILURE_CODES = new Set<string>([
  RUNNER_REVISION_MISMATCH_CODE,
  NATIVE_PRE_DISPATCH_FAILURE_CODE,
  WORKSPACE_PROVIDER_FAILED_CODE,
  ...WORKSPACE_STORAGE_RETRY_CODES,
]);

/** Ordinary inherited followers can start a process/controller without a turn. */
async function isUnstartedInheritedFollowUp(
  db: Db,
  input: NativeSessionResumeSelection,
  run: { id: string; runtimeMode: string | null; status: string; errorCode: string | null;
    runnerProfileJson: { sessionCheckpoint: unknown; nativeControllerRecovery: unknown } },
): Promise<boolean> {
  const checkpoint = record(run.runnerProfileJson.sessionCheckpoint);
  const identity = record(checkpoint.identity);
  if (run.runtimeMode !== "native" || !["failed", "cancelled"].includes(run.status) ||
      run.errorCode === NATIVE_PROVIDER_TERMINAL_FAILED ||
      record(run.runnerProfileJson.nativeControllerRecovery).schema === "paperclip.native-controller-recovery.v1" ||
      identity.sessionId !== input.normalizedSessionId || typeof identity.runId !== "string" ||
      checkpoint.activeTurnId != null || (Array.isArray(checkpoint.pendingRuntimeRequests) && checkpoint.pendingRuntimeRequests.length > 0)) return false;
  return nativeRunHasNoProviderWork(db, input, run.id, { allowDispatchHandoff: true, allowProcessStartup: true });
}

/** Ordinary inherited followers can start a process/controller without a turn. */
async function isUnstartedInheritedFollowUpForKeep(
  db: Db,
  input: NativeSessionResumeSelection,
  run: { id: string; runtimeMode: string | null; status: string; errorCode: string | null;
    runnerProfileJson: { sessionCheckpoint: unknown; nativeControllerRecovery: unknown } },
): Promise<boolean> {
  const checkpoint = record(run.runnerProfileJson.sessionCheckpoint);
  const identity = record(checkpoint.identity);
  if (run.runtimeMode !== "native" || !["failed", "cancelled"].includes(run.status) ||
      run.errorCode === NATIVE_PROVIDER_TERMINAL_FAILED ||
      // A run that ended its session's use is a barrier, never skipped: ordinary selection, controller recovery and the keep rule all stop at it.
      SESSION_CANNOT_CONTINUE_CODES.has(run.errorCode ?? "") ||
      record(run.runnerProfileJson.nativeControllerRecovery).schema === "paperclip.native-controller-recovery.v1" ||
      identity.sessionId !== input.normalizedSessionId || typeof identity.runId !== "string" ||
      checkpoint.activeTurnId != null || (Array.isArray(checkpoint.pendingRuntimeRequests) && checkpoint.pendingRuntimeRequests.length > 0)) return false;
  return nativeRunHasNoProviderWork(db, input, run.id, { allowDispatchHandoff: true, allowProcessStartup: true });
}

/** Shared negative-work proof for inherited-source selection and the preparation
 * owner's Stop settlement. A cancellation label or lease release alone is not proof.
 * Only source selection may allow dispatch/process/controller startup; Stop must
 * still prove no handoff or process/controller ownership. Neither may skip a turn. */
export async function nativeRunHasNoProviderWork(db: Db,
  input: Pick<NativeSessionResumeSelection, "companyId" | "agentId" | "issueId">, runId: string,
  options: { allowDispatchHandoff?: boolean; allowProcessStartup?: boolean } = {}): Promise<boolean> {
  const [evidence] = await db.select({
    processPid: heartbeatRuns.processPid, processGroupId: heartbeatRuns.processGroupId,
    processStartedAt: heartbeatRuns.processStartedAt, profile: heartbeatRuns.runnerProfileJson,
    dispatchHandedOffAt: sql<unknown>`${heartbeatRuns.usageJson}#>'{budgetDispatch,handedOffAt}'`,
    executionRecovery: sql<unknown>`${heartbeatRuns.resultJson}->'executionRecovery'`,
    startupCleanup: sql<unknown>`${heartbeatRuns.resultJson}->'nativeStartupCleanup'`,
    ...(options.allowProcessStartup && {
      status: heartbeatRuns.status,
      personStop: sql<boolean | null>`${heartbeatRuns.resultJson}->>'cancelledByActorType' = 'user' or
        (${heartbeatRuns.resultJson}#>>'{cancellation,source}' = 'operator' and ${heartbeatRuns.resultJson}#>>'{cancellation,initiator,type}' = 'user')`,
    }),
    sessionIdAfter: heartbeatRuns.sessionIdAfter,
    errorCode: heartbeatRuns.errorCode,
    phase: nativeRunFinalizations.phase,
    failureCode: nativeRunFinalizations.failureCode,
    resultId: nativeRunFinalizations.resultId,
    leaseOwner: nativeRunFinalizations.leaseOwner,
    controllerPid: nativeRunFinalizations.controllerPid,
    processStart: sql<boolean>`exists (select 1 from ${heartbeatRunEvents}
      where ${heartbeatRunEvents.companyId} = ${heartbeatRuns.companyId} and ${heartbeatRunEvents.runId} = ${heartbeatRuns.id}
        and ${heartbeatRunEvents.eventType} in (${sql.join(OWN_PROCESS_START_EVENT_TYPES.map(type => sql`${type}`), sql`, `)}))`,
    committedTurn: sql<boolean>`exists (select 1 from ${heartbeatRunEvents}
      where ${heartbeatRunEvents.companyId} = ${heartbeatRuns.companyId} and ${heartbeatRunEvents.runId} = ${heartbeatRuns.id}
        and (${heartbeatRunEvents.eventType} in ('turn.started', 'turn.completed') or ${heartbeatRunEvents.eventType} like 'item.%'))`,
    controllerCheckpoint: sql<boolean>`exists (select 1 from ${nativeRunnerCheckpoints}
      where ${nativeRunnerCheckpoints.companyId} = ${heartbeatRuns.companyId} and ${nativeRunnerCheckpoints.runId} = ${heartbeatRuns.id})`,
    result: sql<boolean>`exists (select 1 from ${nativeRunResults}
      where ${nativeRunResults.companyId} = ${heartbeatRuns.companyId} and ${nativeRunResults.runId} = ${heartbeatRuns.id})`,
  }).from(heartbeatRuns).leftJoin(nativeRunFinalizations, and(
    eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId),
    eq(nativeRunFinalizations.issueId, input.issueId),
  )).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.agentId, input.agentId),
    sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${input.issueId}`));
  // Stop before dispatch may have no coordinator and no executionRecovery
  // record at all. Absence of actual work, not the failure label, is the proof.
  const recovery = record(evidence?.executionRecovery);
  const checkpoint = record(evidence?.profile?.sessionCheckpoint);
  if (!evidence || evidence.sessionIdAfter !== null || checkpoint.terminal != null ||
      evidence.errorCode === NATIVE_PROVIDER_TERMINAL_FAILED || evidence.failureCode === NATIVE_PROVIDER_TERMINAL_FAILED) return false;
  if (options.allowProcessStartup) {
    const identity = record(checkpoint.identity);
    const hasCleanup = evidence.startupCleanup != null;
    const startup = readNativeStartupCleanup({ id: runId, companyId: input.companyId, agentId: input.agentId,
      resultJson: { nativeStartupCleanup: evidence.startupCleanup } });
    if (hasCleanup && (startup?.state !== "complete" || evidence.phase !== "terminal_failure" || evidence.leaseOwner !== null)) return false;

    // With no startup-cleanup record, require the full checkpoint binding. With one, its
    // receipt decides whether the narrower settled-timeout binding can be used.
    const ordinary = !hasCleanup || (evidence.status === "cancelled" && evidence.personStop === true);
    if (!(["companyId", "agentId", "issueId"] as const).every(key =>
      identity[key] === input[key] || (!ordinary && identity[key] === undefined))) return false;
    // Only a settled timeout can use a checkpoint bound by run and session alone.
    if (!ordinary && (evidence.status !== "cancelled" || startup?.beforeProviderWork !== true ||
        identity.runId !== runId || checkpoint.cursor !== null || evidence.profile?.nativeControllerRecovery != null ||
        evidence.processPid !== null || evidence.processGroupId !== null || evidence.processStartedAt !== null)) return false;
  }
  const noProviderWork = (options.allowProcessStartup || (evidence.processPid === null && evidence.processGroupId === null &&
    evidence.processStartedAt === null && evidence.leaseOwner === null && evidence.controllerPid === null && !evidence.processStart)) &&
    (options.allowDispatchHandoff || evidence.dispatchHandedOffAt == null) &&
    record(evidence.profile?.nativeControllerRecovery).schema !== "paperclip.native-controller-recovery.v1" &&
    checkpoint.activeTurnId == null &&
    (!Array.isArray(checkpoint.pendingRuntimeRequests) || checkpoint.pendingRuntimeRequests.length === 0) &&
    recovery.providerWorkStarted !== true &&
    (evidence.phase === null || ["observed", "terminal_failure"].includes(evidence.phase)) &&
    evidence.resultId === null && !evidence.committedTurn && !evidence.controllerCheckpoint && !evidence.result;
  if (!noProviderWork) return false;
  // A failure classified as pre-turn must prove that classification; it cannot
  // fall back to the ordinary inherited follower's looser startup rule.
  if (options.allowProcessStartup && evidence.status === "failed" &&
      PRE_TURN_UNSTARTED_FAILURE_CODES.has(evidence.failureCode ?? "") &&
      (evidence.phase !== "terminal_failure" || evidence.leaseOwner !== null ||
        await hasNativeExecutionStartEvidence(db, { companyId: input.companyId, id: runId }))) return false;
  return !(await nativeSessionProviderEvidence(db, [runId])).has(runId);
}

async function selectNativeSessionResumeBarrier(db: Db, input: NativeSessionResumeSelection, skippedRunIds: string[]) {
  const candidates = db.$with("native_resume_candidates").as(db
    .select({
      id: heartbeatRuns.id,
      runtimeMode: heartbeatRuns.runtimeMode,
      status: heartbeatRuns.status,
      errorCode: heartbeatRuns.errorCode,
      sessionIdAfter: heartbeatRuns.sessionIdAfter,
      createdAt: heartbeatRuns.createdAt,
      processPid: heartbeatRuns.processPid,
      processGroupId: heartbeatRuns.processGroupId,
      processStartedAt: heartbeatRuns.processStartedAt,
      hasCheckpoint: sql<boolean>`coalesce(${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint' <> 'null'::jsonb, false)`.as("has_checkpoint"),
    })
    .from(heartbeatRuns)
    .where(
      and(
        input.currentRunId ? ne(heartbeatRuns.id, input.currentRunId) : undefined,
        eq(heartbeatRuns.companyId, input.companyId),
        eq(heartbeatRuns.agentId, input.agentId),
        eq(heartbeatRuns.nativeIssueId, input.issueId),
        eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId),
      ),
    )
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id))
    .limit(NATIVE_RESUME_CANDIDATE_WINDOW));
  const terminalStatuses = [...LEGACY_RETRY_SOURCE_TERMINAL_STATUSES];
  const barrier = db.$with("native_resume_barrier").as(db
    .select()
    .from(candidates)
    .where(and(skippedRunIds.length ? notInArray(candidates.id, skippedRunIds) : undefined, or(
      ne(candidates.runtimeMode, "native"),
      not(inArray(candidates.status, terminalStatuses)),
      candidates.hasCheckpoint,
      eq(candidates.errorCode, NATIVE_PROVIDER_TERMINAL_FAILED),
      isNotNull(candidates.sessionIdAfter),
      isNotNull(candidates.processPid),
      isNotNull(candidates.processGroupId),
      isNotNull(candidates.processStartedAt),
      exists(db.select({ runId: heartbeatRunEvents.runId })
        .from(heartbeatRunEvents)
        .where(and(
          eq(heartbeatRunEvents.runId, candidates.id),
          inArray(heartbeatRunEvents.eventType, NATIVE_SESSION_PROVIDER_EVENT_TYPES),
        ))),
    )))
    .orderBy(desc(candidates.createdAt), desc(candidates.id))
    .limit(1));
  const [run] = await db.with(candidates, barrier)
    .select({
      id: heartbeatRuns.id,
      companyId: heartbeatRuns.companyId,
      agentId: heartbeatRuns.agentId,
      runnerInstanceId: heartbeatRuns.runnerInstanceId,
      nativeSessionId: heartbeatRuns.nativeSessionId,
      nativeIssueId: heartbeatRuns.nativeIssueId,
      runtimeMode: heartbeatRuns.runtimeMode,
      status: heartbeatRuns.status,
      errorCode: heartbeatRuns.errorCode,
      createdAt: heartbeatRuns.createdAt,
      processPid: heartbeatRuns.processPid,
      processGroupId: heartbeatRuns.processGroupId,
      processStartedAt: heartbeatRuns.processStartedAt,
      runnerProfileJson: sql<{
        nativeToolContractFingerprint: unknown;
        nativeExecutionInput: unknown;
        sessionCheckpoint: unknown;
        nativeControllerRecovery: unknown;
        nativeProviderStateUnsaved?: unknown;
      }>`jsonb_build_object(
        'nativeToolContractFingerprint', ${heartbeatRuns.runnerProfileJson}->'nativeToolContractFingerprint',
        'nativeExecutionInput', ${heartbeatRuns.runnerProfileJson}->'nativeExecutionInput',
        'sessionCheckpoint', ${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint',
        'nativeControllerRecovery', ${heartbeatRuns.runnerProfileJson}->'nativeControllerRecovery',
        '${sql.raw(NATIVE_PROVIDER_STATE_UNSAVED_KEY)}', ${heartbeatRuns.runnerProfileJson}->'${sql.raw(NATIVE_PROVIDER_STATE_UNSAVED_KEY)}'
      )`,
      contextSnapshot: sql<{
        paperclipWake: unknown;
        paperclipIssue: unknown;
      }>`jsonb_build_object(
        'paperclipWake', ${heartbeatRuns.contextSnapshot}->'paperclipWake',
        'paperclipIssue', case when jsonb_typeof(${heartbeatRuns.contextSnapshot}->'paperclipIssue') = 'object'
          then (select coalesce(jsonb_object_agg(brief.key, brief.value), '{}'::jsonb)
            from jsonb_each(${heartbeatRuns.contextSnapshot}->'paperclipIssue') as brief
            where brief.key in ('id', 'title', 'description')) else ${heartbeatRuns.contextSnapshot}->'paperclipIssue' end
      )`,
    })
    .from(heartbeatRuns)
    .innerJoin(barrier, eq(heartbeatRuns.id, barrier.id))
    .where(and(
      ...(input.includeProgressBarrier ? [] : [
        eq(barrier.runtimeMode, "native"),
        inArray(barrier.status, terminalStatuses),
        eq(barrier.hasCheckpoint, true),
        sql`date_trunc('milliseconds', ${barrier.createdAt}) <= ${input.beforeCreatedAt.toISOString()}::timestamptz`,
      ]),
      sql`${heartbeatRuns.companyId}::text = ${input.companyId}`,
      sql`${heartbeatRuns.agentId}::text = ${input.agentId}`,
      sql`${heartbeatRuns.nativeIssueId}::text = ${input.issueId}`,
      sql`${heartbeatRuns.nativeSessionId}::text = ${input.normalizedSessionId}`,
    ));
  // TEST build only: the unchanged query cannot distinguish a
  // refused newest-progress barrier from an empty search; found stays unknown.
  try {
    if (!run) {
      warnNativeCheckpointNotAccepted("barrier_or_empty_search", input.currentRunId, input.normalizedSessionId, "present", "unknown");
    }
  } catch { /* measuring only */ }
  return run ?? null;
}

/** The newest barrier among the window of the 32 newest runs of the session, strictly older than `olderThanRunId` when given. The cursor is a run row compared by
 * (created_at, id) in SQL (never a JS Date), so a search that skips runs goes on past them. */
async function selectNativeSessionResumeBarrierForKeep(db: Db, input: NativeSessionResumeSelection, olderThanRunId: string | null) {
  const candidates = db.$with("native_resume_candidates").as(db
    .select({
      id: heartbeatRuns.id,
      runtimeMode: heartbeatRuns.runtimeMode,
      status: heartbeatRuns.status,
      errorCode: heartbeatRuns.errorCode,
      sessionIdAfter: heartbeatRuns.sessionIdAfter,
      createdAt: heartbeatRuns.createdAt,
      processPid: heartbeatRuns.processPid,
      processGroupId: heartbeatRuns.processGroupId,
      processStartedAt: heartbeatRuns.processStartedAt,
      hasCheckpoint: sql<boolean>`coalesce(${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint' <> 'null'::jsonb, false)`.as("has_checkpoint"),
    })
    .from(heartbeatRuns)
    .where(
      and(
        input.currentRunId ? ne(heartbeatRuns.id, input.currentRunId) : undefined,
        eq(heartbeatRuns.companyId, input.companyId),
        eq(heartbeatRuns.agentId, input.agentId),
        eq(heartbeatRuns.nativeIssueId, input.issueId),
        eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId),
        olderThanRunId ? sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) < (select hr.created_at, hr.id from heartbeat_runs hr where hr.id = ${olderThanRunId}::uuid and hr.company_id = ${input.companyId}::uuid)` : undefined,
      ),
    )
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id))
    .limit(NATIVE_RESUME_CANDIDATE_WINDOW));
  const terminalStatuses = [...LEGACY_RETRY_SOURCE_TERMINAL_STATUSES];
  const barrier = db.$with("native_resume_barrier").as(db
    .select()
    .from(candidates)
    .where(or(
      ne(candidates.runtimeMode, "native"),
      not(inArray(candidates.status, terminalStatuses)),
      candidates.hasCheckpoint,
      eq(candidates.errorCode, NATIVE_PROVIDER_TERMINAL_FAILED),
      // A run that ended the session's use is a barrier even without a checkpoint: selection stops there (and starts a new session) instead of reaching an older owner.
      inArray(candidates.errorCode, [...SESSION_CANNOT_CONTINUE_CODES]),
      isNotNull(candidates.sessionIdAfter),
      isNotNull(candidates.processPid),
      isNotNull(candidates.processGroupId),
      isNotNull(candidates.processStartedAt),
      exists(db.select({ runId: heartbeatRunEvents.runId })
        .from(heartbeatRunEvents)
        .where(and(
          eq(heartbeatRunEvents.runId, candidates.id),
          inArray(heartbeatRunEvents.eventType, NATIVE_SESSION_PROVIDER_EVENT_TYPES),
        ))),
    ))
    .orderBy(desc(candidates.createdAt), desc(candidates.id))
    .limit(1));
  const [run] = await db.with(candidates, barrier)
    .select({
      id: heartbeatRuns.id,
      companyId: heartbeatRuns.companyId,
      agentId: heartbeatRuns.agentId,
      runnerInstanceId: heartbeatRuns.runnerInstanceId,
      nativeSessionId: heartbeatRuns.nativeSessionId,
      nativeIssueId: heartbeatRuns.nativeIssueId,
      runtimeMode: heartbeatRuns.runtimeMode,
      status: heartbeatRuns.status,
      errorCode: heartbeatRuns.errorCode,
      createdAt: heartbeatRuns.createdAt,
      processPid: heartbeatRuns.processPid,
      processGroupId: heartbeatRuns.processGroupId,
      processStartedAt: heartbeatRuns.processStartedAt,
      runnerProfileJson: sql<{
        nativeToolContractFingerprint: unknown;
        nativeExecutionInput: unknown;
        sessionCheckpoint: unknown;
        nativeControllerRecovery: unknown;
        nativeProviderStateUnsaved?: unknown;
      }>`jsonb_build_object(
        'nativeToolContractFingerprint', ${heartbeatRuns.runnerProfileJson}->'nativeToolContractFingerprint',
        'nativeExecutionInput', ${heartbeatRuns.runnerProfileJson}->'nativeExecutionInput',
        'sessionCheckpoint', ${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint',
        'nativeControllerRecovery', ${heartbeatRuns.runnerProfileJson}->'nativeControllerRecovery',
        '${sql.raw(NATIVE_PROVIDER_STATE_UNSAVED_KEY)}', ${heartbeatRuns.runnerProfileJson}->'${sql.raw(NATIVE_PROVIDER_STATE_UNSAVED_KEY)}'
      )`,
      contextSnapshot: sql<{
        paperclipWake: unknown;
        paperclipIssue: unknown;
      }>`jsonb_build_object(
        'paperclipWake', ${heartbeatRuns.contextSnapshot}->'paperclipWake',
        'paperclipIssue', case when jsonb_typeof(${heartbeatRuns.contextSnapshot}->'paperclipIssue') = 'object'
          then (select coalesce(jsonb_object_agg(brief.key, brief.value), '{}'::jsonb)
            from jsonb_each(${heartbeatRuns.contextSnapshot}->'paperclipIssue') as brief
            where brief.key in ('id', 'title', 'description')) else ${heartbeatRuns.contextSnapshot}->'paperclipIssue' end
      )`,
    })
    .from(heartbeatRuns)
    .innerJoin(barrier, eq(heartbeatRuns.id, barrier.id))
    .where(and(
      ...(input.includeProgressBarrier ? [] : [
        eq(barrier.runtimeMode, "native"),
        inArray(barrier.status, terminalStatuses),
        eq(barrier.hasCheckpoint, true),
        sql`date_trunc('milliseconds', ${barrier.createdAt}) <= ${input.beforeCreatedAt.toISOString()}::timestamptz`,
      ]),
      sql`${heartbeatRuns.companyId}::text = ${input.companyId}`,
      sql`${heartbeatRuns.agentId}::text = ${input.agentId}`,
      sql`${heartbeatRuns.nativeIssueId}::text = ${input.issueId}`,
      sql`${heartbeatRuns.nativeSessionId}::text = ${input.normalizedSessionId}`,
    ));
  // TEST build only (smarty-dev#4605): the unchanged query cannot distinguish a
  // refused newest-progress barrier from an empty search; found stays unknown.
  try {
    if (!run) {
      warnNativeCheckpointNotAccepted("barrier_or_empty_search", input.currentRunId, input.normalizedSessionId, "present", "unknown");
    }
  } catch { /* measuring only */ }
  return run ?? null;
}

/** A preassigned session id may rotate only before immutable native admission. */
export function nativeSessionIdForBootstrapPersistence(input: {
  run: NativeSessionBootstrapState & { nativeSessionId: string | null };
  selectedSessionId: string;
  hasProviderEvents: boolean;
}): string {
  if (input.run.nativeSessionId === input.selectedSessionId)
    return input.selectedSessionId;
  if (
    record(input.run.runnerProfileJson).nativeExecutionInput !== undefined ||
    !isUnusedNativeSessionBootstrap(input.run, input.hasProviderEvents)
  ) {
    throw new Error("native_session_bootstrap_identity_conflict");
  }
  return input.selectedSessionId;
}

/** Caller holds the run row lock; recheck authority after waiting for that lock. */
export async function prepareNativeSessionBootstrapPersistence(
  db: Pick<Db, "select">,
  input: {
    run: NativeSessionBootstrapState & {
      id: string;
      nativeSessionId: string | null;
    };
    selectedSessionId: string;
    execution: NativeExecutionInput;
    restoringCheckpoint: boolean;
  },
) {
  const hasProviderEvents = (
    await nativeSessionProviderEvidence(db, [input.run.id])
  ).has(input.run.id);
  const profile = record(input.run.runnerProfileJson);
  if (
    profile.nativeExecutionInput !== undefined &&
    !isDeepStrictEqual(
      parseNativeExecutionInput(profile.nativeExecutionInput),
      input.execution,
    )
  ) {
    throw new Error("native_execution_input_persisted_binding_mismatch");
  }
  if (
    input.restoringCheckpoint &&
    !isUnusedNativeSessionBootstrap(input.run, hasProviderEvents)
  ) {
    throw new Error("native_session_bootstrap_identity_conflict");
  }
  return nativeSessionIdForBootstrapPersistence({
    ...input,
    hasProviderEvents,
  });
}

/**
 * Legacy compatibility is deliberately narrower than ordinary task-session
 * continuation: only a replacement row that never acquired any native process
 * or provider authority may be rebound to a terminal native source. The exact
 * checkpoint/session/workspace/provider binding is validated separately by
 * rebindNativeSessionCheckpoint.
 */
export function isUnusedLegacyNativeRetryReplacement(input: {
  replacement: {
    processPid: number | null;
    processGroupId: number | null;
    processStartedAt: Date | null;
    runnerProfileJson: unknown;
  };
  source: {
    runtimeMode: string | null;
    status: string;
    nativeSessionId: string | null;
  } | null;
  hasProviderEvents: boolean;
}): boolean {
  return Boolean(
    input.source?.runtimeMode === "native" &&
    LEGACY_RETRY_SOURCE_TERMINAL_STATUSES.has(input.source.status) &&
    isNativeSessionId(input.source.nativeSessionId) &&
    isUnusedNativeSessionBootstrap(input.replacement, input.hasProviderEvents),
  );
}

type SessionProvider = NativeExecutionInput["provider"];
type PiSessionProvider = Extract<SessionProvider, { kind: "pi_rpc" }>;
export const PI_SESSION_THINKING_LEVELS: readonly NonNullable<PiSessionProvider["piRpcThinkingLevel"]>[] = [
  "off", "minimal", "low", "medium", "high", "xhigh", "max",
];

function hasCompatiblePiLevel(provider: SessionProvider): provider is PiSessionProvider {
  return provider.kind === "pi_rpc" &&
    (provider.piRpcThinkingLevel === undefined || PI_SESSION_THINKING_LEVELS.includes(provider.piRpcThinkingLevel));
}

function withoutPiThinkingLevel({ piRpcThinkingLevel: _level, ...provider }: PiSessionProvider) {
  return provider;
}

function hasCompatiblePiSelection(provider: SessionProvider): provider is PiSessionProvider {
  // Match Pi's admitted provider/model form, not a catalog of possible models.
  return hasCompatiblePiLevel(provider) && typeof provider.model === "string" &&
    /^[^/\s]+\/\S+$/.test(provider.model) && !/[\x00-\x1f\x7f]/.test(provider.model);
}

/** Pi applies these selections on process launch. Use only for saved state across distinct runs. */
export function nativeSessionProvidersMatchAcrossPiSelections(previous: SessionProvider, current: SessionProvider): boolean {
  if (!hasCompatiblePiSelection(previous) || !hasCompatiblePiSelection(current)) return false;
  const { model: previousModel, ...previousProvider } = withoutPiThinkingLevel(previous);
  const { model: currentModel, ...currentProvider } = withoutPiThinkingLevel(current);
  return (previousModel !== currentModel || previous.piRpcThinkingLevel !== current.piRpcThinkingLevel) &&
    isDeepStrictEqual(previousProvider, currentProvider);
}

export function nativeSessionProvidersMatch(previous: SessionProvider, current: SessionProvider, acrossRuns = false): boolean {
  return JSON.stringify(previous) === JSON.stringify(current) ||
    (acrossRuns && nativeSessionProvidersMatchAcrossPiSelections(previous, current));
}

/** After an exact digest miss, try the other legal Pi levels using the saved artifact's own digest. */
export function matchesNativeSessionProviderLevelVariant(
  provider: SessionProvider,
  matches: (variant: SessionProvider) => boolean,
): boolean {
  if (!hasCompatiblePiLevel(provider)) return false;
  const withoutLevel = withoutPiThinkingLevel(provider);
  // Some digest encoders distinguish an absent key from an own key set to undefined.
  return (Object.hasOwn(provider, "piRpcThinkingLevel") && matches(withoutLevel)) ||
    PI_SESSION_THINKING_LEVELS.some(level => level !== provider.piRpcThinkingLevel && matches({ ...withoutLevel, piRpcThinkingLevel: level }));
}

function nativeCheckpointWorkspaceScope(
  execution: NativeExecutionInput,
  owningRunId: string,
) {
  // Projectless work uses each heartbeat run id as a placeholder workspace id.
  // Continuity is safe only when both sides independently prove that shape and
  // their complete immutable workspace descriptors match. A real managed
  // workspace instead binds continuity to its durable workspace row id.
  return execution.binding.executionWorkspaceId === owningRunId
    ? {
        kind: "transient" as const,
        cwd: execution.workspace.cwd,
        repoUrl: execution.workspace.repoUrl,
        repoRef: execution.workspace.repoRef,
        branchName: execution.workspace.branchName,
      }
    : {
        kind: "managed" as const,
        id: execution.binding.executionWorkspaceId,
      };
}

function sameWorkspaceScope(input: {
  previousExecution: NativeExecutionInput;
  previousRunId: string;
  currentExecution: NativeExecutionInput;
}): boolean {
  return (
    JSON.stringify(
      nativeCheckpointWorkspaceScope(
        input.previousExecution,
        input.previousRunId,
      ),
    ) ===
    JSON.stringify(
      nativeCheckpointWorkspaceScope(
        input.currentExecution,
        input.currentExecution.binding.runId,
      ),
    )
  );
}

/** A resume delta is valid only if the provider checkpoint really can be used. */
export function buildNativeExecutionWithCheckpoint(input: {
  previousRun:
    Parameters<typeof rebindNativeSessionCheckpoint>[0]["previousRun"] | null;
  normalizedSessionId: string;
  executionTargetKind?: NativeToolExecutionTargetKind;
  /** The Runner's own working directory for this run; absent when the caller cannot name it. */
  assignedRemoteRoot?: string | null;
  toolRefreshOnResume?: boolean;
  refreshTools?: boolean;
  /** smarty-dev#25608: the fingerprint replayed these skills for this exact saved task session. */
  allowPiSkillVersionChange?: boolean;
  /** The fingerprint kept this exact saved task session across an instructions edit. */
  allowPiInstructionChange?: boolean;
  /** Resume only this exact session: a refused resume is reported, never answered by archiving it and opening a
   * replacement. A blocker continuation that kept its task session (no fresh-session request) sets this. */
  requireSameSession?: boolean;
  /** This run carries the keep stamp: see rebindNativeSessionCheckpoint. */
  keptSession?: boolean;
  buildExecution: (options: {
    normalizedSessionId: string;
    resumedSession: boolean;
  }) => NativeExecutionInput;
}): {
  execution: NativeExecutionInput;
  checkpoint: PersistedNativeSession | null;
  normalizedSessionId: string;
} {
  const execution = input.buildExecution({
    normalizedSessionId: input.normalizedSessionId,
    resumedSession: input.previousRun !== null,
  });
  // A presentation-only upgrade must not rotate a healthy provider session or
  // lose a durable goal. Keep its v4/v5 format until that session naturally ends.
  // All ordinary identity, workspace, provider, tool and recovery checks still apply.
  if (input.previousRun && (execution.schema === "paperclip.native-execution-input.v4" || execution.schema === "paperclip.native-execution-input.v5")) {
    const previousSchema = record(record(input.previousRun.runnerProfileJson).nativeExecutionInput).schema;
    if ((previousSchema === "paperclip.native-execution-input.v4" || previousSchema === "paperclip.native-execution-input.v5") && previousSchema !== execution.schema) {
      const { completionSources: _sources, ...common } = execution as typeof execution & { completionSources?: unknown };
      const retainedFormat = parseNativeExecutionInput({ ...common, schema: previousSchema });
      const retainedCheckpoint = rebindNativeSessionCheckpoint({
        previousRun: input.previousRun,
        currentExecution: retainedFormat,
        executionTargetKind: input.executionTargetKind,
        assignedRemoteRoot: input.assignedRemoteRoot,
        toolRefreshOnResume: input.toolRefreshOnResume,
        refreshTools: input.refreshTools,
        allowPiSkillVersionChange: input.allowPiSkillVersionChange,
        allowPiInstructionChange: input.allowPiInstructionChange,
        requireSameSession: input.requireSameSession,
        keptSession: input.keptSession,
      });
      if (retainedCheckpoint) return { execution: retainedFormat, checkpoint: retainedCheckpoint, normalizedSessionId: input.normalizedSessionId };
    }
  }
  const checkpoint = input.previousRun
    ? rebindNativeSessionCheckpoint({
        previousRun: input.previousRun,
        currentExecution: execution,
        executionTargetKind: input.executionTargetKind,
        assignedRemoteRoot: input.assignedRemoteRoot,
        toolRefreshOnResume: input.toolRefreshOnResume,
        refreshTools: input.refreshTools,
        allowPiSkillVersionChange: input.allowPiSkillVersionChange,
        allowPiInstructionChange: input.allowPiInstructionChange,
        requireSameSession: input.requireSameSession,
        keptSession: input.keptSession,
      })
    : null;
  if (checkpoint)
    return {
      execution,
      checkpoint,
      normalizedSessionId: input.normalizedSessionId,
    };
  // TEST build only (smarty-dev#4605): only already-available IDs, no new caller input.
  try {
    warnNativeCheckpointNotAccepted("fresh_execution", execution.binding.runId,
      input.previousRun?.nativeSessionId, "accepted", input.previousRun ? "rejected" : "missing");
  } catch { /* measuring only */ }
  // Rebuild both task context and wake instructions. Merely rotating the ID
  // leaves a fresh provider with a compact delta and missing task context.
  const normalizedSessionId = randomUUID();
  return {
    execution: input.buildExecution({
      normalizedSessionId,
      resumedSession: false,
    }),
    checkpoint: null,
    normalizedSessionId,
  };
}

export function nativeRuntimeContextsMatch(
  previous: NativeRuntimeContextSnapshot,
  current: NativeRuntimeContextSnapshot,
  toolRefreshOnResume?: boolean,
): boolean {
  return previous.aggregateDigest === current.aggregateDigest ||
    (toolRefreshOnResume === true && canonicalNativeRuntimeContextDigest({ ...previous, mcp: current.mcp }) === current.aggregateDigest);
}

/**
 * smarty-dev#25608: a Pi launch, a resumed session included, reads its selected
 * skills from a fresh lease (--skill) and lists them at startup. A new saved
 * version of the same selected skills therefore reaches a resumed Pi session.
 * Key, runtime name and every other runtime-context input must still match;
 * unversioned skills keep their exact bundle. Only a cold resume may use this:
 * a live warm process still holds its admitted lease and is never reattached.
 */
export function piSkillVersionsOnlyChanged(
  previous: NativeRuntimeContextSnapshot,
  current: NativeRuntimeContextSnapshot,
  toolRefreshOnResume?: boolean,
): boolean {
  if (previous.skills.length !== current.skills.length) return false;
  const currentByKey = new Map(current.skills.map(skill => [skill.key, skill]));
  let changed = false;
  const skills: NativeRuntimeContextSnapshot["skills"] = [];
  for (const skill of previous.skills) {
    const next = currentByKey.get(skill.key);
    if (!next || next.runtimeName !== skill.runtimeName || (skill.versionId === null) !== (next.versionId === null)) return false;
    if (skill.versionId === null) { skills.push(skill); continue; }
    // An unchanged immutable version must keep its exact bytes.
    if (next.versionId === skill.versionId) {
      if (next.bundle.digest !== skill.bundle.digest) return false;
      skills.push(skill);
      continue;
    }
    changed = true;
    skills.push(next);
  }
  return changed && canonicalNativeRuntimeContextDigest({
    ...previous, skills, ...(toolRefreshOnResume === true ? { mcp: current.mcp } : {}),
  }) === current.aggregateDigest;
}

/**
 * A Pi launch, a resumed session included, carries the agent's
 * instructions in the run's own launch, so an edited AGENTS.md reaches a resumed
 * Pi session at its next turn. Every other runtime-context input must still match.
 * Only a cold resume may use this: a live warm process still holds its admitted
 * text and is never reattached.
 */
export function piInstructionsOnlyChanged(
  previous: NativeRuntimeContextSnapshot,
  current: NativeRuntimeContextSnapshot,
  toolRefreshOnResume?: boolean,
): boolean {
  if (JSON.stringify(previous.instructions) === JSON.stringify(current.instructions)) return false;
  return canonicalNativeRuntimeContextDigest({
    ...previous, instructions: current.instructions, ...(toolRefreshOnResume === true ? { mcp: current.mcp } : {}),
  }) === current.aggregateDigest;
}

function rebindRuntimeContextsMatch(previous: NativeExecutionInput, current: NativeExecutionInput, toolRefreshOnResume?: boolean,
  allowPiSkillVersionChange?: boolean, allowPiInstructionChange?: boolean): boolean {
  if (!("runtimeContext" in previous && "runtimeContext" in current)) return true;
  const pi = previous.provider.kind === "pi_rpc" && current.provider.kind === "pi_rpc";
  return nativeRuntimeContextsMatch(previous.runtimeContext, current.runtimeContext, toolRefreshOnResume) ||
    (allowPiSkillVersionChange === true && pi &&
      piSkillVersionsOnlyChanged(previous.runtimeContext, current.runtimeContext, toolRefreshOnResume)) ||
    (allowPiInstructionChange === true && pi &&
      piInstructionsOnlyChanged(previous.runtimeContext, current.runtimeContext, toolRefreshOnResume));
}

/**
 * Rebind a completed prior run's provider checkpoint to a new heartbeat run.
 * The provider/driver session identity is retained, while every per-turn and
 * per-event field is reset so the new run starts one clean turn via resume.
 */
export function rebindNativeSessionCheckpoint(input: {
  previousRun: {
    id: string;
    companyId: string;
    agentId: string;
    nativeSessionId: string | null;
    errorCode?: string | null;
    /** The lost-box and provider-ended evidence (withLostBoxEvidence), read only for a run that carries the keep stamp. */
    lostBoxEvidence?: boolean;
    providerEnded?: boolean;
    runnerProfileJson: unknown;
  };
  currentExecution: NativeExecutionInput;
  executionTargetKind?: NativeToolExecutionTargetKind;
  /** The Runner's own working directory for this run; absent when the caller cannot name it. */
  assignedRemoteRoot?: string | null;
  toolRefreshOnResume?: boolean;
  refreshTools?: boolean;
  /** smarty-dev#25608: the fingerprint replayed these skills for this exact saved task session. */
  allowPiSkillVersionChange?: boolean;
  /** The fingerprint kept this exact saved task session across an instructions edit. */
  allowPiInstructionChange?: boolean;
  /** Resume only this exact session: a refused resume is reported, never answered by archiving it and opening a
   * replacement. A blocker continuation that kept its task session (no fresh-session request) sets this. */
  requireSameSession?: boolean;
  /** This run carries the keep stamp (the rule said yes): only then are the shared refusal list, provider-ended evidence and the lost-box exception applied. Else O2's own tests. */
  keptSession?: boolean;
}): PersistedNativeSession | null {
  // TEST build only (smarty-dev#4605): diagnostic helper never returns a rejection.
  const warnRefusal = (check: string, expected: unknown, found: unknown): void => {
    try {
      warnNativeCheckpointNotAccepted(check, input.currentExecution.binding.runId,
        input.previousRun.nativeSessionId ?? input.currentExecution.session.normalizedSessionId, expected, found);
    } catch { /* measuring only */ }
  };
  if (input.refreshTools && input.toolRefreshOnResume !== true) {
    // TEST build only (smarty-dev#4605).
    try { warnRefusal("tool_refresh_on_resume", true, input.toolRefreshOnResume); } catch { /* measuring only */ }
    return null;
  }
  // The source is still the progress barrier. Its provider session cannot be
  // restored, so the next run starts a fresh session in the same workspace.
  if (input.previousRun.errorCode === NATIVE_PROVIDER_STATE_INCOMPATIBLE) {
    // TEST build only (smarty-dev#4605).
    try { warnRefusal("provider_state_incompatible", false, true); } catch { /* measuring only */ }
    return null;
  }
  // The saved session still holds the unsettled call and refuses attachment.
  // Generic Retry is blocked until an operator reconciles that action; the
  // reconciled continuation then starts a fresh session in the same workspace.
  if (input.previousRun.errorCode === NATIVE_PROVIDER_SIDE_EFFECT_PENDING) {
    // TEST build only (smarty-dev#4605).
    try { warnRefusal("provider_side_effect_pending", false, true); } catch { /* measuring only */ }
    return null;
  }
  // A failed provider terminal remains the progress barrier, but its session
  // is unusable. The builder starts fresh in the same workspace.
  // A run that carries the keep stamp also refuses: provider-ended evidence under any failure code, and every run that ended its session's use (the one shared list: a refused
  // resume, a refused admission, a rejected startup, a closed session, a quarantine). Any other run is judged by O2's own tests only.
  if (input.keptSession === true && (input.previousRun.providerEnded === true || SESSION_CANNOT_CONTINUE_CODES.has(input.previousRun.errorCode ?? ""))) {
    try { warnRefusal("session_cannot_continue", false, true); } catch { /* measuring only */ }
    return null;
  }
  // ... unless the stamped run's source lost its BOX (positive evidence, nativeRunLostItsBox): its provider session is intact.
  if (input.previousRun.errorCode === NATIVE_PROVIDER_TERMINAL_FAILED && !(input.keptSession === true && nativeRunLostItsBox(input.previousRun))) {
    try { warnRefusal("provider_terminal_failed", false, true); } catch { /* measuring only */ }
    return null;
  }
  const previousProfile = record(input.previousRun.runnerProfileJson);
  // The source's result was accepted, but its provider state was never saved
  // and its sandbox is gone. Resuming would only fail, so start fresh now.
  if (isNativeProviderStateUnsaved(previousProfile)) {
    // TEST build only (smarty-dev#4605).
    try { warnRefusal("provider_state_unsaved", false, true); } catch { /* measuring only */ }
    return null;
  }
  if (
    previousProfile.nativeToolContractFingerprint !==
    nativeToolContractFingerprintForTarget(input.executionTargetKind ?? "local", input.currentExecution.provider.kind)
  ) {
    // TEST build only (smarty-dev#4605).
    try {
      warnRefusal("tool_contract_fingerprint",
        nativeToolContractFingerprintForTarget(input.executionTargetKind ?? "local", input.currentExecution.provider.kind), previousProfile.nativeToolContractFingerprint);
    } catch { /* measuring only */ }
    return null;
  }
  const rawCheckpoint = record(previousProfile.sessionCheckpoint);
  const checkpointIdentity = record(rawCheckpoint.identity);
  const current = input.currentExecution;
  const normalizedSessionId = current.session.normalizedSessionId;
  if (
    !isNativeSessionId(normalizedSessionId) ||
    input.previousRun.companyId !== current.binding.companyId ||
    input.previousRun.agentId !== current.binding.agentId ||
    input.previousRun.nativeSessionId !== normalizedSessionId ||
    typeof rawCheckpoint.sessionId !== "string" ||
    checkpointIdentity.runId !== input.previousRun.id ||
    checkpointIdentity.companyId !== current.binding.companyId ||
    checkpointIdentity.issueId !== current.binding.issueId ||
    checkpointIdentity.agentId !== current.binding.agentId ||
    checkpointIdentity.sessionId !== normalizedSessionId
  ) {
    // TEST build only (smarty-dev#4605): explain only after the unchanged guard rejected.
    try {
      if (!isNativeSessionId(normalizedSessionId)) warnRefusal("normalized_session_id_valid", true, false);
      else if (input.previousRun.companyId !== current.binding.companyId) warnRefusal("source_company_id", current.binding.companyId, input.previousRun.companyId);
      else if (input.previousRun.agentId !== current.binding.agentId) warnRefusal("source_agent_id", current.binding.agentId, input.previousRun.agentId);
      else if (input.previousRun.nativeSessionId !== normalizedSessionId) warnRefusal("source_native_session_id", normalizedSessionId, input.previousRun.nativeSessionId);
      else if (typeof rawCheckpoint.sessionId !== "string") warnRefusal("checkpoint_session_id_type", "string", typeof rawCheckpoint.sessionId);
      else if (checkpointIdentity.runId !== input.previousRun.id) warnRefusal("checkpoint_run_id", input.previousRun.id, checkpointIdentity.runId);
      else if (checkpointIdentity.companyId !== current.binding.companyId) warnRefusal("checkpoint_company_id", current.binding.companyId, checkpointIdentity.companyId);
      else if (checkpointIdentity.issueId !== current.binding.issueId) warnRefusal("checkpoint_issue_id", current.binding.issueId, checkpointIdentity.issueId);
      else if (checkpointIdentity.agentId !== current.binding.agentId) warnRefusal("checkpoint_agent_id", current.binding.agentId, checkpointIdentity.agentId);
      else if (checkpointIdentity.sessionId !== normalizedSessionId) warnRefusal("checkpoint_identity_session_id", normalizedSessionId, checkpointIdentity.sessionId);
    } catch { /* measuring only */ }
    return null;
  }

  let previousExecution: NativeExecutionInput;
  try {
    previousExecution = parseNativeExecutionInput(
      previousProfile.nativeExecutionInput,
    );
  } catch {
    // TEST build only (smarty-dev#4605).
    try { warnRefusal("execution_parse", "parseable", "invalid"); } catch { /* measuring only */ }
    return null;
  }
  const providerMatches = nativeSessionProvidersMatch(previousExecution.provider, current.provider,
    input.previousRun.id !== current.binding.runId);
  if (
    previousExecution.binding.runId !== input.previousRun.id ||
    previousExecution.binding.companyId !== current.binding.companyId ||
    previousExecution.binding.issueId !== current.binding.issueId ||
    previousExecution.binding.agentId !== current.binding.agentId ||
    previousExecution.session.normalizedSessionId !== normalizedSessionId ||
    previousExecution.session.driverKind !== current.session.driverKind ||
    !sameWorkspaceScope({ previousExecution, previousRunId: input.previousRun.id, currentExecution: current }) ||
    previousExecution.task.workMode !== current.task.workMode ||
    ("executionMode" in previousExecution
      ? previousExecution.executionMode
      : "default") !==
      ("executionMode" in current ? current.executionMode : "default") ||
    !providerMatches ||
    previousExecution.schema !== current.schema ||
    ("homeMode" in previousExecution ? previousExecution.homeMode : "isolated") !== ("homeMode" in current ? current.homeMode : "isolated") ||
    !rebindRuntimeContextsMatch(previousExecution, current, input.toolRefreshOnResume, input.allowPiSkillVersionChange,
      input.allowPiInstructionChange)
  ) {
    // TEST build only (smarty-dev#4605): original predicate order and null return stay intact.
    try {
      if (previousExecution.binding.runId !== input.previousRun.id) warnRefusal("execution_run_id", input.previousRun.id, previousExecution.binding.runId);
      else if (previousExecution.binding.companyId !== current.binding.companyId) warnRefusal("execution_company_id", current.binding.companyId, previousExecution.binding.companyId);
      else if (previousExecution.binding.issueId !== current.binding.issueId) warnRefusal("execution_issue_id", current.binding.issueId, previousExecution.binding.issueId);
      else if (previousExecution.binding.agentId !== current.binding.agentId) warnRefusal("execution_agent_id", current.binding.agentId, previousExecution.binding.agentId);
      else if (previousExecution.session.normalizedSessionId !== normalizedSessionId) warnRefusal("execution_session_id", normalizedSessionId, previousExecution.session.normalizedSessionId);
      else if (previousExecution.session.driverKind !== current.session.driverKind) warnRefusal("driver_kind", current.session.driverKind, previousExecution.session.driverKind);
      else if (!sameWorkspaceScope({ previousExecution, previousRunId: input.previousRun.id, currentExecution: current })) {
        warnRefusal("workspace_scope", nativeCheckpointWorkspaceScope(current, current.binding.runId), nativeCheckpointWorkspaceScope(previousExecution, input.previousRun.id));
      }
      else if (previousExecution.task.workMode !== current.task.workMode) warnRefusal("work_mode", current.task.workMode, previousExecution.task.workMode);
      else if (("executionMode" in previousExecution ? previousExecution.executionMode : "default") !== ("executionMode" in current ? current.executionMode : "default")) {
        warnRefusal("execution_mode", "executionMode" in current ? current.executionMode : "default", "executionMode" in previousExecution ? previousExecution.executionMode : "default");
      }
      else if (!providerMatches) warnRefusal("provider_configuration", current.provider, previousExecution.provider);
      else if (previousExecution.schema !== current.schema) warnRefusal("execution_schema", current.schema, previousExecution.schema);
      else if (("homeMode" in previousExecution ? previousExecution.homeMode : "isolated") !== ("homeMode" in current ? current.homeMode : "isolated")) {
        warnRefusal("home_mode", "homeMode" in current ? current.homeMode : "isolated", "homeMode" in previousExecution ? previousExecution.homeMode : "isolated");
      }
      else if ("runtimeContext" in previousExecution && "runtimeContext" in current &&
          !rebindRuntimeContextsMatch(previousExecution, current, input.toolRefreshOnResume, input.allowPiSkillVersionChange,
      input.allowPiInstructionChange)) {
        warnRefusal("runtime_context_digest", current.runtimeContext.aggregateDigest, previousExecution.runtimeContext.aggregateDigest);
      }
    } catch { /* measuring only */ }
    return null;
  }

  const priorSemanticResult = record(rawCheckpoint.semanticResult);
  const priorContinuation = record(priorSemanticResult.continuation);
  const rawGoal = rawCheckpoint.goal;
  const hasUnfinishedGoal =
    rawGoal !== null &&
    rawGoal !== undefined &&
    record(rawGoal).status !== "complete";
  // A managed workspace keeps its row when the server restores it into another
  // remote root (an abandoned preparation epoch is never reused). The saved
  // session's state stays under the old root, so the Runner can only refuse to
  // resume it in the assigned one. The server already knows the root moved:
  // start a fresh session now instead of failing a resume that cannot succeed.
  // Both sides are the Runner's own paths: the checkpoint records the directory
  // the provider ran in, and the caller names the one this run's Runner gets.
  // The execution's workspace cwd is not compared: for a synced or migrated
  // workspace it is the controller's path and differs while the root stays.
  // Without two absolute Runner paths (a Runner task resolves its workspace
  // itself and its target carries only ".") the selection is unchanged. An
  // unfinished goal still requires its own session and keeps the Runner's
  // named refusal.
  const savedRoot = rawCheckpoint.workingDirectory;
  const assignedRoot = input.assignedRemoteRoot;
  if (input.executionTargetKind === "remote" && !hasUnfinishedGoal &&
    typeof savedRoot === "string" && savedRoot.startsWith("/") &&
    typeof assignedRoot === "string" && assignedRoot.startsWith("/") &&
    savedRoot !== assignedRoot) {
    // TEST build only (smarty-dev#4605): names the check, never a path.
    try { warnRefusal("remote_workspace_root", "assigned", "moved"); } catch { /* measuring only */ }
    return null;
  }
  const providerRecoveryPolicy = hasUnfinishedGoal || input.requireSameSession === true
    ? ("same_session_only" as const)
    : !input.refreshTools && priorSemanticResult.reportedWorkDisposition === "yielded" &&
        priorContinuation.kind === "response_wake"
      ? ("allow_replacement_after_governed_wait" as const)
      : ("allow_replacement_after_resume_failure" as const);

  return {
    ...(structuredClone(rawCheckpoint) as unknown as PersistedNativeSession),
    identity: {
      runId: current.binding.runId,
      sessionId: normalizedSessionId,
      companyId: current.binding.companyId,
      issueId: current.binding.issueId,
      agentId: current.binding.agentId,
    },
    cursor: null,
    ...("runStartCursor" in rawCheckpoint && { runStartCursor: null }),
    semanticResult: null,
    terminal: null,
    activeTurnId: null,
    terminalTurns: [],
    pendingRuntimeRequests: [],
    dispositionOnlyRecoveryConsumed: false,
    dispositionOnlyRecoveryTurnId: null,
    // Settlement evidence belongs to the prior heartbeat run, even when the
    // provider session is reused for the user's response.
    governedWait: undefined,
    providerRecoveryPolicy,
  };
}
