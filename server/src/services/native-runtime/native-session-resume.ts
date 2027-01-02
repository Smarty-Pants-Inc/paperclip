import { LIVE_APP_CONTRACT, liveAppContext, usesLiveApps } from "./app-tool-contract.js";
import { createHash, randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { logger } from "../../middleware/logger.js";
import { connectionInstructionsWithUnavailableNotice, type ConnectionReplay } from "../connection-instructions.js";
import { readNativeStartupCleanup } from "./native-startup-cleanup-marker.js";
import { OWN_PROCESS_START_EVENT_TYPES } from "../native-process-start-events.js";
import { NATIVE_SESSION_PROVIDER_EVENT_TYPES } from "./native-session-provider-events.js";
import { and, desc, eq, exists, inArray, isNotNull, isNull, ne, not, notExists, notInArray, or, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import {
  heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunnerCheckpoints, nativeRunResults, type Db,
} from "@paperclipai/db";
import type {
  NativeExecutionInput,
  PersistedNativeSession,
} from "../../vendor/paperclip-runner/index.js";
import {
  NativeProviderStateIncompatibleError,
  canonicalNativeRuntimeContextDigest,
  parseNativeExecutionInput,
  type NativeRuntimeContextSnapshot,
} from "../../vendor/paperclip-runner/index.js";
import { nativeSha256 } from "./canonical.js";
import { sameModelRoute } from "../heartbeat/model-route.fork.js";
import { NATIVE_RESUME_CANDIDATE_WINDOW, readKeptRestart, RUN_STALLED_CODE } from "./kept-restart-source.fork.js";
import { conversationsGoBack, readLastSavedTurnPin, runsPassedOver } from "./last-saved-turn-pin.fork.js";
import { archiveWorkAt, lastClaimAt, lastWorkedAt } from "./native-run-order.fork.js";
import { hasNativeExecutionStartEvidence } from "./native-execution-start-evidence.js";
import { runPaperclipScriptEnabled } from "./run-paperclip-script-switch.js";
import { notUnreadStart } from "./unread-saved-conversation.fork.js";
import { nativeRunNeverOpened } from "./native-never-opened-run.js";
import { fellOpeningConversation } from "./fallen-start.fork.js";
import { goesOnForCalledOffStart } from "./called-off-start.fork.js";
import { preTurnFailure } from "./pre-turn-session.js";
import { FRESH_CONTINUATION_SUPERSEDED_KEY } from "../../agent-run-cancellation.js";
import type { KeptPiCrash } from "./native-terminal-hold.js";
import { failedOnlyOnControllerLease } from "../continuation-cause.js";
import { piModelRefusedBeforeTurn } from "./failed-before-provider-turn.js";
import { readProviderAttemptOutcome } from "./provider-attempt-outcome.js";
import { RUNNER_REVISION_MISMATCH_CODE } from "../runner-revision-mismatch.js";
import { NATIVE_PRE_DISPATCH_FAILURE_CODE } from "../heartbeat/run-failure-cause.js";
import { WORKSPACE_PROVIDER_FAILED_CODE, WORKSPACE_STORAGE_RETRY_CODES } from "../workspace-provider-failure.js";
import { claimedOnlyForRetry } from "./same-run-resume-disposition.js";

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
 *
 * While run_paperclip_script is switched off (the default), the served
 * contract is exactly the earlier v20 one: no runPaperclipScript policy and no
 * run_paperclip_script entry. See run-paperclip-script-switch.ts.
 */
export function nativeToolContractFingerprintForTarget(
  executionTargetKind: NativeToolExecutionTargetKind,
  providerKind?: NativeExecutionInput["provider"]["kind"],
  options?: { codeModeEnabled?: boolean; interactiveDecisionViewsEnabled?: boolean; liveApps?: boolean },
): string {
  // Ours: the deployment switch is the outer gate. While it is off (the default)
  // the served contract is exactly the earlier v20 one, whatever the instance's
  // Code Mode setting says, so a kept provider session resumes across builds.
  // While on, live app discovery uses v23 and legacy discovery uses v22.
  const scriptTool = runPaperclipScriptEnabled();
  const codeModeEnabled = scriptTool && options?.codeModeEnabled === true;
  return `sha256:${createHash("sha256")
    .update(
      JSON.stringify({
        schema: !scriptTool ? "paperclip.native-tool-contract.v20"
          : options?.liveApps ? "paperclip.native-tool-contract.v23" : "paperclip.native-tool-contract.v22",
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
          ...(scriptTool ? { runPaperclipScript: "experimental_enable_code_mode_gated.v1", codeModeEnabled } : {}),
          ...(options?.interactiveDecisionViewsEnabled ? { interactiveDecisionViewsEnabled: true } : {}),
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
          ...(codeModeEnabled ? [{ name: "run_paperclip_script", version: 1 }] : []),
        ],
      }),
    )
    .digest("hex")}`;
}

/** Default local-target fingerprint retained for callers and test fixtures. */
export const NATIVE_TOOL_CONTRACT_FINGERPRINT =
  nativeToolContractFingerprintForTarget("local");

/**
 * Previous-release Codex tool contract fingerprint (`v21`) retained for
 * cleanup, stopped-session replacement verification, and mid-run recovery
 * when an already-started run locked `v21` in `runnerProfileJson` prior to deploy
 * while new turns rotate onto `v22`.
 */
export function legacyV21CodexToolContractFingerprintForTarget(
  executionTargetKind: NativeToolExecutionTargetKind,
): string {
  return `sha256:${createHash("sha256")
    .update(
      JSON.stringify({
        schema: "paperclip.native-tool-contract.v21",
        executionTargetKind,
        advertisementPolicy: {
          readCurrentWakeComments: "always_advertised_binding_gated.v2",
          historicalChatAttachments:
            "always_advertised_conversation_binding_gated.v1",
          registerDeliverable: "verified_local_or_remote_workspace.v2",
          generateImage: "codex_openai_api_key_connection_server_key.v1",
          readChatAttachment: "always_advertised_run_scope_local_staging.v2",
          structuredHumanInput:
            "always_advertised_run_issue_agent_binding_gated_current_task_description.v2",
          semanticCompletion: "finish_accessible_deliverable_evidence.v4",
          runPaperclipScript: "always_advertised_standard_planning_ask.v1",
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
          { name: "run_paperclip_script", version: 1 },
        ],
      }),
    )
    .digest("hex")}`;
}

export const LEGACY_V21_LOCAL_CODEX_TOOL_CONTRACT_FINGERPRINT =
  legacyV21CodexToolContractFingerprintForTarget("local");

export const LEGACY_V21_REMOTE_CODEX_TOOL_CONTRACT_FINGERPRINT =
  legacyV21CodexToolContractFingerprintForTarget("remote");

/**
 * Returns `lockedFingerprint` when it is one of the server's valid native
 * tool-contract fingerprints for `(executionTargetKind, providerKind)` — either
 * the switch-selected contract (v20 or v22/v23), or, for Codex, the previous-release
 * `v21` contract. Rejects unrecognized, foreign-target, or foreign-provider
 * fingerprints by returning `undefined`.
 */
export function resolveValidLockedToolContractFingerprint(input: {
  executionTargetKind: NativeToolExecutionTargetKind;
  providerKind: NativeExecutionInput["provider"]["kind"];
  lockedFingerprint: unknown;
}): string | undefined {
  if (typeof input.lockedFingerprint !== "string" || input.lockedFingerprint.length === 0) {
    return undefined;
  }
  const allowed = new Set<string>();
  for (const liveApps of [false, true]) {
    for (const codeModeEnabled of [false, true]) {
      for (const interactiveDecisionViewsEnabled of [false, true]) {
        allowed.add(nativeToolContractFingerprintForTarget(input.executionTargetKind, input.providerKind, {
          codeModeEnabled, interactiveDecisionViewsEnabled, liveApps,
        }));
      }
    }
  }
  if (input.providerKind === "codex") {
    allowed.add(legacyV21CodexToolContractFingerprintForTarget(input.executionTargetKind));
  }
  return allowed.has(input.lockedFingerprint) ? input.lockedFingerprint : undefined;
}

/** The runner proved that this run's saved provider session cannot be
 * restored by the current runner build. Its checkpoint is not resumable. */
export const NATIVE_PROVIDER_STATE_INCOMPATIBLE = "native_provider_state_incompatible";
/** The provider ended this run's session with a failed terminal. */
const NATIVE_PROVIDER_TERMINAL_FAILED = "native_provider_terminal_failed";
const GITHUB_REVIEW_SUPERSEDED = "github_review_superseded";
const NATIVE_RESTART_RECOVERY_BLOCKED = "native_restart_recovery_blocked";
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
export const RETIRED_CASE_HANDOFF_CONTINUATION_CODE = "retired_case_handoff_continuation";

export function hasRetiredCaseHandoffContinuation(result: unknown): boolean {
  return record(record(result).continuation).kind === "case_handoff";
}

export function assertNoRetiredCaseHandoffResult(result: unknown): void {
  if (hasRetiredCaseHandoffContinuation(result)) {
    throw new NativeProviderStateIncompatibleError(
      `${RETIRED_CASE_HANDOFF_CONTINUATION_CODE}: saved run result uses retired continuation.kind case_handoff`,
    );
  }
}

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

export { NATIVE_SESSION_PROVIDER_EVENT_TYPES };

export async function nativeSessionProviderEvidence(
  db: Pick<Db, "select">,
  runIds: string[],
  companyId?: string,
): Promise<Set<string>> {
  if (!runIds.length) return new Set();
  const rows = await db
    .select({ runId: heartbeatRunEvents.runId })
    .from(heartbeatRunEvents)
    .where(
      and(
        // Fork: keep session selection inside the requesting company.
        companyId === undefined ? undefined : eq(heartbeatRunEvents.companyId, companyId),
        inArray(heartbeatRunEvents.runId, runIds),
        inArray(heartbeatRunEvents.eventType, NATIVE_SESSION_PROVIDER_EVENT_TYPES),
      ),
    )
    .groupBy(heartbeatRunEvents.runId);
  return new Set(rows.map((row) => row.runId));
}

// Fork: transient selection authority, not a field a stored run can supply.
const keptForSuccessor = Symbol("keptForSuccessor");
const retriedOpening = Symbol("retriedOpening");

type NativeSessionResumeSelection = {
  companyId: string;
  agentId: string;
  issueId: string;
  normalizedSessionId: string;
  currentRunId?: string;
  beforeCreatedAt: Date;
  /** Recovery discovery must retain an ineligible newest progress barrier. */
  includeProgressBarrier?: boolean;
  /** Fork: look for the last good turn behind starts that fell while the conversation opened, or that never reached a
   * Runner. Only for the journal to go on from. Admission keeps naming the fallen start itself, as its repeat must. */
  passFallenStarts?: boolean;
  /** Fork: runs that the caller has proved to have left the conversation as they found it. */
  passOver?: string[];
};

const INHERITED_CHECKPOINT_SOURCE_FIELDS = ["backendKind", "driverKind", "sessionId", "providerSessionId"] as const;

/** A cancelled stall can own the latest turn without publishing the task row. For the settings rule's
 * person check only, prove that this receiver gets that turn, not merely a run named in wake context.
 * Selection still checks the pin again before actually resuming. */
export async function stalledSettingsWriter(db: Db, input: NativeSessionResumeSelection & {
  currentRunId: string; previousRunId: string; pointerId: string; lastRunId: string;
}): Promise<string | undefined> {
  const source = await selectNativeSessionResumeBarrier(db, input, []);
  if (!source?.supersededByFreshContinuation || source.id !== input.previousRunId ||
      source.status !== "cancelled" || source.errorCode !== RUN_STALLED_CODE) return;
  const pin = await readKeptRestart(db, input, source);
  if (pin && !pin.stage && pin.pointerId === input.pointerId && pin.lastRunId === input.lastRunId &&
      pin.writerId === source.id) return source.id;
}

export async function findNativeSessionResumeRun(db: Db, input: NativeSessionResumeSelection) {
  if (!isNativeSessionId(input.normalizedSessionId)) {
    // TEST build only (smarty-dev#4605).
    try {
      warnNativeCheckpointNotAccepted("resume_session_id_valid", input.currentRunId, input.normalizedSessionId, true, false);
    } catch { /* measuring only */ }
    return null;
  }
  // Fork: this run goes on from the last saved turn. The turns behind it are neither resumed from nor searched again.
  const back = input.currentRunId ? await readLastSavedTurnPin(db, { companyId: input.companyId, runId: input.currentRunId }) : null;
  if (back) {
    // An unconfirmed submission can only go back to its own preceding save. Recheck late work and the
    // task pointer both at admission and when the controller asks for the journal.
    if (back.sandbox === "unconfirmed") {
      if (!input.currentRunId || !back.retry || back.retry.failedRunId !== back.lostRunId
        || back.missingRunIds.length !== 1 || back.missingRunIds[0] !== back.lostRunId || back.openingRunIds?.length) return null;
      const { savedBeforeRefusal } = await import("./last-saved-turn.fork.js");
      const proof = await savedBeforeRefusal(db, { ...input, sessionId: input.normalizedSessionId, runId: input.currentRunId });
      if (!proof?.submittedAt || proof.failedRunId !== back.lostRunId || proof.savedRunId !== back.savedRunId
        || proof.manifestSha256 !== back.retry.manifestSha256) return null;
    }
    const saved = await selectNativeSessionResumeBarrier(db, input, runsPassedOver(back));
    if (!saved || saved.id !== back.savedRunId || back.sandbox === "unconfirmed" && saved.supersededByFreshContinuation) return null;
    return back.retry && back.sandbox !== "unconfirmed" ? { ...saved, [retriedOpening]: back.retry.failedRunId } : saved;
  }
  const barrier = await selectNativeSessionResumeBarrier(db, input, input.passOver ?? [], { inspectRefusal: true });
  // An exact crash delivery can fail before it even has a checkpoint. Its process fields alone
  // must neither hide the writer nor authorize a second delivery of the crash retry.
  if (input.currentRunId && !input.passOver?.length && barrier?.status === "failed" && barrier.runnerProfileJson.driverKind === "pi_rpc"
    && (barrier.runnerProfileJson.sessionCheckpoint == null || barrier.errorCode === "native_checkpoint_resume_refused")) {
    const { savedBeforeRefusal } = await import("./last-saved-turn.fork.js");
    const proof = await savedBeforeRefusal(db, { ...input, sessionId: input.normalizedSessionId, runId: input.currentRunId });
    if (proof?.submittedAt === null && proof.failedRunId === barrier.id) {
      const writer = await selectNativeSessionResumeBarrier(db, input, [barrier.id]);
      if (writer?.id === proof.savedRunId && !writer.supersededByFreshContinuation) return writer;
    }
    if (!input.includeProgressBarrier && barrier.runnerProfileJson.sessionCheckpoint == null) return null;
  }
  // Fork: only this decision's successor may use the pin. An upload
  // failure is never a source; require the exact writer immediately behind it.
  if (barrier?.supersededByFreshContinuation && input.currentRunId && !input.includeProgressBarrier) {
    // Fork: nor is there a successor once the server's own start was called off. The next run of the same person takes its place.
    if (await goesOnForCalledOffStart(db, { ...input, runId: barrier.id }, input.currentRunId)) return { ...barrier, [keptForSuccessor]: input.currentRunId };
    const pin = await readKeptRestart(db, input, barrier);
    if (pin && !pin.stage) return { ...barrier, [keptForSuccessor]: input.currentRunId };
    if (pin?.stage) {
      for (const id of pin.uploads) {
        if (!await nativeRunHasNoProviderWork(db, input, id, { allowDispatchHandoff: true, allowProcessStartup: true })) return barrier;
      }
      const writer = await selectNativeSessionResumeBarrier(db, input, [...pin.uploads, ...pin.stopped ?? []]);
      if (writer?.id === pin.writerId && !writer.supersededByFreshContinuation &&
        nativeSha256(writer.runnerProfileJson.sessionCheckpoint) === pin.writerDigest) return writer;
    }
  }
  // A failed follow-up may have started a process/controller without a turn.
  // Select its inherited source only when every skipped run has no own
  // checkpoint, result or provider progress and inherited that exact session.
  // A run that failed only on a controller's lease before any provider work ran nothing in the session either,
  // whatever checkpoint it staged: it is passed over whatever its staged cursor or copied terminal.
  const skipped: NonNullable<typeof barrier>[] = [];
  const untouched = new Set<string>();
  let selected = barrier;
  while (selected && skipped.length < NATIVE_RESUME_CANDIDATE_WINDOW) {
    if (await isUntouchedControllerLeaseFailure(db, input, selected)) untouched.add(selected.id);
    else if (!await isUnstartedInheritedFollowUp(db, input, selected)) break;
    skipped.push(selected);
    selected = await selectNativeSessionResumeBarrier(db, input, skipped.map(run => run.id));
  }
  if (!skipped.length) return selected;
  const source = record(selected?.runnerProfileJson.sessionCheckpoint);
  const inherited = selected !== null && typeof source.sessionId === "string" && skipped.every(run => {
    if (untouched.has(run.id)) return true;
    const checkpoint = record(run.runnerProfileJson.sessionCheckpoint);
    return INHERITED_CHECKPOINT_SOURCE_FIELDS.every(field => checkpoint[field] === source[field]) &&
      // A staged follower may inherit a non-null committed cursor. It is not
      // new progress, but it must still be the exact source cursor.
      (checkpoint.cursor == null || isDeepStrictEqual(checkpoint.cursor, source.cursor));
  });
  return inherited ? selected : barrier;
}

/** Fork: the newest run of this session but these. The caller proves of each of them that it says nothing more than the run before it. */
export function findNativeSessionRunBefore(db: Db, input: NativeSessionResumeSelection, runIds: string[]) {
  return selectNativeSessionResumeBarrier(db, input, runIds);
}

const PRE_TURN_UNSTARTED_FAILURE_CODES = new Set<string>([
  RUNNER_REVISION_MISMATCH_CODE,
  NATIVE_PRE_DISPATCH_FAILURE_CODE,
  "native_continuation_requires_reconciliation",
  WORKSPACE_PROVIDER_FAILED_CODE,
  ...WORKSPACE_STORAGE_RETRY_CODES,
]);

/**
 * A later run of the session that failed only because a controller's lease or hand-over did not complete
 * (`failedOnlyOnControllerLease`), settled, and did no provider work: no process of its own, no turn, no provider
 * event, no result, no controller checkpoint of its own. A controller may have claimed it and its dispatch may have
 * been handed off; the checkpoint it staged (a copy of its source's, with a cursor of its own) is not work. A
 * person's Stop of it, any provider work, or an unsettled outcome is not passed over.
 */
async function isUntouchedControllerLeaseFailure(db: Db, input: NativeSessionResumeSelection,
  run: { id: string; runtimeMode: string | null; status: string; errorCode: string | null }): Promise<boolean> {
  if (run.runtimeMode !== "native" || run.status !== "failed" || run.errorCode === NATIVE_PROVIDER_TERMINAL_FAILED) return false;
  const [evidence] = await db.select({
    errorCode: heartbeatRuns.errorCode, error: heartbeatRuns.error, contextSnapshot: heartbeatRuns.contextSnapshot,
    resultJson: heartbeatRuns.resultJson,
    sessionIdAfter: heartbeatRuns.sessionIdAfter, processPid: heartbeatRuns.processPid, processGroupId: heartbeatRuns.processGroupId,
    processStartedAt: heartbeatRuns.processStartedAt, profile: heartbeatRuns.runnerProfileJson,
    providerWorkStarted: sql<unknown>`${heartbeatRuns.resultJson}#>'{executionRecovery,providerWorkStarted}'`,
    personStop: sql<boolean | null>`${heartbeatRuns.resultJson}->>'cancelledByActorType' = 'user' or
      (${heartbeatRuns.resultJson}#>>'{cancellation,source}' = 'operator' and ${heartbeatRuns.resultJson}#>>'{cancellation,initiator,type}' = 'user')`,
    phase: nativeRunFinalizations.phase, failureCode: nativeRunFinalizations.failureCode,
    resultId: nativeRunFinalizations.resultId, leaseOwner: nativeRunFinalizations.leaseOwner,
    processStart: sql<boolean>`exists (select 1 from ${heartbeatRunEvents}
      where ${heartbeatRunEvents.companyId} = ${heartbeatRuns.companyId} and ${heartbeatRunEvents.runId} = ${heartbeatRuns.id}
        and ${heartbeatRunEvents.eventType} in (${sql.join(OWN_PROCESS_START_EVENT_TYPES.map(type => sql`${type}`), sql`, `)}))`,
    committedTurn: sql<boolean>`exists (select 1 from ${heartbeatRunEvents}
      where ${heartbeatRunEvents.companyId} = ${heartbeatRuns.companyId} and ${heartbeatRunEvents.runId} = ${heartbeatRuns.id}
        and (${heartbeatRunEvents.eventType} in ('turn.accepted', 'turn.started', 'turn.completed') or ${heartbeatRunEvents.eventType} like 'item.%'
          or ${heartbeatRunEvents.eventType} like 'tool.%'))`,
    controllerCheckpoint: sql<boolean>`exists (select 1 from ${nativeRunnerCheckpoints}
      where ${nativeRunnerCheckpoints.companyId} = ${heartbeatRuns.companyId} and ${nativeRunnerCheckpoints.runId} = ${heartbeatRuns.id})`,
    result: sql<boolean>`exists (select 1 from ${nativeRunResults}
      where ${nativeRunResults.companyId} = ${heartbeatRuns.companyId} and ${nativeRunResults.runId} = ${heartbeatRuns.id})`,
  }).from(heartbeatRuns).leftJoin(nativeRunFinalizations, and(
    eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId),
    eq(nativeRunFinalizations.issueId, input.issueId),
  )).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
    eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId))).limit(1);
  if (!evidence || !failedOnlyOnControllerLease(evidence)) return false;
  const checkpoint = record(evidence.profile?.sessionCheckpoint);
  if (evidence.personStop || evidence.sessionIdAfter !== null || evidence.processPid !== null || evidence.processGroupId !== null
    || evidence.processStartedAt !== null || evidence.processStart || evidence.committedTurn || evidence.controllerCheckpoint
    || evidence.result || evidence.resultId !== null || evidence.providerWorkStarted === true
    || evidence.phase !== "terminal_failure" || evidence.leaseOwner !== null
    || evidence.failureCode === NATIVE_PROVIDER_TERMINAL_FAILED
    || record(evidence.profile?.nativeControllerRecovery).schema === "paperclip.native-controller-recovery.v1"
    || checkpoint.activeTurnId != null
    || (Array.isArray(checkpoint.pendingRuntimeRequests) && checkpoint.pendingRuntimeRequests.length > 0)) return false;
  if (await readProviderAttemptOutcome(db, { companyId: input.companyId, runId: run.id, sinceSeq: 0 }) !== "provider_not_started") return false;
  return !(await nativeSessionProviderEvidence(db, [run.id], input.companyId)).has(run.id);
}

/** Ordinary inherited followers can start a process/controller without a turn. */
async function isUnstartedInheritedFollowUp(
  db: Db,
  input: NativeSessionResumeSelection,
  run: { id: string; runtimeMode: string | null; status: string; errorCode: string | null;
    supersededByFreshContinuation: boolean;
    processPid: number | null; processGroupId: number | null; processStartedAt: Date | null;
    runnerProfileJson: { sessionCheckpoint: unknown; nativeControllerRecovery: unknown; driverKind?: string } },
): Promise<boolean> {
  const checkpoint = record(run.runnerProfileJson.sessionCheckpoint);
  const identity = record(checkpoint.identity);
  if (run.runtimeMode !== "native" || !["failed", "cancelled"].includes(run.status) ||
      run.errorCode === NATIVE_PROVIDER_TERMINAL_FAILED ||
      record(run.runnerProfileJson.nativeControllerRecovery).schema === "paperclip.native-controller-recovery.v1" ||
      identity.sessionId !== input.normalizedSessionId || typeof identity.runId !== "string" ||
      checkpoint.activeTurnId != null || (Array.isArray(checkpoint.pendingRuntimeRequests) && checkpoint.pendingRuntimeRequests.length > 0)) return false;
  // A recorded continuation revokes the failed writer, not the predecessor's conversation.
  // Only skip it to the exact inherited checkpoint (source fields and cursor checked above).
  if (run.status === "failed" && identity.runId === run.id && identity.companyId === input.companyId
    && identity.agentId === input.agentId && identity.issueId === input.issueId && checkpoint.cursor == null) {
    // Fork: a pre-turn failure can still belong to a live or retrying coordinator.
    const failed = await preTurnFailure(db, { ...input, runId: run.id });
    if (failed) return failed.lease === null && (failed.phase === null || failed.phase === "terminal_failure")
      && !(await nativeSessionProviderEvidence(db, [run.id], input.companyId)).has(run.id);
    if (input.passFallenStarts && checkpoint.terminal == null && run.runnerProfileJson.nativeControllerRecovery == null
      && (await fellOpeningConversation(db, { ...input, runId: run.id }) || (!await hasNativeExecutionStartEvidence(db, { companyId: input.companyId, id: run.id })
        && await nativeRunHasNoProviderWork(db, input, run.id, { allowDispatchHandoff: true, allowProcessStartup: true })))
      && !(await nativeSessionProviderEvidence(db, [run.id], input.companyId)).has(run.id)) return true;
  }
  if (run.supersededByFreshContinuation) return false;
  // Fork: the controller journal can exist without any provider work. Only
  // pass over a proved refusal of this exact inherited checkpoint; the caller
  // still compares both provider ids and the cursor against the writer.
  if (!input.includeProgressBarrier && run.status === "failed" && identity.runId === run.id &&
      identity.companyId === input.companyId && identity.issueId === input.issueId && identity.agentId === input.agentId &&
      checkpoint.driverKind === "pi_rpc" && checkpoint.terminal == null && checkpoint.semanticResult == null &&
      piModelRefusedBeforeTurn({ ...run, driverKind: run.runnerProfileJson.driverKind ?? null })) return true;
  // Upstream: a failed run that never opened its session left no provider work. Upstream takes this shortcut only for
  // a run with no process identity, its own session identity, no cursor and no controller recovery; any of those may
  // mean a turn started.
  if (run.status === "failed" && checkpoint.terminal == null && run.processPid === null && run.processGroupId === null
    && run.processStartedAt === null && identity.runId === run.id && checkpoint.cursor === null
    && run.runnerProfileJson.nativeControllerRecovery == null
    && await nativeRunNeverOpened(db, { ...input, runId: run.id })) return true;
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
    attempt: nativeRunFinalizations.attempt, recoveryHistory: nativeRunFinalizations.recoveryHistory,
    controllerBootId: nativeRunFinalizations.controllerBootId, controllerGeneration: nativeRunFinalizations.controllerGeneration,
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
    evidence.processStartedAt === null && evidence.leaseOwner === null &&
    // Fork: the server's own retry names its controller before it is prepared. That is no executor's claim.
    (evidence.controllerPid === null || claimedOnlyForRetry(evidence)) && !evidence.processStart)) &&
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
  return !(await nativeSessionProviderEvidence(db, [runId], input.companyId)).has(runId);
}

const consumer = alias(heartbeatRuns, "resume_consumer");

async function selectNativeSessionResumeBarrier(db: Db, input: NativeSessionResumeSelection, skippedRunIds: string[],
  { inspectRefusal = false }: { inspectRefusal?: boolean } = {}) {
  const scope = and(
    input.currentRunId ? ne(heartbeatRuns.id, input.currentRunId) : undefined,
    eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.agentId, input.agentId),
    eq(heartbeatRuns.nativeIssueId, input.issueId),
    eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId),
    notUnreadStart(), // Fork
  );
  // Fork: the newest state is the one of the run that worked last, not of the run made last. The window sorts plain
  // columns before anything reads a profile or an event.
  // Physical reads without a receiving run are offline archive and migration checks, not live restores.
  const archive = input.includeProgressBarrier && !input.currentRunId;
  const recent = db.$with("native_resume_recent").as(db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(scope)
    .orderBy(sql`${heartbeatRuns.finishedAt} desc nulls first`, desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id))
    .limit(NATIVE_RESUME_CANDIDATE_WINDOW));
  const candidates = db.$with("native_resume_candidates").as(db
    .select({
      id: heartbeatRuns.id,
      runtimeMode: heartbeatRuns.runtimeMode,
      status: heartbeatRuns.status,
      errorCode: heartbeatRuns.errorCode,
      driverKind: heartbeatRuns.driverKind,
      sessionIdAfter: heartbeatRuns.sessionIdAfter,
      createdAt: heartbeatRuns.createdAt,
      processPid: heartbeatRuns.processPid,
      processGroupId: heartbeatRuns.processGroupId,
      processStartedAt: heartbeatRuns.processStartedAt,
      hasCheckpoint: sql<boolean>`coalesce(${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint' <> 'null'::jsonb, false)`.as("has_checkpoint"),
      workedAt: (archive ? archiveWorkAt() : lastWorkedAt()).as("worked_at"),
      claimedAt: sql<Date>`coalesce(${lastClaimAt()}, ${heartbeatRuns.createdAt})`.as("claimed_at"),
      begunAnew: sql<boolean>`coalesce(${heartbeatRuns.resultJson} ? ${FRESH_CONTINUATION_SUPERSEDED_KEY}, false)`.as("begun_anew"),
    })
    .from(heartbeatRuns)
    .where(and(scope, inArray(heartbeatRuns.id, db.select({ id: recent.id }).from(recent)))));
  const terminalStatuses = [...LEGACY_RETRY_SOURCE_TERMINAL_STATUSES];
  const progress = db.$with("native_resume_progress").as(db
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
          eq(heartbeatRunEvents.companyId, input.companyId),
          eq(heartbeatRunEvents.runId, candidates.id),
          or(inArray(heartbeatRunEvents.eventType, NATIVE_SESSION_PROVIDER_EVENT_TYPES),
            and(eq(candidates.driverKind, "pi_rpc"), sql`${heartbeatRunEvents.eventType} ~ '^(turn|tool|semantic_tool|item)[.]'`,
              conversationsGoBack() ? undefined : ne(heartbeatRunEvents.eventType, "turn.submitted"))),
        ))),
    ))));
  // Fork: a run that has not ended has no last save yet. The newest-made one still stands in the way, whenever it last worked,
  // and past any other open run only the newest-made state is taken, as before.
  const newestMade = sql`(select made.id from ${progress} made order by made.created_at desc, made.id desc limit 1)`;
  const barrier = db.$with("native_resume_barrier").as(db
    .select()
    .from(progress)
    .orderBy(
      desc(and(not(inArray(progress.status, terminalStatuses)), sql`${progress.id} = ${newestMade}`)!),
      // A decision to begin anew after a run stands over every run claimed before it. Their late events do not lift it.
      sql`exists (select 1 from ${progress} decided where decided.begun_anew and decided.claimed_at > ${progress}.claimed_at)`,
      sql`${progress.workedAt} desc nulls last`, desc(progress.createdAt), desc(progress.id))
    .limit(1));
  // Fork: a run that has done nothing yet starts now, whenever it was made: every run known to have worked and ended is
  // before it. The creation cut stays for a run that has begun, for a state without any record of when it was saved, and
  // while any other run of the conversation has not ended.
  const startsNow = input.currentRunId ? exists(db.select({ id: consumer.id }).from(consumer).where(and(
    eq(consumer.id, input.currentRunId), eq(consumer.companyId, input.companyId), eq(consumer.agentId, input.agentId),
    inArray(consumer.status, ["queued", "running"]), isNull(consumer.processPid), isNull(consumer.processGroupId), isNull(consumer.processStartedAt),
    isNull(consumer.sessionIdAfter), isNull(consumer.nativePhase),
    sql`coalesce(${consumer.runnerProfileJson}->'sessionCheckpoint', 'null'::jsonb) = 'null'::jsonb`,
    sql`coalesce(${consumer.runnerProfileJson}->'nativeExecutionInput', 'null'::jsonb) = 'null'::jsonb`,
    notExists(db.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, input.currentRunId)))),
    notExists(db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRunEvents.runId, input.currentRunId),
      inArray(heartbeatRunEvents.eventType, [...NATIVE_SESSION_PROVIDER_EVENT_TYPES, ...OWN_PROCESS_START_EVENT_TYPES]))))))) : undefined;
  const madeInTime = sql`date_trunc('milliseconds', ${barrier.createdAt}) <= ${input.beforeCreatedAt.toISOString()}::timestamptz`;
  // With an open peer only the newest-made state, made in time, can be used. Recovery must see a
  // refused barrier, not an empty history that might be mistaken for permission to start fresh.
  const peerAllows = or(
    notExists(db.select({ id: progress.id }).from(progress).where(not(inArray(progress.status, terminalStatuses)))),
    and(sql`${barrier.id} = ${newestMade}`, madeInTime),
  )!;
  const [run] = await db.with(recent, candidates, progress, barrier)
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
      ...(input.includeProgressBarrier && input.currentRunId ? { blockedByOpenPeer: sql<boolean>`not (${peerAllows})` } : {}),
      supersededByFreshContinuation: sql<boolean>`coalesce(${heartbeatRuns.resultJson} ? ${FRESH_CONTINUATION_SUPERSEDED_KEY}, false)`,
      createdAt: heartbeatRuns.createdAt,
      processPid: heartbeatRuns.processPid,
      processGroupId: heartbeatRuns.processGroupId,
      processStartedAt: heartbeatRuns.processStartedAt,
      runnerProfileJson: sql<{
        nativeToolContractFingerprint: unknown;
        nativeExecutionInput: unknown;
        sessionCheckpoint: unknown;
        nativeControllerRecovery: unknown;
        driverKind?: string;
        failedBeforeProviderTurn?: unknown;
        nativeProviderStateUnsaved?: unknown;
        nativeDeliveredAssignmentDigest?: unknown;
      }>`jsonb_build_object(
        'nativeToolContractFingerprint', ${heartbeatRuns.runnerProfileJson}->'nativeToolContractFingerprint',
        'nativeExecutionInput', ${heartbeatRuns.runnerProfileJson}->'nativeExecutionInput',
        'sessionCheckpoint', ${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint',
        'nativeControllerRecovery', ${heartbeatRuns.runnerProfileJson}->'nativeControllerRecovery',
        '${sql.raw(NATIVE_PROVIDER_STATE_UNSAVED_KEY)}', ${heartbeatRuns.runnerProfileJson}->'${sql.raw(NATIVE_PROVIDER_STATE_UNSAVED_KEY)}'
      ) || jsonb_strip_nulls(jsonb_build_object(
        'driverKind', ${heartbeatRuns.driverKind},
        'failedBeforeProviderTurn', ${heartbeatRuns.runnerProfileJson}->'failedBeforeProviderTurn',
        'nativeDeliveredAssignmentDigest', ${heartbeatRuns.runnerProfileJson}->'nativeDeliveredAssignmentDigest'
      ))`,
      // The wake, the canonical brief, and a session control run's markers only when present (it submitted no brief).
      contextSnapshot: sql<{
        paperclipWake: unknown;
        paperclipIssue: unknown;
        leavesWaitingMessages?: boolean;
        contextCompactionRequestId?: unknown;
        goalControlRequestId?: unknown;
        resumeSessionGoalHeartbeat?: unknown;
      }>`jsonb_build_object(
        'paperclipWake', ${heartbeatRuns.contextSnapshot}->'paperclipWake',
        'paperclipIssue', case when jsonb_typeof(${heartbeatRuns.contextSnapshot}->'paperclipIssue') = 'object'
          then (select coalesce(jsonb_object_agg(brief.key, brief.value), '{}'::jsonb)
            from jsonb_each(${heartbeatRuns.contextSnapshot}->'paperclipIssue') as brief
            where brief.key in ('id', 'title', 'description')) else ${heartbeatRuns.contextSnapshot}->'paperclipIssue' end
      ) || jsonb_strip_nulls(jsonb_build_object(
        'leavesWaitingMessages', ${heartbeatRuns.contextSnapshot}->'leavesWaitingMessages',
        'contextCompactionRequestId', ${heartbeatRuns.contextSnapshot}->'contextCompactionRequestId',
        'goalControlRequestId', ${heartbeatRuns.contextSnapshot}->'goalControlRequestId',
        'resumeSessionGoalHeartbeat', ${heartbeatRuns.contextSnapshot}->'resumeSessionGoalHeartbeat'
      ))`,
    })
    .from(heartbeatRuns)
    .innerJoin(barrier, eq(heartbeatRuns.id, barrier.id))
    .where(and(
      ...(input.includeProgressBarrier ? [] : [
        eq(barrier.runtimeMode, "native"),
        inArray(barrier.status, terminalStatuses),
        or(eq(barrier.hasCheckpoint, true), inspectRefusal && input.currentRunId ? and(eq(barrier.status, "failed"), eq(barrier.driverKind, "pi_rpc")) : undefined),
        peerAllows,
        or(madeInTime, startsNow && and(isNotNull(barrier.workedAt), startsNow)),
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
    await nativeSessionProviderEvidence(db, [input.run.id], input.execution.binding.companyId)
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

/**
 * Whether a digest made from a whole provider names one that the resume accepts from an earlier run. A digest cannot be read back, so the
 * models that this conversation's runs recorded are tried in the current provider's place. A match proves that all the rest is the same.
 * Another route is another account (conversation-keep-rule.fork.ts, reason 3). It never opens such a save, also when that rule is off.
 */
export function matchesSavedNativeSessionProvider(
  provider: SessionProvider,
  earlierModels: readonly string[],
  matches: (saved: SessionProvider) => boolean,
): boolean {
  if (matches(provider) || matchesNativeSessionProviderLevelVariant(provider, matches)) return true;
  if (provider.kind !== "pi_rpc") return false;
  return earlierModels.some(model => {
    const saved: SessionProvider = { ...provider, model };
    return sameModelRoute(model, provider.model ?? null) && nativeSessionProvidersMatchAcrossPiSelections(saved, provider) &&
      (matches(saved) || matchesNativeSessionProviderLevelVariant(saved, matches));
  });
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

/** Fork: whether a saved run worked in another folder than this one, for the reason the person reads. Decides nothing. */
export function nativeWorkspaceDiffers(previousRun: { id: string; runnerProfileJson: unknown }, currentExecution: NativeExecutionInput,
  assignedRemoteRoot: string | null): boolean {
  const profile = record(previousRun.runnerProfileJson);
  try {
    const savedRoot = record(profile.sessionCheckpoint).workingDirectory;
    return !sameWorkspaceScope({ previousExecution: parseNativeExecutionInput(profile.nativeExecutionInput), previousRunId: previousRun.id, currentExecution })
      || (typeof savedRoot === "string" && savedRoot.startsWith("/") && assignedRemoteRoot?.startsWith("/") === true && savedRoot !== assignedRemoteRoot);
  } catch { return false; }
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
  /** Fork: the keep rule kept this exact saved task session (conversation-keep-rule.fork.ts): any change of settings. */
  allowPiSettingsChange?: boolean;
  antigravitySourceRunId?: string;
  /** The fingerprint verified the prior guidance and app selection of this task session. */
  allowPiConnectionNotice?: ReadonlyArray<ConnectionReplay>;
  /** Resume only this exact session: a refused resume is reported, never answered by archiving it and opening a
   * replacement. A blocker continuation that kept its task session (no fresh-session request) sets this. */
  requireSameSession?: boolean;
  /** null = the requested crash resume has no matching watchdog delivery. */
  keptPiCrash?: KeptPiCrash | null;
  vetoPiPromptComposition?: boolean;
  piLegacyMcpDigest?: string;
  codeModeEnabled?: boolean;
  interactiveDecisionViewsEnabled?: boolean;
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
        piLegacyMcpDigest: input.piLegacyMcpDigest,
        antigravitySourceRunId: input.antigravitySourceRunId,
        vetoPiPromptComposition: input.vetoPiPromptComposition,
        executionTargetKind: input.executionTargetKind,
        assignedRemoteRoot: input.assignedRemoteRoot,
        toolRefreshOnResume: input.toolRefreshOnResume,
        refreshTools: input.refreshTools,
        allowPiSkillVersionChange: input.allowPiSkillVersionChange,
        allowPiInstructionChange: input.allowPiInstructionChange,
        allowPiSettingsChange: input.allowPiSettingsChange,
        allowPiConnectionNotice: input.allowPiConnectionNotice,
        requireSameSession: input.requireSameSession,
        keptPiCrash: input.keptPiCrash,
        codeModeEnabled: input.codeModeEnabled,
        interactiveDecisionViewsEnabled: input.interactiveDecisionViewsEnabled,
      });
      if (retainedCheckpoint) return { execution: retainedFormat, checkpoint: retainedCheckpoint, normalizedSessionId: input.normalizedSessionId };
    }
  }
  const checkpoint = input.previousRun
    ? rebindNativeSessionCheckpoint({
        previousRun: input.previousRun,
        currentExecution: execution,
        piLegacyMcpDigest: input.piLegacyMcpDigest,
        antigravitySourceRunId: input.antigravitySourceRunId,
        vetoPiPromptComposition: input.vetoPiPromptComposition,
        executionTargetKind: input.executionTargetKind,
        assignedRemoteRoot: input.assignedRemoteRoot,
        toolRefreshOnResume: input.toolRefreshOnResume,
        refreshTools: input.refreshTools,
        allowPiSkillVersionChange: input.allowPiSkillVersionChange,
        allowPiInstructionChange: input.allowPiInstructionChange,
        allowPiSettingsChange: input.allowPiSettingsChange,
        allowPiConnectionNotice: input.allowPiConnectionNotice,
        requireSameSession: input.requireSameSession,
        keptPiCrash: input.keptPiCrash,
        codeModeEnabled: input.codeModeEnabled,
        interactiveDecisionViewsEnabled: input.interactiveDecisionViewsEnabled,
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
  // No bootstrap fallback for this delivery. The executor settles the missing rebind as a
  // permanent checkpoint refusal under its lease, before it dispatches to the provider.
  if (input.keptPiCrash !== undefined) return { execution, checkpoint: null, normalizedSessionId: input.normalizedSessionId };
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
  if (liveAppContext(previous) !== liveAppContext(current)) return false;
  // A live snapshot pins the contract only. A driver that retains yesterday's
  // declarations cannot safely resume it without refreshing the tools.
  if (liveAppContext(current) && !toolRefreshOnResume) return false;
  return previous.aggregateDigest === current.aggregateDigest ||
    (toolRefreshOnResume === true && canonicalNativeRuntimeContextDigest({ ...previous, mcp: current.mcp }) === current.aggregateDigest);
}

/**
 * smarty-dev#25608: a Pi launch, a resumed session included, reads its selected
 * skills from a fresh lease (--skill) and lists them at startup. A new saved
 * version or an added selected skill therefore reaches a resumed Pi session.
 * Key, runtime name and every other runtime-context input must still match;
 * unversioned skills keep their exact bundle. Only a cold resume may use this:
 * a live warm process still holds its admitted lease and is never reattached.
 */
export function piSkillVersionsOnlyChanged(
  previous: NativeRuntimeContextSnapshot,
  current: NativeRuntimeContextSnapshot,
  toolRefreshOnResume?: boolean,
): boolean {
  const replayed = replayedSkillVersions(previous, current);
  return replayed !== null && replayed.changed && canonicalNativeRuntimeContextDigest({
    ...previous, skills: replayed.skills, ...(toolRefreshOnResume === true ? { mcp: current.mcp } : {}),
  }) === current.aggregateDigest;
}

/** Every prior key and runtime name must survive. Only selected, versioned skills can be added. */
function replayedSkillVersions(previous: NativeRuntimeContextSnapshot, current: NativeRuntimeContextSnapshot) {
  const currentByKey = new Map(current.skills.map(skill => [skill.key, skill]));
  if (currentByKey.size !== current.skills.length) return null;
  let changed = false;
  for (const skill of previous.skills) {
    const next = currentByKey.get(skill.key);
    if (!next || next.runtimeName !== skill.runtimeName) return null;
    currentByKey.delete(skill.key);
    if (next.versionId === skill.versionId) {
      if (next.bundle.digest !== skill.bundle.digest) return null;
    } else {
      if (!skill.versionId || !next.versionId) return null;
      changed = true;
    }
  }
  // Automatic app and connector files need their own authorization.
  for (const added of currentByKey.values()) if (!added.versionId) return null;
  return { changed: changed || currentByKey.size > 0, skills: current.skills };
}

/**
 * Fork (pi_rpc): a skill version bump together with an edit of the agent's instructions. Each reaches a resumed Pi session at its next
 * launch (the skill lease, the instructions text), and each is accepted alone under its own authority. Together they are accepted when
 * both changed and everything else about the runtime context still matches. The caller applies it only under both authorities.
 */
export function piSkillVersionsAndInstructionsChanged(
  previous: NativeRuntimeContextSnapshot,
  current: NativeRuntimeContextSnapshot,
  toolRefreshOnResume?: boolean,
): boolean {
  if (JSON.stringify(previous.instructions) === JSON.stringify(current.instructions)) return false;
  const replayed = replayedSkillVersions(previous, current);
  return replayed !== null && replayed.changed && canonicalNativeRuntimeContextDigest({
    ...previous, skills: replayed.skills, instructions: current.instructions, ...(toolRefreshOnResume === true ? { mcp: current.mcp } : {}),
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

type PiReplayAuthority = {
  toolRefreshOnResume?: boolean;
  allowPiSkillVersionChange?: boolean;
  allowPiInstructionChange?: boolean;
};

function piReplayMatches(saved: NativeRuntimeContextSnapshot, current: NativeRuntimeContextSnapshot,
  { toolRefreshOnResume, allowPiSkillVersionChange, allowPiInstructionChange }: PiReplayAuthority): boolean {
  return nativeRuntimeContextsMatch(saved, current, toolRefreshOnResume) ||
    (allowPiSkillVersionChange === true && piSkillVersionsOnlyChanged(saved, current, toolRefreshOnResume)) ||
    (allowPiInstructionChange === true && piInstructionsOnlyChanged(saved, current, toolRefreshOnResume)) ||
    (allowPiSkillVersionChange === true && allowPiInstructionChange === true &&
      piSkillVersionsAndInstructionsChanged(saved, current, toolRefreshOnResume));
}

/**
 * Fork: the one authority for a change of settings, given by the keep rule for this exact saved session. Instructions, app
 * notes and skills are what a new Pi launch reads afresh, so they may differ, together with a release's prompt. The rest of
 * the context must match, as must everything the callers compare: the tool contract, the binding, the folder, the work and
 * home modes, the driver. Only a cold resume may use it: a live process has the settings it was started with.
 */
export function piSettingsOnlyChanged(previous: NativeRuntimeContextSnapshot, current: NativeRuntimeContextSnapshot,
  toolRefreshOnResume?: boolean): boolean {
  if (!isDeepStrictEqual(previous.prompt, current.prompt) && previous.prompt.revision === current.prompt.revision) return false;
  const { aggregateDigest: _digest, connectionInstructions: _notes, ...rest } = previous;
  return canonicalNativeRuntimeContextDigest({
    ...rest, prompt: current.prompt, instructions: current.instructions, skills: current.skills,
    ...(current.connectionInstructions ? { connectionInstructions: current.connectionInstructions } : {}),
    ...(toolRefreshOnResume === true ? { mcp: current.mcp } : {}),
  }) === current.aggregateDigest;
}

/** Pi reads the release prompt at launch. Substitute only that part, then apply the same
 * independent replay checks as a same-release turn. This never authorizes live process reuse. */
export function piRuntimePromptRefreshMatches(previous: NativeExecutionInput, current: NativeExecutionInput,
  authority?: PiReplayAuthority): boolean {
  if (!("runtimeContext" in previous && "runtimeContext" in current)) return false;
  if (previous.provider.kind !== "pi_rpc" || current.provider.kind !== "pi_rpc") return false;
  const saved = previous.runtimeContext, next = current.runtimeContext;
  if (isDeepStrictEqual(saved.prompt, next.prompt)) return false;
  const refreshed = { ...saved, prompt: next.prompt };
  refreshed.aggregateDigest = canonicalNativeRuntimeContextDigest(refreshed);
  // Fork: keep the prompt-only exception exact. A new Pi launch can also
  // apply an admitted model or thinking level, but only on another release
  // and run of this same conversation with all other replay gates intact.
  if (refreshed.aggregateDigest === next.aggregateDigest && nativeSessionProvidersMatch(previous.provider, current.provider)) return true;
  return authority !== undefined && saved.prompt.revision !== next.prompt.revision &&
    previous.binding.runId !== current.binding.runId && previous.binding.issueId === current.binding.issueId &&
    previous.binding.agentId === current.binding.agentId && previous.binding.companyId === current.binding.companyId &&
    !!previous.session.normalizedSessionId && previous.session.normalizedSessionId === current.session.normalizedSessionId &&
    nativeSessionProvidersMatch(previous.provider, current.provider, true) &&
    isDeepStrictEqual(saved.connectionInstructions, next.connectionInstructions) &&
    piReplayMatches(refreshed, next, authority);
}

/**
 * Compare the previous Pi context with this turn's connection selection substituted. Require either the exact
 * availability change verified at preparation, or a saved block with the verified legacy notice appended.
 * The result is for comparison only: the next launch takes the current instructions and skill lease.
 */
export function piConnectionNoticeMoved(
  previous: NativeRuntimeContextSnapshot,
  current: NativeRuntimeContextSnapshot,
  omissions: ReadonlyArray<ConnectionReplay> | undefined,
): NativeRuntimeContextSnapshot | null {
  const saved = previous.connectionInstructions, standing = current.connectionInstructions ?? null;
  if (!omissions?.length || isDeepStrictEqual(saved ?? null, standing)) return null;
  if (omissions.length === 1 && "availability" in omissions[0]!) {
    const { from, to, removed, added } = omissions[0].availability;
    const digest = (block: typeof saved | null) => block ? createHash("sha256").update(block.text).digest("hex") : null;
    if (digest(saved) !== from || digest(standing) !== to || (saved?.digest ?? null) !== from || (standing?.digest ?? null) !== to) return null;
    // Only whole approved app skills from the sources that changed availability can move. The usual matcher below
    // still checks every other skill (including version replay), the prompt, instructions and tool contract.
    const skills = [...previous.skills];
    for (const [key, name, bundle] of removed) {
      const index = skills.findIndex(s => s.key === key && s.runtimeName === name && s.bundle.digest === bundle && s.versionId === null);
      if (index < 0 || current.skills.some(s => s.key === key)) return null;
      skills.splice(index, 1);
    }
    for (const [key, name, bundle] of added) {
      const skill = current.skills.find(s => s.key === key && s.runtimeName === name && s.bundle.digest === bundle && s.versionId === null);
      if (!skill || skills.some(s => s.key === key)) return null;
      skills.push(skill);
    }
    previous = { ...previous, skills };
  } else {
    const notices = omissions.filter(o => "id" in o);
    if (!saved || notices.length !== omissions.length || !isDeepStrictEqual(connectionInstructionsWithUnavailableNotice(standing, notices), saved)) return null;
  }
  const { aggregateDigest: _digest, connectionInstructions: _saved, ...parts } = previous;
  const moved = { ...parts, ...(standing ? { connectionInstructions: standing } : {}) };
  return { ...moved, aggregateDigest: canonicalNativeRuntimeContextDigest(moved) } as NativeRuntimeContextSnapshot;
}

/** Fork: the prompt revisions that were in use while the saved context still held the agent's assigned tools. The change
 * to live discovery came without a prompt change, so a session with v9 can hold either form. */
export const ASSIGNED_TOOL_PROMPT_REVISIONS: ReadonlySet<string> = new Set(["paperclip-execution.v8", "paperclip-execution.v9"]);

// Fork: verify the selected legacy assignment and its owner. Only the comparison
// copy gets the live contract; no old tool declarations are carried forward.
export function piLiveAppComparison(previous: NativeExecutionInput, current: NativeExecutionInput,
  options: { toolRefreshOnResume?: boolean; piLegacyMcpDigest?: string }): NativeExecutionInput {
  const digest = options.piLegacyMcpDigest;
  if (!digest || !options.toolRefreshOnResume || !/^[a-f0-9]{64}$/.test(digest) ||
      previous.provider.kind !== "pi_rpc" || current.provider.kind !== "pi_rpc" ||
      previous.binding.runId === current.binding.runId || previous.binding.companyId !== current.binding.companyId ||
      previous.binding.agentId !== current.binding.agentId || previous.binding.issueId !== current.binding.issueId ||
      previous.session.normalizedSessionId !== current.session.normalizedSessionId ||
      !("runtimeContext" in previous && "runtimeContext" in current)) return previous;
  const saved = previous.runtimeContext, next = current.runtimeContext;
  if (!ASSIGNED_TOOL_PROMPT_REVISIONS.has(saved.prompt.revision) || saved.mcp.assignmentSetId !== `sha256:${digest}` ||
      saved.mcp.digest !== digest || (saved.mcp.bindingId !== null && saved.mcp.bindingId !== `native-mcp:${previous.binding.runId}`) ||
      !liveAppContext(next) || next.mcp.bindingId !== null || next.mcp.digest !== createHash("sha256").update(LIVE_APP_CONTRACT).digest("hex")) return previous;
  const projected = { ...saved, mcp: next.mcp };
  return { ...previous, runtimeContext: { ...projected, aggregateDigest: canonicalNativeRuntimeContextDigest(projected) } } as NativeExecutionInput;
}

function rebindRuntimeContextsMatch(previous: NativeExecutionInput, current: NativeExecutionInput,
  options: PiReplayAuthority & { antigravitySourceRunId?: string; allowPiSettingsChange?: boolean; allowPiConnectionNotice?: ReadonlyArray<ConnectionReplay>; vetoPiPromptComposition?: boolean; piLegacyMcpDigest?: string }): boolean {
  const { toolRefreshOnResume, allowPiSkillVersionChange, allowPiInstructionChange, allowPiConnectionNotice } = options;
  if (!options.vetoPiPromptComposition) previous = piLiveAppComparison(previous, current, options);
  // A Pi prompt, skill or notice exception cannot authorize stale app declarations.
  if (usesLiveApps(previous) !== usesLiveApps(current) || (usesLiveApps(current) && !toolRefreshOnResume)) return false;
  if (!("runtimeContext" in previous && "runtimeContext" in current)) return true;
  const pi = previous.provider.kind === "pi_rpc" && current.provider.kind === "pi_rpc";
  if (previous.provider.kind === "acpx" && previous.provider.agent === "antigravity"
      && current.provider.kind === "acpx" && current.provider.agent === "antigravity"
      && previous.binding.runId === options.antigravitySourceRunId && previous.binding.runId !== current.binding.runId) {
    const saved = previous.runtimeContext, next = current.runtimeContext;
    const replay = replayedSkillVersions(saved, next);
    if (!replay || !isDeepStrictEqual(saved.prompt, next.prompt)) return false;
    const { connectionInstructions: _notes, ...rest } = saved;
    return canonicalNativeRuntimeContextDigest({
      ...rest, instructions: next.instructions, skills: replay.skills,
      ...(next.connectionInstructions ? { connectionInstructions: next.connectionInstructions } : {}),
      ...(toolRefreshOnResume ? { mcp: next.mcp } : {}),
    }) === next.aggregateDigest;
  }
  if (!pi) return nativeRuntimeContextsMatch(previous.runtimeContext, current.runtimeContext, toolRefreshOnResume);
  if (options.allowPiSettingsChange === true && !options.vetoPiPromptComposition && previous.binding.runId !== current.binding.runId
    && piSettingsOnlyChanged(previous.runtimeContext, current.runtimeContext, toolRefreshOnResume)) return true;
  const authority = { toolRefreshOnResume, allowPiSkillVersionChange, allowPiInstructionChange };
  const matches = (saved: NativeExecutionInput & { runtimeContext: NativeRuntimeContextSnapshot }) =>
    piReplayMatches(saved.runtimeContext, current.runtimeContext, authority) ||
    piRuntimePromptRefreshMatches(saved, current, saved === previous && !options.vetoPiPromptComposition ? authority : undefined);
  if (matches(previous)) return true;
  // The previous composition of this run's connection instructions, then every other rule on the rest as before.
  const moved = pi && allowPiConnectionNotice?.length
    ? piConnectionNoticeMoved(previous.runtimeContext, current.runtimeContext, allowPiConnectionNotice) : null;
  return moved !== null && matches({ ...previous, runtimeContext: moved } as typeof previous);
}

/** Fork: for the page before a Retry. What rebindNativeSessionCheckpoint refuses by the saved run alone, whatever comes next. */
export function savedPiRunIsRefused(run: { errorCode: string | null; workMode: string | null; tools: unknown; unsaved: unknown }, nextWorkMode: string): boolean {
  return REFUSED_SOURCE_CODES.has(run.errorCode ?? "") || isNativeProviderStateUnsaved({ [NATIVE_PROVIDER_STATE_UNSAVED_KEY]: run.unsaved })
    || (run.workMode !== nextWorkMode && !(PLAN_AND_WORK.has(run.workMode ?? "") && PLAN_AND_WORK.has(nextWorkMode)))
    || !(["local", "remote"] as const).some(executionTargetKind => resolveValidLockedToolContractFingerprint({
      executionTargetKind, providerKind: "pi_rpc", lockedFingerprint: run.tools }));
}
const REFUSED_SOURCE_CODES: ReadonlySet<string> = new Set([NATIVE_PROVIDER_STATE_INCOMPATIBLE, NATIVE_PROVIDER_SIDE_EFFECT_PENDING,
  NATIVE_PROVIDER_TERMINAL_FAILED, GITHUB_REVIEW_SUPERSEDED, NATIVE_RESTART_RECOVERY_BLOCKED]);

const PLAN_AND_WORK: ReadonlySet<string> = new Set(["standard", "planning"]);

/**
 * Fork: a Pi task keeps its conversation when it enters or leaves Plan mode. For Pi the mode is only the tools it is
 * launched with (`pi-plan-environment.ts`), and Pi records tools taken away and given back in the conversation itself.
 * Returns the saved input as if it had been written in the current mode. This permits a new launch to resume the
 * saved conversation, never the reuse of a running Pi: that gate compares the exact inputs.
 */
export function savedPiInputInCurrentMode<T extends NativeExecutionInput>(saved: T, current: NativeExecutionInput): T {
  if (saved.provider.kind !== "pi_rpc" || current.provider.kind !== "pi_rpc" || saved.binding.runId === current.binding.runId
    || saved.binding.issueId !== current.binding.issueId || !("executionMode" in saved) || !("executionMode" in current)
    || !PLAN_AND_WORK.has(saved.task.workMode) || !PLAN_AND_WORK.has(current.task.workMode)) return saved;
  return { ...saved, task: { ...saved.task, workMode: current.task.workMode }, executionMode: current.executionMode };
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
    supersededByFreshContinuation?: boolean;
    [keptForSuccessor]?: string;
    [retriedOpening]?: string;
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
  /** Fork: the keep rule kept this exact saved task session (conversation-keep-rule.fork.ts): any change of settings. */
  allowPiSettingsChange?: boolean;
  antigravitySourceRunId?: string;
  /** The fingerprint verified the prior guidance and app selection of this task session. */
  allowPiConnectionNotice?: ReadonlyArray<ConnectionReplay>;
  /** Resume only this exact session: a refused resume is reported, never answered by archiving it and opening a
   * replacement. A blocker continuation that kept its task session (no fresh-session request) sets this. */
  requireSameSession?: boolean;
  keptPiCrash?: KeptPiCrash | null;
  vetoPiPromptComposition?: boolean;
  piLegacyMcpDigest?: string;
  codeModeEnabled?: boolean;
  interactiveDecisionViewsEnabled?: boolean;
  lockedCurrentToolContractFingerprint?: unknown;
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
  // Fork: only the successor with the rechecked, stopped transport pin
  // can read a failed terminal. This is never permission to replace it.
  const acceptedTransport = input.previousRun.errorCode === NATIVE_PROVIDER_TERMINAL_FAILED &&
    input.previousRun[keptForSuccessor] === input.currentExecution.binding.runId &&
    input.previousRun.supersededByFreshContinuation === true && input.currentExecution.provider.kind === "pi_rpc";
  if (input.previousRun.errorCode === NATIVE_PROVIDER_TERMINAL_FAILED && !acceptedTransport) {
    try { warnRefusal("provider_terminal_failed", false, true); } catch { /* measuring only */ }
    return null;
  }
  if (input.previousRun.errorCode === GITHUB_REVIEW_SUPERSEDED) return null;
  if (input.previousRun.errorCode === NATIVE_RESTART_RECOVERY_BLOCKED) return null;
  const previousProfile = record(input.previousRun.runnerProfileJson);
  // Fork: keep the revoked writer fenced, except for its checked successor.
  // A Pi crash still needs the complete, separate crash proof below.
  const crash = input.keptPiCrash;
  const kept = input.previousRun[keptForSuccessor];
  if ((input.previousRun.supersededByFreshContinuation === true && (!kept || kept !== input.currentExecution.binding.runId)) || crash !== undefined) {
    const { binding, provider, session } = input.currentExecution;
    const saved = record(previousProfile.sessionCheckpoint);
    // The delivery names the fallen opening. Its pinned writer must not itself have been superseded.
    const source = input.previousRun.supersededByFreshContinuation === true
      ? input.previousRun.errorCode === NATIVE_PROVIDER_PROCESS_CRASHED && input.previousRun.id
      : input.previousRun[retriedOpening];
    if (!crash || !input.requireSameSession || !source || source !== crash.sourceRunId
      || binding.companyId !== crash.companyId || binding.issueId !== crash.issueId || binding.agentId !== crash.agentId
      || binding.runId !== crash.runId || provider.kind !== "pi_rpc" || session.normalizedSessionId !== crash.nativeSessionId
      || saved.sessionId !== crash.sessionId || saved.providerSessionId !== crash.providerSessionId) return null;
  }
  // The source's result was accepted, but its provider state was never saved
  // and its sandbox is gone. Resuming would only fail, so start fresh now.
  if (isNativeProviderStateUnsaved(previousProfile)) {
    // TEST build only (smarty-dev#4605).
    try { warnRefusal("provider_state_unsaved", false, true); } catch { /* measuring only */ }
    return null;
  }
  const executionTargetKind = input.executionTargetKind ?? "local";
  const expectedToolContractFingerprint =
    resolveValidLockedToolContractFingerprint({
      executionTargetKind,
      providerKind: input.currentExecution.provider.kind,
      lockedFingerprint: input.lockedCurrentToolContractFingerprint,
    }) ??
    nativeToolContractFingerprintForTarget(
      executionTargetKind,
      input.currentExecution.provider.kind,
      {
        codeModeEnabled: input.codeModeEnabled === true,
        interactiveDecisionViewsEnabled: input.interactiveDecisionViewsEnabled === true,
        liveApps: usesLiveApps(input.currentExecution),
      },
    );
  // Fork: code mode switched on or off is a change of settings. Pi takes its tools from each launch, not from the thread, so under
  // the keep rule the same contract with that one switch the other way continues. Any other contract is refused as before.
  const codeModeSwitched = () => input.allowPiSettingsChange === true && input.currentExecution.provider.kind === "pi_rpc"
    && previousProfile.nativeToolContractFingerprint === nativeToolContractFingerprintForTarget(executionTargetKind, "pi_rpc",
      { codeModeEnabled: input.codeModeEnabled !== true, liveApps: usesLiveApps(input.currentExecution) });
  if (previousProfile.nativeToolContractFingerprint !== expectedToolContractFingerprint && !codeModeSwitched()) {
    // TEST build only (smarty-dev#4605).
    try {
      warnRefusal("tool_contract_fingerprint", expectedToolContractFingerprint, previousProfile.nativeToolContractFingerprint);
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
  previousExecution = savedPiInputInCurrentMode(previousExecution, current);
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
    !rebindRuntimeContextsMatch(previousExecution, current, input)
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
          !rebindRuntimeContextsMatch(previousExecution, current, input)) {
        warnRefusal("runtime_context_digest", current.runtimeContext.aggregateDigest, previousExecution.runtimeContext.aggregateDigest);
      }
    } catch { /* measuring only */ }
    return null;
  }

  const priorSemanticResult = record(rawCheckpoint.semanticResult);
  if (hasRetiredCaseHandoffContinuation(priorSemanticResult)) return null;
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
  const providerRecoveryPolicy = hasUnfinishedGoal || input.requireSameSession === true || acceptedTransport
    ? ("same_session_only" as const)
    : !input.refreshTools && priorSemanticResult.reportedWorkDisposition === "yielded" &&
        priorContinuation.kind === "response_wake"
      ? ("allow_replacement_after_governed_wait" as const)
      : ("allow_replacement_after_resume_failure" as const);

  // A different run inherits the conversation, never the prior provider's process.
  const checkpoint = structuredClone(rawCheckpoint);
  if (input.previousRun.id !== current.binding.runId) delete checkpoint.process;
  return {
    ...(checkpoint as unknown as PersistedNativeSession),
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
