import { toolRuntimeMetricCounters as counters, type Db } from "@paperclipai/db";
import { and, eq, like, lte, min, sql } from "drizzle-orm";
import { HttpError } from "../errors.js";
import { logger } from "../middleware/logger.js";
import { registerDeadlineWork } from "./deadline-work.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { ToolGatewayHttpError } from "./tool-gateway.js";

const DAY_MS = 86_400_000;
/** A row goes 90 days after its UTC day has ended. */
const KEPT_MS = 91 * DAY_MS;
const callsPrefix = "refusal:calls:";
const runsPrefix = "refusal:runs:";
type Labels = { tool: string; route: string | null };
type Source = Labels & { bridge: boolean };
type Group = Labels & { status: number | null; code: string; calls: number; runs: number };

// Labels are a closed vocabulary per source. A gateway exception can also
// carry a provider reason, so neither the exception type nor a prefix suffices.
const gatewayReasons = [
  "tool_error", "tool_timeout", "tool_not_found", "tool_definition_changed", "tool_name_collision",
  "tool_discovery_busy", "tool_secret_protection_failed", "invalid_parameters", "idempotency_key_conflict",
  "tool_call_content_deleted", "invocation_not_found", "recovery_effect_outcome_unresolved",
  "action_already_consumed", "action_already_resolved", "action_context_mismatch", "action_declined",
  "action_execution_in_progress", "action_expired", "action_issue_closed", "action_not_approved", "action_not_pending",
  "action_origin_invalid", "action_request_invalidated", "action_request_not_found", "action_scope_mismatch",
  "action_task_closed", "action_tool_mismatch", "signed_arguments_invalid", "signed_arguments_mismatch",
  "signing_secret_unconfigured", "actor_agent_mismatch", "actor_company_mismatch", "actor_run_mismatch",
  "agent_context_required", "agent_not_found", "identity_context_unavailable", "issue_not_found", "missing_issue_id",
  "gateway_auth_throttled", "gateway_rate_limited", "gateway_disabled", "gateway_not_found",
  "gateway_issue_invalid", "gateway_issue_project_mismatch", "gateway_profile_invalid", "gateway_project_invalid",
  "gateway_token_already_revealed", "gateway_token_not_found", "gateway_token_reveal_requires_responsible_person",
  "gateway_token_action_denied", "gateway_token_action_not_allowed", "gateway_token_expired",
  "gateway_token_invalid", "gateway_token_revoked", "gateway_token_run_context_invalid",
  "gateway_token_run_inactive", "gateway_token_run_invalid", "gateway_credential_identity_mismatch",
  "session_expired", "session_invalid", "session_not_found", "session_revoked", "session_run_inactive",
  "session_scope_mismatch", "run_agent_mismatch", "run_company_mismatch", "run_context_mismatch",
  "run_inactive", "run_tool_idempotency_conflict", "run_tool_reference_invalid", "run_tool_unavailable",
  "run_tool_candidates_invalid", "run_tool_schema_range_invalid", "run_tool_scope_mismatch",
  "approval_required", "approval_path_missing", "approval_request_missing", "approval_request_superseded",
  "approval_target_invalid", "approved_execution_unsupported", "approved_tool_managed_arguments_changed",
  "approved_tool_target_changed", "formal_approval_forbidden", "legacy_approved_action_inert",
  "formal_approval_required", "formal_approval_unavailable", "human_review_required", "guest_connection_denied",
  "deny_archived_application", "deny_ask_first_secret_read", "deny_company_boundary", "deny_connection_not_installed",
  "deny_default", "deny_disabled_application", "deny_disabled_connection", "deny_missing_agent", "deny_missing_tool",
  "deny_policy_block", "deny_run_context_mismatch", "requires_approval_policy", "requires_review_changed_tool",
  "connection_not_found", "connection_instructions_changed", "connector_unavailable", "connector_reauthorization_required",
  "agent_authorization_required", "organization_authorization_required", "user_authorization_required",
  "ambiguous_personal_grant", "personal_grant_owner_required", "oauth_insufficient_scope", "oauth_refresh_superseded",
  "grant_audience_denied", "grant_credential_missing", "grant_owner_membership_inactive", "plugin_tools_disabled",
  "plugin_connector_unavailable", "connector_refresh_failed", "connector_profile_invalid", "grant_credential_invalid",
  "sensitive_value_blocked", "prompt_injection_blocked", "runtime_capacity_unavailable", "runtime_restart_backoff",
  "runtime_restart_suppressed", "local_stdio_process_exited", "local_stdio_protocol_error", "local_stdio_spawn_failed",
  "local_stdio_command_unavailable", "local_stdio_connection_disabled", "local_stdio_missing_secret",
  "local_stdio_template_invalid", "local_stdio_template_missing", "local_stdio_unavailable_in_public_mode",
  "mcp_app_agent_missing", "mcp_app_resource_invalid", "mcp_app_resource_too_large", "mcp_app_tool_not_callable",
  "mcp_app_tool_not_found", "mcp_app_view_not_accessible", "mcp_transport_unsupported",
  "mcp_skill_file_not_listed", "mcp_skill_not_accessible", "mcp_skill_not_found", "mcp_skill_not_verifiable",
  "mcp_skill_verification_failed", "mcp_remote_connection_disabled", "mcp_remote_missing_secret",
  "mcp_remote_url_credential_mismatch", "provider_catalog_changed", "provider_retry_requested",
  "elicitation_limit_reached", "elicitation_not_supported", "elicitation_sensitive_refused", "elicitation_unsupported",
  "mcp_remote_fetch_failed", "mcp_remote_invalid_json", "mcp_remote_response_too_large", "mcp_remote_status",
  "remote_mcp_error", "remote_mcp_malformed_response", "provider_interaction_required", "provider_input_required",
  "provider_task_cancelled", "provider_task_expired", "provider_task_failed", "provider_task_pending", "elicitation_required",
];
const apiReasons = [
  "api_outcome_unknown", "api_redirect_not_followed", "api_response_capture_busy", "api_response_capture_limit",
  "api_response_company_storage_limit", "api_response_timeout", "api_response_too_large", "api_transport_failure",
  "response_artifact_incomplete", "response_text_invalid_offset", "response_text_invalid_range",
  "response_text_invalid_utf8", "response_text_requires_text_content", "invalid_json_response",
  "credential_response_requires_text_content",
];
const bridgeReasons = [
  "runner_bridge_invalid_arguments", "runner_bridge_read_failed", "runner_bridge_file_not_found",
  "runner_bridge_file_path_denied", "runner_bridge_file_size_limit", "runner_bridge_offset_splits_character",
  "runner_attachment_invalid_arguments", "runner_attachment_not_found", "runner_attachment_changed",
  "runner_attachment_offset_invalid", "runner_attachment_use_base64", "runner_attachment_read_busy",
  "runner_attachment_integrity_mismatch", "runner_attachment_size_or_hash_invalid", "runner_attachment_cache_size_limit",
  "runner_attachment_scope_closed", "runner_skill_not_assigned", "runner_skill_file_not_pinned",
  "runner_skill_file_digest_mismatch", "runner_skill_bundle_digest_mismatch", "runner_skill_manifest_digest_mismatch",
  "runner_workspace_instance_state_denied", "runner_workspace_instance_state_invalid", "runner_workspace_parent_invalid",
  "runner_workspace_protection_scan_limit", "runner_workspace_symlink_denied",
];

/** The app got the call, but no usable answer came back. */
const lostAppAnswers = [
  "tool_timeout", "mcp_remote_fetch_failed", "mcp_remote_invalid_json", "mcp_remote_response_too_large",
  "remote_mcp_malformed_response", "local_stdio_process_exited", "local_stdio_protocol_error",
];

/** The error itself says that its call may have done its work. A tool can put its own advice around such an error. */
function saysOutcomeUnknown(error: unknown) {
  return [error, error instanceof Error ? error.cause : undefined].some(each => each instanceof Error
    && ("code" in each && each.code === "semantic_tool_outcome_unknown"
      || each instanceof HttpError && fields(each.details).delivery === "unconfirmed"));
}

/** The answer got lost on its way. What was asked for may be done; only for a read is this no more than a failure. */
function answerLost(error: unknown) {
  if (error instanceof ToolGatewayHttpError) {
    const status = error.reasonCode === "mcp_remote_status" ? Number(error.details.status) : 0;
    return lostAppAnswers.includes(error.reasonCode) || status >= 500 || status === 408;
  }
  // What fetch() throws for its time limit, and for a connection that fails before or during the answer.
  return error instanceof Error && ["TimeoutError", "AbortError", "TypeError"].includes(error.name);
}

/**
 * The API client refuses some reads because their answer belongs to a person's private thread. Everyone in the company
 * can read these totals, so such a refusal leaves no row: any row for it, whatever its code, would show that a thread exists.
 */
function belongsToPrivateThread(reply: Record<string, unknown>, labels: Source) {
  return labels.route !== null && typeof reply.error === "string" && reply.error.startsWith("private_thread_");
}

function listed(reasons: readonly string[], candidate: unknown) {
  return reasons.find(code => code === candidate) ?? "other";
}

function refusalCode(value: unknown, threw: boolean, reply: Record<string, unknown>, labels: Source) {
  if (threw) return value instanceof ToolGatewayHttpError ? listed(gatewayReasons, value.reasonCode) : "other";
  if (labels.bridge && reply.outcome === "failed") return listed(bridgeReasons, reply.code);
  // Only the runner envelope belongs to the API client. The HTTP body is opaque.
  if (labels.route) return listed(apiReasons, reply.error ?? reply.responseCaptureError);
  return "other";
}

function fields(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

// One authority owns the counts. A crash before flush loses them; a replacement
// authority can count the same run again. Never persist a run key to deduplicate.
export class RunToolRefusals {
  #calls = new Map<string, number>();
  #counted = new WeakSet<object>();
  #leftOpen = new WeakSet<object>();
  #held = 0;
  #drained?: () => void;
  #closing?: Promise<void>;
  #written = false;

  /** Keeps the totals open for an accepted call until it has its answer, also while it waits for an identical one. */
  hold() {
    this.#held++;
    let held = true;
    return () => {
      if (!held) return;
      held = false;
      if (--this.#held === 0) this.#drained?.();
    };
  }

  /** For an ordinary error of a call that may have done its work all the same: only its tool knows that. */
  leaveOpen<T>(error: T) {
    if (error instanceof Object) this.#leftOpen.add(error);
    return error;
  }

  async observe(work: () => Promise<unknown>, labels: () => Source, isRead: () => Promise<boolean>) {
    const release = this.hold();
    try {
      const result = await work();
      this.record(result, false, labels);
      return result;
    } catch (error) {
      if (!answerLost(error) || await isRead().catch(() => false)) this.record(error, true, labels);
      throw error;
    } finally {
      release();
    }
  }

  /** For an error that may have passed through observe() before it got here. */
  recordOnce(error: unknown, labels: () => Source) {
    if (!(error instanceof Object) || !this.#counted.has(error)) this.record(error, true, labels);
  }

  record(value: unknown, threw: boolean, labels: () => Source) {
    if (this.#written) return;
    try {
      const reply = fields(value);
      if (!threw && reply.ok !== false && reply.outcome !== "failed" && reply.isError !== true) return;
      // Nobody knows whether this call did its work, so it is no refusal. With `priorRunId` the doubt is about a call of
      // an earlier run: this one was stopped because of it and never sent.
      if (threw ? saysOutcomeUnknown(value) || value instanceof Object && this.#leftOpen.has(value)
        : reply.outcome === "unknown" && reply.priorRunId === undefined) return;
      const source = labels();
      if (belongsToPrivateThread(reply, source)) return;
      if (threw && value instanceof Object) this.#counted.add(value);
      const { tool, route } = source;
      const status = typeof reply.status === "number" && Number.isInteger(reply.status)
        && reply.status >= 100 && reply.status <= 599 ? reply.status : null;
      const code = refusalCode(value, threw, reply, source);
      const day = new Date().toISOString().slice(0, 10);
      const key = day + JSON.stringify([tool, route, status, code]);
      this.#calls.set(key, (this.#calls.get(key) ?? 0) + 1);
    } catch {
      logger.warn("Dropped tool refusal measurement");
    }
  }

  /** Writes the totals once, when every call that was accepted before has its answer. */
  close(db: Db, companyId: string) {
    return this.#closing ??= this.#write(db, companyId);
  }

  async #write(db: Db, companyId: string) {
    if (this.#held) await new Promise<void>(resolve => { this.#drained = resolve; });
    this.#written = true;
    if (!this.#calls.size) return;
    try {
      // Acquire shared counter rows in the same order across concurrent closes.
      const rows = [...this.#calls.keys()].sort().flatMap(key => {
        const bucketStartAt = new Date(key.slice(0, 10));
        const group = key.slice(10);
        return [
          { companyId, bucketStartAt, metric: callsPrefix + group, count: this.#calls.get(key)! },
          { companyId, bucketStartAt, metric: runsPrefix + group, count: 1 },
        ];
      });
      await db.insert(counters).values(rows).onConflictDoUpdate({
        target: [counters.companyId, counters.metric, counters.bucketStartAt],
        set: { count: sql`${counters.count} + excluded.count`, updatedAt: new Date() },
      });
    } catch {
      // Database errors can include the query and its parameter values.
      logger.warn("Dropped tool refusal counters after a failed write");
    } finally {
      this.#calls.clear();
    }
  }
}

/**
 * Deletes each day's rows when they are due. The table also holds other counters, and those stay. A row written later is
 * never due before the rows of today, so a write has nobody to wake, on this server or on another.
 */
export function registerToolRefusalRetentionWork(
  coordinator: Pick<ReturnType<typeof createDeliveryWorkCoordinator>, "register">, db: Db, canRun: () => boolean,
) {
  const refusals = like(counters.metric, "refusal:%");
  return registerDeadlineWork(coordinator, DELIVERY_QUEUES.toolRefusalRetention, {
    run: () => db.delete(counters).where(and(refusals, lte(counters.bucketStartAt, new Date(Date.now() - KEPT_MS)))),
    next: async () => {
      const [first] = await db.select({ day: min(counters.bucketStartAt) }).from(counters).where(refusals);
      return (first?.day?.getTime() ?? Math.floor(Date.now() / DAY_MS) * DAY_MS) + KEPT_MS;
    },
    canRun, retryMs: 60_000,
  });
}

export async function toolRefusalReport(db: Db, companyId: string, day: string) {
  const rows = await db.select({ metric: counters.metric, count: counters.count }).from(counters).where(and(
    eq(counters.companyId, companyId), eq(counters.bucketStartAt, new Date(day)), like(counters.metric, "refusal:%"),
  ));
  const totals = new Map(rows.map(row => [row.metric, row.count]));
  const groups: Group[] = [];
  for (const metric of [...totals.keys()].sort()) {
    if (!metric.startsWith(callsPrefix)) continue;
    const key = metric.slice(callsPrefix.length);
    const [tool, route, status, code] = JSON.parse(key);
    groups.push({ tool, route, status, code, calls: totals.get(metric)!, runs: totals.get(runsPrefix + key) ?? 0 });
  }
  return { day, groups };
}
