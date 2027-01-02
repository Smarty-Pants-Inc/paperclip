import type { ToolAccessReasonCode } from "@paperclipai/shared";

/**
 * A call that did not run, or ran and was stopped, by a policy's decision: every policy reason that is not an allow.
 * A policy can also refuse at execution (the gateway issuer's recheck), so a failed call can carry one of these.
 */
const POLICY_REFUSAL_REASON_CODES = [
  "requires_review_changed_tool",
  "requires_approval_policy",
  "deny_default",
  "low_trust_default_deny",
  "deny_company_boundary",
  "deny_disabled_connection",
  "deny_connection_not_installed",
  "deny_disabled_application",
  "deny_archived_application",
  "deny_missing_tool",
  "deny_policy_block",
  "deny_ask_first_secret_read",
  "deny_private_thread_memory",
  "deny_run_context_mismatch",
  "deny_missing_agent",
  "github_repo_outside_app_installations",
  "mcp_file_approval_needs_attachment",
  "earlier_write_unconfirmed",
  "rate_limited",
] as const satisfies readonly ToolAccessReasonCode[];

// A policy reason added later and missing above would read as a failure at the provider: it does not compile.
type UnlistedPolicyRefusal = Exclude<Exclude<ToolAccessReasonCode, `allow_${string}`>, (typeof POLICY_REFUSAL_REASON_CODES)[number]>;
const everyPolicyRefusalListed: [UnlistedPolicyRefusal] extends [never] ? true : never = true;
void everyPolicyRefusalListed;

/** The gateway's content guard (tool-content-guards.ts) refusing a call's arguments or its result. */
const CONTENT_GUARD_REASON_CODES = ["sensitive_value_blocked", "prompt_injection_blocked"] as const;

/**
 * Reasons that mean a call was refused, by a policy or by the content guard. Any other reason on a failed call
 * (tool_execution_failed, a provider's own error, a time-out) is a failure at the provider: the policy allowed the call.
 */
export const TOOL_CALL_REFUSAL_REASON_CODES: readonly string[] = [
  ...POLICY_REFUSAL_REASON_CODES,
  ...CONTENT_GUARD_REASON_CODES,
];

export function isToolCallRefusal(reasonCode: string | null | undefined): boolean {
  return typeof reasonCode === "string" && TOOL_CALL_REFUSAL_REASON_CODES.includes(reasonCode);
}

/**
 * The decision a failed call's audit rows carry: the one under which it ran. A call reaches its provider only once the
 * policy allowed it (or a person approved it, which its completion row also records as allow); a refusal at execution
 * keeps deny, and a time-out or runtime deferral keeps defer_runtime.
 */
export function failedToolCallDecision(reasonCode: string, deferred: boolean): "allow" | "deny" | "defer_runtime" {
  if (deferred) return "defer_runtime";
  return isToolCallRefusal(reasonCode) ? "deny" : "allow";
}
