/**
 * Why Core refused a worker-to-host call, for the refusals a plugin should act on
 * differently from an ordinary failure. The set is closed: Core keeps its own
 * wording in the RPC message, and a plugin reads only this reason to choose its
 * failure category, never the message text.
 */
export const HOST_CALL_REFUSAL_REASONS = [
  /**
   * The project's GitHub authorization is missing, unusable, or does not cover
   * the repository. A person must authorize or reconnect it; waiting does not help.
   */
  "git_authorization_required",
] as const;
export type PluginHostCallRefusalReason = typeof HOST_CALL_REFUSAL_REASONS[number];

const SCHEMA = "paperclip/host-call-refusal/v1";

function ownField(value: unknown, name: string): unknown {
  if (!value || typeof value !== "object") return undefined;
  try { return Object.getOwnPropertyDescriptor(value, name)?.value; }
  catch { return undefined; }
}

function validateReason(value: unknown): PluginHostCallRefusalReason | null {
  return HOST_CALL_REFUSAL_REASONS.includes(value as PluginHostCallRefusalReason)
    ? value as PluginHostCallRefusalReason : null;
}

/**
 * Host side: the JSON-RPC error data for a host handler error with an own
 * `hostCallRefusalReason` from the closed set. Nothing else crosses the bridge.
 */
export function hostCallRefusalErrorData(error: unknown): { schema: string; reason: PluginHostCallRefusalReason } | undefined {
  const reason = validateReason(ownField(error, "hostCallRefusalReason"));
  return reason ? { schema: SCHEMA, reason } : undefined;
}

/** Worker side: the closed reason of a refused host call, through wrapper causes. */
export function readHostCallRefusalReason(error: unknown): PluginHostCallRefusalReason | null {
  for (let current = error, depth = 0; current && depth < 5; current = ownField(current, "cause"), depth++) {
    const data = ownField(current, "data");
    if (ownField(data, "schema") === SCHEMA) {
      const reason = validateReason(ownField(data, "reason"));
      if (reason) return reason;
    }
  }
  return null;
}

/**
 * Why Core refused, by its access policy, a host call made for a person: the person may not do this, whoever runs
 * the plugin, and retrying does not help. A closed set of its own, apart from the refusals above, so the bridge can
 * answer the person's request with 403 rather than a worker fault.
 */
export const HOST_CALL_POLICY_REFUSALS = [
  /**
   * The call would act on another person's primary agent, or write in their conversation with it, for a person who
   * is not its owner or an instance admin.
   */
  "primary_agent_owner",
  /** The hosting operator has disabled this write. */
  "settings_operator_managed",
] as const;
export type PluginHostCallPolicyRefusal = typeof HOST_CALL_POLICY_REFUSALS[number];

const POLICY_SCHEMA = "paperclip/host-call-policy-refusal/v1";

function validatePolicyRefusal(value: unknown): PluginHostCallPolicyRefusal | null {
  return HOST_CALL_POLICY_REFUSALS.includes(value as PluginHostCallPolicyRefusal)
    ? value as PluginHostCallPolicyRefusal : null;
}

/** Host side: the JSON-RPC error data for a host handler error with an own `hostCallPolicyRefusal` from the set. */
export function hostCallPolicyRefusalErrorData(error: unknown): { schema: string; refusal: PluginHostCallPolicyRefusal } | undefined {
  const refusal = validatePolicyRefusal(ownField(error, "hostCallPolicyRefusal"));
  return refusal ? { schema: POLICY_SCHEMA, refusal } : undefined;
}

/** Either side: the policy refusal an error carries in its RPC error data, through wrapper causes. */
export function readHostCallPolicyRefusal(error: unknown): PluginHostCallPolicyRefusal | null {
  for (let current = error, depth = 0; current && depth < 5; current = ownField(current, "cause"), depth++) {
    const data = ownField(current, "data");
    if (ownField(data, "schema") === POLICY_SCHEMA) {
      const refusal = validatePolicyRefusal(ownField(data, "refusal"));
      if (refusal) return refusal;
    }
  }
  return null;
}

/**
 * Worker side: the JSON-RPC error data for an action or data handler that failed because Core refused one of its
 * host calls by policy, so the host can answer the person's request with the refusal rather than a worker fault.
 */
export function hostCallPolicyRefusalDataFromWorkerError(error: unknown): { schema: string; refusal: PluginHostCallPolicyRefusal } | undefined {
  const refusal = readHostCallPolicyRefusal(error);
  return refusal ? { schema: POLICY_SCHEMA, refusal } : undefined;
}
