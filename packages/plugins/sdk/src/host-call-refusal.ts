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
  /**
   * The call would act on another person's primary agent, or write in their conversation with it, for a person who
   * is not its owner or an instance admin. Only that person or an instance admin can; retrying does not help.
   */
  "primary_agent_owner",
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
 * Worker side: the JSON-RPC error data for an action or data handler that failed because Core refused one of its
 * host calls, so the host can answer the person's request with the refusal rather than a worker fault.
 */
export function hostCallRefusalDataFromWorkerError(error: unknown): { schema: string; reason: PluginHostCallRefusalReason } | undefined {
  const reason = readHostCallRefusalReason(error);
  return reason ? { schema: SCHEMA, reason } : undefined;
}
