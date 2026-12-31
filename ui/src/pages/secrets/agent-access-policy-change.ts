import type {
  AgentSecretBindingPolicyMode,
  AgentSecretBindingPolicyView,
  UpdateAgentSecretBindingPolicy,
} from "@paperclipai/shared";

/** Whether two lists hold the same secret ids, in any order. */
export function sameSecretIds(left: string[], right: string[]) {
  if (left.length !== right.length) return false;
  const set = new Set(left);
  return right.every((id) => set.has(id));
}

/**
 * What an admin's save of the agent access setting sends: only the parts this
 * admin changed, with the revision the form was read at, so the server refuses
 * the save if another admin changed the setting meanwhile instead of undoing
 * their change. Null when nothing changed.
 */
export function agentAccessPolicyChange(
  saved: AgentSecretBindingPolicyView,
  mode: AgentSecretBindingPolicyMode,
  markedIds: string[],
): UpdateAgentSecretBindingPolicy | null {
  const savedIds = saved.personApprovalSecrets.map((secret) => secret.id);
  const modeChanged = mode !== saved.mode;
  const marksChanged = !sameSecretIds(markedIds, savedIds);
  if (!modeChanged && !marksChanged) return null;
  // An unchanged part is left undefined, so the request body leaves it out.
  return {
    expectedRevision: saved.revision,
    mode: modeChanged ? mode : undefined,
    personApprovalSecretIds: marksChanged ? markedIds : undefined,
  };
}
