// Fork: the reserved label, not backlog alone, is the delivery hold.
export const PRIMARY_AGENT_HANDOVER_WAIT_LABEL = "primary-agent-handover";
export const PRIMARY_AGENT_HANDOVER_WAIT_VALUE = "waiting";

export function isWaitingPrimaryAgentHandover(issue: { kvLabels?: Record<string, string> | null } | null) {
  return issue?.kvLabels?.[PRIMARY_AGENT_HANDOVER_WAIT_LABEL] === PRIMARY_AGENT_HANDOVER_WAIT_VALUE;
}

// The marker is server-owned. A caller may supply unrelated labels only.
export function assignmentLabels(labels: Record<string, string> | undefined, hold: { kvLabels: Record<string, string> } | null) {
  const { [PRIMARY_AGENT_HANDOVER_WAIT_LABEL]: _marker, ...rest } = labels ?? {};
  return { ...rest, ...hold?.kvLabels };
}
