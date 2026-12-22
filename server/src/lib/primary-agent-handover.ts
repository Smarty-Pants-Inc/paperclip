// Fork: the reserved label, not backlog alone, is the delivery hold.
export const PRIMARY_AGENT_HANDOVER_WAIT_LABEL = "primary-agent-handover";
export const PRIMARY_AGENT_HANDOVER_WAIT_VALUE = "waiting";

export function isWaitingPrimaryAgentHandover(issue: { kvLabels?: Record<string, string> | null } | null) {
  return issue?.kvLabels?.[PRIMARY_AGENT_HANDOVER_WAIT_LABEL] === PRIMARY_AGENT_HANDOVER_WAIT_VALUE;
}

// The marker is server-owned. A caller may supply unrelated labels only.
export function assignmentLabels(labels: Record<string, string> | undefined, hold: { kvLabels?: Record<string, string> } | null) {
  const { [PRIMARY_AGENT_HANDOVER_WAIT_LABEL]: _marker, ...rest } = labels ?? {};
  return { ...rest, ...hold?.kvLabels };
}

/** What giving a task to another person's main agent writes on it. A waiting one carries status and label too. */
export type PrimaryAgentHandover = {
  status?: "backlog";
  kvLabels?: Record<string, string>;
  issueFields: ReturnType<typeof handoverRecord> & {
    responsibleUserId?: string;
    /** An existing task forgets whose identity its earlier runs carried: dispatch would start the next run as them. */
    continuationIdentityContextId?: null;
    originIdentityContextId?: null;
  };
};

/** Who handed the task over, for whom, and when. The task page and its activity read this. */
export function handoverRecord(agentId: string, userId: string) {
  return { handedOverByAgentId: agentId, handedOverByUserId: userId, handedOverAt: new Date() };
}
