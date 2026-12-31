/**
 * Fork: the gate that stopped a task, saved in its recovery action's evidence.
 *
 * A used-up budget and an agent that cannot run have no cause of their own: both are recorded as
 * `stranded_assigned_issue`, or as the last run's code. Several readers match on that cause, so the gate is named
 * beside it instead. Money is a person's decision (`budget`), so a reader that may hand a stop to an agent must
 * look here first.
 */
export const STOP_GATES = ["budget", "agent_not_invokable"] as const;
export type StopGate = (typeof STOP_GATES)[number];

export function readStopGate(evidence: unknown): StopGate | null {
  const gate = evidence && typeof evidence === "object" ? (evidence as Record<string, unknown>).stopGate : null;
  return STOP_GATES.find(known => known === gate) ?? null;
}
