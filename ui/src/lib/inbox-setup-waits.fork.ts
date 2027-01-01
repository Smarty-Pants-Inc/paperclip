import type { Agent, HeartbeatRun, Issue } from "@paperclipai/shared";

/** Fork: the task only waits for a computer and goes on by itself, so its failed run asks nobody. */
export const waitsForSetup = (issue: Pick<Issue, "interruption"> | null | undefined) => issue?.interruption?.setupWait?.state === "waiting";

/** Fork: the agents with an error, without those whose latest run failed only because its task waits for a computer. */
export function agentErrorsToAnswer(errors: number, latestFailedRuns: readonly HeartbeatRun[], issueOf: (run: HeartbeatRun) => Issue | undefined,
  agents: readonly Pick<Agent, "id" | "status">[] | undefined): number {
  const waiting = new Set(latestFailedRuns.filter(run => waitsForSetup(issueOf(run))).map(run => run.agentId));
  return Math.max(0, errors - (agents ?? []).filter(agent => agent.status === "error" && waiting.has(agent.id)).length);
}
