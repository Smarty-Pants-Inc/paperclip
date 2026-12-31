import type { Agent } from "@paperclipai/shared";

// Detail and roster reads carry all holds. pauseReason only names the first one.
export type AgentWithHolds = Agent & { lifecycleHolds?: readonly string[] };

/** Only change the ordinary Pause/Resume control for a company stop, with or without a manual pause. */
export function companyPauseControl({ status, lifecycleHolds: holds }: AgentWithHolds) {
  if (status !== "paused" || !holds?.includes("company_paused")) return null;
  if (holds.some(hold => hold !== "company_paused" && hold !== "manual")) return null;
  return holds.includes("manual")
    ? { action: "resume", note: "Paused manually. Stays paused when the company resumes." } as const
    : { action: "pause", note: "Paused with the company." } as const;
}

/** Presentation only. The execution status still controls eligibility. */
export function agentDisplayStatus(agent: Pick<Agent, "status" | "lifecycleState" | "pauseReason">) {
  return agent.status === "paused" && agent.lifecycleState === "verifying" && !agent.pauseReason
    ? "verifying"
    : agent.status;
}
