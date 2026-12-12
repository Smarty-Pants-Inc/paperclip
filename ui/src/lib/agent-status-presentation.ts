import type { Agent } from "@paperclipai/shared";

/** Presentation only. The execution status still controls eligibility. */
export function agentDisplayStatus(agent: Pick<Agent, "status" | "lifecycleState" | "pauseReason">) {
  return agent.status === "paused" && agent.lifecycleState === "verifying" && !agent.pauseReason
    ? "verifying"
    : agent.status;
}
