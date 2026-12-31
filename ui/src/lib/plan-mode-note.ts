import type { Agent } from "@paperclipai/shared";
import { isNativePiAgentConfig } from "./native-pi-hire";

/** The run starts without tools that change something, and Paperclip's own and connected tools only read. */
export const PLAN_MODE_PREVENTED = "This agent plans first and can't change anything.";
export const PLAN_MODE_ASKED = "This agent is asked to plan first and not to change anything. It isn't prevented.";

/**
 * Fork: what Plan mode really does with the chosen agent. Native Pi is held back by its launch and by the server
 * (`pi-plan-environment.ts`, `plan-mode-tools.ts`). Every other agent, and a chat, is only shown as asked.
 */
export function planModeNote(agent: Pick<Agent, "adapterType" | "adapterConfig"> | undefined, conversation: boolean): string | null {
  if (!agent) return null;
  return !conversation && isNativePiAgentConfig(agent.adapterType, agent.adapterConfig) ? PLAN_MODE_PREVENTED : PLAN_MODE_ASKED;
}
