import type { AgentLifecycleState, AgentSetupNotice } from "@paperclipai/shared";

type SetupAgent = {
  pauseReason?: string | null;
  lifecycleState?: string | null;
  lifecycleHolds?: readonly string[] | null;
  lifecycleOperation?: { retryRequired?: boolean } | null;
};

const SETTING_UP: readonly string[] = ["preparing", "verifying", "resuming"] satisfies AgentLifecycleState[];

/**
 * While Paperclip sets an agent up and checks it, its status is "paused", although nobody paused it. This says so in
 * words, wherever an agent or a person reads the agent or its task. Null once it is ready, and for a real pause: that
 * leaves a hold or a pause reason. Fixed copy, so it can go to every reader.
 */
export function agentSetupNotice(agent: SetupAgent | null | undefined): AgentSetupNotice | null {
  if (!agent || !SETTING_UP.includes(agent.lifecycleState ?? "") || agent.pauseReason || agent.lifecycleHolds?.length) return null;
  return agent.lifecycleOperation?.retryRequired === true
    ? { state: "stopped", message: "Nobody paused this agent. Its setup check failed, and Paperclip stopped trying. Someone who manages the agent has to correct its Configuration or choose Retry now on its page. Its tasks wait until then." }
    : { state: "checking", message: "Nobody paused this agent, and nobody has to resume it. Paperclip is still setting it up and checking it. It starts by itself when the check has passed, and so do its tasks." };
}

/** The same two states on a task that waits for the agent. */
export const taskAgentSetupWait = {
  checking: { reason: "agent_setup_pending", message: "Waiting for the agent's setup check. Nobody paused the agent, and nobody has to resume it: this task starts by itself when the check has passed." },
  stopped: { reason: "agent_setup_stopped", message: "The agent's setup check failed, and Paperclip stopped trying. Someone who manages the agent has to correct its Configuration or choose Retry now on its page. Then this task starts by itself." },
} as const satisfies Record<AgentSetupNotice["state"], { reason: string; message: string }>;
