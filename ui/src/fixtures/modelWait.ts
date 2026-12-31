import type { ExecutionProjection } from "@paperclipai/shared";
import type { LiveRunForIssue } from "@/api/heartbeats";

export function modelWait(model: "Claude" | "GPT"): ExecutionProjection {
  return {
    phase: "queued", cause: "model_at_capacity", label: `Waiting for ${model}`,
    nextAction: `This task waits for a free place on ${model}.`,
    lastConfirmedActivityAt: null, retryAt: null, attempt: 1, maxAttempts: 1, recoveryOwner: null,
    permittedActions: [], predecessorRunId: null, successorRunId: null,
  };
}

export function waitingRun(issueId: string): LiveRunForIssue {
  return {
    id: "waiting-run", issueId, agentId: "agent-1", agentName: "Assistant", adapterType: "paperclip_runner",
    status: "queued", invocationSource: "assignment", triggerDetail: null,
    createdAt: "2026-08-01T10:00:00.000Z", startedAt: null, finishedAt: null, execution: modelWait("Claude"),
  };
}
