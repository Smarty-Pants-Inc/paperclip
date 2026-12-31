import type { Issue, RunnerGoalProjection } from "@paperclipai/shared";

type AutomaticGoalCommentSteeringPorts = {
  readGoal(
    companyId: string,
    issueId: string,
    assigneeAgentId: string,
  ): Promise<{ goal: Pick<NonNullable<RunnerGoalProjection["goal"]>, "status"> | null; workingNow: boolean } | null>;
  queueCommand(input: {
    companyId: string;
    issueId: string;
    agentId: string;
    type: "turn.steer";
    payload: { text: string };
    commandId: string;
  }): { runId: string; completion: Promise<unknown> } | null;
  reportCommandFailure(details: { err: unknown; issueId: string; commentId: string; runId: string }): void;
  /**
   * Ours: the text the live runner receives, masked with the issue's and the live run's registered secret values. Null
   * when it cannot be masked: nothing is sent, and the comment takes its boundary wake as it does on any refusal.
   */
  prepareText?(input: { companyId: string; issueId: string; agentId: string; text: string }): Promise<string | null>;
};

/** True only when the live runner acknowledges delivery of this saved comment. */
export function createAutomaticGoalCommentSteering(ports: AutomaticGoalCommentSteeringPorts) {
  return async function steerAutomaticGoalComment(
    issue: Pick<Issue, "id" | "companyId" | "assigneeAgentId" | "externalConversationState" | "conversationAgentId"
      | "conversationUserId">,
    actor: { actorType: "agent" | "user"; actorId: string },
    comment: { id: string; body: string },
  ): Promise<boolean> {
    const agentId = issue.assigneeAgentId;
    // External conversation messages need the attributed boundary wake and return-thread receipt.
    if (!agentId || issue.externalConversationState || (actor.actorType === "agent" && actor.actorId === agentId)) {
      return false;
    }
    // Ours: only the person's own words go straight into a turn of their chat. Anyone else's comment takes its own wake.
    if (issue.conversationAgentId && issue.conversationUserId
      && !(actor.actorType === "user" && actor.actorId === issue.conversationUserId)) {
      return false;
    }

    const goal = await ports.readGoal(issue.companyId, issue.id, agentId);
    if (goal?.goal?.status !== "active" || !goal.workingNow) return false;

    const text = ports.prepareText
      ? await ports.prepareText({ companyId: issue.companyId, issueId: issue.id, agentId, text: comment.body }).catch(() => null)
      : comment.body;
    if (text === null) return false;
    const command = ports.queueCommand({
      companyId: issue.companyId,
      issueId: issue.id,
      agentId,
      type: "turn.steer",
      payload: { text },
      commandId: `goal_comment_${comment.id}`,
    });
    if (!command) return false;

    try {
      await command.completion;
      return true;
    } catch (err) {
      ports.reportCommandFailure({ err, issueId: issue.id, commentId: comment.id, runId: command.runId });
      return false;
    }
  };
}
