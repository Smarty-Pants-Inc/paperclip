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
  /** Fork: whether the comment may join the running turn. One that may not takes its boundary wake. */
  joinsTurn?(input: { companyId: string; issueId: string; commentId: string }): Promise<boolean>;
};

/** True only when the live runner acknowledges delivery of this saved comment. */
export function createAutomaticGoalCommentSteering(ports: AutomaticGoalCommentSteeringPorts) {
  return async function steerAutomaticGoalComment(
    issue: Pick<Issue, "id" | "companyId" | "assigneeAgentId" | "externalConversationState">,
    actor: { actorType: "agent" | "user"; actorId: string },
    comment: { id: string; body: string },
  ): Promise<boolean> {
    const agentId = issue.assigneeAgentId;
    // External conversation messages need the attributed boundary wake and return-thread receipt.
    if (!agentId || issue.externalConversationState || (actor.actorType === "agent" && actor.actorId === agentId)) {
      return false;
    }

    const goal = await ports.readGoal(issue.companyId, issue.id, agentId);
    if (goal?.goal?.status !== "active" || !goal.workingNow) return false;

    if (ports.joinsTurn && !await ports.joinsTurn({ companyId: issue.companyId, issueId: issue.id, commentId: comment.id })) return false;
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
