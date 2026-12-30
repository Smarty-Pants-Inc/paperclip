import { and, eq } from "drizzle-orm";
import { issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import { logActivity, publishActivity, type ActivityPublication } from "./activity-log.js";
import { assertAssignableAgent } from "./agent-assignability.js";
import { issueService } from "./issues.js";
import { type answerWouldStartTurn, personsAnswerStartsTurn, retiredAskers, stillWaitsOnFinishedTask } from "./question-answer-mark.fork.js";

type AnsweredCard = { companyId: string; issueId: string; interactionId: string };

/**
 * Whether anybody would hear an answer that is given now to a question which its agent left open on a finished task. Not if the task has gone to another agent:
 * the route refuses it then, and never keeps it without a word to the person. Nor if the agent is retired. If only its manager is, the question stays for when that's put
 * right, and the answer is refused here, with the reason.
 */
export async function answerWouldBeHeard(tx: Db, card: Parameters<typeof answerWouldStartTurn>[0], task: { companyId: string; assigneeAgentId: string | null }) {
  if (!stillWaitsOnFinishedTask(card, task.assigneeAgentId, await retiredAskers(tx, [card]))) return false;
  await assertAssignableAgent(tx, task.companyId, task.assigneeAgentId!, { kind: "work" });
  return true;
}

/** Whether this saved answer is one that opens its finished task again, though the task waits for another one. For the road on which it waited behind a turn at work. */
export async function answerGoesOnWhileBlocked(tx: Pick<Db, "select">, card: AnsweredCard) {
  const [row] = await tx.select({ card: issueThreadInteractions, assigneeAgentId: issues.assigneeAgentId }).from(issueThreadInteractions)
    .innerJoin(issues, and(eq(issues.id, issueThreadInteractions.issueId), eq(issues.companyId, issueThreadInteractions.companyId)))
    .where(and(eq(issueThreadInteractions.id, card.interactionId), eq(issueThreadInteractions.companyId, card.companyId), eq(issueThreadInteractions.issueId, card.issueId),
      eq(issueThreadInteractions.status, "answered")));
  return Boolean(row && personsAnswerStartsTurn(row.card, row.assigneeAgentId));
}

/**
 * Ours: a person has answered a question of the task's own agent, and the agent had finished the task while its question was open (question-answer-mark.fork.ts).
 * The task is open again, as their message would open it, and the answer starts its turn. Null where that isn't so. The caller publishes after its commit.
 * `mayOpen` throws if the caller may not open it any more. It's asked with the task locked, before anything is written.
 */
export async function reopenForAnswerInTransaction(tx: Db, card: AnsweredCard, publications: ActivityPublication[], mayOpen?: (tx: Db) => Promise<void>) {
  const [task] = await tx.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId, identifier: issues.identifier }).from(issues)
    .where(and(eq(issues.id, card.issueId), eq(issues.companyId, card.companyId))).for("update");
  if (task?.status !== "done") return null;
  const [answered] = await tx.select().from(issueThreadInteractions).where(and(eq(issueThreadInteractions.id, card.interactionId), eq(issueThreadInteractions.companyId, card.companyId),
    eq(issueThreadInteractions.issueId, card.issueId), eq(issueThreadInteractions.status, "answered")));
  if (!answered || !personsAnswerStartsTurn(answered, task.assigneeAgentId)) return null;
  await mayOpen?.(tx);
  // Nobody can give a retired agent work. In progress, the update itself would refuse that; blocked, it wouldn't, and the task would stay open for nothing.
  await assertAssignableAgent(tx, card.companyId, task.assigneeAgentId!, { kind: "work" });
  const service = issueService(tx);
  // An answer goes on with the agent's work (in_progress). Work that waits for another task stays blocked; the answer reaches its agent there too.
  const status = (await service.getDependencyReadiness(card.issueId, tx)).unresolvedBlockerCount > 0 ? "blocked" as const : "in_progress" as const;
  const reopened = await service.updateForCompany(card.issueId, card.companyId, { status, executionState: null }, tx, publications);
  if (reopened) await logActivity(tx, { companyId: card.companyId, actorType: "user", actorId: answered.resolvedByUserId!, action: "issue.updated", entityType: "issue", entityId: card.issueId,
    details: { identifier: task.identifier, status, reopened: true, reopenedFrom: "done", source: "question_answer", interactionId: card.interactionId, _previous: { status: "done" } } }, publications);
  return reopened ?? null;
}

export async function reopenForAnswer(db: Db, card: AnsweredCard, mayOpen?: (tx: Db) => Promise<void>) {
  const publications: ActivityPublication[] = [];
  const reopened = await db.transaction(tx => reopenForAnswerInTransaction(tx as unknown as Db, card, publications, mayOpen));
  for (const publication of publications) publishActivity(publication);
  return reopened;
}
