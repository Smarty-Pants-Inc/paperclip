import { and, eq } from "drizzle-orm";
import { issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import { logActivity, publishActivity, type ActivityPublication } from "./activity-log.js";
import { issueService } from "./issues.js";
import { personsAnswerStartsTurn } from "./question-answer-mark.fork.js";

type AnsweredCard = { companyId: string; issueId: string; interactionId: string };

/**
 * Ours: a person has answered a question of the task's own agent, and the agent had finished the task while its question was open (question-answer-mark.fork.ts).
 * The task is open again, as their message would open it, and the answer starts its turn. Null where that isn't so. The caller publishes after its commit.
 */
export async function reopenForAnswerInTransaction(tx: Db, card: AnsweredCard, publications: ActivityPublication[]) {
  const [task] = await tx.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId, identifier: issues.identifier }).from(issues)
    .where(and(eq(issues.id, card.issueId), eq(issues.companyId, card.companyId))).for("update");
  if (task?.status !== "done") return null;
  const [answered] = await tx.select().from(issueThreadInteractions).where(and(eq(issueThreadInteractions.id, card.interactionId), eq(issueThreadInteractions.companyId, card.companyId),
    eq(issueThreadInteractions.issueId, card.issueId), eq(issueThreadInteractions.status, "answered")));
  if (!answered || !personsAnswerStartsTurn(answered, task.assigneeAgentId)) return null;
  const service = issueService(tx);
  // An answer goes on with the agent's work (in_progress). Work that waits for another task stays blocked; the answer reaches its agent there too.
  const status = (await service.getDependencyReadiness(card.issueId, tx)).unresolvedBlockerCount > 0 ? "blocked" as const : "in_progress" as const;
  const reopened = await service.updateForCompany(card.issueId, card.companyId, { status, executionState: null }, tx, publications);
  if (reopened) await logActivity(tx, { companyId: card.companyId, actorType: "user", actorId: answered.resolvedByUserId!, action: "issue.updated", entityType: "issue", entityId: card.issueId,
    details: { identifier: task.identifier, status, reopened: true, reopenedFrom: "done", source: "question_answer", interactionId: card.interactionId, _previous: { status: "done" } } }, publications);
  return reopened ?? null;
}

export async function reopenForAnswer(db: Db, card: AnsweredCard) {
  const publications: ActivityPublication[] = [];
  const reopened = await db.transaction(tx => reopenForAnswerInTransaction(tx as unknown as Db, card, publications));
  for (const publication of publications) publishActivity(publication);
  return reopened;
}
