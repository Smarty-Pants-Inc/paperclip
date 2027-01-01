import type { Request } from "express";
import { and, eq } from "drizzle-orm";
import { issueThreadInteractions, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { forbidden } from "../errors.js";
import type { accessService } from "../services/access.js";
import { authorizationDeniedDetails } from "../services/authorization.js";

/**
 * A routine follows the same assignment policy as a task: refuse a request that names an agent for a routine when
 * that policy refuses a task for the agent in the routine's project. The answer is the one the task gets.
 */
export async function assertRoutineAssignmentPolicy(
  access: Pick<ReturnType<typeof accessService>, "assignmentPolicyRefusal">,
  req: Request,
  routine: { companyId: string; agentId: string | null | undefined; projectId: string | null | undefined },
) {
  if (!routine.agentId) return;
  const refusal = await access.assignmentPolicyRefusal({
    actor: req.actor,
    companyId: routine.companyId,
    agentId: routine.agentId,
    projectId: routine.projectId ?? null,
  });
  if (refusal) throw forbidden(refusal.explanation, authorizationDeniedDetails(refusal));
}

/** The agent and project of the routine that an offer or proposal on a task would make when a person accepts it. */
export async function offeredRoutine(db: Db, issue: { id: string; companyId: string }, interactionId: string) {
  const payload = !isUuidLike(interactionId) ? null : await db
    .select({ payload: issueThreadInteractions.payload }).from(issueThreadInteractions)
    .where(and(eq(issueThreadInteractions.id, interactionId), eq(issueThreadInteractions.issueId, issue.id),
      eq(issueThreadInteractions.companyId, issue.companyId)))
    .then((rows) => rows[0]?.payload as { assigneeAgentId?: unknown; projectId?: unknown } | null | undefined);
  return {
    agentId: typeof payload?.assigneeAgentId === "string" ? payload.assigneeAgentId : null,
    projectId: typeof payload?.projectId === "string" ? payload.projectId : null,
  };
}
