// Fork-only fixture: an approval that waits on a person because one of their worker agents asked for it
// on a task that person is responsible for. The person is its recipient, not its requester.
import { randomUUID } from "node:crypto";
import { agents, approvals, companyMemberships, heartbeatRuns, issueApprovals, issues, type Db } from "@paperclipai/db";

export async function approvalForPerson(
  db: Db,
  companyId: string,
  personId: string,
  overrides: Partial<typeof approvals.$inferInsert> = {},
) {
  const [worker] = await db.insert(agents).values({
    companyId, name: `Worker ${randomUUID()}`, adapterType: "process", status: "idle", createdByUserId: personId,
  }).returning();
  await db.insert(companyMemberships).values({
    companyId, principalType: "agent", principalId: worker!.id, status: "active", membershipRole: "member", updatedAt: new Date(),
  });
  const [issue] = await db.insert(issues).values({
    companyId, title: "Work that needs a yes", status: "in_progress", priority: "medium",
    assigneeAgentId: worker!.id, createdByAgentId: worker!.id, responsibleUserId: personId,
  }).returning();
  const [approval] = await db.insert(approvals).values({
    companyId, type: "request_board_approval", status: "pending",
    requestedByUserId: null, requestedByAgentId: worker!.id,
    payload: { title: "Release the banner" }, decisionNote: null, decidedByUserId: null, decidedAt: null,
    ...overrides,
  }).returning();
  await db.insert(issueApprovals).values({
    companyId, issueId: issue!.id, approvalId: approval!.id, linkedByAgentId: worker!.id,
  });
  return approval!;
}

/** A run of the agent that is under way for that person; its id goes in the X-Paperclip-Run-Id header. */
export async function liveRunFor(
  db: Db,
  companyId: string,
  agentId: string,
  personId: string,
  overrides: Partial<typeof heartbeatRuns.$inferInsert> = {},
) {
  const [run] = await db.insert(heartbeatRuns).values({
    companyId, agentId, responsibleUserId: personId, status: "running", startedAt: new Date(), contextSnapshot: {}, ...overrides,
  }).returning();
  return run!.id;
}
