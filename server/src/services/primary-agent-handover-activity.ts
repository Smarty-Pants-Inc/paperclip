import type { Db } from "@paperclipai/db";
import { heartbeatRuns } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { isUuidLike } from "@paperclipai/shared";
import type { PrimaryAgentHandover } from "../lib/primary-agent-handover.js";
import { logActivity, type ActivityPublication } from "./activity-log.js";

/**
 * Fork: one activity record per hand-over to another person's main agent, in the transaction that assigns the task.
 * It carries what the task itself stores: which agent gave it, for whom, to which agent, and when.
 */
export async function logPrimaryAgentHandover(tx: Db, input: {
  companyId: string; issueId: string; identifier: string | null; assigneeAgentId: string;
  handover: PrimaryAgentHandover; runId?: string | null;
}, publications?: ActivityPublication[]) {
  const { handedOverByAgentId, handedOverByUserId, handedOverAt } = input.handover.issueFields;
  // The run is a reference: name it only when it is a stored run of the agent that handed the task over.
  const [run] = input.runId && isUuidLike(input.runId) ? await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.agentId, handedOverByAgentId))) : [];
  await logActivity(tx, {
    companyId: input.companyId, actorType: "agent", actorId: handedOverByAgentId, agentId: handedOverByAgentId,
    runId: run?.id ?? null, responsibleUserIdOverride: handedOverByUserId,
    action: "issue.handed_over", entityType: "issue", entityId: input.issueId, issueId: input.issueId,
    details: { identifier: input.identifier, assigneeAgentId: input.assigneeAgentId, handedOverByUserId,
      handedOverAt: handedOverAt.toISOString(), waiting: input.handover.status === "backlog" },
  }, publications);
}
