import { and, eq } from "drizzle-orm";
import { agents, type Db } from "@paperclipai/db";

/**
 * Fork: whether the work on an approved plan begins in a new conversation. A native Pi task keeps its conversation when it
 * leaves Plan mode (`savedPiInputInCurrentMode`), so it also keeps it when the person approves the plan: the agent knows why
 * the plan says what it says. Every other agent starts the work anew from the plan, as before; its harness opens a new
 * conversation at a change of mode in any case.
 */
export async function approvedPlanNeedsNewConversation(db: Pick<Db, "select">, companyId: string, agentId: string | null | undefined): Promise<boolean> {
  if (!agentId) return true;
  const [agent] = await db.select({ adapterType: agents.adapterType, adapterConfig: agents.adapterConfig }).from(agents)
    .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
  return !(agent?.adapterType === "paperclip_runner" && (agent.adapterConfig as { provider?: unknown } | null)?.provider === "pi_rpc");
}
