import { and, eq } from "drizzle-orm";
import { agents, heartbeatRuns, type Db } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import { agentInstructionRevisionService } from "./agent-instruction-revisions.js";
import { agentInstructionsBundleMode, agentInstructionsService, type AgentLike } from "./agent-instructions.js";
import { ConfigurationIncompleteFailure, INSTRUCTION_ENTRY_MISSING_NEXT_ACTION, INSTRUCTION_ENTRY_MISSING_REASON } from "./configuration-incomplete.js";

export const INSTRUCTION_ENTRY_STILL_MISSING = `The agent's instruction file is still missing. ${INSTRUCTION_ENTRY_MISSING_NEXT_ACTION}`;

/** Another run finds the same gap until somebody repairs the agent's instructions, so this is never retried. */
export function instructionEntryMissingFailure(agent: Pick<AgentLike, "id" | "companyId">) {
  return new ConfigurationIncompleteFailure("Configured instruction entry is missing", {
    configurationIncomplete: {
      reason: INSTRUCTION_ENTRY_MISSING_REASON,
      companyId: agent.companyId,
      agentId: agent.id,
      actionUrl: `/agents/${agent.id}/instructions`,
      fingerprint: `${INSTRUCTION_ENTRY_MISSING_REASON}:${agent.id}`,
    },
  });
}

async function hasInstructionEntry(db: Db, agent: AgentLike): Promise<boolean> {
  if (agentInstructionsBundleMode(agent) === "managed") {
    return await agentInstructionRevisionService(db)
      .readCommittedForRuntime({ companyId: agent.companyId, agentId: agent.id }) !== null;
  }
  // Not the export that prepares a run: for an empty folder that one fills in a placeholder text. An agent that names no
  // folder has no file to miss.
  const { rootPath, entryFile, files } = await agentInstructionsService(db).getBundle(agent);
  return !rootPath || files.some(file => file.path === entryFile);
}

/**
 * Retry of this run cannot help yet: it stopped on a missing instruction entry, and its agent still has none. Any other
 * change to the agent does not help either. Call it outside a transaction: it reads files.
 */
export async function instructionEntryStillMissing(db: Db, input: {
  companyId: string; agentId: string | null; runId: unknown;
}): Promise<boolean> {
  if (!input.agentId || typeof input.runId !== "string") return false;
  const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.agentId, input.agentId)));
  if (parseObject(parseObject(run?.resultJson).configurationIncomplete).reason !== INSTRUCTION_ENTRY_MISSING_REASON) return false;
  const [agent] = await db.select({
    id: agents.id, companyId: agents.companyId, name: agents.name, adapterConfig: agents.adapterConfig,
  }).from(agents).where(and(eq(agents.companyId, input.companyId), eq(agents.id, input.agentId)));
  // Files that cannot be read are another fault, and the run that Retry starts reports it by its own name.
  return Boolean(agent) && !await hasInstructionEntry(db, agent!).catch(() => true);
}
