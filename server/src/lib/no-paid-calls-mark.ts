import { createHmac, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { agents, type Db } from "@paperclipai/db";
import { canonicalAgentConfiguration } from "@paperclipai/shared";
import { resolveDecisionSigningSecret } from "../services/decision-signing.js";

type Settings = Record<string, unknown>;

/** Names one agent's script as it is saved: its command, arguments, folder and environment. */
function scriptOf(agentId: string, { command, args, cwd, env }: Settings): string {
  return createHmac("sha256", resolveDecisionSigningSecret()).update("no-paid-calls-v1:")
    .update(canonicalAgentConfiguration({ agentId, command, args, cwd, env })).digest("hex");
}

/** An operator can say of a script agent that its script makes no paid calls. The settings then hold the name of that script as
 * `callsNoModel`, so the statement never counts for another script or another agent, however the settings got there. */
const names = (mark: unknown, agentId: string, settings: Settings) => typeof mark === "string" && mark === scriptOf(agentId, settings);

/** Does the operator say it right now, at the launch, of the script that is about to run? The agent's settings were read before
 * the run was taken up, so the mark in them can be older. */
export async function operatorSaysNoPaidCalls(db: Db, agentId: string, launched: Settings): Promise<boolean> {
  const [now] = await db.select({ adapterConfig: agents.adapterConfig }).from(agents).where(eq(agents.id, agentId));
  return names(now?.adapterConfig.callsNoModel, agentId, launched);
}

/** What `callsNoModel` becomes when the operator says it, or takes it back. Taken back, it is new each time: so the settings have
 * another revision than before, and an old request to turn it on is refused. */
export const noPaidCallsMark = (agentId: string, settings: Settings, says: boolean) => says ? scriptOf(agentId, settings) : { off: randomUUID() };

/** Settings for any other save. Most saves write the whole configuration as it was read, so they never bring this mark: the
 * stored one stays, and ends when the script changes. That it ended stays too. A new agent has none. Call it with the stored
 * agent locked. */
export function withStoredNoPaidCallsMark(agentId: string, next: Settings, stored: Settings | null): Settings {
  const { callsNoModel: _sent, ...rest } = next;
  const mark = stored?.callsNoModel;
  if (mark === undefined) return rest;
  return { ...rest, callsNoModel: typeof mark !== "string" || names(mark, agentId, rest) ? mark : noPaidCallsMark(agentId, rest, false) };
}
