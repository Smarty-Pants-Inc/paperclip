import { eq } from "drizzle-orm";
import { authUsers, companies, type agents, type Db } from "@paperclipai/db";
import { AI_CONNECTION_CAPABILITIES, aiRuntimeConnectionBindingSchema, isAgentUsingCloudTrialInference, type AgentConfigurationWarning } from "@paperclipai/shared";
import { isNativePiAgent } from "../adapters/pi-model-selection.js";
import { hasPiModelSignIn } from "./agent-ai-connection-default.js";
import { readAiConnectionConfigurationFailure } from "./ai-connection-configuration-failure.js";
import { aiConnectionService } from "./ai-connections.js";

/** A new agent may be saved before its responsible person has a usable default account: these selection failures don't refuse it. */
export const NEW_AGENT_ACCOUNT_MISSING: ReadonlySet<string> = new Set([
  "ai_connection_default_missing", "ai_connection_missing", "ai_connection_unavailable", "ai_connection_responsible_user_missing",
]);

type NewAgent = Pick<typeof agents.$inferSelect, "id" | "companyId" | "name" | "adapterType" | "adapterConfig" | "runtimeConfig">;

/**
 * Why a just saved agent cannot start until a person gives it an AI connection, or null.
 * Two cases are certain, and only these warn:
 * - It uses the responsible person's default account, and there is no usable one.
 * - It is a native Pi agent without a connection and without a sign-in in its own or its environment's variables.
 *   Native Pi runs in a fresh home and reads no other sign-in. Other harnesses can be signed in on their machine.
 */
export async function newAgentAiConnectionWarning(db: Db, input: {
  agent: NewAgent;
  responsibleUserId: string | null;
  hiredByAgent: boolean;
  environmentVariables: () => Promise<unknown>;
}): Promise<AgentConfigurationWarning | null> {
  const { agent } = input;
  // The same person the agent's first check will use.
  const responsibleUserId = input.responsibleUserId ?? (await db.select({ id: companies.defaultResponsibleUserId })
    .from(companies).where(eq(companies.id, agent.companyId)))[0]?.id ?? null;
  const binding = aiRuntimeConnectionBindingSchema.safeParse(agent.runtimeConfig?.aiConnection).data;
  let why: (person: string) => string;
  let fix: string;
  if (binding?.mode === "responsible_user") {
    const failure = await aiConnectionService(db).select({ companyId: agent.companyId, agentId: agent.id, userId: responsibleUserId,
      adapterType: agent.adapterType, model: agent.adapterConfig.model, runnerProvider: agent.adapterConfig.provider,
      acpxAgent: agent.adapterConfig.acpxAgent, binding, allowUninstalledPersonal: true,
    }).then(() => null, readAiConnectionConfigurationFailure);
    if (!failure || !NEW_AGENT_ACCOUNT_MISSING.has(failure)) return null;
    const account = `${AI_CONNECTION_CAPABILITIES[binding.provider].name} account`;
    if (!responsibleUserId) {
      why = () => `it uses the default ${account} of its responsible person, and it has no responsible person.`;
      fix = "choose an AI connection in the new agent's settings";
    } else if (failure === "ai_connection_unavailable") {
      why = person => `it uses the default ${account} of ${person}, and that account needs to be reconnected.`;
      fix = `reconnect that account under Company settings > Connections, or choose another AI connection in the new agent's settings`;
    } else {
      why = person => `it uses the default ${account} of ${person}, who has none.`;
      fix = `connect a ${account} under Company settings > Connections and make it the default, or choose another AI connection in the new agent's settings`;
    }
  } else if (!binding && isNativePiAgent(agent) && !isAgentUsingCloudTrialInference(agent.runtimeConfig)
    && !hasPiModelSignIn(agent.adapterConfig.model, agent.adapterConfig.env)
    && !hasPiModelSignIn(agent.adapterConfig.model, await input.environmentVariables())) {
    why = () => "it has no AI connection.";
    fix = "choose an AI connection in the new agent's settings";
  } else return null;
  const [user] = responsibleUserId
    ? await db.select({ name: authUsers.name }).from(authUsers).where(eq(authUsers.id, responsibleUserId)) : [];
  const person = user?.name?.trim() || "the responsible person";
  return {
    code: "ai_connection_missing",
    field: "runtimeConfig.aiConnection",
    message: `${agent.name} was created but can't start yet: ${why(person)}`
      + (input.hiredByAgent ? " A personal AI connection of the hiring agent is never passed on." : "")
      + ` To start it, ${responsibleUserId ? person : "someone"} has to ${fix} (/agents/${agent.id}/runtime), then choose Retry on the agent's page if it doesn't start by itself.`,
  };
}
