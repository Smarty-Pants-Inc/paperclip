import { and, eq, sql } from "drizzle-orm";
import { type Db, type agents, heartbeatRuns } from "@paperclipai/db";
import { aiConnectionMetadataSchema, aiRuntimeConnectionBindingSchema, type AiConnectionBinding } from "@paperclipai/shared";
import { hasPiTaskModelChoice, isNativePiAgent } from "../../adapters/pi-model-selection.js";
import { parseObject } from "../../adapters/utils.js";
import { HttpError } from "../../errors.js";
import { readAiConnectionConfigurationFailure } from "../ai-connection-configuration-failure.js";
import { validatePiTaskSelection } from "../pi-selection-eligibility.js";
import { piSelectionEnvironment } from "../pi-selection-environment.js";
import { aiConnectionService } from "../ai-connections.js";
import { ConfigurationIncompleteFailure } from "../configuration-incomplete.js";
import type { parseIssueAssigneeAdapterOverrides } from "../execution-workspace-policy.js";
import { piRpcThinking, projectPaperclipRunnerTaskConfig } from "../native-runtime/provider-profile.js";

type Agent = typeof agents.$inferSelect;
export type TaskOverrides = ReturnType<typeof parseIssueAssigneeAdapterOverrides>;
type Run = typeof heartbeatRuns.$inferSelect;

function refuse(reason: string, message: string): never {
  throw new ConfigurationIncompleteFailure(message, { configurationIncomplete: { reason } });
}

/** Both quota checks and dispatch take the same assignee-scoped account. Never interpret a broken pick as a reset. */
export function taskAiAccount(agent: Agent, overrides: TaskOverrides) {
  const pi = isNativePiAgent(agent);
  if (overrides?.aiConnectionInvalid || (overrides?.aiConnection && !pi)) {
    refuse("pi_task_connection_invalid", "This task's AI connection is invalid. Choose a model again or use the agent default.");
  }
  const saved = overrides?.aiConnection ?? agent.runtimeConfig?.aiConnection;
  const config = pi ? projectPaperclipRunnerTaskConfig("pi_rpc", agent.adapterConfig, overrides?.adapterConfig) : agent.adapterConfig;
  return { binding: saved == null ? undefined : aiRuntimeConnectionBindingSchema.parse(saved), model: config.model,
    level: pi ? piRpcThinking(config) : null, pick: overrides?.aiConnection ?? null };
}

/** Record the attempted account before runtime preparation can ask for authentication.
 * Only a fresh admission writes this evidence. Never use a wake payload to choose a binding.
 */
export async function admitTaskAiSelection(db: Db, input: {
  run: Run; agent: Agent; issueId: string | null; responsibleUserId: string | null;
  environmentId: string | null | undefined; overrides: TaskOverrides; binding: AiConnectionBinding | undefined;
  pool: boolean; resuming: boolean;
}) {
  const { run, agent, issueId, responsibleUserId, environmentId, binding, overrides } = input;
  const prior = parseObject(run.contextSnapshot?.aiSelection);
  const resuming = input.resuming || prior.source != null;
  const changed = () => refuse("ai_connection_changed",
    "The model, level or AI account changed while this run was suspended. Start a new run.");
  if (!isNativePiAgent(agent) && !input.pool) {
    if (prior.source === "person_pick") changed();
    return;
  }
  const { model, level, pick } = taskAiAccount(agent, overrides);
  if (pick && !binding) refuse("pi_task_connection_invalid", "This environment cannot use the selected AI account.");
  const source = input.pool ? "pool" : pick ? "person_pick" : "agent_default";
  let needsRepair = false;
  const selected = binding && await aiConnectionService(db).select({
    companyId: run.companyId, agentId: run.agentId, userId: responsibleUserId,
    adapterType: agent.adapterType, runnerProvider: agent.adapterConfig.provider, acpxAgent: agent.adapterConfig.acpxAgent,
    binding, model,
  }).catch(error => {
    // The attempted grant must be available for repair even when it cannot be acquired.
    needsRepair = readAiConnectionConfigurationFailure(error) === "ai_connection_unavailable";
    return null;
  });
  const route = aiConnectionMetadataSchema.safeParse(selected?.connection.config.ai).data?.routing;
  const explicit = binding?.mode === "responsible_user" ? undefined : binding;
  const selection = {
    source, connectionId: selected?.connection.id ?? explicit?.connectionId ?? null,
    grantId: selected?.grant.id ?? explicit?.grantId ?? null, grantScope: selected?.grantScope ?? null,
    routeKind: route?.kind ?? null, protocol: route && route.protocol !== "bedrock" ? route.protocol : null,
    model, level, defaultModel: agent.adapterConfig.model ?? null, personPick: overrides?.personPick ?? null,
    provider: binding?.provider ?? null, method: binding?.method ?? null,
  };
  if (resuming) {
    // A run saved before account choices existed cannot have started with a pick.
    if (!prior.source && pick) changed();
    if (prior.source && (prior.source !== source || prior.model !== model || prior.level !== level ||
        prior.connectionId !== selection.connectionId || prior.grantId !== selection.grantId)) changed();
  } else {
    const [written] = await db.update(heartbeatRuns).set({
      contextSnapshot: sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) || ${JSON.stringify({ aiSelection: selection })}::jsonb`,
    }).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId),
      eq(heartbeatRuns.agentId, agent.id), eq(heartbeatRuns.status, "running"),
      sql`${heartbeatRuns.contextSnapshot} -> 'aiSelection' is null`)).returning({ id: heartbeatRuns.id });
    if (!written) refuse("pi_admission_changed", "This run is no longer waiting for a model choice. Start a new run.");
  }
  if (!input.pool && (pick || hasPiTaskModelChoice(overrides))) {
    try {
      await validatePiTaskSelection(db, {
        companyId: run.companyId, agent, responsibleUserId, issueId,
        environmentId: async () => {
          if (!environmentId) return undefined;
          if (pick) return environmentId;
          return piSelectionEnvironment(db, { companyId: run.companyId }, { ...agent, defaultEnvironmentId: environmentId });
        },
      }, overrides);
    } catch (error) {
      if (!(error instanceof HttpError)) throw error;
      const code = parseObject(error.details).code;
      if (needsRepair && (code === "pi_selection_connection_unavailable" || code === "ai_connection_unavailable")) {
        throw new ConfigurationIncompleteFailure(error.message, {
          configurationIncomplete: { reason: "ai_connection_unavailable", selectionFailure: "ai_connection_unavailable" },
        });
      }
      refuse(typeof code === "string" ? code : "pi_selection_model_unavailable", error.message);
    }
  }
  return resuming ? run.contextSnapshot?.aiSelection : selection;
}
