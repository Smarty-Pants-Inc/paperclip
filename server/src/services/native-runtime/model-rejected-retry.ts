import { and, eq, sql } from "drizzle-orm";
import { agents, heartbeatRuns, type Db } from "@paperclipai/db";
import { parseIssueAssigneeAdapterOverrides } from "../execution-workspace-policy.js";
import { projectPaperclipRunnerTaskConfig, resolvePaperclipRunnerProviderProfile } from "./provider-profile.js";

export const NATIVE_PROVIDER_MODEL_STILL_UNAVAILABLE = "native_provider_model_still_unavailable";

export type RejectedModelSetting = "agent_model" | "task_model_override";

export interface RejectedModelRetryRefusal {
  message: string;
  details: { code: typeof NATIVE_PROVIDER_MODEL_STILL_UNAVAILABLE; setting: RejectedModelSetting; rejectedModel: string; agentId: string; issueId: string | null };
}

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

function modelOf(value: unknown): string | null {
  const model = record(value).model;
  return typeof model === "string" && model.trim() ? model.trim() : null;
}

function effectiveModel(agentConfig: Record<string, unknown>, overrideConfig: Record<string, unknown>, companyId: string): string | null {
  const merged = { ...agentConfig, ...overrideConfig };
  try {
    const profile = resolvePaperclipRunnerProviderProfile(merged, { companyId });
    const config = profile.backend === "codex_app_server" || profile.backend === "opencode_server" || profile.backend === "acpx_runtime" || profile.backend === "cursor_cloud_api"
      ? projectPaperclipRunnerTaskConfig(profile.backend, agentConfig, overrideConfig) : merged;
    return modelOf({ model: resolvePaperclipRunnerProviderProfile(config, { companyId }).model });
  } catch {
    return modelOf(merged);
  }
}

/** Fork: the provider refused this run's model, and the task runs with another one by now. Only then can what waits behind the run start. */
export async function modelChangedSinceRefusal(db: Pick<Db, "select">, failedRun: { id: string; companyId: string; agentId: string; status: string;
  errorCode: string | null; runtimeMode?: string | null }, issue: { id: string; assigneeAgentId: string | null; assigneeAdapterOverrides: unknown }): Promise<boolean> {
  if (failedRun.runtimeMode !== "native" || failedRun.status !== "failed" || failedRun.errorCode !== "native_provider_model_rejected"
      || issue.assigneeAgentId !== failedRun.agentId) return false;
  const [agent] = await db.select({ id: agents.id, companyId: agents.companyId, name: agents.name, adapterConfig: agents.adapterConfig }).from(agents)
    .where(and(eq(agents.companyId, failedRun.companyId), eq(agents.id, failedRun.agentId)));
  return Boolean(agent && await refusedModel(db, failedRun) && !await rejectedModelRetryRefusal(db, { failedRun, agent, issue }));
}

async function refusedModel(db: Pick<Db, "select">, run: { id: string; companyId: string; agentId: string }): Promise<string | null> {
  const [failed] = await db.select({
    rejectedModel: sql<string | null>`${heartbeatRuns.runnerProfileJson}->'nativeExecutionInput'->'provider'->>'model'`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id),
    eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.status, "failed"),
    eq(heartbeatRuns.errorCode, "native_provider_model_rejected")));
  return modelOf({ model: failed?.rejectedModel });
}

export async function rejectedModelRetryRefusal(db: Pick<Db, "select">, input: {
  failedRun: { id: string; status: string; errorCode: string | null; runtimeMode?: string | null };
  agent: { id: string; companyId: string; name: string; adapterConfig: unknown };
  issue: { id: string; assigneeAgentId: string | null; assigneeAdapterOverrides: unknown } | null;
}): Promise<RejectedModelRetryRefusal | null> {
  const { agent, issue, failedRun } = input;
  if (failedRun.runtimeMode !== "native" || failedRun.status !== "failed" || failedRun.errorCode !== "native_provider_model_rejected") return null;
  const rejectedModel = await refusedModel(db, { id: failedRun.id, companyId: agent.companyId, agentId: agent.id });
  if (!rejectedModel) return null;
  const overrideConfig = issue?.assigneeAgentId === agent.id ? parseIssueAssigneeAdapterOverrides(issue.assigneeAdapterOverrides)?.adapterConfig ?? null : null;
  const override = modelOf(overrideConfig);
  const configured = effectiveModel(record(agent.adapterConfig), record(overrideConfig), agent.companyId);
  if (configured !== rejectedModel) return null;
  const setting: RejectedModelSetting = override ? "task_model_override" : "agent_model";
  const change = setting === "task_model_override"
    ? "Change or clear this task's model override"
    : `Choose a supported model in ${agent.name}'s settings`;
  return {
    message: `The provider rejected the model "${rejectedModel}", and it is still selected. ${change}, then try again.`,
    details: { code: NATIVE_PROVIDER_MODEL_STILL_UNAVAILABLE, setting, rejectedModel, agentId: agent.id, issueId: issue?.id ?? null },
  };
}
