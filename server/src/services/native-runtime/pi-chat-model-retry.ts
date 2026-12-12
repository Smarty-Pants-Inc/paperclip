import { and, eq, sql } from "drizzle-orm";
import { z } from "zod";
import { agentWakeupRequests, type agents, type Db, type heartbeatRuns } from "@paperclipai/db";
import { readProviderFailure, taskRetryModelCorrectionSchema, type TaskRetryModelCorrection } from "@paperclipai/shared";
import { normalizePiIssueModelSelection } from "../../adapters/pi-model-selection.js";
import { parseObject } from "../../adapters/utils.js";
import { recordedUserStop } from "../run-cancellation.js";
import { PI_TASK_LEVEL_KEYS } from "./provider-profile.js";

export const piChatModelRetrySelectionSchema = taskRetryModelCorrectionSchema.extend({
  resolvedModel: taskRetryModelCorrectionSchema.shape.model.regex(/\//),
  sessionGeneration: z.number().int().nonnegative(),
});

export type PiChatModelRetrySelection = z.infer<typeof piChatModelRetrySelectionSchema>;

type Run = Pick<typeof heartbeatRuns.$inferSelect, "status" | "errorCode" | "resultJson"> &
  Partial<Pick<typeof heartbeatRuns.$inferSelect, "finishedAt" | "runtimeMode">>;

type Agent = Pick<typeof agents.$inferSelect, "adapterType" | "adapterConfig">;

export function isPiChatStartupModelRejection(run: Run, providerKind: string | null | undefined) {
  if (run.runtimeMode !== "native" || run.status !== "failed" || !run.finishedAt ||
      run.errorCode !== "native_provider_model_rejected" || providerKind !== "pi_rpc" ||
      recordedUserStop(run) || run.resultJson?.personStop || run.resultJson?.personStopHeld ||
      run.resultJson?.personStopped === true || run.resultJson?.cancelledByUserId) return false;
  const failure = readProviderFailure(run.resultJson?.providerFailure);
  return failure?.phase === "startup" && failure.category === "model_unavailable" && failure.retryability === "requires_action";
}

/** Merge only the picker's two Pi settings, preserving the task's other overrides. */
export function applyPiChatModelCorrection(overrides: unknown, model: string, effort: TaskRetryModelCorrection["effort"]) {
  const previous = parseObject(overrides);
  const config = { ...parseObject(previous.adapterConfig) };
  for (const key of PI_TASK_LEVEL_KEYS) delete config[key];
  config.model = model;
  if (effort !== null) config.piRpcThinkingLevel = effort;
  return { ...previous, adapterConfig: config };
}

export function resolvePiChatModelCorrection(agent: Agent, overrides: unknown, choice: TaskRetryModelCorrection) {
  const proposed = applyPiChatModelCorrection(overrides, choice.model, choice.effort);
  const normalized = normalizePiIssueModelSelection(agent, proposed);
  return String(normalized.adapterConfig.model);
}

/** The run must own the dispatch receipt and the canonical board click. A run
 * context, without those receipts, cannot supply a model or an effort. */
export async function readRunPiChatModelCorrection(db: Db, input: {
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "wakeupRequestId">;
  issueId: string;
}) {
  const { run, issueId } = input;
  if (!run.wakeupRequestId) return null;
  const [dispatch] = await db.select({ key: agentWakeupRequests.idempotencyKey, actorId: agentWakeupRequests.requestedByActorId })
    .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, run.companyId),
      eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.runId, run.id),
      eq(agentWakeupRequests.reason, "task_retry"), eq(agentWakeupRequests.requestedByActorType, "user")));
  const id = dispatch?.key?.match(/^task-retry-dispatch:([a-f0-9-]{36})$/i)?.[1];
  const actorId = dispatch?.actorId;
  if (!id || !actorId) return null;
  const [receipt] = await db.select({ choice: sql<unknown>`${agentWakeupRequests.payload}#>'{taskRetry,modelCorrection}'` })
    .from(agentWakeupRequests).where(and(
      sql`${agentWakeupRequests.id}::text = ${id}`, eq(agentWakeupRequests.companyId, run.companyId),
      eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.runId, run.id),
      eq(agentWakeupRequests.status, "coalesced"), eq(agentWakeupRequests.reason, "task_retry"),
      eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.requestedByActorId, actorId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
      sql`${agentWakeupRequests.payload}#>>'{taskRetry,schema}' = 'paperclip.task-retry.v1'`,
      sql`${agentWakeupRequests.payload}#>>'{taskRetry,generationId}' = ${id}`,
      sql`${agentWakeupRequests.payload}#>>'{taskRetry,actorId}' = ${actorId}`,
      sql`${agentWakeupRequests.payload}#>'{taskRetry,canonicalIntentId}' is null`,
    ));
  const selection = piChatModelRetrySelectionSchema.safeParse(receipt?.choice).data;
  return selection ? { ...selection, actorId } : null;
}
