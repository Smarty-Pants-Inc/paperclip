import { and, eq, sql } from "drizzle-orm";
import { z } from "zod";
import { agentWakeupRequests, type agents, type Db, type heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { issueAssigneePersonPickSchema, readProviderFailure, taskRetryModelCorrectionSchema, type TaskRetryModelCorrection } from "@paperclipai/shared";
import { normalizePiIssueModelSelection } from "../../adapters/pi-model-selection.js";
import { parseObject } from "../../adapters/utils.js";
import { recordedUserStop } from "../run-cancellation.js";
import { PI_TASK_LEVEL_KEYS } from "./provider-profile.js";

export const piChatModelRetrySelectionSchema = taskRetryModelCorrectionSchema.extend({
  resolvedModel: taskRetryModelCorrectionSchema.shape.model.regex(/\//),
  sessionGeneration: z.number().int().nonnegative(),
  personPick: issueAssigneePersonPickSchema.optional(),
});

export type PiChatModelRetrySelection = z.infer<typeof piChatModelRetrySelectionSchema>;

type Run = Pick<typeof heartbeatRuns.$inferSelect, "status" | "errorCode" | "resultJson"> &
  Partial<Pick<typeof heartbeatRuns.$inferSelect, "finishedAt" | "runtimeMode">>;

type Agent = Pick<typeof agents.$inferSelect, "adapterType" | "adapterConfig">;

/** The run's native coordinator row: it records the terminal attempt's own failure. */
export type PiChatTerminalAttempt = Pick<typeof nativeRunFinalizations.$inferSelect, "phase" | "failureCode" | "failureDetail">;

/** The typed refusal of the run's terminal attempt. The run row keeps the first attempt's providerFailure; the
 * coordinator keeps the terminal attempt's. A refusal met while a saved session resumed is recorded only as
 * recoveryProviderFailure (native-session-runtime.ts), and counts only when this run recorded no provider work. */
function terminalAttemptRefusal(run: Run, terminal: PiChatTerminalAttempt | null | undefined) {
  const detail = terminal?.phase === "terminal_failure" && terminal.failureCode === run.errorCode
    ? terminal.failureDetail : null;
  const direct = readProviderFailure(detail?.providerFailure);
  if (direct) return direct;
  if (detail && Object.hasOwn(detail, "recoveryProviderFailure"))
    return detail.providerEventsExist === false ? readProviderFailure(detail.recoveryProviderFailure) : null;
  return readProviderFailure(run.resultJson?.providerFailure);
}

export function isPiChatStartupModelRejection(run: Run, providerKind: string | null | undefined,
  terminal?: PiChatTerminalAttempt | null) {
  if (run.runtimeMode !== "native" || run.status !== "failed" || !run.finishedAt ||
      run.errorCode !== "native_provider_model_rejected" || providerKind !== "pi_rpc" ||
      recordedUserStop(run) || run.resultJson?.personStop || run.resultJson?.personStopHeld ||
      run.resultJson?.personStopped === true || run.resultJson?.cancelledByUserId) return false;
  const failure = terminalAttemptRefusal(run, terminal);
  return failure?.phase === "startup" && failure.category === "model_unavailable" && failure.retryability === "requires_action";
}

/** The coordinator row of a model-refused run, for isPiChatStartupModelRejection. */
export async function readPiChatTerminalAttempt(db: Pick<Db, "select">, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "errorCode">) {
  if (run.errorCode !== "native_provider_model_rejected") return null;
  const [terminal] = await db.select({ phase: nativeRunFinalizations.phase, failureCode: nativeRunFinalizations.failureCode,
    failureDetail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id)));
  return terminal ?? null;
}

/** Only a canonical Retry receipt can supply the recorded click. */
export function applyPiChatModelCorrection(overrides: unknown, choice: TaskRetryModelCorrection | PiChatModelRetrySelection) {
  const { effort, aiConnection } = choice;
  const previous = { ...parseObject(overrides) };
  delete previous.aiConnection;
  delete previous.personPick;
  const config = { ...parseObject(previous.adapterConfig) };
  for (const key of PI_TASK_LEVEL_KEYS) delete config[key];
  if (aiConnection === null && effort === null) delete config.model;
  else config.model = "resolvedModel" in choice ? choice.resolvedModel : choice.model;
  if (effort !== null) config.piRpcThinkingLevel = effort;
  return { ...previous, adapterConfig: config, ...(aiConnection ? { aiConnection } : {}) };
}

export function resolvePiChatModelCorrection(agent: Agent, overrides: unknown, choice: TaskRetryModelCorrection) {
  const proposed = applyPiChatModelCorrection(overrides, { ...choice, aiConnection: undefined });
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
