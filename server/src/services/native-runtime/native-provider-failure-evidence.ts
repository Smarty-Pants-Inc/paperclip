import { and, asc, desc, eq, inArray, isNotNull, lt, or, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { readProviderFailure } from "@paperclipai/shared";
import { parseNativeExecutionInput, validatePrpEvent, type PrpEvent, type PrpTerminalState } from "../../vendor/paperclip-runner/index.js";
import { nativeSha256 } from "./canonical.js";
import { createNativeProviderFailureObservation, isPiPolicyRefusal, nativeProviderUsageLimitFromEvent } from "./native-provider-failure.js";

function record(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown> : {};
}

function boundTurnEvent(row: typeof heartbeatRunEvents.$inferSelect, run: typeof heartbeatRuns.$inferSelect, turnId: string) {
  const parsed = validatePrpEvent(record(row.payload).prpEvent);
  if (!parsed.ok || parsed.event.runId !== run.id || parsed.event.normalizedSessionId !== run.nativeSessionId ||
      parsed.event.sourceKind !== "runner" || parsed.event.sourceInstanceId !== run.runnerInstanceId ||
      parsed.event.sourceEventId !== row.sourceEventId || parsed.event.sourceSeq !== row.sourceSeq ||
      parsed.event.eventType !== row.eventType || parsed.event.turnId !== turnId ||
      row.sourcePayloadSha256 !== nativeSha256(parsed.event)) return null;
  return parsed.event;
}

/** Pi omits an all-zero usage report. A first-call refusal can have just the start,
 * or the start and one complete, zero-output reading. A later unmetered refusal
 * can leave the previous call's reading in place, so also check for work. */
async function refusedBeforeWork(db: Db, run: typeof heartbeatRuns.$inferSelect, failure: PrpEvent) {
  const { turnId, sourceInstanceId, sourceSeq } = failure;
  if (!turnId) return false;
  const e = heartbeatRunEvents;
  const [start, reading, more] = await db.select().from(e).where(and(
    eq(e.companyId, run.companyId), eq(e.runId, run.id), eq(e.sourceInstanceId, sourceInstanceId), lt(e.sourceSeq, sourceSeq),
    sql`${e.payload}->'prpEvent'->>'turnId' = ${turnId}`,
    or(inArray(e.eventType, ["turn.started", "usage.reported", "tool.execution.started", "tool.execution.progressed",
      "tool.execution.completed", "semantic_tool.input", "context.compacted"]),
      and(inArray(e.eventType, ["item.delta", "item.completed"]),
        sql`${e.payload}#>>'{prpEvent,payload,kind}' in ('usage', 'agentMessage', 'reasoning', 'commandExecution', 'builtinToolCall', 'dynamicToolCall', 'mcpToolCall')`)),
  )).orderBy(asc(e.sourceSeq)).limit(3);
  if (more || !start || boundTurnEvent(start, run, turnId)?.eventType !== "turn.started") return false;
  if (!reading) return true;
  const event = boundTurnEvent(reading, run, turnId);
  if (!event) return false;
  // Runnerd reports usage directly; the live facade delivers it as a usage item.
  const report = event.eventType === "usage.reported";
  if (!report && (event.eventType !== "item.completed" || event.payload.kind !== "usage")) return false;
  const usage = report ? event.payload : record(event.payload.usage);
  if ((report ? usage.runDeltaAvailable : usage.runDeltaComplete) !== true) return false;
  const delta = record(usage.runDelta);
  return delta.requests === 1 && delta.outputTokens === 0;
}

async function observePersistedNativeTurnFailure(
  db: Db,
  run: typeof heartbeatRuns.$inferSelect,
  turnId: string | null,
  terminal: PrpTerminalState,
) {
  if (run.runtimeMode !== "native" || !turnId || !run.nativeSessionId || !run.runnerInstanceId ||
      terminal.turnTerminalState !== "failed" || terminal.runTerminalState !== "failed") return null;
  let execution;
  try { execution = parseNativeExecutionInput(record(run.runnerProfileJson).nativeExecutionInput); } catch { return null; }
  if (execution.binding.runId !== run.id || execution.binding.companyId !== run.companyId ||
      execution.binding.agentId !== run.agentId || execution.binding.issueId !== run.nativeIssueId ||
      execution.session.normalizedSessionId !== run.nativeSessionId ||
      execution.completionContract.id !== run.completionContractId ||
      execution.completionContract.sha256 !== run.completionContractSha256) return null;

  const [row] = await db.select().from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    eq(heartbeatRunEvents.sourceInstanceId, run.runnerInstanceId), eq(heartbeatRunEvents.eventType, "turn.failed"),
    sql`${heartbeatRunEvents.payload}->'prpEvent'->>'turnId' = ${turnId}`,
  )).orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  if (!row) return null;
  const event = boundTurnEvent(row, run, turnId);
  if (!event) return null;
  const observed = createNativeProviderFailureObservation(execution.provider);
  observed.observe(event);
  return { ...observed, event };
}

/** Re-derive authority from immutable run-bound evidence, including after restart. */
export async function readPersistedNativeProviderFailure(
  ...args: Parameters<typeof observePersistedNativeTurnFailure>
) {
  const [, , turnId, terminal] = args;
  return (await observePersistedNativeTurnFailure(...args))?.forTerminal(turnId, terminal) ?? null;
}

/**
 * Recovery can finalize before heartbeat saves the adapter result. Rebuild the
 * classified failure and the diagnostics-only turn failure from one event.
 */
export async function readPersistedNativeFailureEvidence(
  ...args: Parameters<typeof observePersistedNativeTurnFailure>
) {
  const [db, run, turnId, terminal] = args;
  const observed = await observePersistedNativeTurnFailure(...args);
  const providerExplanation = observed?.providerFailureForTerminal(turnId, terminal) ?? null;
  const piRefusal = run.driverKind === "pi_rpc" && isPiPolicyRefusal(providerExplanation);
  return {
    providerFailure: observed?.forTerminal(turnId, terminal) ?? null,
    turnFailure: observed?.unclassifiedTurnFailure(turnId, terminal) ?? null,
    providerExplanation,
    piRefusal,
    initialPiRefusal: !!observed && piRefusal && await refusedBeforeWork(db, run, observed.event),
  };
}

/** Newest first, read in steps: a long row of failed starts hides nothing. */
async function* inSteps<T>(read: (offset: number, limit: number) => Promise<T[]>) {
  for (let offset = 0, limit = 20; ; offset += limit) {
    const step = await read(offset, limit);
    yield* step;
    if (step.length < limit) return;
  }
}

/** Whether a turn of this run, other than the named one, gave any output. */
export async function hasOutput(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId">, exceptTurnId: string | null) {
  const e = heartbeatRunEvents;
  const [output] = await db.select({ id: e.id }).from(e).where(and(
    eq(e.companyId, run.companyId), eq(e.runId, run.id), sql`${e.payload}#>>'{prpEvent,sourceKind}' = 'runner'`,
    exceptTurnId === null ? undefined : sql`${e.payload}#>>'{prpEvent,turnId}' is distinct from ${exceptTurnId}`,
    or(inArray(e.eventType, ["tool.execution.started", "tool.execution.progressed", "tool.execution.completed", "semantic_tool.input"]),
      and(inArray(e.eventType, ["item.delta", "item.completed"]),
        sql`${e.payload}#>>'{prpEvent,payload,kind}' in ('agentMessage', 'reasoning', 'commandExecution', 'builtinToolCall', 'dynamicToolCall', 'mcpToolCall')`),
      and(inArray(e.eventType, ["usage.reported", "item.completed"]),
        sql`coalesce(${e.payload}#>'{prpEvent,payload,usage,runDelta,outputTokens}', ${e.payload}#>'{prpEvent,payload,runDelta,outputTokens}') > '0'::jsonb`)),
  )).limit(1);
  return output !== undefined;
}

type AgentsTask = { companyId: string; issueId: string; agentId: string };

/**
 * Fork: this agent's last turn on the task that did anything, when the provider refused it. Runs that ended with neither a
 * refusal nor output are passed over, as above. Null when that turn was not refused.
 */
export async function lastTurnRefused(db: Db, task: AgentsTask) {
  const ended = and(eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.nativeIssueId, task.issueId),
    eq(heartbeatRuns.agentId, task.agentId), eq(heartbeatRuns.runtimeMode, "native"), isNotNull(heartbeatRuns.finishedAt));
  for await (const run of inSteps((offset, limit) => db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, status: heartbeatRuns.status,
    nativeSessionId: heartbeatRuns.nativeSessionId, responsibleUserId: heartbeatRuns.responsibleUserId, createdAt: heartbeatRuns.createdAt, failure: sql<unknown>`${heartbeatRuns.resultJson}->'providerFailure'` }).from(heartbeatRuns)
    .where(ended).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).offset(offset).limit(limit))) {
    if (run.status === "succeeded") return null;
    if (isPiPolicyRefusal(readProviderFailure(run.failure))) return run;
    if (await hasOutput(db, run, null)) return null;
  }
  return null;
}

const TURN_LIFECYCLE_EVENT_TYPES = [
  "turn.submitted", "turn.started", "turn.accepted", "turn.completed", "turn.failed", "turn.interrupted", "turn.cancelled",
] as const;

/**
 * True only when the run's last committed runner turn terminal is an exhausted
 * provider allowance. A restart can end such a run before its executor saves
 * `native_provider_usage_limit`; this re-derives that fact from the same
 * immutable, run-bound event the executor classified.
 */
export async function readPersistedNativeTerminalUsageLimit(
  db: Db,
  run: typeof heartbeatRuns.$inferSelect,
): Promise<boolean> {
  if (run.runtimeMode !== "native" || !run.nativeSessionId || !run.runnerInstanceId) return false;
  const [row] = await db.select().from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    sql`${heartbeatRunEvents.sourceInstanceId} is not null`,
    inArray(heartbeatRunEvents.eventType, [...TURN_LIFECYCLE_EVENT_TYPES]),
  )).orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  // A later turn, or one from another runner, means this failure did not end the run.
  if (!row || row.eventType !== "turn.failed" || row.sourceInstanceId !== run.runnerInstanceId) return false;
  const parsed = validatePrpEvent(record(row.payload).prpEvent);
  if (!parsed.ok || parsed.event.runId !== run.id || parsed.event.normalizedSessionId !== run.nativeSessionId ||
      parsed.event.sourceKind !== "runner" || parsed.event.sourceInstanceId !== run.runnerInstanceId ||
      parsed.event.sourceEventId !== row.sourceEventId || parsed.event.sourceSeq !== row.sourceSeq ||
      parsed.event.eventType !== row.eventType || row.sourcePayloadSha256 !== nativeSha256(parsed.event)) return false;
  return nativeProviderUsageLimitFromEvent(parsed.event);
}

export async function readPersistedNativeModelRejection(
  ...args: Parameters<typeof readPersistedNativeProviderFailure>
) {
  const failure = await readPersistedNativeProviderFailure(...args);
  return failure?.errorCode === "native_provider_model_rejected" ? failure : null;
}
