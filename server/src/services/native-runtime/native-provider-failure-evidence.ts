import { and, asc, desc, eq, gte, inArray, isNotNull, lt, or, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { type ProviderFailure, readProviderFailure } from "@paperclipai/shared";
import { parseNativeExecutionInput, validatePrpEvent, type PrpEvent, type PrpTerminalState } from "../../vendor/paperclip-runner/index.js";
import { isConversation } from "../../lib/conversation-wake-policy.js";
import { nativeSha256 } from "./canonical.js";
import { isFailedTurnContinuationRun } from "./native-failed-turn-continuation.js";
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
  return observeFailedTurn(db, run, turnId);
}

/** Fork: the same for an earlier run, whose turn is known to have failed. */
async function observeFailedTurn(db: Db, run: typeof heartbeatRuns.$inferSelect, turnId: string) {
  if (run.runtimeMode !== "native" || !run.nativeSessionId || !run.runnerInstanceId) return null;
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

/** Fork: a typed refusal of the turn's text, with the provider's own category and the model that answered, where the driver
 * passes them on beside the failure. */
export type PiRefusal = { category: string | null; answeredModel: string | null; beforeWork: boolean };

async function piRefusalOf(db: Db, run: typeof heartbeatRuns.$inferSelect, observed: Awaited<ReturnType<typeof observeFailedTurn>>, failure: ProviderFailure | null): Promise<PiRefusal | null> {
  if (!observed || run.driverKind !== "pi_rpc" || !isPiPolicyRefusal(failure)) return null;
  const { refusalCategory: category, responseModel } = record(record(observed.event.payload).error);
  return { category: typeof category === "string" ? category : null, answeredModel: typeof responseModel === "string" ? responseModel : null,
    beforeWork: await refusedBeforeWork(db, run, observed.event) };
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
  const piRefusal = await piRefusalOf(db, run, observed, providerExplanation);
  return {
    providerFailure: observed?.forTerminal(turnId, terminal) ?? null,
    turnFailure: observed?.unclassifiedTurnFailure(turnId, terminal) ?? null,
    providerExplanation,
    initialPiRefusal: piRefusal?.beforeWork === true,
    piRefusal, // Fork: also after some work.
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

async function lastFailedTurn(db: Db, run: typeof heartbeatRuns.$inferSelect) {
  const [last] = await db.select({ turnId: sql<string | null>`${heartbeatRunEvents.payload}#>>'{prpEvent,turnId}'` }).from(heartbeatRunEvents)
    .where(and(eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
      eq(heartbeatRunEvents.eventType, "turn.failed"), sql`${heartbeatRunEvents.payload}#>>'{prpEvent,sourceKind}' = 'runner'`))
    .orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  return last?.turnId ?? null;
}

/**
 * Fork: the refused runs right before this refused one, the newest first. A refused turn counts also when it had done some
 * work. Runs that ended with neither a refusal nor output (a restart, a failed start, a Stop) are passed over, and so is who
 * or what started a run. A turn that gave output or ended well, and was not refused, ends the row.
 */
export async function readRefusedRunsBefore(db: Db, run: typeof heartbeatRuns.$inferSelect) {
  const row: { run: typeof heartbeatRuns.$inferSelect; refusal: PiRefusal }[] = [];
  if (!run.nativeIssueId || await hasOutput(db, run, await lastFailedTurn(db, run))) return row;
  const earlier = and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.nativeIssueId, run.nativeIssueId),
    eq(heartbeatRuns.agentId, run.agentId), lt(heartbeatRuns.createdAt, run.createdAt));
  for await (const candidate of inSteps((offset, limit) => db.select().from(heartbeatRuns).where(earlier)
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).offset(offset).limit(limit))) {
    if (candidate.status === "succeeded") break;
    const turnId = await lastFailedTurn(db, candidate);
    const observed = turnId === null ? null : await observeFailedTurn(db, candidate, turnId);
    const refusal = await piRefusalOf(db, candidate, observed, readProviderFailure(record(record(observed?.event.payload).error).providerFailure));
    if (refusal) row.push({ run: candidate, refusal });
    if (await hasOutput(db, candidate, refusal ? turnId : null)) break;
  }
  return row;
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

/**
 * Fork: where the note below may stand: in the conversation of the refused turn, and in a new one that only goes on with that
 * turn for the same person (the server's own continuation, or a Retry of it). Another conversation can belong to somebody else.
 */
export async function refusedTurnGoesOn(db: Db, task: AgentsTask, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "contextSnapshot" | "wakeupRequestId" | "retryOfRunId" | "responsibleUserId">) {
  const last = await lastTurnRefused(db, task);
  if (!last) return () => false;
  const samePerson = last.responsibleUserId !== null && last.responsibleUserId === run.responsibleUserId;
  // What the server wrote into this run as the run it goes on from. A run after the refused one did nothing itself (lastTurnRefused).
  const from = [run.retryOfRunId, run.contextSnapshot?.previousRunId, record(run.contextSnapshot?.explicitUserContinuation).previousRunId]
    .filter((id): id is string => typeof id === "string" && /^[0-9a-f-]{36}$/i.test(id));
  const goesOnFrom = async () => from.length > 0 && (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.nativeIssueId, task.issueId), eq(heartbeatRuns.agentId, task.agentId), inArray(heartbeatRuns.id, from),
    gte(heartbeatRuns.createdAt, last.createdAt))).limit(1)).length > 0;
  const continues = samePerson && (await goesOnFrom() || await isFailedTurnContinuationRun(db, run, task.issueId));
  return (sessionId: string | null) => continues || (sessionId !== null && sessionId === last.nativeSessionId);
}

/**
 * Fork: what the next turn of this task is told after refused ones. It is read from the runs, so every way to that turn has it:
 * the server's own continuation, a person's message, a Retry. Tasks only: a chat stays as it is.
 */
export async function finishedCallsOfRefusedTurns(db: Db, task: AgentsTask): Promise<string | null> {
  const last = await lastTurnRefused(db, task);
  if (!last) return null;
  const [refused] = await db.select({ run: heartbeatRuns, issue: { conversationAgentId: issues.conversationAgentId, conversationUserId: issues.conversationUserId } })
    .from(heartbeatRuns).innerJoin(issues, eq(issues.id, heartbeatRuns.nativeIssueId)).where(eq(heartbeatRuns.id, last.id));
  if (!refused || isConversation(refused.issue)) return null;
  return readFinishedCalls(db, [...(await readRefusedRunsBefore(db, refused.run)).map(row => row.run).reverse(), refused.run]);
}

const MAX_NAMED_CALLS = 30;

/**
 * Fork: one line for the next turn after refused ones, in the words of the server: which calls these runs had finished, and
 * which had begun without a recorded end. Names and states only. A shell call's name is its command, so it is not named.
 */
async function readFinishedCalls(db: Db, runs: readonly (typeof heartbeatRuns.$inferSelect)[]): Promise<string | null> {
  const calls = new Map<string, { name: string; state: string | null }>();
  for (const run of runs) {
    const payload = sql`${heartbeatRunEvents.payload}#>'{prpEvent,payload}'`;
    const events = await db.select({ type: heartbeatRunEvents.eventType, id: sql<string | null>`${payload}->>'executionId'`, name: sql<string | null>`${payload}->>'name'`,
      transport: sql<string | null>`${payload}->>'transport'`, status: sql<string | null>`${payload}->>'status'`, exitCode: sql<string | null>`${payload}->>'exitCode'` })
      .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
        inArray(heartbeatRunEvents.eventType, ["tool.execution.started", "tool.execution.completed"]),
        sql`${heartbeatRunEvents.payload}#>>'{prpEvent,sourceKind}' = 'runner'`)).orderBy(asc(heartbeatRunEvents.seq));
    for (const event of events) {
      const key = `${run.id}:${event.id}`, begun = calls.get(key);
      const name = event.transport === "process" ? "a shell command" : /^[\w.:-]{1,120}$/.test(event.name ?? "") ? event.name! : "a tool call";
      calls.set(key, { name: begun?.name ?? name, state: event.type !== "tool.execution.completed" ? begun?.state ?? null
        : event.status === "completed" && (event.exitCode === null || event.exitCode === "0") ? "completed" : "failed" });
    }
  }
  if (!calls.size) return null;
  const counted = new Map<string, number>(), open = new Set<string>();
  for (const { name, state } of calls.values()) {
    if (state === null) open.add(name); else counted.set(`${name} (${state}`, (counted.get(`${name} (${state}`) ?? 0) + 1);
  }
  const listed = (items: string[]) => items.slice(0, MAX_NAMED_CALLS).join(", ") + (items.length > MAX_NAMED_CALLS ? `, and ${items.length - MAX_NAMED_CALLS} more: look them up in the conversation before you make any other call` : "");
  return "This is a Paperclip system notice, not a message from a person. The provider refused the turn before this one, and its work is not lost."
    + (counted.size ? ` These calls had already finished: ${listed([...counted].map(([call, times]) => `${call}${times > 1 ? `, ${times} times` : ""})`))}. Do not make them again.` : "")
    + (open.size ? ` These had begun, and how they ended is not recorded: ${listed([...open])}. Check each one before you repeat it.` : "");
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
