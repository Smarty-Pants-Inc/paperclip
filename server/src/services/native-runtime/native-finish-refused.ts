import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { heartbeatRunEvents, type Db } from "@paperclipai/db";
import type { NativeExecutionInput, PrpEvent, PrpStructuredRunResult } from "../../vendor/paperclip-runner/index.js";
import { nativeFinishRefusedContinuationKey } from "./status-arbiter.js";

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

type TurnEvent = { eventType: string; payload: unknown };

/**
 * Whether a completed task turn replied but could not end with an accepted finish: the contract refused a wait it
 * asked for (the Runner records each such refusal as a turn-bound harness.diagnostic completion_wait_refused; an
 * invalid, unverified or review-bound report is not one), and the turn itself answered: a non-empty final message,
 * or a report_progress call in this turn that succeeded. A receipt from an earlier turn of the same run is not this
 * turn's answer, so a later retry that answers nothing still fails visibly. Returns the answer's event and its own
 * text (the final message, or the posted progress comment's body), or null.
 */
export function finishRefusedReplyEvidence(events: readonly TurnEvent[], terminalEvent: PrpEvent): { event: PrpEvent; text: string } | null {
  if (terminalEvent.eventType !== "turn.completed" || !terminalEvent.turnId) return null;
  const inTurn = events.map(event => ({ eventType: event.eventType, prp: record(record(event.payload).prpEvent) }))
    .filter(({ prp }) => prp.runId === terminalEvent.runId && prp.turnId === terminalEvent.turnId);
  const payloadOf = (prp: Record<string, unknown>) => record(prp.payload);
  if (!inTurn.some(({ eventType, prp }) => eventType === "harness.diagnostic" && payloadOf(prp).code === "completion_wait_refused"))
    return null;
  const reply = inTurn.findLast(({ eventType, prp }) => {
    const payload = payloadOf(prp);
    return eventType === "item.completed" && payload.kind === "agentMessage" && payload.channel === "final"
      && typeof payload.text === "string" && payload.text.trim().length > 0;
  });
  if (reply) return { event: reply.prp as unknown as PrpEvent, text: String(payloadOf(reply.prp).text).trim() };
  const progressCalls = new Map(inTurn.flatMap(({ eventType, prp }) => {
    const item = record(payloadOf(prp).item);
    const body = record(item.input).body;
    return eventType === "item.started" && payloadOf(prp).kind === "dynamicToolCall" && item.name === "report_progress"
      && typeof item.id === "string" && typeof body === "string" && body.trim() ? [[item.id, body.trim()] as const] : [];
  }));
  const progress = inTurn.findLast(({ eventType, prp }) => {
    const item = record(payloadOf(prp).item);
    return eventType === "item.completed" && payloadOf(prp).kind === "dynamicToolCall" && item.type === "tool_result"
      && typeof item.id === "string" && progressCalls.has(item.id) && item.is_error !== true && item.error === undefined;
  });
  return progress ? { event: progress.prp as unknown as PrpEvent,
    text: progressCalls.get(String(record(payloadOf(progress.prp).item).id))! } : null;
}

/** The result a task turn that replied but ended without an accepted finish settles with (status-arbiter.ts). Its
 * summary is the agent's own reply, which the thread shows as the turn's answer; the notice that the turn ended
 * without an accepted finish is a separate run event (native-session-executor.ts). */
export function finishRefusedReplyResult(
  runId: string,
  evidence: { event: PrpEvent; text: string },
  completionContract: NativeExecutionInput["completionContract"]["contract"],
): PrpStructuredRunResult {
  const ref = `run-event:${String(record(evidence.event).sourceEventId)}`;
  return {
    schema: "paperclip.run_result.v1",
    reportedWorkDisposition: "yielded",
    summary: evidence.text.slice(0, 12_000),
    completionClaim: {
      contractRevision: completionContract.revision,
      objectiveSatisfied: false,
      criteria: completionContract.criteria.map((criterion) => ({
        criterionId: criterion.id, status: "unknown", evidenceRefs: [ref],
      })),
      remainingWork: [],
    },
    evidence: [{ ref }],
    verification: [],
    attentionRequests: [],
    artifacts: [],
    continuation: {
      kind: "response_wake",
      summary: "Wait for the next input on this task.",
      idempotencyKey: nativeFinishRefusedContinuationKey(runId),
    },
  };
}

/** Read this turn's refusal and answer events, and settle the turn as ended without an accepted finish when they show it. */
export async function nativeFinishRefusedReplyResult(
  db: Db,
  binding: { companyId: string; runId: string },
  terminalEvent: PrpEvent,
  completionContract: NativeExecutionInput["completionContract"]["contract"],
): Promise<PrpStructuredRunResult | null> {
  if (terminalEvent.eventType !== "turn.completed" || !terminalEvent.turnId) return null;
  const events = await db.select({ eventType: heartbeatRunEvents.eventType, payload: heartbeatRunEvents.payload })
    .from(heartbeatRunEvents)
    .where(and(eq(heartbeatRunEvents.companyId, binding.companyId), eq(heartbeatRunEvents.runId, binding.runId),
      inArray(heartbeatRunEvents.eventType, ["harness.diagnostic", "item.started", "item.completed"]),
      sql`${heartbeatRunEvents.payload}->'prpEvent'->>'runId' = ${terminalEvent.runId}`,
      sql`${heartbeatRunEvents.payload}->'prpEvent'->>'turnId' = ${terminalEvent.turnId}`))
    .orderBy(asc(heartbeatRunEvents.seq));
  const evidence = finishRefusedReplyEvidence(events, terminalEvent);
  return evidence ? finishRefusedReplyResult(binding.runId, evidence, completionContract) : null;
}
