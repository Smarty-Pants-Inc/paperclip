import { and, eq, inArray, isNotNull, isNull, or, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, issueComments, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { parseObject } from "../../adapters/utils.js";
import { readCompletedAssistantMessageCandidate } from "../heartbeat-run-summary.js";
import { matchesPiCommentRevisionSql, type PiCommentRevision } from "./pi-comment-revision.js";

type Opening = PiCommentRevision & { runId: string; commentId: string };
const failedTurns = ["turn.failed", "turn.cancelled", "turn.interrupted"];
const lifecycle = ["turn.submitted", "turn.accepted", "turn.started", "turn.completed", ...failedTurns];

function submittedBootstrap(text: unknown, execution: Record<string, unknown>) {
  if (typeof text !== "string") return false;
  try {
    const envelope = parseObject(JSON.parse(text));
    const prompt = parseObject(execution.task).prompt;
    const guidance = execution.initialCommunicationGuidance;
    const actual = parseObject(envelope.task).prompt;
    return typeof envelope.schema === "string" &&
      ["paperclip.native-model-envelope.v1", "paperclip.native-model-envelope.v2", "paperclip.native-model-envelope.v3"].includes(envelope.schema)
      && typeof prompt === "string" && prompt.length > 0
      && (actual === prompt || (typeof guidance === "string" && guidance.length > 0 && actual === `${guidance}\n\n${prompt}`))
      && Array.isArray(envelope.interactionResponses) && envelope.interactionResponses.length === 0;
  } catch {
    return false;
  }
}

export async function readAnsweredPiOpening(tx: Pick<Db, "select">, issueId: string,
  run: typeof heartbeatRuns.$inferSelect, pendingIds: readonly string[]): Promise<Opening | null> {
  if (run.status !== "succeeded" || run.runtimeMode !== "native" || run.nativeIssueId !== issueId || !run.nativeSessionId) return null;
  const profile = parseObject(run.runnerProfileJson);
  const execution = parseObject(profile.nativeExecutionInput);
  const binding = parseObject(execution.binding);
  const entries = Object.entries(parseObject(profile.admittedPiOpening));
  if (parseObject(execution.provider).kind !== "pi_rpc" || binding.runId !== run.id || binding.issueId !== issueId ||
      binding.agentId !== run.agentId || binding.companyId !== run.companyId || entries.length !== 1) return null;
  const [commentId, receipt] = entries[0];
  const { revision, bodySha256 } = parseObject(receipt);
  if (!pendingIds.includes(commentId) || typeof revision !== "string" || typeof bodySha256 !== "string") return null;
  const result = parseObject(run.resultJson);
  const presentation = parseObject(result.presentationDecision);
  const { commentId: replyId, sourceEventId } = presentation;
  if (presentation.schema !== "paperclip.run_presentation_decision.v1" || presentation.chosenSource !== "final_agent_message" ||
      (presentation.commentAction !== "create" && presentation.commentAction !== "reuse") || typeof replyId !== "string" || !isUuidLike(replyId) ||
      typeof sourceEventId !== "string" || !sourceEventId) return null;

  const kind = sql`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,kind}'`;
  const limit = 16;
  const rows = await tx.select({ type: heartbeatRunEvents.eventType, seq: heartbeatRunEvents.seq, payload: heartbeatRunEvents.payload })
    .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.agentId, run.agentId),
      eq(heartbeatRunEvents.runId, run.id), isNotNull(heartbeatRunEvents.sourceEventId), or(
        inArray(heartbeatRunEvents.eventType, lifecycle),
        and(eq(heartbeatRunEvents.eventType, "item.completed"), or(eq(heartbeatRunEvents.sourceEventId, sourceEventId), sql`${kind} = 'steering_acknowledgement'`)),
        and(eq(heartbeatRunEvents.eventType, "item.started"), sql`${kind} = 'userMessage'`),
      ))).limit(limit);
  const events = rows.map(({ type, seq, payload }) => ({ type, seq, event: parseObject(payload?.prpEvent) }));
  if (rows.length === limit || events.some(({ event }) => event.sourceKind !== "runner" ||
      event.runId !== run.id || event.normalizedSessionId !== run.nativeSessionId)) return null;
  const ofType = (type: string) => events.filter(event => event.type === type);
  const [submission, extraSubmission] = ofType("turn.submitted");
  const [accepted, extraAcceptance] = ofType("turn.accepted");
  const [completed, extraCompletion] = ofType("turn.completed");
  const reply = ofType("item.completed").find(({ event }) => event.sourceEventId === sourceEventId);
  if (!submission || extraSubmission || !accepted || extraAcceptance || !completed || extraCompletion || !reply) return null;
  const turnId = accepted.event.turnId;
  const terminal = parseObject(completed.event.payload);
  if (typeof turnId !== "string" || !turnId || (submission.event.turnId != null && submission.event.turnId !== turnId) ||
      terminal.status !== "completed" || terminal.providerTerminalObserved === false ||
      reply.seq >= completed.seq || accepted.seq >= completed.seq || ofType("item.started").length > 1 ||
      !submittedBootstrap(parseObject(submission.event.payload).text, execution)) return null;
  if (events.some(({ type, event, seq }) => {
    if (type === "turn.submitted") return false;
    const payload = parseObject(event.payload);
    return event.turnId !== turnId || seq <= submission.seq || failedTurns.includes(type) ||
      (type === "turn.started" && payload.origin === "provider") || payload.kind === "steering_acknowledgement";
  })) return null;
  const final = readCompletedAssistantMessageCandidate({ seq: reply.seq, prpEvent: reply.event });
  if (!final?.replyKey || final.channel !== "final" || final.bounded) return null;
  const competed = (value: Record<string, unknown>) => value.turnId == null || value.turnId === turnId;
  if (Object.values(parseObject(result.queuedSteeringAcknowledgements)).map(parseObject).some(ack => competed(ack) && ack.status === "acknowledged") ||
      (Array.isArray(result.nativeSteeringCommands) && result.nativeSteeringCommands.map(parseObject).some(command => competed(command) &&
        (command.state === "acknowledged" || (command.state === "pending" && command.reserved === true))))) return null;

  const [published] = await tx.select({ id: issueComments.id }).from(nativeRunFinalizations)
    .innerJoin(nativeRunResults, and(eq(nativeRunResults.id, nativeRunFinalizations.resultId),
      eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.issueId, issueId), eq(nativeRunResults.runId, run.id)))
    .innerJoin(issueComments, and(eq(issueComments.id, replyId), eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId),
      eq(issueComments.createdByRunId, run.id), eq(issueComments.authorAgentId, run.agentId), eq(issueComments.authorType, "agent"), isNull(issueComments.deletedAt),
      sql`${issueComments.presentation}->>'kind' is distinct from 'system_notice'`, sql`${issueComments.body} ~ '[^[:space:]]'`))
    .where(and(eq(nativeRunFinalizations.runId, run.id), eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.issueId, issueId),
      eq(nativeRunFinalizations.phase, "committed"), eq(nativeRunResults.turnId, turnId), eq(nativeRunResults.schemaStatus, "accepted"),
      sql`${nativeRunResults.resultJson} #>> '{terminal,turnTerminalState}' = 'completed'`,
      sql`${nativeRunResults.resultJson} #>> '{terminal,runTerminalState}' = 'succeeded'`)).limit(1);
  return published ? { runId: run.id, commentId, revision, bodySha256 } : null;
}

export function matchesAnsweredPiOpeningSql(opening: Opening) {
  return sql`(${heartbeatRuns.id} = ${opening.runId} and ${matchesPiCommentRevisionSql(opening.commentId, opening)})`;
}
