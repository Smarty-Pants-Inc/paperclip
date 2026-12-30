import { sql } from "drizzle-orm";
import { agentWakeupRequests } from "@paperclipai/db";
import { canonicalExecutionUuid } from "./execution-identity.js";

/** When the run of a saved Interrupt ended well, in ms, if nobody has looked at the queue since. Its end sends the queue. A server that is killed right then does not. */
export const interruptedRunEndUnseen = sql<number | null>`(select extract(epoch from ended.finished_at)::float8 * 1000 from heartbeat_runs ended
  where ended.company_id = ${agentWakeupRequests.companyId} and ended.id = ${canonicalExecutionUuid(sql`${agentWakeupRequests.payload}#>>'{queuedCommentInterrupt,targetRunId}'`)}
    and ended.status = 'succeeded' and ended.finished_at > ${agentWakeupRequests.updatedAt})`;
/** So long the run's own server has for it. */
export const INTERRUPTED_RUN_END_SENDS_WITHIN_MS = 5_000;

/** The queue an Interrupt was pressed to send: its wake, and the message named by the press, if one was. */
export type QueueToSend = { queueId: string; target?: { commentId: string; revision: string; targetRunId: string | null } };

/** By these a run says that a message interrupted it, and which. An Interrupt writes them with its press, long before a cancel could; a later Stop takes them away. */
export const INTERRUPT_RESULT_KEYS = ["operatorInterrupted", "interruptionSource", "interruptedIssueId", "interruptedByActorType", "interruptedByActorId",
  "queuedCommentInterruptQueueId", "queuedCommentInterruptTarget"] as const;

/** What an Interrupt records on the run it cancels. */
export function operatorInterruptCancelOptions(input: { issueId: string; actor: { actorType: "user" | "agent"; actorId: string } }) {
  return {
    errorCode: "operator_interrupted",
    resultJson: {
      operatorInterrupted: true,
      interruptionSource: "issue_comment_interrupt",
      interruptedIssueId: input.issueId,
      interruptedByActorType: input.actor.actorType,
      interruptedByActorId: input.actor.actorId,
      // Every Stop reader keeps cancelledByActorType; "agent" here is the
      // hiring manager this route admitted (see hasAcknowledgedNativeStopIntent).
      ...(input.actor.actorType === "user" ? {
        cancelledByActorType: "user",
        cancelledByUserId: input.actor.actorId,
      } : { cancelledByActorType: "agent" }),
    },
    eventMessage: input.actor.actorType === "agent" ? "run interrupted by manager comment" : "run interrupted by a user comment",
    eventPayload: {
      issueId: input.issueId,
      source: "issue_comment_interrupt",
      interruptedByActorType: input.actor.actorType,
      interruptedByActorId: input.actor.actorId,
    },
  };
}

/** How long an interrupted turn may take to end: the Runner then ends it, as at a person's Stop. The driver of Pi gives up by itself after 25 s without an answer. */
export const INTERRUPTED_TURN_ENDS_WITHIN_MS = 26_000;

export const QUEUE_INTERRUPT_REASON = "Interrupted to send queued messages";

/** The same for an Interrupt that sends the queue: the queue's hand-over finds the run by these fields. */
export function queueInterruptCancelOptions(input: Parameters<typeof operatorInterruptCancelOptions>[0] & { send: QueueToSend }) {
  const options = operatorInterruptCancelOptions(input);
  return { ...options, suppressImmediateRecovery: true, resultJson: { ...options.resultJson,
    queuedCommentInterruptQueueId: input.send.queueId, ...(input.send.target ? { queuedCommentInterruptTarget: input.send.target } : {}) } };
}

/** What the press itself records on a run whose turn it ends: the same fields, without those of a cancelled run. */
export function queueInterruptMarks(input: { issueId: string; userId: string; send: QueueToSend }): Record<string, unknown> {
  const recorded: Record<string, unknown> = queueInterruptCancelOptions({ issueId: input.issueId, actor: { actorType: "user", actorId: input.userId }, send: input.send }).resultJson;
  return Object.fromEntries(INTERRUPT_RESULT_KEYS.flatMap(key => recorded[key] === undefined ? [] : [[key, recorded[key]]]));
}

/** The Runner's own answer that it did not stop the turn. Without one the Runner can be gone, and then nobody is left to carry out a cancel. */
export const runnerRefusedInterrupt = (error: unknown) => error instanceof Error && /PRP command turn\.interrupt (?:failed|rejected):/.test(error.message);
