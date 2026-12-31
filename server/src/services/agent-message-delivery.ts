import { and, eq } from "drizzle-orm";
import { agentMessages, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { failAgentMessageStart, refusalReadInCall, returnAgentMessage, type AgentMessage } from "./agent-message-state.js";
import { agentMessage, canStartMessage, messageWake, personReview } from "./agent-messages.js";
import type { WakeupOptions } from "./heartbeat/run-preparation.js";
import { storedSteeringAcknowledgement } from "./run-identity.js";
import { describeTaskCancellation, closedTaskNoteDelivery } from "./issue-comment-wakeup.js";

export type Delivery = { woken: boolean; reason: string; message: string };
export type MessageWake = (id: string, opts: WakeupOptions) => Promise<{ id: string; status: string } | null>;
const receipt = (reason: string, message: string, woken = false): Delivery => ({ woken, reason, message });
/** Each refusal in startReceipt begins with this; a reopened task puts a sentence before it. */
const REFUSED = "Not delivered";
const isDailyLimit = (reason?: string | null) => reason?.startsWith("heartbeat.daily_") === true;
/** These last for hours. Each try leaves a line in the queue's record, so the next one isn't after 30 seconds. */
const STANDING_WAITS = ["paused", "company.inactive", "budget.blocked", "issue_tree_hold_active", "issue_dependencies_blocked"];
const STANDING_RECHECK_MS = 5 * 60_000;

/** A direct start saves no message, so nothing brings an answer back. */
export function directStart(delivery: Delivery): Delivery {
  return delivery.message.startsWith(REFUSED) ? delivery
    : { ...delivery, message: `${delivery.message} This only starts the agent. If you want an answer, write on the task.` };
}

export function startReceipt(status: string | null, deferred: boolean, reason?: string | null, until?: Date): Delivery {
  if (status === "running") return receipt("started", "Started.", true);
  if (status === "succeeded") return receipt("started", "Started. The turn finished.", true);
  if (status === "queued" || status === "scheduled_retry") return receipt("queued", "In line.");
  if (reason === "issue_rewake_throttled") return receipt(reason,
    `Not delivered: quiet turns. Try again ${until ? `after ${until.toISOString()}` : "when the cooldown ends"}.`);
  if (reason === "budget.blocked") return receipt(reason, "Waiting: budget used up or paused.");
  if (reason && isDailyLimit(reason)) return receipt(reason, "Waiting: the agent's limit for today is reached.");
  if (reason === "paused" || reason === "issue_tree_hold_active" || reason === "company.inactive") {
    return receipt(reason, `Waiting: ${reason === "paused" ? "the agent" : reason === "company.inactive" ? "the company" : "the task"} is paused.`);
  }
  if (reason === "no_agent") return receipt(reason, "Not delivered: nobody is assigned. Ask the task owner to assign an agent.");
  if (reason === "agent_unavailable" || reason?.endsWith(".disabled")) return receipt(reason,
    "Not delivered: the agent is switched off or unavailable. Ask the task owner to reassign it.");
  if (deferred) return receipt("deferred", "Next in line.");
  return receipt(reason ?? "not_admitted", `Not delivered: ${reason ?? "start not confirmed"}. Ask the task owner.`);
}

// A queue receipt is not proof of a read. Keep the attempt so a later check
// can distinguish a turn that died from one still waiting for a slot.
export async function startAgentMessage(db: Db, wake: MessageWake, row: AgentMessage,
  options: WakeupOptions = messageWake(row)): Promise<Delivery | undefined> {
  if (!row.receiverAgentId || !canStartMessage(row)) return;
  let reason: string | undefined;
  let until: Date | undefined;
  let deferred = false;
  const skip = (why: string, next?: Date) => { reason = why; until = next; };
  const run = await wake(row.receiverAgentId, { ...options, agentMessageId: row.commentId,
    onSkip: skip, onAdmissionSkip: skip, onDeferredIssueWake: () => { deferred = true; },
  }).catch(() => {
    if (!reason) logger.warn({ commentId: row.commentId }, "message start not confirmed");
    return null;
  });
  const waiting = and(eq(agentMessages.commentId, row.commentId), eq(agentMessages.state, "waiting"),
    eq(agentMessages.tries, row.tries), eq(agentMessages.receiverAgentId, row.receiverAgentId));
  if (run) {
    await db.update(agentMessages).set({ runId: run.id, reason: null }).where(waiting);
    const [now] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    const status = now?.status ?? run.status;
    return ["failed", "timed_out", "cancelled", "interrupted"].includes(status) ? undefined : startReceipt(status, false);
  }
  if (reason === "issue_rewake_throttled") return startReceipt(null, false, reason, until);
  if (row.reason === "paused" && (!reason || reason === "agent.not_invokable")) reason = "paused";
  if (reason && ["agent.not_invokable", "heartbeat.disabled", "heartbeat.wakeOnDemand.disabled",
    "issue_execution_issue_not_found"].includes(reason)) {
    await returnAgentMessage(db, row.commentId, "agent_unavailable");
    return startReceipt(null, false, reason);
  }
  if (deferred) {
    const [task] = await db.select({ runId: issues.executionRunId }).from(issues).where(eq(issues.id, row.issueId));
    if (task?.runId && await storedSteeringAcknowledgement(db, {
      companyId: row.companyId, runId: task.runId, messageId: row.commentId,
    })) {
      await db.update(agentMessages).set({ runId: task.runId, reason: null }).where(waiting);
      return receipt("joined", "With him now, not read yet.", true);
    }
  }
  const standing = !!reason && (STANDING_WAITS.includes(reason) || isDailyLimit(reason));
  if (deferred || standing || (reason && ["heartbeat.scheduling_suppressed", "message_target_changed", "conversation_waiting",
    "issue_continuation_pending"].includes(reason))) {
    await db.update(agentMessages).set({ reason: reason ?? "deferred",
      ...(standing ? { dueAt: new Date(Date.now() + STANDING_RECHECK_MS) } : {}) }).where(waiting);
    if (reason === "message_target_changed") return;
    return startReceipt(null, true, reason);
  }
  await failAgentMessageStart(db, row.commentId, null);
  return row.tries >= 2 ? startReceipt(null, false, "starts_failed") : undefined;
}

async function describe(db: Db, row: AgentMessage, attempt?: Promise<Delivery | undefined>): Promise<Delivery> {
  if (row.reason === "issue_cancelled" || row.reason === "issue_done" || row.reason === "person_review") {
    const [target] = await db.select({ id: issues.id, companyId: issues.companyId, status: issues.status,
      assigneeUserId: issues.assigneeUserId, executionState: issues.executionState, cancelledAt: issues.cancelledAt })
      .from(issues).where(eq(issues.id, row.issueId));
    if (row.reason === "person_review") return receipt(row.reason,
      `Waiting: in review with ${target && personReview(target) || "a person"}.`);
    const cancelled = row.reason === "issue_cancelled";
    return closedTaskNoteDelivery(cancelled ? "cancelled" : "done", !!row.receiverAgentId,
      cancelled && target ? await describeTaskCancellation(db, target) : undefined);
  }
  if (row.reason === "comment_only") return receipt(row.reason, "Saved as a note. You may only comment here. Ask the task owner to request work.");
  if (row.kind === "note") return receipt("note", "Saved as a note; nobody was woken by this message.");
  if (row.state === "returned") return startReceipt(null, false, row.reason);
  if (row.state === "read") return receipt("read", "The turn that received it finished.", true);
  const result = await attempt;
  const answer = result ?? (row.reason === "paused" ? startReceipt(null, false, "paused") : startReceipt("queued", false));
  return row.previous?.status === "done" ? { ...answer, message: `It was finished, it's open again. ${answer.message}` } : answer;
}

async function beforeDeadline<T>(work: Promise<T>, deadline: number) {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([work, new Promise<null>(resolve => {
      timer = setTimeout(() => resolve(null), Math.max(0, deadline - performance.now()));
    })]);
  } finally { clearTimeout(timer); }
}

// The first read and the explanation share one budget. A timeout isn't a legacy
// comment without an intent: never wake blindly. The regular check owns pending requests.
export async function commentReceipt(db: Db, commentId: string | undefined, reused: boolean) {
  const deadline = performance.now() + 2_000;
  const message = commentId ? await beforeDeadline(agentMessage(db, commentId), deadline) : undefined;
  return {
    message,
    canWake: !reused && message !== null && canStartMessage(message),
    answer<T>(response: T, attempt: Promise<Delivery | undefined>) {
      if (reused && message?.state === "read") {
        return { delivery: receipt("read", "The original request was already read. This repeat woke nobody."), ...response };
      }
      return messageAnswer(db, response, message ?? undefined, attempt, deadline);
    },
  };
}

// Delivery goes first: the tool may truncate a long answer. A slow enqueue
// continues in the background. No exception here can un-save the comment.
export async function messageAnswer<T>(db: Db, response: T, row?: AgentMessage, attempt?: Promise<Delivery | undefined>,
  commentDeadline?: number) {
  if (!row) return response;
  const deadline = commentDeadline ?? performance.now() + 5_000;
  const fallback = row.state === "waiting" ? receipt("queued", row.previous?.status === "done"
    ? "It was finished, it's open again. In line." : "In line.")
    : receipt(row.reason ?? "saved", "Message saved. No start confirmed.");
  try {
    const delivery = await beforeDeadline(describe(db, row, attempt), deadline);
    if (!delivery) return commentDeadline === undefined ? { delivery: fallback, ...response } : response;
    // A late refusal wasn't in the answer. Only acknowledge one we're actually returning.
    if (row.state === "returned" || delivery.message.includes(REFUSED)) {
      const mark = refusalReadInCall(db, row).catch(() => logger.warn({ commentId: row.commentId }, "refusal not marked as read in its call"));
      if (commentDeadline === undefined) await mark;
      else await beforeDeadline(mark, deadline);
    }
    return { delivery, ...response };
  } catch {
    logger.warn({ commentId: row.commentId }, "message receipt unavailable");
    return { delivery: fallback, ...response };
  }
}
