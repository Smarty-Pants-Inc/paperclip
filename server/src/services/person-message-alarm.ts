// Fork: HQ's own alarm for a person's message that no turn has received after one minute (a task with a person's
// message must never stall). It reads the messages and the answers on cards, not their starts: a start is asked for
// only after the message is saved, and one that got lost there leaves nothing to find.
import { createHash } from "node:crypto";
import { and, desc, eq, inArray, sql, type SQL } from "drizzle-orm";
import { activityLog, agents, agentWakeupRequests, heartbeatRuns, issueQuestionResponseDeliveries, issueRecoveryActions, issues, issueTreeHolds, type Db } from "@paperclipai/db";
import { PERSON_MESSAGE_ALARM_ORIGIN_KIND } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { redactSensitiveText } from "../redaction.js";
import { persistActivity, publishActivity, type ActivityPublication } from "./activity-log.js";
import { agentChatHoldsMessages } from "./agent-chat-delivery.js";
import { deliverConversationComments } from "./agent-conversations.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES, notifyDeliveryWork, subscribeDeliveryWork } from "./delivery-work-notifications.js";
import type { IssueAssignmentWakeupDeps } from "./issue-assignment-wakeup.js";
import { issueTreeControlService } from "./issue-tree-control.js";
import { issueService } from "./issues.js";
import { NATIVE_CHECKPOINT_RESUME_REFUSED } from "./native-runtime/native-checkpoint-resume-stop.js";
import { unansweredHandedInputs } from "./conversation-owed-input.js";
import { readPersonMessages, steeredInputSign, taskAndAbove, tasksPausedSince, type Said, type SteeredInputSign } from "./person-message-alarm-read.js";
import { releaseUncoveredSteeredWakes } from "./steered-wake-release.js";
import { deferredWorkIntentWait, promoteDeferredWorkIntents, saveUndeliveredUserComments } from "./work-intent-outbox.js";

/** HQ acts when no turn has received a message for this long, and tells somebody at once if nothing is on its way. */
export const PERSON_MESSAGE_ALARM_MS = 60_000;
/** While a start is in line, it tells somebody only this long after the message. */
export const PERSON_MESSAGE_TELL_MS = 5 * 60_000;
/** The same once its turn has begun, while the computer wakes up and the model hasn't taken a first step: a slow start that goes well
 * takes up to seven minutes, and the person would otherwise get two answers. */
export const PERSON_MESSAGE_TELL_BEGUN_MS = 10 * 60_000;
/** While a message waits, HQ looks this often; after ten minutes once a minute. With none waiting it doesn't look at all. */
const LOOK_MS = 15_000, LATER_LOOK_MS = 60_000, OFTEN_FOR_MS = 10 * 60_000;
/** The turn that has the message is still at work: its end wakes the alarm. This look is only for an end that nobody announced. */
const AT_WORK_LOOK_MS = 5 * 60_000;
/** How far back a server that has just started looks, an hour at a time, and how much a pass reads again for a slow commit. */
const LOOKBACK_MS = 24 * 60 * 60_000, SLICE_MS = 60 * 60_000, OVERLAP_MS = 2 * 60_000;
/** The same on a task that is paused, or was within the last day: its messages wait for as long as the pause lasts. */
const PAUSED_LOOKBACK_MS = 30 * LOOKBACK_MS;
const LIVE = ["queued", "running", "scheduled_retry"];
export const PERSON_MESSAGE_WAITING = "issue.person_message_waiting", PERSON_MESSAGE_RECEIVED = "issue.person_message_received",
  PERSON_MESSAGE_ASKED_AGAIN = "issue.person_message_start_asked";

type Why = { text: string; /** Its turn has begun, without a first step of the model. */ begun?: boolean; /** Something at HQ still brings the message by itself: a start that waits, or a live turn that has it. */ alive: boolean;
  /** Its start failed, was refused or is held: somebody hears it at once, also if HQ can ask again. */ fell?: boolean;
  /** Its start waits for the agent who had the task before. */ former?: boolean; liveTurn: boolean; endedRunId?: string };
/** HQ is closing the turn before this one; the message goes on by itself after that. Every other saved wait is a hold. */
const CLOSING = ["controller_settling", "execution_settling", "cleanup_pending", "finalizing_saved_result", "remote_cleanup", "local_cleanup", "execution_active", "process_running",
  "first_turn_pending", "interrupt_handoff", "wake_lost"];
export type PersonMessageAlarmDeps = IssueAssignmentWakeupDeps & {
  /** The ordinary start for a card that was accepted or rejected (routes/issues.ts); its key allows it once. */
  startForAnswer: (input: { companyId: string; issueId: string; interactionId: string; /** Of a card answered item by item: when these items were. */ itemsAt?: string }) => Promise<void>;
};

/** An answer to some items of a card that is answered item by item. */
const itemsOnly = (m: Said) => m.key !== m.id;
const itemsStartKey = (m: Said) => personAnswerItemsKey(m.id, m.at);
/** The start for the items of a card that a person answered at one moment (startForSavedAnswer in routes/issues.ts saves it under this key). */
export const personAnswerItemsKey = (interactionId: string, at: string) => `interaction:${interactionId}:items:${new Date(at).getTime()}`;
/** One row for each step of one message, whichever server writes it. */
function rowId(step: string, messageId: string) {
  const hex = createHash("sha256").update(`person-message-alarm:${step}:${messageId}`).digest("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-8${hex.slice(13, 16)}-8${hex.slice(17, 20)}-${hex.slice(20, 32)}`;
}

const clock = (at: Date | string) => `${new Date(at).toISOString().slice(0, 16).replace("T", " ")} UTC`;
const plain = (text: unknown) => redactSensitiveText(String(text ?? "")).replace(/\s+/g, " ").trim().slice(0, 240);

/** What the message waits for, in words that a person reads on the page and the lead in the task. */
async function whyItWaits(db: Pick<Db, "select">, m: Said, sign?: SteeredInputSign): Promise<Why> {
  const w = agentWakeupRequests, r = heartbeatRuns, result = r.resultJson, context = r.contextSnapshot;
  const runsOf = (binding: SQL) => db.select({ id: r.id, agentId: r.agentId, status: r.status, createdAt: r.createdAt, startedAt: r.startedAt, retryAt: r.scheduledRetryAt, error: r.errorCode,
      accepted: sql<string | null>`${result}->'queuedSteeringAcknowledgements'->(${m.id}::text)->>'acknowledgedAt'`,
      carries: sql<boolean>`(${context}->>'wakeCommentId' = ${m.id} or ${context}->>'interactionId' = ${m.id} or coalesce(${context}->'wakeCommentIds' ? ${m.id}, false)
        or coalesce(${context}#>'{firstTurnQueuedInput,commentIds}' ? ${m.id}, false)) is true` }).from(r)
      .where(and(eq(r.companyId, m.companyId), binding, sql`${r.createdAt} > ${m.at}::timestamptz - interval '7 days'`,
        sql`(${r.finishedAt} is null or ${r.finishedAt} >= ${m.at}::timestamptz)`)).orderBy(desc(r.createdAt), desc(r.id)).limit(20);
  const d = issueQuestionResponseDeliveries;
  const [allWakes, byNative, byContext, [delivery]] = await Promise.all([
    db.select({ status: w.status, at: w.requestedAt, agentId: w.agentId, error: w.error, runId: w.runId, wait: sql<string | null>`${w.payload}#>>'{executionWait,message}'`,
      reason: sql<string | null>`${w.payload}#>>'{executionWait,reason}'` }).from(w)
      .where(and(eq(w.companyId, m.companyId), sql`${w.payload}->>'issueId' = ${m.issueId}`, sql`(${m.id} in (${w.payload}->>'commentId', ${w.payload}->>'wakeCommentId', ${w.payload}->>'interactionId')
        or coalesce(${w.payload}#>'{_paperclipWakeContext,wakeCommentIds}' ? ${m.id}, false))`)).orderBy(desc(w.requestedAt), desc(w.id)).limit(10),
    runsOf(eq(r.nativeIssueId, m.issueId)), runsOf(sql`${context}->>'issueId' = ${m.issueId}`),
    !m.question ? [] : db.select({ status: d.status, runId: d.targetRunId, at: d.acknowledgedAt }).from(d).where(and(eq(d.interactionId, m.id), eq(d.companyId, m.companyId))),
  ]);
  const runs = [...new Map([...byNative, ...byContext].map(run => [run.id, run])).values()].sort((x, y) => y.createdAt.getTime() - x.createdAt.getTime());
  const live = (run: { status: string }) => LIVE.includes(run.status), mine = (row: { agentId: string }) => row.agentId === m.agentId;
  // Of a card that is answered item by item, only a start from after these answers brings them: an earlier one names the earlier items.
  const inTime = (at: Date) => !itemsOnly(m) || at.getTime() >= new Date(m.at).getTime(), wakes = allWakes.filter(wake => inTime(wake.at));
  const brings = (run: (typeof runs)[number]) => (run.carries && inTime(run.createdAt)) || wakes.some(wake => wake.runId === run.id);
  const inLine = (wake: { status: string }) => ["queued", "claimed", "deferred_issue_execution"].includes(wake.status);
  const turn = runs.find(run => run.status === "running"), base = { alive: true, liveTurn: Boolean(turn) };
  const taken = runs.find(run => run.accepted && live(run)) ?? runs.find(run => run.accepted);
  // A turn at work counts whoever has the task now; a start that hasn't begun only if it is for the agent who has it.
  const own = runs.find(run => live(run) && brings(run) && (mine(run) || run.status === "running"));
  const waiting = wakes.find(wake => inLine(wake) && mine(wake));
  if (taken && live(taken)) return { ...base, text: `The running turn accepted it at ${clock(taken.accepted!)}, but hasn't read it yet.` };
  if (own?.status === "queued") return { ...base, text: `Its turn has been waiting for a free place since ${clock(own.createdAt)}.` };
  if (own?.status === "scheduled_retry") return { ...base, fell: true, text: `Its last start failed. The next one is planned for ${own.retryAt ? clock(own.retryAt) : "later"}.` };
  if (own) return { ...base, begun: true, text: `Its turn began at ${clock(own.startedAt ?? own.createdAt)}, but the model hasn't taken a first step.` };
  if (waiting) {
    const held = !turn && (m.pause === "hq" || Boolean(waiting.reason && !CLOSING.includes(waiting.reason)));
    return { ...base, fell: held, text: (m.pause === "hq" ? "HQ itself holds the agent, its project or the company: a budget or an unfinished setup." : plain(waiting.wait))
      || (turn ? "The agent is at work, and the message hasn't joined its turn yet." : "Its start is saved, but hasn't begun.") };
  }
  if (delivery && ["pending", "delivering"].includes(delivery.status)) return { ...base, text: "The answer is saved and in line for its delivery." };
  if (delivery?.status === "delivered" && turn && delivery.runId === turn.id) return { ...base, text: `The running turn accepted it${delivery.at ? ` at ${clock(delivery.at)}` : ""}, but hasn't read it yet.` };
  const finished = m.issueStatus === "done" && !m.chat ? "The task was finished before its turn. " : m.issueStatus === "cancelled" && !m.chat ? "The task was cancelled before its turn. " : "";
  const gone = (text: string, more: Partial<Why> = {}): Why => ({ ...base, alive: false, text: finished + text, ...more });
  if (wakes.some(wake => inLine(wake) && !mine(wake)) || runs.some(run => live(run) && brings(run) && !mine(run)))
    return gone("Its start is in line for the agent who had the task before.", { former: true });
  if (sign === "not_known") return gone("A turn had it, but ended before it was clear that the model had read it.", { endedRunId: m.heardRunId ?? taken?.id });
  if (taken) return gone("A turn accepted it and ended without reading it.", { endedRunId: taken.id });
  const fallen = runs.find(run => run.carries && inTime(run.createdAt)), refused = wakes.find(wake => ["skipped", "failed", "cancelled"].includes(wake.status) && wake.error && mine(wake));
  if (fallen) return gone(`Its turn ended before the model read it${fallen.error ? ` (${plain(fallen.error)})` : ""}.`, { fell: true });
  if (refused) return gone(`Its start wasn't carried out: ${plain(refused.error)}`, { fell: true });
  return gone("It was saved, but its start got lost.");
}

export function personMessageAlarm(db: Db, deps: PersonMessageAlarmDeps) {
  /** The messages that still wait, with the id to read each by, and those of the last minutes that need no other look. */
  const waiting = new Map<string, { id: string; at: number }>(), done = new Map<string, number>();
  /** For which reason HQ has tried to ask again and could save no start: it doesn't try the same a second time. */
  const tried = new Map<string, string>();
  /** What a turn's end said about a message that was put into it: asked once, never at each look. */
  const confirmed = new Set<string>(), doubted = new Map<string, { runs: string[]; sign: SteeredInputSign }>();
  let from: Date | null = null;

  /** The message as the ends of its turns leave it: one that a turn's end doesn't confirm counts as not received by that turn. */
  async function confirm(m: Said): Promise<Said | null> {
    let now: Said | null = doubted.has(m.key) ? await readAgain(db, m) : m;
    while (now?.heardRunId && now.entered && now.heardOver && !confirmed.has(m.key)) {
      const sign = await steeredInputSign(db, now.heardRunId, m.id);
      if (sign === "read") { confirmed.add(m.key); break; }
      doubted.set(m.key, { runs: [...doubted.get(m.key)?.runs ?? [], now.heardRunId], sign });
      now = await readAgain(db, m);
    }
    return now;
  }
  /** The message as it is now, or null when no turn is due for it any more. */
  const readAgain = async (tx: Pick<Db, "execute">, m: Said) =>
    (await readPersonMessages(tx, { ids: [m.id], notBy: doubted.get(m.key)?.runs })).find(row => row.key === m.key) ?? null;
  /** Whether it still waits, asked right before somebody is told or a start is saved: a turn may have received it, or answered, meanwhile. */
  async function stillWaits(tx: Pick<Db, "execute">, m: Said) {
    const now = await readAgain(tx, m);
    return Boolean(now) && !now!.heardAt && !now!.stopped;
  }

  /** Whether HQ has asked for this message's start before. The start itself says so, whatever became of it, also if the server stopped
   * before it could write that down. A card's own start is saved with its answer; one from a minute later is the alarm's. */
  async function askedBefore(tx: Pick<Db, "select">, m: Said): Promise<string | null> {
    const w = agentWakeupRequests;
    const [start] = await tx.select({ at: w.createdAt }).from(w).where(and(eq(w.companyId, m.companyId), m.kind === "message" ? eq(w.idempotencyKey, `person-message:${m.id}`)
      : itemsOnly(m) ? eq(w.idempotencyKey, itemsStartKey(m)) : and(sql`${w.payload}->>'issueId' = ${m.issueId}`, sql`${w.payload}->>'interactionId' = ${m.id}`, sql`${w.idempotencyKey} like 'interaction:%'`,
        sql`${w.createdAt} >= ${m.at}::timestamptz + ${PERSON_MESSAGE_ALARM_MS} * interval '1 millisecond'`))).orderBy(w.createdAt).limit(1);
    if (start) return start.at.toISOString();
    const row = m.question ? await written(tx, rowId("asked", m.key)) : null;
    return row ? String(row.details?.at) : null;
  }

  /** A person or an agent has paused the agent, the task or HQ: that is wanted, and the page says who. What HQ holds by itself is no pause. */
  async function paused(m: Said) {
    if (m.pause === "somebody") return true;
    const gate = await issueTreeControlService(db).getActivePauseHoldGate(m.companyId, m.issueId);
    if (!gate) return false;
    const [hold] = await db.select({ by: issueTreeHolds.createdByActorType }).from(issueTreeHolds).where(eq(issueTreeHolds.id, gate.holdId));
    return hold?.by !== "system";
  }

  // An old, unheard message isn't a new decision to retry an exact restore.
  // The board owns this refusal. A later message still takes the ordinary path.
  async function waitingForBoard(tx: Pick<Db, "select">, m: Said) {
    if (m.kind !== "message") return false;
    const [hold] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, m.companyId), eq(issueRecoveryActions.sourceIssueId, m.issueId),
      eq(issueRecoveryActions.cause, NATIVE_CHECKPOINT_RESUME_REFUSED), eq(issueRecoveryActions.ownerType, "board"),
      inArray(issueRecoveryActions.status, ["active", "escalated"]), sql`${issueRecoveryActions.createdAt} >= ${m.at}::timestamptz`,
    )).limit(1);
    return Boolean(hold);
  }

  /** Whether the writer of the message closed the task himself. A message on a finished task reopens it, so a close that still stands came later. */
  async function closedByWriter(m: Said) {
    if (m.chat || !m.writer || !["done", "cancelled"].includes(m.issueStatus)) return false;
    const l = sql.raw("l"), d = sql`l.details`;
    const [close] = await db.execute<{ own: boolean }>(sql`select l.actor_type = 'user' and l.actor_id = ${m.writer} as own from activity_log ${l}
      where l.company_id = ${m.companyId} and l.entity_type = 'issue' and l.entity_id = ${m.issueId} and l.action in ('issue.updated', 'issue.cancelled')
        and coalesce(${d}#>>'{changes,status,to}', ${d}->>'toStatus', ${d}->>'status', ${d}#>>'{patch,status}', case when l.action = 'issue.cancelled' then 'cancelled' end) = ${m.issueStatus}
      order by l.created_at desc limit 1`);
    if (close || m.issueStatus === "done") return close?.own === true;
    // Cancelled together with the tasks around it: that stands on the uppermost task.
    const [tree] = await db.execute<{ own: boolean }>(sql`select l.actor_type = 'user' and l.actor_id = ${m.writer} as own from activity_log ${l}
      where l.company_id = ${m.companyId} and l.created_at >= ${m.at}::timestamptz and l.action = 'issue.tree_cancel_status_updated' and ${d}->'cancelledIssueIds' ? ${m.issueId}
      order by l.created_at desc limit 1`);
    return tree?.own === true;
  }

  /** The minute counts from the end of a pause that lay on the message: on its agent, its company, its task or one above that. */
  async function waitingSince(m: Said) {
    const [row] = await db.execute<{ at: string | null }>(sql`select greatest(${m.at}::timestamptz,
      (select max(l.created_at) from activity_log l where l.company_id = ${m.companyId} and l.entity_type = 'agent' and l.entity_id = ${m.agentId} and l.action = 'agent.resumed' and l.created_at > ${m.at}::timestamptz),
      (select max(h.released_at) from issue_tree_holds h where h.company_id = ${m.companyId} and h.mode = 'pause' and h.released_at > ${m.at}::timestamptz and h.root_issue_id in ${taskAndAbove(sql`${m.issueId}`)}),
      (select co.last_resumed_at from companies co where co.id = ${m.companyId}))::text as at`);
    return new Date(row?.at ?? m.at).getTime();
  }

  /**
   * Asks once more for the message's own start, through the way it normally takes. No message starts twice: a task's start is
   * saved under the task's lock and only if nothing brings the message any more, a chat's and a card's have the message's id as
   * their key. A start that already waits, or a live turn that has the message, is only looked at again. What came through a
   * connected chat goes back into that chat's own line, which checks who may start what. A start for the agent who had the task
   * before is handed over, under the task's lock, as at the change itself: his ends, and the new agent gets one in the writer's name.
   * On a cancelled task HQ starts nothing. HQ asks once: a start of its own that failed is not asked for again. True when a start
   * was saved, now or before.
   */
  async function ask(m: Said, why: Why): Promise<boolean> {
    const { companyId, issueId, agentId } = m;
    let saved = false;
    if (m.issueStatus === "cancelled" && !m.chat) return false;
    if (!why.alive && await askedBefore(db, m)) return true;
    if (why.former && !m.inbound && !m.chat) {
      await db.transaction(async tx => {
        const [task] = await tx.select({ holder: issues.assigneeAgentId }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
        const { handOverWaitingStarts } = await import("../modules/wake-queue/index.js");
        const handed = task?.holder === agentId ? await handOverWaitingStarts(tx as unknown as Db, { companyId, issueId, fromAgentId: null, toAgentId: agentId }) : [];
        // Such a request goes on at the end of a turn on its task. Here none may be coming: the mark of a lost start has HQ's own sweep take it up.
        if (handed.length) await tx.update(agentWakeupRequests).set({ payload: sql`${agentWakeupRequests.payload} || ${JSON.stringify({ executionWait: deferredWorkIntentWait("wake_lost", `${why.text} It's sent now.`) })}::jsonb` })
          .where(inArray(agentWakeupRequests.id, handed));
      });
      saved = (await whyItWaits(db, m)).alive;
    }
    if (saved) { /* The new agent has it. */ } else if (m.inbound) {
      await db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.chatInbound));
    } else if (!why.alive && m.chat && m.kind === "message") {
      const [issue] = await db.select().from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, companyId)));
      if (issue) await deliverConversationComments(db, issue, deps.wakeup);
      if (why.endedRunId) await releaseUncoveredSteeredWakes(db, { companyId, runId: why.endedRunId });
      // "Delivered" also means that the chat had nothing left to send, for example after a start that failed.
      saved = (await whyItWaits(db, m)).alive;
    } else if (!why.alive && m.kind === "message") {
      saved = await saveUndeliveredUserComments(db, { companyId, issueId, agentId, commentIds: [m.id], requestedAt: new Date(m.at), reopenAgentClosedDone: true,
        allowedStatuses: ["backlog", "todo", "in_progress", "in_review", "blocked", "done"], idempotencyKey: `person-message:${m.id}`,
        executionWait: deferredWorkIntentWait("wake_lost", `${why.text} It's sent now.`),
        stillEligible: async tx => {
          return !await waitingForBoard(tx, m) && await stillWaits(tx, m) && !await askedBefore(tx, m) && !(await whyItWaits(tx, m, doubted.get(m.key)?.sign)).alive;
        } }) !== null;
    } else if (!why.alive && !m.question) {
      await deps.startForAnswer({ companyId, issueId, interactionId: m.id, ...(itemsOnly(m) ? { itemsAt: new Date(m.at).toISOString() } : {}) });
      saved = (await whyItWaits(db, m)).alive;
    } else if (!why.alive) {
      // A question's answer has a delivery of its own. One that has failed for good goes back to its line, once, as if it were new.
      const d = issueQuestionResponseDeliveries, at = new Date();
      const publication = await db.transaction(async tx => {
        const [row] = await tx.update(d).set({ status: "pending", errorCount: 0, updatedAt: at }).where(and(eq(d.interactionId, m.id), eq(d.companyId, companyId), eq(d.status, "failed"))).returning({ id: d.id });
        return row ? (await persistActivity(tx, activity(m, PERSON_MESSAGE_ASKED_AGAIN, { at: at.toISOString(), reason: why.text }), { id: rowId("asked", m.key) })).publication : null;
      });
      if (publication) publishActivity(publication);
      saved = Boolean(publication);
    }
    await db.transaction(async tx => {
      if (m.question) await notifyDeliveryWork(tx, DELIVERY_QUEUES.question);
      await promoteDeferredWorkIntents(tx, { companyId, trigger: "reconciler_backstop", issueId });
    });
    if (why.alive && why.liveTurn) {
      const { reconsiderQueuedCommentSteering } = await import("../modules/wake-queue/index.js");
      void reconsiderQueuedCommentSteering(db, { companyId, issueId, agentId });
    }
    return saved;
  }

  /** The nearest lead who can work. A person's own main agent has none: it hears it itself, in a new task. */
  async function leadOf(tx: Pick<Db, "select">, m: Said) {
    for (let id = m.leadId, up = 0; id && up < 8; up++) {
      const [lead] = await tx.select({ id: agents.id, status: agents.status, reportsTo: agents.reportsTo }).from(agents)
        .where(and(eq(agents.id, id), eq(agents.companyId, m.companyId)));
      if (!lead) break;
      if (!["paused", "terminated", "pending_approval"].includes(lead.status)) return lead.id;
      id = lead.reportsTo;
    }
    return m.agentId;
  }

  const activity = (m: Said, action: string, details: Record<string, unknown>) => ({ companyId: m.companyId, actorType: "system" as const, actorId: "person-message-alarm",
    action, entityType: "issue", entityId: m.issueId, agentId: m.agentId, details: { messageId: m.id, kind: m.kind, sentAt: new Date(m.at).toISOString(), ...details } });
  /** A step that tells nobody. Two servers that look at once write the same row. */
  async function write(m: Said, action: string, step: string, details: Record<string, unknown>) {
    const publication = await db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`person-message-alarm:${m.companyId}`}, 0))`);
      return await written(tx, rowId(step, m.key)) ? null : (await persistActivity(tx, activity(m, action, details), { id: rowId(step, m.key) })).publication;
    });
    if (publication) publishActivity(publication);
  }
  const written = async (tx: Pick<Db, "select">, id: string) =>
    (await tx.select({ details: activityLog.details }).from(activityLog).where(eq(activityLog.id, id)))[0];
  const place = (m: Said) => m.identifier ? `[${m.identifier}](/${m.identifier.replace(/-\d+$/, "")}/issues/${m.identifier}${m.kind === "message" ? `#comment-${m.id}` : ""})` : "a chat";

  /**
   * Writes one step of the alarm down once and tells who has to hear it: one open task for each of them, and a comment on it for
   * each further message. An agent without a lead reads the number and the minutes, and nothing about the fault: the person can
   * read that task, and the reason stands in the row and in the server's log. Tells nobody if it isn't so any more.
   */
  async function tell(m: Said, step: "told" | "couldnt" | "broke", said: { why: string; did: string; details?: Record<string, unknown> }, now: Date, still: (tx: Pick<Db, "execute">) => Promise<boolean> = tx => stillWaits(tx, m)) {
    const publications: ActivityPublication[] = [];
    const told = await db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`person-message-alarm:${m.companyId}`}, 0))`);
      if (await written(tx, rowId(step, m.key)) || !await still(tx)) return null;
      const hearerId = await leadOf(tx, m), own = hearerId === m.agentId, waitedMs = now.getTime() - new Date(m.at).getTime();
      const what = m.kind === "message" ? "message" : "answer";
      const line = own ? `The ${what} \`${m.id}\` on ${place(m)}, sent ${clock(m.at)}, has had no reply for ${Math.round(waitedMs / 60_000)} min.`
        : `**${m.agentName}** and a person's ${what} from ${clock(m.at)} on ${place(m)}, ${Math.round(waitedMs / 1000)} seconds after it was sent.\n\n**What's wrong:** ${said.why}\n\n**What HQ did:** ${said.did}`;
      const svc = issueService(tx as unknown as Db);
      let commentId: string | undefined;
      let [task]: Array<{ id: string }> = await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, m.companyId), eq(issues.originKind, PERSON_MESSAGE_ALARM_ORIGIN_KIND),
        eq(issues.originId, hearerId), eq(issues.assigneeAgentId, hearerId), inArray(issues.status, ["todo", "in_progress"]))).orderBy(desc(issues.createdAt)).limit(1);
      if (task) commentId = (await svc.addComment(task.id, line, {}, { authorType: "system" }, tx)).id;
      else task = await svc.create(m.companyId, { title: own ? "Answer a waiting message" : `A person's message to ${m.agentName} waits`, status: "todo", priority: "high", assigneeAgentId: hearerId,
        originKind: PERSON_MESSAGE_ALARM_ORIGIN_KIND, originId: hearerId, allowDuplicate: true,
        description: `${line}\n\n${own ? "Read it there and answer it from this task, in the place where it was written. Just answer: say nothing about a delay or its cause unless you're asked. If it has its reply by now, close this task."
          : `You get this because ${m.agentName} works for you. HQ writes here when the message has been received; then close this task. If it still waits, find out what holds ${m.agentName} up. Please don't write to the person about it.`}` }, tx);
      publications.push((await persistActivity(tx, activity(m, PERSON_MESSAGE_WAITING, { step, at: now.toISOString(), reason: said.why, waitedMs, ...said.details, toldAgentId: hearerId, toldIssueId: task.id }),
        { id: rowId(step, m.key) })).publication);
      return { hearerId, task, commentId, waitedMs };
    });
    if (!told) return;
    for (const publication of publications) publishActivity(publication);
    logger.warn({ messageId: m.id, kind: m.kind, issueId: m.issueId, agentId: m.agentId, toldAgentId: told.hearerId, waitedMs: told.waitedMs, step, reason: said.why, ...said.details },
      "a person's message waits for an agent");
    await deps.wakeup(told.hearerId, { source: "assignment", triggerDetail: "system", reason: told.commentId ? "issue_commented" : "issue_assigned",
      requestedByActorType: "system", requestedByActorId: "person-message-alarm", payload: { issueId: told.task.id, mutation: "person_message_alarm", ...(told.commentId ? { commentId: told.commentId } : {}) },
      contextSnapshot: { issueId: told.task.id, taskId: told.task.id, source: "person_message_alarm", ...(told.commentId ? { commentId: told.commentId, wakeCommentId: told.commentId } : {}) },
    }).catch(err => logger.warn({ err, issueId: told.task.id }, "the task about a waiting message is saved; its start is left to recovery"));
  }

  const ring = (m: Said, why: Why, asked: { askedAgain: boolean; askedAt?: string }, now: Date) => tell(m, "told", { why: why.text, details: asked,
    did: m.issueStatus === "cancelled" && !m.chat ? "it started nothing, because the task is cancelled. If the message still counts, restore the task."
      : asked.askedAgain ? "it asked for the message's start once more." : m.inbound ? "it asked the connected chat's own line to bring the message once more."
      : why.alive ? "it had what already brings the message looked at again. It started nothing twice." : "it couldn't start it: no start was saved." }, now);

  /** A minute after the ring there is still no turn at work or planned: a start that's held or failed again. HQ has no way left and says so. */
  const couldNot = (m: Said, why: Why, now: Date) => tell(m, "couldnt", { why: why.text, did: "it couldn't start it. A minute after it had asked, no turn is at work or planned." }, now);

  /**
   * A turn had read the message and then broke off: no turn since has ended well, and none is at work or planned. It only rings.
   * The turn may have done half the work, and HQ's own next try (`native_failed_turn_again`) is a planned run. The broken turn's
   * own comment is no reply; in a chat the same rule decides that as for what the chat still owes.
   */
  async function brokeOff(m: Said, now: Date): Promise<{ dueAt: number } | null> {
    if (m.live || m.endedWell || m.stopped || !m.endedAt) return null;
    if (m.chat && m.kind === "message" && !(await unansweredHandedInputs(db, m.companyId, m.issueId, [m.id])).length) return null;
    // A next try is planned within moments of the end.
    const dueAt = Math.max(new Date(m.endedAt).getTime(), new Date(m.at).getTime()) + PERSON_MESSAGE_ALARM_MS;
    if (dueAt > now.getTime()) return { dueAt };
    if (await paused(m) || await closedByWriter(m)) return null;
    await tell(m, "broke", { why: "A turn had read it, but broke off without an answer. No other turn is at work or planned.", details: { brokeOff: true },
      did: "it started nothing, because that turn may already have done part of the work." }, now,
      async tx => { const at = await readAgain(tx, m); return Boolean(at?.heardAt) && !at!.live && !at!.endedWell && !at!.stopped; });
    return null;
  }

  /** Writes down, once, how long the message took, also on the lead's open task. That comment starts nobody. */
  async function settle(m: Said, rang: Record<string, unknown> | null) {
    const tookMs = new Date(m.heardAt!).getTime() - new Date(m.at).getTime();
    const publication = await db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`person-message-alarm:${m.companyId}`}, 0))`);
      if (await written(tx, rowId("received", m.key))) return null;
      const toldIssueId = typeof rang?.toldIssueId === "string" ? rang.toldIssueId : null;
      const [open] = toldIssueId ? await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, toldIssueId), inArray(issues.status, ["todo", "in_progress"]))) : [];
      if (open) await issueService(tx as unknown as Db).addComment(open.id, `**${m.agentName}** received the message on ${place(m)} after ${Math.round(tookMs / 1000)} seconds.`, {}, { authorType: "system" }, tx);
      return (await persistActivity(tx, activity(m, PERSON_MESSAGE_RECEIVED, { receivedAt: new Date(m.heardAt!).toISOString(), tookMs }), { id: rowId("received", m.key) })).publication;
    });
    if (publication) publishActivity(publication);
  }

  /** What a look has to read: the messages that wait and the new ones. A server that has just started reads the last day, an hour at
   * a time, and before that what no turn has received on tasks with a pause. There a good turn on the task since then is enough. */
  async function* toLookAt(now: Date): AsyncGenerator<Said[]> {
    if (waiting.size) yield (await readPersonMessages(db, { ids: [...new Set([...waiting.values()].map(m => m.id))] })).filter(m => waiting.has(m.key));
    if (from) { yield await readPersonMessages(db, { from }); return; }
    const day = now.getTime() - LOOKBACK_MS, issueIds = await tasksPausedSince(db, new Date(day));
    if (issueIds.length) yield (await readPersonMessages(db, { from: new Date(now.getTime() - PAUSED_LOOKBACK_MS), until: new Date(day), issueIds })).filter(m => !m.heardAt && !m.endedWell);
    for (let at = day; at < now.getTime(); at += SLICE_MS) yield await readPersonMessages(db, { from: new Date(at), ...(at + SLICE_MS < now.getTime() ? { until: new Date(at + SLICE_MS) } : {}) });
  }

  /** One look. Returns when the next one is due, or null when no message waits; `held` counts those behind a pause and those
   * whose turn is still at work: the end of either wakes the alarm. */
  async function look(now = new Date()): Promise<{ nextAt: number | null; held: number }> {
    let nextAt: number | null = null, held = 0;
    const seen = new Set<string>();
    for await (const batch of toLookAt(now)) {
      const said = batch.filter(m => !done.has(m.key) && !seen.has(m.key));
      const marks = new Map(!said.length ? [] : (await db.select({ id: activityLog.id, details: activityLog.details }).from(activityLog)
        .where(inArray(activityLog.id, said.flatMap(m => ["acted", "asked", "told", "couldnt", "broke", "received"].map(step => rowId(step, m.key)))))).map(row => [row.id, row.details ?? {}] as const));
      for (const m of said) {
        seen.add(m.key);
        const next = await lookAt(m, step => marks.get(rowId(step, m.key)), now);
        if (next === "done") { waiting.delete(m.key); done.set(m.key, new Date(m.at).getTime()); for (const kept of [tried, confirmed, doubted]) kept.delete(m.key); continue; }
        waiting.set(m.key, { id: m.id, at: new Date(m.at).getTime() });
        if (next.held) held++;
        if (next.at !== null) nextAt = Math.min(nextAt ?? Infinity, next.at);
      }
    }
    // One that waited and owes no turn now: it's deleted, or its task has nobody. That can change, so it's read along for a day, without a look of its own.
    for (const [key, m] of [...waiting]) if (!seen.has(key) && m.at < now.getTime() - LOOKBACK_MS) { waiting.delete(key); for (const kept of [tried, confirmed, doubted]) kept.delete(key); }
    from = new Date(now.getTime() - OVERLAP_MS);
    for (const [key, at] of done) if (at < from.getTime() - OVERLAP_MS) done.delete(key);
    return { nextAt, held };
  }

  /** One message: "done" when nothing more is due for it, otherwise when to look again (null: only when something wakes the alarm). */
  async function lookAt(read: Said, mark: (step: string) => Record<string, unknown> | undefined, now: Date): Promise<"done" | { at: number | null; held?: boolean }> {
    const m = await confirm(read), dayAgo = now.getTime() - LOOKBACK_MS;
    if (!m) return "done";
    const at = new Date(m.at).getTime(), soon = now.getTime() + (now.getTime() - at > OFTEN_FOR_MS ? LATER_LOOK_MS : LOOK_MS);
    if (m.heardAt || m.stopped) {
      if (m.heardAt && mark("acted") && !mark("received")) await settle(m, mark("broke") ?? mark("couldnt") ?? mark("told") ?? null);
      const broken = m.heardAt && !mark("broke") ? await brokeOff(m, now) : null;
      if (broken) return { at: broken.dueAt };
      return m.heardAt && !m.stopped && m.live && at >= dayAgo ? { at: now.getTime() + AT_WORK_LOOK_MS, held: true } : "done";
    }
    if (at + PERSON_MESSAGE_ALARM_MS > now.getTime()) return { at: Math.min(at + PERSON_MESSAGE_ALARM_MS, soon) };
    if (await paused(m) || await waitingForBoard(db, m)) return { at: null, held: true };
    if (await closedByWriter(m)) return "done";
    const since = await waitingSince(m), due = since + PERSON_MESSAGE_ALARM_MS;
    if (since < dayAgo) return "done";
    if (due > now.getTime()) return { at: Math.min(due, soon) };
    const sign = () => doubted.get(m.key)?.sign;
    let why = await whyItWaits(db, m, sign());
    // He has put it behind the running turn himself, or the agent's chat does that with every message.
    if (why.alive && why.liveTurn && (m.ownQueue || (m.chat && agentChatHoldsMessages(m)))) return { at: now.getTime() + LATER_LOOK_MS };
    const found = why, stamp = now.toISOString(), told = mark("told"), cancelled = m.issueStatus === "cancelled" && !m.chat;
    let acted = mark("acted"), asked = mark("asked");
    const again = async () => {
      try {
        const saved = await ask(m, found);
        if (!saved) tried.set(m.key, found.text);
        return saved;
      } catch (err) { logger.warn({ err, messageId: m.id }, "a waiting message's start could not be asked for again"); return false; }
    };
    if (!acted) {
      // HQ acts after a minute, always, and writes it down; whom it tells, and when, comes after that.
      const askedAgain = await again();
      // Read again in any case: another server may have asked at the same moment, or a turn has received it.
      if (!await stillWaits(db, m)) return { at: now.getTime() + LOOK_MS };
      why = await whyItWaits(db, m, sign());
      acted = { step: "acted", at: stamp, reason: found.text, waitedMs: now.getTime() - at, askedAgain, ...(askedAgain ? { askedAt: await askedBefore(db, m) ?? stamp } : {}) };
      await write(m, PERSON_MESSAGE_WAITING, "acted", acted);
    } else if (!why.alive && acted.askedAgain !== true && !asked && tried.get(m.key) !== why.text) {
      if (await again()) await write(m, PERSON_MESSAGE_ASKED_AGAIN, "asked", asked = { at: stamp, reason: found.text });
      why = await whyItWaits(db, m, sign());
    }
    const askedAt = asked?.at ?? acted.askedAt;
    // These minutes count from the message too, not from when HQ first saw it: after a restart it may have waited longer already.
    if (!told && (found.fell || why.fell || !why.alive || since + (why.begun ? PERSON_MESSAGE_TELL_BEGUN_MS : PERSON_MESSAGE_TELL_MS) <= now.getTime()))
      await ring(m, { ...why, text: found.text }, { askedAgain: Boolean(askedAt), ...(askedAt ? { askedAt: String(askedAt) } : {}) }, now);
    else if (told && !cancelled && !m.live && !mark("couldnt") && now.getTime() - Math.max(Date.parse(String(told.at)), askedAt ? Date.parse(String(askedAt)) : 0) >= PERSON_MESSAGE_ALARM_MS)
      await couldNot(m, why, now);
    // Nothing more comes for it while the task stays cancelled.
    return cancelled && !why.alive ? "done" : { at: soon };
  }
  return { look };
}

/**
 * Trigger: a person's saved message or answer (insertIssueComment, releaseDecisionHeldExecution), published at its commit, and
 * the server's start. Truth: the message rows. Next deadline: the minute of the youngest waiting message, at most 15 seconds
 * away. Quiet: no message waits, or only behind a pause or in a turn at work, whose end wakes this again.
 */
export function registerPersonMessageAlarmWork(db: Db, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, deps: PersonMessageAlarmDeps, canRun: () => boolean) {
  const alarm = personMessageAlarm(db, deps);
  let nextAt: number | null = null, held = 0;
  const unsubscribe: Array<() => void> = [];
  const worker = coordinator.register(DELIVERY_QUEUES.personMessages, {
    retryMs: LOOK_MS, coalesceMs: 250, pausePassiveMaintenance: true,
    run: async () => { if (canRun()) ({ nextAt, held } = await alarm.look()); },
    hasPending: async () => false,
    nextRunAt: () => nextAt,
    onStop: () => { for (const stop of unsubscribe.splice(0)) stop(); },
  });
  // The second and third also tell that a turn has ended.
  for (const queue of [DELIVERY_QUEUES.agentLifecycle, DELIVERY_QUEUES.deferredExecutionReceipts, DELIVERY_QUEUES.queuedRunDispatch]) {
    unsubscribe.push(subscribeDeliveryWork(db, queue, () => { if (held) worker.wake(); }));
  }
  return worker;
}
