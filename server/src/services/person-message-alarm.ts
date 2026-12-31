// Fork: HQ's own alarm for a person's message that no turn has received after one minute (a task with a person's
// message must never stall). It reads the messages and the answers on cards, not their starts: a start is asked for
// only after the message is saved, and one that got lost there leaves nothing to find.
import { createHash } from "node:crypto";
import { and, desc, eq, inArray, isNotNull, isNull, sql, type SQL } from "drizzle-orm";
import { activityLog, agents, agentWakeupRequests, authUsers, connectionIntentDeliveries, heartbeatRuns, issueQuestionResponseDeliveries, issueRecoveryActions, issues, issueTreeHolds, withDedicatedDbConnection, dedicatedDbConnectionStats, type Db } from "@paperclipai/db";
import { isAgentAssignableToWork, isAgentInvokable, isUuidLike, PERSON_MESSAGE_ALARM_ORIGIN_KIND } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { DEFERRED_WAKE_CONTEXT_KEY } from "../lib/queued-comment-context.js";
import { redactSensitiveText } from "../redaction.js";
import { persistActivity, publishActivity, type ActivityPublication } from "./activity-log.js";
import { agentChatHoldsMessages } from "./agent-chat-delivery.js";
import { deliverConversationComments } from "./agent-conversations.js";
import { notifyDeferredExecutionWork, notifyDeferredWakesForIssue } from "./deferred-execution-notifications.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES, notifyDeliveryWork, subscribeDeliveryWork } from "./delivery-work-notifications.js";
import type { IssueAssignmentWakeupDeps } from "./issue-assignment-wakeup.js";
import { issueTreeControlService } from "./issue-tree-control.js";
import { issueService } from "./issues.js";
import { unansweredHandedInputs } from "./conversation-owed-input.js";
import { connectionStartKey, readPersonMessages, steeredInputSign, taskAndAbove, gaveAnAgent, tasksHeldSince, type Said, type SteeredInputSign } from "./person-message-alarm-read.js";
import { releaseUncoveredSteeredWakes } from "./steered-wake-release.js";
import { postgresErrorCode } from "./transient-lock-contention.js";
import { deferredWorkIntentWait, promoteDeferredWorkIntents, saveUndeliveredUserComments } from "./work-intent-outbox.js";

/** HQ acts when no turn has received a message for this long, and tells somebody at once if nothing is on its way. */
export const PERSON_MESSAGE_ALARM_MS = 60_000;
/** While a start is in line, it tells somebody only this long after the message. */
export const PERSON_MESSAGE_TELL_MS = 5 * 60_000;
/** The same once its turn has begun, while the computer wakes up and the model hasn't taken a first step: a slow start that goes well
 * takes up to seven minutes, and the person would otherwise get two answers. */
export const PERSON_MESSAGE_TELL_BEGUN_MS = 10 * 60_000;
/** HQ plans its own next try within moments of a start's fall. Until then a start that has just failed isn't judged. A next try that's due before minute five is a start in line: told at once, it could bring two answers. */
const PLANNING_MS = 30_000;
/** While a message waits, HQ looks this often; after ten minutes once a minute. With none waiting it doesn't look at all. */
const LOOK_MS = 15_000, LATER_LOOK_MS = 60_000, OFTEN_FOR_MS = 10 * 60_000;
/** The turn that has the message is still at work: its end wakes the alarm. This look is only for an end that nobody announced. */
const AT_WORK_LOOK_MS = 5 * 60_000;
/** How far back a server that has just started looks, an hour at a time, and how much a pass reads again for a slow commit. */
const LOOKBACK_MS = 24 * 60 * 60_000, SLICE_MS = 60 * 60_000, OVERLAP_MS = 2 * 60_000;
/** A server looks back for so long at a time; what it hasn't read by then its next look goes on with. */
const LOOKBACK_LIMIT_MS = 60_000;
/** The same on a task that is paused or has no agent, or was so within the last day: its messages wait for as long as that lasts. */
const HELD_LOOKBACK_MS = 30 * LOOKBACK_MS;
const LIVE = ["queued", "running", "scheduled_retry"];
export const PERSON_MESSAGE_WAITING = "issue.person_message_waiting", PERSON_MESSAGE_RECEIVED = "issue.person_message_received",
  PERSON_MESSAGE_ASKED_AGAIN = "issue.person_message_start_asked";

type Why = { text: string; /** Its turn has begun, without a first step of the model. */ begun?: boolean; /** Something at HQ still brings the message by itself: a start that waits, or a live turn that has it. */ alive: boolean;
  /** Its start failed, was refused or is held: somebody hears it at once, also if HQ can ask again. */ fell?: boolean;
  /** A run of its own was there and ended before the model read it. */ fallen?: boolean;
  /** Its start waits for the agent who had the task before: the runs in line, if any. */ former?: string[]; liveTurn: boolean; endedRunId?: string };
/** HQ is closing the turn before this one; the message goes on by itself after that. Every other saved wait is a hold. */
const CLOSING = ["controller_settling", "execution_settling", "cleanup_pending", "finalizing_saved_result", "remote_cleanup", "local_cleanup", "execution_active", "process_running",
  "first_turn_pending", "interrupt_handoff", "wake_lost"];
type LookBack = { from: Date; until?: Date; /** Only on the tasks where a message can wait for longer. */ held?: true };
export type AnswerStart = IssueAssignmentWakeupDeps["wakeup"];
export type PersonMessageAlarmDeps = IssueAssignmentWakeupDeps & {
  /** Ends a start in line that is for the agent who had the task before, as handing the task on does (cancelRun). */
  endFormerStart: (runId: string) => Promise<unknown>;
  /** The ordinary start for a card that a person has answered (routes/issues.ts), handed to `save` inside the caller's transaction. */
  startForAnswer: (input: { companyId: string; issueId: string; interactionId: string; /** Of a card answered item by item: when these items were. */ itemsAt?: string }, tx: Db, save: AnswerStart) => Promise<void>;
};

/** Done is a message with this text: a changed one is looked at again. */
const doneKey = (m: Said) => `${m.key}@${m.saidAt}`;
/** An answer to some items of a card that is answered item by item. */
const itemsOnly = (m: Said) => m.key !== m.id;
/** In a start's payload: the alarm asked for it. */
const ALARM_START = "personMessageAlarm";
const itemsStartKey = (m: Said) => personAnswerItemsKey(m.id, m.at);
/** The start for the items of a card that a person answered at one moment (startForSavedAnswer in routes/issues.ts saves it under this key). */
export const personAnswerItemsKey = (interactionId: string, at: string) => `interaction:${interactionId}:items:${new Date(at).getTime()}`;
/** One row for each step of one message, whichever server writes it. */
function rowId(step: string, messageId: string) {
  const hex = createHash("sha256").update(`person-message-alarm:${step}:${messageId}`).digest("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-8${hex.slice(13, 16)}-8${hex.slice(17, 20)}-${hex.slice(20, 32)}`;
}

/** The agents who hear of a message when nobody else is left: the agent has no lead, was told twice and hasn't answered, or HQ can give neither
 * him nor a lead a task. One for each company, by their ids, with commas between them. None named: then nobody hears it. */
const lastHearers = () => (process.env.PAPERCLIP_UNANSWERED_MESSAGE_AGENT_IDS ?? "").split(",").map(id => id.trim().toLowerCase()).filter(isUuidLike);

const clock = (at: Date | string) => `${new Date(at).toISOString().slice(0, 16).replace("T", " ")} UTC`;
const plain = (text: unknown) => redactSensitiveText(String(text ?? "")).replace(/\s+/g, " ").trim().slice(0, 240);

/** What the message waits for, in words that a person reads on the page and the lead in the task. */
async function whyItWaits(db: Pick<Db, "select">, m: Said, sign?: SteeredInputSign, now = new Date()): Promise<Why> {
  const w = agentWakeupRequests, r = heartbeatRuns, result = r.resultJson, context = r.contextSnapshot;
  const runsOf = (binding: SQL) => db.select({ id: r.id, agentId: r.agentId, status: r.status, createdAt: r.createdAt, startedAt: r.startedAt, finishedAt: r.finishedAt, retryAt: r.scheduledRetryAt, error: r.errorCode, resumes: sql<boolean>`${context}->>'source' = 'issue.tree_resume'`, stopped: sql<boolean>`${result}#>>'{personStop,requestedAt}' is not null`,
      accepted: sql<string | null>`${result}->'queuedSteeringAcknowledgements'->(${m.id}::text)->>'acknowledgedAt'`,
      carries: sql<boolean>`(${context}->>'wakeCommentId' = ${m.id} or ${context}->>'interactionId' = ${m.id} or coalesce(${context}->'wakeCommentIds' ? ${m.id}, false)
        or coalesce(${context}->'stopHeldAnswerIds' ? ${m.id}, false) or coalesce(${context}#>'{firstTurnQueuedInput,commentIds}' ? ${m.id}, false)) is true` }).from(r)
      .where(and(eq(r.companyId, m.companyId), binding, sql`${r.createdAt} > ${m.at}::timestamptz - interval '7 days'`,
        sql`(${r.finishedAt} is null or ${r.finishedAt} >= ${m.at}::timestamptz)`)).orderBy(desc(r.createdAt), desc(r.id)).limit(20);
  const d = issueQuestionResponseDeliveries, c = connectionIntentDeliveries;
  const [allWakes, byNative, byContext, [delivery]] = await Promise.all([
    db.select({ status: w.status, at: w.requestedAt, agentId: w.agentId, error: w.error, runId: w.runId, kept: sql<boolean>`coalesce(${w.payload}->'preDispatchInputOnly' = 'true'::jsonb, false)`, wait: sql<string | null>`${w.payload}#>>'{executionWait,message}'`,
      reason: sql<string | null>`${w.payload}#>>'{executionWait,reason}'` }).from(w)
      .where(and(eq(w.companyId, m.companyId), sql`${w.payload}->>'issueId' = ${m.issueId}`, sql`(${m.id} in (${w.payload}->>'commentId', ${w.payload}->>'wakeCommentId', ${w.payload}->>'interactionId')
        or coalesce(${w.payload}#>'{_paperclipWakeContext,wakeCommentIds}' ? ${m.id}, false)
        or (${Boolean(m.gotAgent)} and ${w.agentId}::text = ${m.agentId} and ${w.status} in ('queued', 'claimed', 'deferred_issue_execution')))`)).orderBy(desc(w.requestedAt), desc(w.id)).limit(10),
    runsOf(eq(r.nativeIssueId, m.issueId)), runsOf(sql`${context}->>'issueId' = ${m.issueId}`),
    m.connection ? db.select({ status: sql<string>`'pending'`, runId: sql<string | null>`null`, at: c.deliveredAt }).from(c).where(and(eq(c.interactionId, m.id), eq(c.companyId, m.companyId), isNull(c.deliveredAt)))
      : !m.question ? [] : db.select({ status: d.status, runId: d.targetRunId, at: d.acknowledgedAt }).from(d).where(and(eq(d.interactionId, m.id), eq(d.companyId, m.companyId))),
  ]);
  const runs = [...new Map([...byNative, ...byContext].map(run => [run.id, run])).values()].sort((x, y) => y.createdAt.getTime() - x.createdAt.getTime());
  const live = (run: { status: string }) => LIVE.includes(run.status), mine = (row: { agentId: string }) => row.agentId === m.agentId;
  // Of a card that is answered item by item, only a start from after these answers brings them: an earlier one names the earlier items.
  const inTime = (at: Date) => !itemsOnly(m) || at.getTime() >= new Date(m.at).getTime(), wakes = allWakes.filter(wake => inTime(wake.at));
  const brings = (run: (typeof runs)[number]) => (run.carries && inTime(run.createdAt)) || wakes.some(wake => wake.runId === run.id);
  // In a chat, what HQ keeps of a failed start only goes along with some other start. It brings nothing by itself.
  const inLine = (wake: { status: string; kept?: boolean }) => ["queued", "claimed", "deferred_issue_execution"].includes(wake.status) && !(m.chat && wake.kept);
  // A run that a person has stopped is no turn at work, also while its row still says so.
  const turn = runs.find(run => run.status === "running" && !run.stopped), base = { alive: true, liveTurn: Boolean(turn) };
  const taken = runs.find(run => run.accepted && live(run)) ?? runs.find(run => run.accepted);
  // A turn at work counts whoever has the task now; a start that hasn't begun only if it is for the agent who has it.
  // What was written before the task got its agent goes with whatever start he has: that one brings the task's whole history.
  // So does the restart after a pause of the task, while it's in line.
  const own = runs.find(run => live(run) && ((brings(run) && (mine(run) || run.status === "running")) || ((m.gotAgent || (run.resumes && run.status === "queued")) && mine(run))));
  const waiting = wakes.find(wake => inLine(wake) && mine(wake));
  if (taken && live(taken)) return { ...base, text: `The running turn accepted it at ${clock(taken.accepted!)}, but hasn't read it yet.` };
  if (own?.status === "queued") return { ...base, text: `Its turn has been waiting for a free place since ${clock(own.createdAt)}.` };
  if (own?.status === "scheduled_retry") return { ...base, fell: !m.chat && !(own.retryAt && own.retryAt.getTime() < (m.minuteFive ?? 0)), text: `Its last start failed. The next one is planned for ${own.retryAt ? clock(own.retryAt) : "later"}.` };
  if (own) return { ...base, begun: true, text: `Its turn began at ${clock(own.startedAt ?? own.createdAt)}, but the model hasn't taken a first step.` };
  if (waiting) {
    const held = !turn && (m.pause === "hq" || Boolean(waiting.reason && !CLOSING.includes(waiting.reason)));
    return { ...base, fell: held, text: (m.pause === "hq" ? "HQ itself holds the agent, its project or the company: a budget or an unfinished setup." : plain(waiting.wait))
      || (turn ? "The agent is at work, and the message hasn't joined its turn yet." : "Its start is saved, but hasn't begun.") };
  }
  const heldBack = m.connection && delivery && !["in_progress", "in_review"].includes(m.issueStatus);
  if (delivery && !heldBack && ["pending", "delivering"].includes(delivery.status)) return { ...base, text: "The answer is saved and in line for its delivery." };
  if (delivery?.status === "delivered" && turn && delivery.runId === turn.id) return { ...base, text: `The running turn accepted it${delivery.at ? ` at ${clock(delivery.at)}` : ""}, but hasn't read it yet.` };
  const finished = m.issueStatus === "done" && !m.chat ? "The task was finished before its turn. " : m.issueStatus === "cancelled" && !m.chat ? "The task was cancelled before its turn. " : "";
  const gone = (text: string, more: Partial<Why> = {}): Why => ({ ...base, alive: false, text: finished + text, ...more });
  if (heldBack) return gone(`The answer is saved, but HQ hands it on only while the task is in progress or in review. Now it is "${m.issueStatus}".`);
  const former = runs.filter(run => live(run) && brings(run) && !mine(run));
  if (former.length || wakes.some(wake => inLine(wake) && !mine(wake)))
    return gone("Its start is in line for the agent who had the task before.", { former: former.map(run => run.id) });
  if (sign === "not_known") return gone("A turn had it, but ended before it was clear that the model had read it.", { endedRunId: m.heardRunId ?? taken?.id });
  if (taken) return gone("A turn accepted it and ended without reading it.", { endedRunId: taken.id });
  const fallen = runs.find(run => run.carries && inTime(run.createdAt)), refused = wakes.find(wake => ["skipped", "failed", "cancelled"].includes(wake.status) && wake.error && mine(wake));
  if (fallen?.finishedAt && ["failed", "timed_out"].includes(fallen.status) && now.getTime() - fallen.finishedAt.getTime() < PLANNING_MS)
    return { ...base, text: finished + `Its last start failed at ${clock(fallen.finishedAt)}. HQ is planning the next one.` };
  if (fallen && (m.chat || now.getTime() < (m.minuteFive ?? 0))) {
    // After a failed start HQ's own next try first stands only in its list, without an hour until HQ has looked at it.
    const h = issueRecoveryActions, check = sql`${h.evidence}->'freshContinuationCheck'`;
    const [listed] = await db.select({ at: sql<string | null>`${check}->>'nextCheckAt'` }).from(h).where(and(eq(h.companyId, m.companyId), eq(h.sourceIssueId, m.issueId), eq(h.status, "active"), eq(h.ownerType, "system"), isNull(h.ownerUserId),
      sql`${h.evidence}->>'runId' = ${fallen.id} and ${h.evidence}->'freshContinuation' is null and ${h.evidence}->'executionReconciliation' is null
        and (${check} is null or (${check}->>'kind' in ('backoff', 'exact_recovery_pending') and (${check}->>'nextCheckAt')::numeric < ${m.chat ? sql`'Infinity'::numeric` : m.minuteFive!}))`)).limit(1);
    if (listed) return { ...base, text: finished + `Its last start failed. HQ tries again ${listed.at ? `at ${clock(new Date(Number(listed.at)))}` : "within moments"}.` };
  }
  if (fallen) return gone(`Its turn ended before the model read it${fallen.error ? ` (${plain(fallen.error)})` : ""}.`, { fell: true, fallen: true });
  if (refused) return gone(`Its start wasn't carried out: ${plain(refused.error)}`, { fell: true });
  return gone("It was saved, but its start got lost.");
}

export function personMessageAlarm(db: Db, deps: PersonMessageAlarmDeps, limitMs = LOOKBACK_LIMIT_MS) {
  /** The parts of the look back that are still to be read. */
  let back: LookBack[] | null = null;
  /** The messages that still wait, with the id to read each by, and those of the last minutes that need no other look. */
  const waiting = new Map<string, { id: string; issueId: string; at: number; /** The task had no agent at the last look. */ nobody?: boolean; gotAgent?: number }>(), done = new Map<string, number>();
  /** For which reason HQ has tried to ask again and could save no start: it doesn't try the same a second time. */
  const tried = new Map<string, string>();
  /** What a turn's end said about a message that was put into it: asked once, never at each look. */
  const confirmed = new Set<string>(), doubted = new Map<string, { runs: string[]; sign: SteeredInputSign }>();
  /** What went wrong with a message at its last look, so that the log says it once. */
  const failed = new Map<string, string>();
  let from: Date | null = null;
  /** The connection of the look that's going on. The database keeps about 20 MB for each connection that has asked this question, so
   * the server's own pool never asks it. This one closes when it has rested for a minute. What it reads is saved already, as in a look. */
  let reader: Db | null = null;
  async function question<T>(ask: (on: Db) => Promise<T>): Promise<T> {
    if (reader) try { return await ask(reader); } catch (err) {
      // No connection is free any more: then better on one that's there.
      if (postgresErrorCode(err) !== "53300") throw err;
      reader = null;
    }
    return ask(db);
  }

  /** The message as the ends of its turns leave it: one that a turn's end doesn't confirm counts as not received by that turn. */
  async function confirm(m: Said): Promise<Said | null> {
    let now: Said | null = doubted.has(m.key) ? await readAgain(m) : m;
    while (now?.heardRunId && now.entered && now.heardOver && !confirmed.has(m.key)) {
      const sign = await steeredInputSign(db, now.heardRunId, m.id);
      if (sign === "read") { confirmed.add(m.key); break; }
      doubted.set(m.key, { runs: [...doubted.get(m.key)?.runs ?? [], now.heardRunId], sign });
      now = await readAgain(m);
    }
    return now;
  }
  /** The message as it is now, or null when no turn is due for it any more. */
  const readAgain = async (m: Said) =>
    (await question(on => readPersonMessages(on, { ids: [m.id], notBy: doubted.get(m.key)?.runs }))).find(row => row.key === m.key) ?? null;
  /** Whether a chat has answered this message, by HQ's own rule: a turn's log can leave open whether the model read it, and the reply is
   * there all the same. The rule only judges what the chat's own person wrote while the chat is open; of anything else nothing is known. */
  async function answeredInChat(tx: Pick<Db, "select">, m: Said) {
    if (!m.chat || m.kind !== "message" || m.inbound) return false;
    const [chat] = await tx.select({ person: issues.conversationUserId, status: issues.status }).from(issues).where(and(eq(issues.id, m.issueId), eq(issues.companyId, m.companyId)));
    return chat?.person === m.writer && !["done", "cancelled"].includes(chat.status) && !(await unansweredHandedInputs(tx, m.companyId, m.issueId, [m.id])).length;
  }
  /** Whether it still waits, asked right before somebody is told or a start is saved: a turn may have received it, or answered, meanwhile. */
  async function stillWaits(tx: Pick<Db, "select">, m: Said, /** Before a start: not if its writer may have stopped it. */ toStart = false) {
    const now = await readAgain(m);
    return Boolean(now) && !now!.heardAt && !now!.stopped && !(toStart && now!.unsure) && !await answeredInChat(tx, m);
  }

  /** Whether HQ has asked for this message's start before, for the agent who has the task now. The start itself says so, whatever became of it, also if the server stopped
   * before it could write that down. A card's own start has the same key as the alarm's; that one carries a mark. */
  async function askedBefore(tx: Pick<Db, "select">, m: Said): Promise<string | null> {
    const w = agentWakeupRequests;
    const [start] = await tx.select({ at: w.createdAt }).from(w).where(and(eq(w.companyId, m.companyId), eq(w.agentId, m.agentId), m.kind === "message" ? eq(w.idempotencyKey, `person-message:${m.id}`)
      : itemsOnly(m) ? eq(w.idempotencyKey, itemsStartKey(m)) : and(sql`${w.payload}->>'issueId' = ${m.issueId}`, sql`${w.payload}->>'interactionId' = ${m.id}`, sql`${w.payload} ? ${ALARM_START}`))).orderBy(w.createdAt).limit(1);
    if (start) return start.at.toISOString();
    const row = m.question || m.connection ? await written(tx, rowId("asked", m.key)) : null;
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

  /** The minute counts from the end of a pause that lay on the message: on its agent, its company, its task or one above that. On a task
   * that had no agent it counts from when it got one: by the task's history, or since a look first saw him. */
  async function waitingSince(m: Said) {
    const [row] = await db.execute<{ at: string | null; given: string | null }>(sql`select (select max(l.created_at) from activity_log l where l.company_id = ${m.companyId}
        and l.entity_id = ${m.issueId} and l.created_at > ${m.at}::timestamptz and ${gaveAnAgent})::text as given, greatest(${m.at}::timestamptz,
      (select max(l.created_at) from activity_log l where l.company_id = ${m.companyId} and l.entity_type = 'agent' and l.entity_id = ${m.agentId} and l.action = 'agent.resumed' and l.created_at > ${m.at}::timestamptz),
      (select max(h.released_at) from issue_tree_holds h where h.company_id = ${m.companyId} and h.mode = 'pause' and h.released_at > ${m.at}::timestamptz and h.root_issue_id in ${taskAndAbove(sql`${m.issueId}`)}),
      (select co.last_resumed_at from companies co where co.id = ${m.companyId}))::text as at`);
    m.gotAgent = Math.max(row?.given ? new Date(row.given).getTime() : 0, waiting.get(m.key)?.gotAgent ?? 0) || undefined;
    return Math.max(new Date(row?.at ?? m.at).getTime(), m.gotAgent ?? 0);
  }

  /** Saves the start for a card's answer. The look for an earlier one and the save are one step under the task's lock, as for a message:
   * of two servers one finds the other's start, whatever became of it. Ordinary admission takes it from there. */
  async function saveAnswerStart(m: Said, why: Why): Promise<boolean> {
    const { companyId, issueId } = m;
    return db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
      if (await askedBefore(tx, m)) return true;
      if (!await stillWaits(tx, m, true) || (await whyItWaits(tx, m, doubted.get(m.key)?.sign)).alive) return false;
      let saved = false;
      await deps.startForAnswer({ companyId, issueId, interactionId: m.id, ...(itemsOnly(m) ? { itemsAt: new Date(m.at).toISOString() } : {}) }, tx as unknown as Db, async (agentId, start) => {
        await notifyDeferredExecutionWork(tx, { companyId });
        saved = (await tx.insert(agentWakeupRequests).values({ companyId, agentId, source: start.source ?? "automation", triggerDetail: start.triggerDetail ?? "system", reason: start.reason, status: "deferred_issue_execution",
          requestedAt: new Date(m.at), requestedByActorType: start.requestedByActorType, requestedByActorId: start.requestedByActorId, idempotencyKey: start.idempotencyKey,
          payload: { ...start.payload, [ALARM_START]: true, executionWait: deferredWorkIntentWait("wake_lost", `${why.text} It's sent now.`), [DEFERRED_WAKE_CONTEXT_KEY]: start.contextSnapshot ?? {} },
        }).onConflictDoNothing().returning({ id: agentWakeupRequests.id })).length > 0;
      });
      return saved;
    });
  }

  /** Saves a chat's message as a start of its own once more, after one that failed: the chat's own line counts it as sent. Under the task's
   * lock and by the message's id, as for a card. It goes on in the same conversation, and ordinary admission takes it from there. */
  async function saveChatStart(m: Said, why: Why): Promise<boolean> {
    const { companyId, issueId, agentId } = m;
    return db.transaction(async tx => {
      const [chat] = await tx.select({ status: issues.status, agentId: issues.conversationAgentId }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
      if (!chat || chat.agentId !== agentId || ["done", "cancelled"].includes(chat.status)) return false;
      if (await askedBefore(tx, m)) return true;
      if (!await stillWaits(tx, m, true) || (await whyItWaits(tx, m, doubted.get(m.key)?.sign)).alive) return false;
      await notifyDeferredExecutionWork(tx, { companyId }, issueId);
      await tx.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution",
        requestedAt: new Date(m.at), requestedByActorType: "user", requestedByActorId: m.writer, idempotencyKey: `person-message:${m.id}`,
        payload: { issueId, commentId: m.id, [ALARM_START]: true, executionWait: deferredWorkIntentWait("wake_lost", `${why.text} It's sent now.`),
          [DEFERRED_WAKE_CONTEXT_KEY]: { issueId, taskId: issueId, taskKey: issueId, source: "issue.comment", wakeReason: "issue_commented", commentId: m.id, wakeCommentId: m.id, wakeCommentIds: [m.id] } } });
      return true;
    });
  }

  /**
   * Asks once more for the message's own start, through the way it normally takes. No message starts twice: a task's start is
   * saved under the task's lock and only if nothing brings the message any more, a chat's and a card's have the message's id as
   * their key. A start that already waits, or a live turn that has the message, is only looked at again. What came through a
   * connected chat goes back into that chat's own line, which checks who may start what. A start in line for the agent
   * who had the task before ends, and the one who has it now gets one of his own, in the writer's name.
   * On a cancelled task HQ starts nothing. HQ asks once: a start of its own that failed is not asked for again. True when a start
   * was saved, now or before.
   */
  async function ask(m: Said, why: Why): Promise<boolean> {
    const { companyId, issueId, agentId } = m;
    let saved = false;
    // Somebody has stopped the task's turn since, and its writer may have pressed, too: then HQ starts nothing and only tells.
    if ((m.issueStatus === "cancelled" && !m.chat) || m.unsure) return false;
    if (!why.alive && await askedBefore(db, m)) return true;
    if (!m.inbound && !m.chat) for (const runId of why.former ?? []) await deps.endFormerStart(runId);
    if (why.former && m.kind === "answer" && !m.chat) {
      // Only one start may stand under a card's key: the former holder's, which hasn't begun, makes room.
      await db.transaction(async tx => {
        await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
        await notifyDeferredWakesForIssue(tx, { companyId, issueId });
        const w = agentWakeupRequests, at = new Date();
        await tx.update(w).set({ status: "cancelled", finishedAt: at, updatedAt: at, error: "The task has another agent now." }).where(and(eq(w.companyId, companyId), eq(w.status, "deferred_issue_execution"),
          isNull(w.runId), sql`${w.agentId} <> ${agentId}::uuid`, sql`${w.payload}->>'issueId' = ${issueId}`, sql`${w.payload}->>'interactionId' = ${m.id}`));
      });
    }
    if (m.inbound) {
      await db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.chatInbound));
    } else if (!why.alive && m.chat && m.kind === "message") {
      const [issue] = await db.select().from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, companyId)));
      if (issue) await deliverConversationComments(db, issue, deps.wakeup);
      if (why.endedRunId) await releaseUncoveredSteeredWakes(db, { companyId, runId: why.endedRunId });
      // "Delivered" also means that the chat had nothing left to send, for example after a start that failed.
      saved = (await whyItWaits(db, m)).alive || (why.fallen === true && await saveChatStart(m, why));
    } else if (!why.alive && m.kind === "message") {
      saved = await saveUndeliveredUserComments(db, { companyId, issueId, agentId, commentIds: [m.id], requestedAt: new Date(m.at), reopenAgentClosedDone: true,
        allowedStatuses: ["backlog", "todo", "in_progress", "in_review", "blocked", "done"], idempotencyKey: `person-message:${m.id}`,
        executionWait: deferredWorkIntentWait("wake_lost", `${why.text} It's sent now.`),
        stillEligible: async tx => {
          return await stillWaits(tx, m, true) && !await askedBefore(tx, m) && !(await whyItWaits(tx, m, doubted.get(m.key)?.sign)).alive;
        } }) !== null;
    } else if (!why.alive && m.connection) {
      // Its start was refused: back to its line, once, as if it were new.
      const c = connectionIntentDeliveries, at = new Date();
      const publication = await db.transaction(async tx => {
        if (!await stillWaits(tx, m, true)) return null;
        const [row] = await tx.update(c).set({ deliveredAt: null, nextAttemptAt: at }).where(and(eq(c.interactionId, m.id), eq(c.companyId, companyId), isNotNull(c.deliveredAt),
          sql`not exists (select 1 from issue_thread_interactions x join agent_wakeup_requests w on w.company_id = x.company_id and w.idempotency_key = ${connectionStartKey(sql`x`)}
            where x.id = ${m.id}::uuid and w.status not in ('skipped', 'failed', 'cancelled'))`)).returning({ id: c.interactionId });
        return row ? (await persistActivity(tx, activity(m, PERSON_MESSAGE_ASKED_AGAIN, { at: at.toISOString(), reason: why.text }), { id: rowId("asked", m.key) })).publication : null;
      });
      if (publication) publishActivity(publication);
      saved = Boolean(publication);
    } else if (!why.alive && !m.question) {
      saved = await saveAnswerStart(m, why);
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
      if (m.question || m.connection) await notifyDeliveryWork(tx, m.question ? DELIVERY_QUEUES.question : DELIVERY_QUEUES.connection);
      await promoteDeferredWorkIntents(tx, { companyId, trigger: "reconciler_backstop", issueId });
    });
    if (why.alive && why.liveTurn) {
      const { reconsiderQueuedCommentSteering } = await import("../modules/wake-queue/index.js");
      void reconsiderQueuedCommentSteering(db, { companyId, issueId, agentId });
    }
    return saved;
  }

  /** Who hears of it: the nearest lead who can work, or the agent himself if he has none (a person's own main agent, for example). Nobody
   * there whom HQ would give a task: then the agent named for that. Null only if it's him who is asked for, and there's none. */
  async function hearerOf(tx: Pick<Db, "select">, m: Said, /** Rather the agent himself, if he can work; or only the one named for that. */ rather?: "himself" | "last"): Promise<{ id: string; as: "lead" | "himself" | "last" } | null> {
    const all = await tx.select({ id: agents.id, companyId: agents.companyId, name: agents.name, status: agents.status, reportsTo: agents.reportsTo }).from(agents).where(eq(agents.companyId, m.companyId));
    // By HQ's own rule, or it refuses the task: also nobody who has a manager above them that was let go.
    const works = (agent: (typeof all)[number] | undefined) => agent !== undefined && isAgentInvokable({ agent, agents: all }), himself = all.find(agent => agent.id === m.agentId);
    const last = () => { const id = lastHearers().find(id => id !== m.agentId && works(all.find(agent => agent.id === id))); return id ? { id, as: "last" as const } : null; };
    if (rather === "last") return last();
    if (rather === "himself" && works(himself)) return { id: m.agentId, as: "himself" };
    for (let id = m.leadId, up = 0; id && up < 8; up++) {
      const lead = all.find(agent => agent.id === id);
      if (!lead) break;
      if (works(lead)) return { id: lead.id, as: "lead" };
      id = lead.reportsTo;
    }
    return (himself && isAgentAssignableToWork({ agent: himself, agents: all }) ? null : last()) ?? { id: m.agentId, as: "himself" };
  }

  const activity = (m: Said, action: string, details: Record<string, unknown>) => ({ companyId: m.companyId, actorType: "system" as const, actorId: "person-message-alarm",
    action, entityType: "issue", entityId: m.issueId, agentId: m.agentId, details: { messageId: m.id, kind: m.kind, sentAt: new Date(m.at).toISOString(), ...details } });
  /** A step that tells nobody. Two servers that look at once write the same row. Of a message stopped meanwhile nothing is written. */
  async function write(m: Said, action: string, step: string, details: Record<string, unknown>) {
    const publication = await db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`person-message-alarm:${m.companyId}`}, 0))`);
      return await written(tx, rowId(step, m.key)) || (await readAgain(m))?.stopped ? null : (await persistActivity(tx, activity(m, action, details), { id: rowId(step, m.key) })).publication;
    });
    if (publication) publishActivity(publication);
  }
  const written = async (tx: Pick<Db, "select">, id: string) =>
    (await tx.select({ details: activityLog.details }).from(activityLog).where(eq(activityLog.id, id)))[0];
  const nameOf = async (tx: Pick<Db, "select">, userId: string | null) => (userId ? (await tx.select({ name: authUsers.name }).from(authUsers).where(eq(authUsers.id, userId)))[0]?.name : null) || "A person";
  const place = (m: Said) => m.identifier ? `[${m.identifier}](/${m.identifier.replace(/-\d+$/, "")}/issues/${m.identifier}${m.kind === "message" ? `#comment-${m.id}` : ""})` : "a chat";

  /**
   * Writes one step of the alarm down once and tells who has to hear it: one open task for each of them, and a comment on it for
   * each further message. An agent without a lead reads the number and the minutes, and nothing about the fault: the person can
   * read that task, and the reason stands in the row and in the server's log. Tells nobody if it isn't so any more.
   */
  async function tell(m: Said, step: "told" | "couldnt" | "last" | "broke", said: { why: string; did: string; details?: Record<string, unknown>; /** Only a line on this task, if it's still open: it starts nobody. */ onto?: string; /** In a chat only the agent himself can answer, so he hears it before his lead does. */ rather?: "himself" | "last" }, now: Date, still: (tx: Pick<Db, "execute" | "select">) => Promise<boolean> = tx => stillWaits(tx, m)) {
    const publications: ActivityPublication[] = [];
    const told = await db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`person-message-alarm:${m.companyId}`}, 0))`);
      if (await written(tx, rowId(step, m.key)) || !await still(tx)) return null;
      const unsure = (await readAgain(m))?.unsure ?? m.unsure;
      const hearer = await hearerOf(tx, m, said.rather === "himself" && unsure ? undefined : said.rather);
      if (!hearer) return null;
      const hearerId = hearer.id, own = hearer.as === "himself", last = hearer.as === "last", waitedMs = now.getTime() - new Date(m.at).getTime();
      const what = m.kind === "message" ? "message" : "answer";
      const line = own ? `The ${what} \`${m.id}\` on ${place(m)}, sent ${clock(m.at)}, has had no reply for ${Math.round(waitedMs / 60_000)} min.${unsure ? " **Somebody pressed Stop after it was sent, and it may have been its sender.** Don't do what it asks. Ask the sender in one sentence whether it still counts." : ""}`
        // Without a link into the chat, and with nothing of what stands there.
        : last ? `**${await nameOf(tx, m.writer)}** is waiting for an answer from **${m.agentName}**, since ${clock(m.at)}, ${m.chat ? "in their chat" : `on ${place(m)}`}.\n\n**What's wrong:** ${said.why}\n\n**What HQ did:** ${step === "last" ? said.did : `it can't give **${m.agentName}** a task, or anybody above: one of them was let go, or isn't approved yet.`} Nobody else is left to tell.`
        : `**${m.agentName}** and a person's ${what} from ${clock(m.at)} on ${place(m)}, ${Math.round(waitedMs / 1000)} seconds after it was sent.\n\n**What's wrong:** ${said.why}\n\n**What HQ did:** ${unsure ? "it started nothing. Somebody pressed Stop after it was sent, and the record doesn't say whether its sender did, too. Find out whether the message still counts." : said.did}`;
      const svc = issueService(tx as unknown as Db);
      let commentId: string | undefined;
      // Who answers in his own chat from here does it as the person's agent: HQ takes the chat from the person whom this task belongs to.
      const forPerson = own && m.chat && m.writer ? m.writer : null;
      let [task]: Array<{ id: string }> = await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, m.companyId), eq(issues.originKind, PERSON_MESSAGE_ALARM_ORIGIN_KIND),
        eq(issues.originId, hearerId), eq(issues.assigneeAgentId, hearerId), inArray(issues.status, ["todo", "in_progress"]), said.onto ? eq(issues.id, said.onto) : undefined,
        forPerson ? eq(issues.responsibleUserId, forPerson) : undefined)).orderBy(desc(issues.createdAt)).limit(1);
      const quiet = Boolean(said.onto && task);
      if (task) commentId = (await svc.addComment(task.id, line, {}, { authorType: "system" }, tx)).id;
      else task = await svc.create(m.companyId, { title: own ? "Answer a waiting message" : last ? `A person's message to ${m.agentName} has no answer` : `A person's message to ${m.agentName} waits`, status: "todo", priority: "high", assigneeAgentId: hearerId,
        originKind: PERSON_MESSAGE_ALARM_ORIGIN_KIND, originId: hearerId, allowDuplicate: true, ...(forPerson ? { responsibleUserId: forPerson, trustExplicitResponsibleUserId: true } : {}),
        description: `${line}\n\n${own ? `Read it there and answer it from this task, in the place where it was written${forPerson ? " (`send_chat_message`)" : ""}. Just answer, once: say nothing about a delay or its cause unless you're asked. If it has its reply by now, close this task.`
          : last ? `See to it that the person gets an answer: find out what holds ${m.agentName} up and get that going again. The answer comes from ${m.agentName}, in the place where the message was written. Please don't open the chat, and don't write to the person about it. HQ writes here when the answer is there; then close this task.`
          : `You get this because ${m.agentName} works for you. HQ writes here when the message has been received; then close this task. If it still waits, find out what holds ${m.agentName} up. Please don't write to the person about it.`}` }, tx);
      publications.push((await persistActivity(tx, activity(m, PERSON_MESSAGE_WAITING, { step, at: now.toISOString(), reason: said.why, waitedMs, ...said.details, toldAgentId: hearerId, toldIssueId: task.id, ...(commentId ? { toldCommentId: commentId } : {}) }),
        { id: rowId(step, m.key) })).publication);
      return { hearerId, task, commentId, waitedMs, quiet };
    });
    if (!told) return;
    for (const publication of publications) publishActivity(publication);
    logger.warn({ messageId: m.id, kind: m.kind, issueId: m.issueId, agentId: m.agentId, toldAgentId: told.hearerId, waitedMs: told.waitedMs, step, reason: said.why, ...said.details },
      "a person's message waits for an agent");
    if (told.quiet) return;
    await deps.wakeup(told.hearerId, { source: "assignment", triggerDetail: "system", reason: told.commentId ? "issue_commented" : "issue_assigned",
      requestedByActorType: "system", requestedByActorId: "person-message-alarm", payload: { issueId: told.task.id, mutation: "person_message_alarm", ...(told.commentId ? { commentId: told.commentId } : {}) },
      contextSnapshot: { issueId: told.task.id, taskId: told.task.id, source: "person_message_alarm", ...(told.commentId ? { commentId: told.commentId, wakeCommentId: told.commentId } : {}) },
    }).catch(err => logger.warn({ err, issueId: told.task.id }, "the task about a waiting message is saved; its start is left to recovery"));
  }

  const ring = (m: Said, why: Why, asked: { askedAgain: boolean; askedAt?: string; startedAgain?: boolean }, now: Date, himself = false) => tell(m, "told", { why: why.text, details: asked, ...(himself ? { rather: "himself" as const } : {}),
    did: m.issueStatus === "cancelled" && !m.chat ? "it started nothing, because the task is cancelled. If the message still counts, restore the task."
      : asked.startedAgain ? "it had started the message once more by itself. No turn has read it since."
      : asked.askedAgain ? "it asked for the message's start once more." : m.inbound ? "it asked the connected chat's own line to bring the message once more."
      : why.alive ? "it had what already brings the message looked at again. It started nothing twice." : "it couldn't start it: no start was saved." }, now);

  /** The agent himself was told of a chat's message, and hasn't answered. His lead hears it at once if his start for that has failed, too,
   * otherwise five minutes later. Returns when that is, or null if there's nobody above him to tell. */
  async function tellLead(m: Said, why: Why, told: Record<string, unknown>, now: Date): Promise<number | null> {
    if ((await hearerOf(db, m))?.id === m.agentId) return null;
    const r = heartbeatRuns, taskId = String(told.toldIssueId), [last] = await db.select({ status: r.status, after: sql<boolean>`${r.finishedAt} >= (select l.created_at from activity_log l where l.id = ${rowId("told", m.key)}::uuid)` }).from(r)
      .where(and(eq(r.companyId, m.companyId), sql`(${r.issueId} = ${taskId}::uuid or ${r.contextSnapshot}->>'issueId' = ${taskId})`)).orderBy(desc(r.createdAt), desc(r.id)).limit(1);
    const fell = last?.after === true && ["failed", "timed_out", "interrupted"].includes(last.status), due = Date.parse(String(told.at)) + PERSON_MESSAGE_TELL_MS;
    if (!fell && due > now.getTime()) return due;
    await tell(m, "couldnt", { why: why.text, did: `${told.startedAgain ? "it started the message once more by itself, and then it" : "it"} told **${m.agentName}** to answer it from a task of his own. ${fell ? "But his start for that failed, too." : "But there's no answer five minutes later."}` }, now);
    return now.getTime() + LATER_LOOK_MS;
  }

  /** An agent without a lead was told of it twice, and five minutes later there's still no answer: the one named for that hears it, once.
   * Returns when that is, or null if there's nobody to tell, or he has heard it. */
  async function tellLast(m: Said, why: Why, told: Record<string, unknown>, again: Record<string, unknown>, now: Date): Promise<number | null> {
    if (!await hearerOf(db, m, "last")) return null;
    const due = Date.parse(String(again.at)) + PERSON_MESSAGE_TELL_MS;
    if (due > now.getTime()) return due;
    const ids = [...new Set([told.toldIssueId, again.toldIssueId].map(String))], tasks = await db.select({ id: issues.id, identifier: issues.identifier, status: issues.status }).from(issues).where(and(eq(issues.companyId, m.companyId), inArray(issues.id, ids)));
    const said = ids.flatMap(id => tasks.filter(task => task.id === id)).map(task => `${task.identifier ? `[${task.identifier}](/${task.identifier.replace(/-\d+$/, "")}/issues/${task.identifier})` : "a task"} (${["done", "cancelled"].includes(task.status) ? "closed without an answer" : "still open"})`);
    await tell(m, "last", { why: why.text, rather: "last", did: `it told **${m.agentName}** twice, on ${said.join(" and ")}. Five minutes after the second time there's no answer.` }, now);
    return null;
  }

  /** A minute after the ring there is still no turn at work or planned: a start that's held or failed again. HQ has no way left and says so. */
  const couldNot = (m: Said, why: Why, now: Date, onto?: string) => tell(m, "couldnt", { why: why.text, onto, did: "it couldn't start it. A minute after it had asked, no turn is at work or planned." }, now);

  /**
   * A turn had read the message and then broke off: no turn since has ended well, and none is at work or planned. It only rings.
   * The turn may have done half the work, and a next try of HQ's own is a planned run. The broken turn's
   * own comment is no reply; in a chat the same rule decides that as for what the chat still owes.
   */
  async function brokeOff(m: Said, now: Date): Promise<{ dueAt: number | null } | null> {
    if (m.live || m.endedWell || m.stopped || !m.endedAt) return null;
    if (m.chat && m.kind === "message" && !(await unansweredHandedInputs(db, m.companyId, m.issueId, [m.id])).length) return null;
    // A pause ends one day, and then nobody has heard of it yet.
    if (await paused(m)) return { dueAt: null };
    // A next try is planned within moments of the end, or of the end of a pause.
    const dueAt = Math.max(new Date(m.endedAt).getTime(), await waitingSince(m)) + PERSON_MESSAGE_ALARM_MS;
    if (dueAt > now.getTime()) return { dueAt };
    if (await closedByWriter(m)) return null;
    await tell(m, "broke", { why: "A turn had read it, but broke off without an answer. No other turn is at work or planned.", details: { brokeOff: true },
      did: "it started nothing, because that turn may already have done part of the work." }, now,
      async () => { const at = await readAgain(m); return Boolean(at?.heardAt) && !at!.live && !at!.endedWell && !at!.stopped; });
    return null;
  }

  /** Writes down, once, how long the message took, also on the lead's open task. That comment starts nobody. `answeredAt`: no turn of the
   * chat had it, and the agent has answered it there from the alarm's task. */
  async function settle(m: Said, rang: Record<string, unknown> | null, answeredAt?: Date) {
    const receivedAt = answeredAt ?? new Date(m.heardAt!), tookMs = receivedAt.getTime() - new Date(m.at).getTime();
    const publication = await db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`person-message-alarm:${m.companyId}`}, 0))`);
      if (await written(tx, rowId("received", m.key))) return null;
      const toldIssueId = typeof rang?.toldIssueId === "string" ? rang.toldIssueId : null;
      const [open] = toldIssueId ? await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, toldIssueId), inArray(issues.status, ["todo", "in_progress"]))) : [];
      if (open) await issueService(tx as unknown as Db).addComment(open.id, `**${m.agentName}** ${answeredAt ? `has answered the message on ${place(m)}` : `received the message on ${place(m)} after ${Math.round(tookMs / 1000)} seconds`}.`, {}, { authorType: "system" }, tx);
      return (await persistActivity(tx, activity(m, PERSON_MESSAGE_RECEIVED, { receivedAt: receivedAt.toISOString(), tookMs }), { id: rowId("received", m.key) })).publication;
    });
    if (publication) publishActivity(publication);
  }

  /** What a look has to read: the messages that wait, the new ones, and what the look back still has to read. */
  async function* toLookAt(now: Date): AsyncGenerator<Said[]> {
    // Of the tasks without an agent it only asks whether they have one by now: there can be many, for weeks.
    const nobodys = [...new Set([...waiting.values()].filter(m => m.nobody).map(m => m.issueId))];
    const given = new Set(!nobodys.length ? [] : (await db.select({ id: issues.id }).from(issues).where(and(inArray(issues.id, nobodys), isNotNull(issues.assigneeAgentId)))).map(row => row.id));
    const ids = [...new Set([...waiting.values()].filter(m => !m.nobody || given.has(m.issueId)).map(m => m.id))];
    if (ids.length) yield (await question(on => readPersonMessages(on, { ids }))).filter(m => waiting.has(m.key));
    yield await question(on => readPersonMessages(on, { from: from ?? new Date(now.getTime() - OVERLAP_MS) }));
    yield* lookBack(now);
  }

  /** The last day, an hour at a time and the newest first, and before that what lies on tasks that were paused or had no agent: what no
   * turn has received, or only one that broke off. What it can't read in time, or at all, stays on its list for the next look, and the
   * log says so. */
  async function* lookBack(now: Date): AsyncGenerator<Said[]> {
    if (back?.length === 0) return;
    if (!back) {
      const day = now.getTime() - LOOKBACK_MS;
      back = Array.from({ length: LOOKBACK_MS / SLICE_MS }, (_, hour) => ({ from: new Date(now.getTime() - (hour + 1) * SLICE_MS), ...(hour ? { until: new Date(now.getTime() - hour * SLICE_MS) } : {}) }));
      back.push({ from: new Date(now.getTime() - HELD_LOOKBACK_MS), until: new Date(day), held: true });
    }
    const end = performance.now() + limitMs, parts = back.length;
    let failed: unknown;
    while (back.length) {
      const part: LookBack = back[0]!, left = Math.ceil(end - performance.now());
      if (left <= 0) break;
      let read: Said[];
      try {
        read = await question(on => on.transaction(async tx => {
          await tx.execute(sql`select set_config('statement_timeout', ${String(left)}, true)`);
          const issueIds = part.held ? await tasksHeldSince(tx, part.until!) : undefined;
          if (issueIds && !issueIds.length) return [];
          const all = await readPersonMessages(tx, { from: part.from, until: part.until, issueIds });
          return part.held ? all.filter(m => !m.heardAt || !m.endedWell) : all;
        }));
      } catch (err) { failed = err; break; }
      yield read;
      back.shift();
    }
    if (back.length) logger.warn({ err: failed, parts, left: back.map(part => ({ from: part.from.toISOString(), until: part.until?.toISOString() })) },
      "the look back for people's waiting messages was cut off; the next look goes on with the parts that are left");
    else logger.info({ parts }, "the look back for people's waiting messages is done");
  }

  /** One look. Returns when the next one is due, or null when no message waits; `held` counts those behind a pause and those
   * whose turn is still at work: the end of either wakes the alarm. */
  async function look(now = new Date()): Promise<{ nextAt: number | null; held: number }> {
    if (!dedicatedDbConnectionStats(db)) return lookOn(now);
    return withDedicatedDbConnection(db, async on => { reader = on; try { return await lookOn(now); } finally { reader = null; } });
  }
  async function lookOn(now: Date): Promise<{ nextAt: number | null; held: number }> {
    let nextAt: number | null = null, held = 0;
    const seen = new Set<string>();
    for await (const batch of toLookAt(now)) {
      const said = batch.filter(m => !done.has(doneKey(m)) && !seen.has(m.key));
      const marks = new Map(!said.length ? [] : (await db.select({ id: activityLog.id, details: activityLog.details }).from(activityLog)
        .where(inArray(activityLog.id, said.flatMap(m => ["acted", "asked", "told", "couldnt", "last", "broke", "received"].map(step => rowId(step, m.key)))))).map(row => [row.id, row.details ?? {}] as const));
      for (const m of said) {
        seen.add(m.key);
        const before = waiting.get(m.key);
        if (before?.nobody && m.agentId) before.gotAgent = now.getTime();
        // One message that fails must not keep HQ from all the others: it stays in view, and the next look tries it again.
        const next = await lookAt(m, step => marks.get(rowId(step, m.key)), now).then(looked => { failed.delete(m.key); return looked; }, (err: unknown) => {
          // A database error names the values of its question first, and they differ each time.
          const why = String(((err as Error)?.cause as Error)?.message ?? (err as Error)?.message ?? err);
          if (failed.get(m.key) !== why) logger.warn({ err, messageId: m.id, kind: m.kind, issueId: m.issueId, agentId: m.agentId }, "the alarm couldn't look after a person's waiting message; it goes on with the others and tries this one again");
          failed.set(m.key, why);
          return { at: now.getTime() + (now.getTime() - new Date(m.at).getTime() > OFTEN_FOR_MS ? LATER_LOOK_MS : LOOK_MS), held: false };
        });
        if (next === "done") { waiting.delete(m.key); done.set(doneKey(m), new Date(m.at).getTime()); for (const kept of [tried, confirmed, doubted, failed]) kept.delete(m.key); continue; }
        waiting.set(m.key, { id: m.id, issueId: m.issueId, at: new Date(m.at).getTime(), nobody: !m.agentId, gotAgent: before?.gotAgent });
        if (next.held) held++;
        if (next.at !== null) nextAt = Math.min(nextAt ?? Infinity, next.at);
      }
    }
    // One that waited and owes no turn now: it's deleted, or its task is closed. That can change, so it's read along for a day, without a look of its own.
    for (const [key, m] of [...waiting]) if (!seen.has(key) && !m.nobody && m.at < now.getTime() - LOOKBACK_MS) { waiting.delete(key); for (const kept of [tried, confirmed, doubted, failed]) kept.delete(key); }
    from = new Date(now.getTime() - OVERLAP_MS);
    // The look back was cut off.
    if (back?.length) nextAt = Math.min(nextAt ?? Infinity, now.getTime() + LOOK_MS);
    for (const [key, at] of done) if (at < from.getTime() - OVERLAP_MS) done.delete(key);
    return { nextAt, held };
  }

  /** One message: "done" when nothing more is due for it, otherwise when to look again (null: only when something wakes the alarm). */
  async function lookAt(read: Said, mark: (step: string) => Record<string, unknown> | undefined, now: Date): Promise<"done" | { at: number | null; held?: boolean }> {
    const m = await confirm(read), dayAgo = now.getTime() - LOOKBACK_MS;
    if (!m) return "done";
    const at = new Date(m.at).getTime(), soon = now.getTime() + (now.getTime() - at > OFTEN_FOR_MS ? LATER_LOOK_MS : LOOK_MS);
    if (m.heardAt || m.stopped) {
      if (m.heardAt && mark("acted") && !mark("received")) await settle(m, mark("broke") ?? mark("last") ?? mark("couldnt") ?? mark("told") ?? null);
      const broken = m.heardAt && m.agentId && !mark("broke") ? await brokeOff(m, now) : null;
      if (broken) return { at: broken.dueAt, held: broken.dueAt === null };
      // It stays in view without a look of its own: with a changed text it's a new request.
      if (!m.heardAt && at >= dayAgo) return { at: null };
      return m.heardAt && !m.stopped && m.live && at >= dayAgo ? { at: now.getTime() + AT_WORK_LOOK_MS, held: true } : "done";
    }
    // Nobody has the task yet. It stays in view, and the task's next agent wakes this (services/issues.ts).
    if (!m.agentId) return { at: null };
    if (at + PERSON_MESSAGE_ALARM_MS > now.getTime()) return { at: Math.min(at + PERSON_MESSAGE_ALARM_MS, soon) };
    if (await paused(m)) return { at: null, held: true };
    if (await closedByWriter(m)) return "done";
    const since = await waitingSince(m), due = since + PERSON_MESSAGE_ALARM_MS;
    if (since < dayAgo) return "done";
    if (due > now.getTime()) return { at: Math.min(due, soon) };
    if (await answeredInChat(db, m)) {
      if (mark("acted") && !mark("received")) await settle(m, mark("last") ?? mark("couldnt") ?? mark("told") ?? null, now);
      return "done";
    }
    const sign = () => doubted.get(m.key)?.sign;
    m.minuteFive = since + PERSON_MESSAGE_TELL_MS;
    /** In a chat a word to the agent makes him answer beside whatever still comes. So nobody hears of it before minute ten while a start is
     * on its way or HQ's own next try is listed. Otherwise the message is started again first, once. */
    const patient = m.chat && m.kind === "message" && !m.inbound;
    let why = await whyItWaits(db, m, sign(), now);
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
      why = await whyItWaits(db, m, sign(), now);
      acted = { step: "acted", at: stamp, reason: found.text, waitedMs: now.getTime() - at, askedAgain, ...(askedAgain && found.fallen ? { afterFall: true } : {}), ...(askedAgain ? { askedAt: await askedBefore(db, m) ?? stamp } : {}) };
      await write(m, PERSON_MESSAGE_WAITING, "acted", acted);
    // HQ asks once for each agent who has the task: a start saved for the one before doesn't bring it to this one.
    } else if (!why.alive && tried.get(m.key) !== why.text && !await askedBefore(db, m)) {
      if (await again()) await write(m, PERSON_MESSAGE_ASKED_AGAIN, "asked", asked = { at: stamp, reason: found.text, ...(found.fallen ? { afterFall: true } : {}) });
      why = await whyItWaits(db, m, sign(), now);
    }
    const askedAt = asked?.at ?? acted.askedAt;
    const second = patient && (asked ?? acted).afterFall === true && Boolean(askedAt);
    const tellAt = since + (patient || why.begun ? PERSON_MESSAGE_TELL_BEGUN_MS : PERSON_MESSAGE_TELL_MS);
    let leadAt: number | null = null;
    // These minutes count from the message too, not from when HQ first saw it: after a restart it may have waited longer already.
    if (!told && ((found.fell && !second) || why.fell || !why.alive || tellAt <= now.getTime()))
      await ring(m, { ...why, text: found.text }, { askedAgain: Boolean(askedAt), ...(askedAt ? { askedAt: String(askedAt) } : {}), ...(second ? { startedAgain: true } : {}) }, now, patient && m.pause !== "hq" && !m.unsure);
    else if (told && patient && told.toldAgentId === m.agentId && !mark("couldnt") && (leadAt = await tellLead(m, why, told, now)) !== null) { /* His lead has heard it, or hears it then. */ }
    // A start that's saved and may begin any moment is no failure.
    else if (told && !cancelled && !m.live && (why.fell || !why.alive) && !mark("couldnt") && now.getTime() - Math.max(Date.parse(String(told.at)), askedAt ? Date.parse(String(askedAt)) : 0) >= PERSON_MESSAGE_ALARM_MS)
      await couldNot(m, why, now, patient ? String(told.toldIssueId) : undefined);
    const twice = mark("couldnt");
    const lastAt = told && twice?.toldAgentId === m.agentId && !mark("last") && !cancelled ? await tellLast(m, why, told, twice, now) : null;
    // Nothing more comes for it while the task stays cancelled.
    if (cancelled && !why.alive) return "done";
    // The minute in which somebody has to be told isn't slept through.
    return { at: Math.min(soon, !told && tellAt > now.getTime() ? tellAt : soon, leadAt ?? soon, lastAt ?? soon) };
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
  /** The end of a pause or a turn that came while a look was running: it may have read that message just before. */
  let looking = false, missed = false;
  const unsubscribe: Array<() => void> = [];
  const worker = coordinator.register(DELIVERY_QUEUES.personMessages, {
    retryMs: LOOK_MS, coalesceMs: 250, pausePassiveMaintenance: true,
    run: async () => {
      if (!canRun()) return;
      looking = true; missed = false;
      try { ({ nextAt, held } = await alarm.look()); } finally { looking = false; }
      if (missed && held) worker.wake();
    },
    hasPending: async () => false,
    nextRunAt: () => nextAt,
    onStop: () => { for (const stop of unsubscribe.splice(0)) stop(); },
  });
  // The second and third also tell that a turn has ended.
  for (const queue of [DELIVERY_QUEUES.agentLifecycle, DELIVERY_QUEUES.deferredExecutionReceipts, DELIVERY_QUEUES.queuedRunDispatch]) {
    unsubscribe.push(subscribeDeliveryWork(db, queue, () => { if (looking) missed = true; else if (held) worker.wake(); }));
  }
  return worker;
}
