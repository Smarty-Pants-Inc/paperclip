// Fork: which messages and card answers of people no turn has received yet. This file only reads (person-message-alarm.ts acts).
import { eq, sql, type SQL } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { currentConversationCommentCondition } from "./agent-conversations.js";
import { directHumanCommentCondition } from "./issue-participation.js";
import { readRunCancellation, recordedUserStop, userStopBoundaryAt } from "./run-cancellation.js";
import { QUEUED_MESSAGE_DISCARD_REASON } from "../modules/wake-queue/index.js";
import { PROVIDER_INPUT_NOT_SENT_CODES } from "./provider-input-redaction.js";
import { TASK_HISTORY_READ_EVENT } from "./queued-comment-delivery.js";
import { STOPPED_IN_CHAT_AT, STOPPED_IN_CHAT_BY } from "./chat-channels/inbound/stop.js";
import { effectivePersonStopPresses } from "./native-runtime/native-person-stop-delivery.js";
import { INTERACTION_RESPONSE_READ_EVENT } from "./queued-interaction-response.js";

export type Said = { kind: "message" | "answer"; id: string;
  /** What the alarm keeps its record under: the id, and for a card that is answered item by item each answer by itself. */ key: string; companyId: string; issueId: string; at: string; writer: string | null; identifier: string | null; issueStatus: string;
  chat: boolean; /** Empty while the task has no agent. */ agentId: string; /** Set by the alarm: when the task got an agent, if it had none before. */ gotAgent?: number; /** Set by the alarm: minute five after the message. */ minuteFive?: number; agentName: string; leadId: string | null; adapterType: string; runtimeConfig: unknown;
  /** Who holds the agent, the project or the company: somebody has paused it, or HQ itself holds it (a budget, an unfinished setup). */
  pause: "somebody" | "hq" | null; ownQueue: boolean; question: boolean; /** An answer to a card that asks for a connection. HQ hands it on by itself (connection-intent-delivery.ts). */ connection: boolean; /** From Slack or another connected chat, which has a line of its own. */ inbound: boolean;
  /** The turn that received it. `entered`: the message was put into that turn while it ran, so its end has to confirm it (steeredInputSign). */
  heardAt: string | null; heardRunId: string | null; heardOver: boolean; entered: boolean;
  /** When its text was last written: a text changed after a Stop is a new request. */ saidAt: string;
  /** Its writer has stopped the task's turn since, in whatever way (stoppedByWriter). */ stopped: boolean;
  /** Somebody has stopped a turn of the task since, and the record names one person only: its writer may have pressed, too. */ unsure: boolean;
  /** What came of the task's turns since: one is at work or planned, one ended well, and when the last ended. */
  live: boolean; endedWell: boolean; endedAt: string | null };

const kindOf = (event: SQL) => sql`coalesce(${event}.payload#>>'{prpEvent,payload,kind}', '')`;
const said = (step: SQL) => sql`${kindOf(step)} in ('agentMessage', 'reasoning', 'plan')`;
/** When the model took its first step in run `r` after this place in its log: it said or thought something, or began to use a tool.
 * What a tool that is already at work puts out, its late end and a count are no steps of the model. */
const stepAfter = (seq: SQL, more: SQL = sql`true`) => sql`(select step.created_at from heartbeat_run_events step where step.run_id = r.id and step.seq > ${seq}
  and (step.event_type = 'tool.execution.started' or (step.event_type = 'item.started' and ${kindOf(sql`step`)} not in ('userMessage', 'steering_acknowledgement', 'usage'))
    or (step.event_type in ('item.delta', 'item.completed') and ${said(sql`step`)})) and ${more} order by step.seq limit 1)`;
/** The same, but not the rest of something the model was already saying at that place. */
const newStepAfter = (seq: SQL) => stepAfter(seq, sql`(step.event_type in ('item.started', 'tool.execution.started') or step.payload#>>'{prpEvent,itemId}' <> all(array(
  select begun.payload#>>'{prpEvent,itemId}' from heartbeat_run_events begun where begun.run_id = r.id and begun.seq <= ${seq} and ${said(sql`begun`)} and begun.payload#>>'{prpEvent,itemId}' is not null)))`);
const named = (id: SQL) => sql`en.run_id = r.id and en.event_type = 'item.started' and ${kindOf(sql`en`)} = 'userMessage'
  and en.payload#>>'{prpEvent,itemId}' like '%:input:' || ${id}`;
const lists = (value: SQL) => sql`coalesce(jsonb_typeof(${value}) = 'array' and ${value} ? m.id::text, false)`;
const holds = (path: "paperclipWake" | "executionContinuation") => sql`coalesce(jsonb_path_exists(r.context_snapshot,
  ${sql.raw(`'$.${path}.messages[*] ? (@.id == $id)'`)}, jsonb_build_object('id', m.id::text)), false)`;

/** Whether run `r` began with the message: it's in what the run was started for, or in what its first turn took along. */
const beganWith = sql`((r.started_at >= date_trunc('milliseconds', m.at) and (r.context_snapshot->>'wakeCommentId' = m.id::text
    or r.context_snapshot->>'interactionId' = m.id::text or ${lists(sql`r.context_snapshot->'wakeCommentIds'`)} or ${lists(sql`r.context_snapshot->'interactionIds'`)} or ${lists(sql`r.context_snapshot->'stopHeldAnswerIds'`)}
    or ${holds("paperclipWake")}
    or (${holds("executionContinuation")} and (jsonb_typeof(r.runner_profile_json->'nativeDeliveredContinuationMessages') is distinct from 'object'
      or r.runner_profile_json->'nativeDeliveredContinuationMessages' ? m.id::text or coalesce(r.runner_profile_json->'nativeBootstrapDeliveredContinuationMessages' ? m.id::text, false)))
    or (m.kind = 'answer' and exists (select 1 from agent_wakeup_requests w where w.company_id = m.company_id and w.payload->>'issueId' = m.issue_id::text
      and w.payload->>'interactionId' = m.id::text and w.run_id = r.id))))
  or (r.context_snapshot#>>'{firstTurnQueuedInput,runId}' = r.id::text and ${lists(sql`r.context_snapshot#>'{firstTurnQueuedInput,commentIds}'`)}))`;

/** When the turn read the message by itself, with its look at the task or at the card. */
const lookedAt = sql`(select seen.created_at from heartbeat_run_events seen where seen.run_id = r.id and seen.created_at >= date_trunc('milliseconds', m.at)
    and ((seen.event_type = ${TASK_HISTORY_READ_EVENT} and seen.payload->'comments' ? m.id::text)
      or (seen.event_type = ${INTERACTION_RESPONSE_READ_EVENT} and seen.payload->>'interactionId' = m.id::text)) order by seen.seq limit 1)`;

const acked = sql`r.result_json->'queuedSteeringAcknowledgements'->(m.id::text)`, ackedAt = sql`coalesce((${acked}->>'afterEventSeq')::bigint, 0)`;
const ofAckedTurn = (e: SQL) => sql`${e}.run_id = r.id and ${e}.payload#>>'{prpEvent,turnId}' = ${acked}->>'turnId'`;
const inputOfAckedTurn = (e: SQL) => sql`${ofAckedTurn(e)} and ${e}.event_type = 'item.started' and ${kindOf(e)} = 'userMessage'`;
/**
 * When a turn read a message that it had accepted, by a driver that doesn't name its inputs. Codex shows each input it takes in, in
 * order and without a name: the first is the turn's own, and each acceptance has the next one (as unreadSteeredMessageIds counts
 * them). There a step after that input counts. One that shows no inputs at all has only the acceptance; there a new step after it counts.
 */
const readUnnamed = sql`case when exists (select 1 from heartbeat_run_events en where ${inputOfAckedTurn(sql`en`)})
  then (select ${stepAfter(sql`en.seq`)} from heartbeat_run_events en where ${inputOfAckedTurn(sql`en`)} order by en.seq
    offset (select count(*) from heartbeat_run_events a where ${ofAckedTurn(sql`a`)} and a.event_type = 'item.completed' and ${kindOf(sql`a`)} = 'steering_acknowledgement' and a.seq <= ${ackedAt}) limit 1)
  else ${newStepAfter(ackedAt)} end`;

/**
 * When run `r` received the message, or null. "Accepted" isn't "received": a turn that began with it must have made a model step,
 * and for one handed into a running turn the log must show its own `<turn>:input:<message>` and a step after that.
 */
const receivedAt = sql`coalesce(
  case when ${beganWith} then case when r.runtime_mode = 'native' then ${stepAfter(sql`-1`)}
    else coalesce(r.last_output_at, case when r.status = 'succeeded' then r.finished_at end) end end,
  (select ${stepAfter(sql`en.seq`)} from heartbeat_run_events en where en.created_at >= date_trunc('milliseconds', m.at) and ${named(sql`m.id::text`)} order by en.seq limit 1),
  case when ${acked}->>'status' = 'acknowledged' and not exists (select 1 from heartbeat_run_events en where ${named(sql`'%'`)}) then ${readUnnamed} end,
  (select ${newStepAfter(sql`coalesce((select max(b.seq) from heartbeat_run_events b where b.run_id = r.id and b.created_at < d.acknowledged_at), 0)`)} from issue_question_response_deliveries d
    where m.kind = 'answer' and (m.policy = 'none' or d.held_at is not null) and d.status = 'delivered' and d.interaction_id = m.id and d.target_run_id = r.id and d.delivery_mode = 'steered' limit 1),
  ${lookedAt})`;

/** The task's runs that can have received the message, by one of the two columns that name it; each probe has its own index (see
 * taskRuns in ownership-invariant-report.ts). The second leaves out what the first has. */
const bindings = [sql`r.native_issue_id = m.issue_id`, sql`r.context_snapshot->>'issueId' = m.issue_id::text and r.native_issue_id is distinct from m.issue_id`];
const runsSince = (what: SQL, binding: SQL) => sql`select ${what} from heartbeat_runs r where r.company_id = m.company_id and ${binding}
  and r.created_at > m.at - interval '7 days' and (r.finished_at is null or r.finished_at >= m.at)`;
const eachBinding = (part: (binding: SQL) => SQL) => sql.join(bindings.map(binding => sql`(${part(binding)})`), sql` union all `);

/** The comment was written while its task was open, and nobody closed the task since. The task's first recorded change of status after
 * the comment names the status it had until then; a change by which the comment itself reopened the task counts as open. */
const changesAfter = sql`activity_log moved where moved.company_id = m.company_id and moved.entity_type = 'issue'
  and moved.entity_id = m.issue_id::text and moved.action = 'issue.updated' and moved.created_at >= m.created_at`;
const wasForWork = sql`(coalesce((select case when moved.details->>'reopened' = 'true' then 'todo'
      else coalesce(moved.details#>>'{_previous,status}', moved.details->>'previousStatus') end
    from ${changesAfter} and (moved.details#>>'{_previous,status}' is not null or moved.details->>'previousStatus' is not null)
    order by moved.created_at limit 1), 'todo') in ('backlog', 'todo', 'in_progress', 'blocked', 'in_review')
  and not exists (select 1 from ${changesAfter} and coalesce(moved.details->>'toStatus', moved.details->>'status') in ('done', 'cancelled')))`;

/** The key of the start that brings the answer to a connection card, as connection-intent-delivery.ts saves it. */
export const connectionStartKey = (x: SQL) => sql`'connection-intent:' || ${x}.id || ':' || ${x}.status`;

/** What a company's own service account writes or answers is no person's word (as in queued-run-line.ts). Without a user it still can be one. */
const notByService = (user: SQL) => sql`not coalesce(${user} = any(co.service_account_user_ids), false)`;

type StoppedRun = Pick<typeof heartbeatRuns.$inferSelect, "id" | "status" | "error" | "resultJson"> & { finishedAt: string | null; began: boolean };
/** What a Stop writes on its run, and what tells it from a person's other cancels. What it means is read in stoppedByWriter only. */
const stopMarks = ["personStop", "personStopHeld", "personStopPresses", "personStopAttempts", "cancellation", "retirementRetryStop", "cancelledByActorType", "cancelledByUserId", STOPPED_IN_CHAT_BY, STOPPED_IN_CHAT_AT];
const noStop = ["operatorInterrupted", "interruptionSource", "queuedCommentInterruptQueueId", "terminalizationStopConfirmed", "reassignmentStopRequested", "reassignmentStopConfirmed", "issueMutationStopId",
  "cancelledByIssueStatus", "cancelledInteractionId", "withdrawnInteractionId"], pauseMarks = ["pauseTurnStop", "treeHoldTurnStop", "pauseStop"];
const markedRun = sql`r.id, r.status, r.error, r.finished_at as "finishedAt", r.started_at is not null as began, (select jsonb_object_agg(mark.key, mark.value) from jsonb_each(r.result_json) mark
  where mark.key = any(${sql.param([...stopMarks, ...noStop, ...pauseMarks])}::text[])) as "resultJson"`;
const isMarked = sql`r.result_json ?| ${sql.param(stopMarks)}::text[]`;
/** The task's stopped runs since the message, and its last run from before it: a second press can come after a run has ended. */
const stoppedRuns = sql.join(bindings.flatMap(binding => [sql`(${runsSince(markedRun, binding)} and ${isMarked})`,
  sql`(select * from (select ${markedRun} from heartbeat_runs r where r.company_id = m.company_id and ${binding} and r.created_at > m.at - interval '7 days' and r.finished_at < m.at
    order by r.created_at desc limit 1) before where "resultJson" is not null)`]), sql` union all `);

type Press = { userId?: string | null; pressedAt?: string };
/** A typed /stop on the message's own start, before that had a run: it stands on the start. */
const typedStops = sql`select jsonb_agg(jsonb_build_object('userId', w.payload->>${STOPPED_IN_CHAT_BY}::text, 'pressedAt', coalesce(w.payload->>${STOPPED_IN_CHAT_AT}::text, w.finished_at::text))) as presses from agent_wakeup_requests w
  where w.company_id = m.company_id and w.payload->>'issueId' = m.issue_id::text and w.status = 'cancelled' and w.payload ? ${STOPPED_IN_CHAT_BY}::text
    and (m.id::text in (w.payload->>'commentId', w.payload->>'wakeCommentId', w.payload->>'interactionId') or coalesce(w.payload#>'{_paperclipWakeContext,wakeCommentIds}' ? m.id::text, false))`;

/** Compares two hours to the microsecond: the database writes six digits, and a Date keeps three. */
const micros = (at: string) => Date.parse(at) * 1000 + Number((/\.(\d+)/.exec(at)?.[1] ?? "").padEnd(6, "0").slice(3, 6));
/**
 * Whether the message's writer has pressed Stop on one of these runs after it, in whatever way: on a turn, on a run or a start, through
 * Slack, with "stop" typed in a chat. No Stop is a cancel by which the work goes on: a message that interrupts, a change of the task, a
 * cancelled question, a pause. A message that a Stop gave back to its writer stays his, also when the run no longer knows his own press
 * between two others'. A text changed after the Stop is a new request (as in HQ's `takenBackByStop`). Which cancels these are is the list of HQ's `stoppedByPerson`; the hour comes from run-cancellation.ts.
 */
function stoppedByWriter(m: Pick<Said, "id" | "writer" | "saidAt">, runs: StoppedRun[], typedOnStart: Press[]): { stopped: boolean; unsure: boolean } {
  let unsure = false;
  const after = (presses: Press[]) => presses.some(press => press.pressedAt && (!m.writer || !press.userId || press.userId === m.writer) && micros(press.pressedAt) >= micros(m.saidAt));
  if (after(typedOnStart)) return { stopped: true, unsure };
  const stopped = runs.some(row => {
    const marks = row.resultJson ?? {}, run = { ...row, finishedAt: row.finishedAt ? new Date(row.finishedAt) : null };
    if (pauseMarks.some(mark => marks[mark])) return false;
    const stop = marks.personStop as { userId?: string | null; requestedAt?: string; lastPressedAt?: string; lastUserId?: string | null; pending?: unknown; returned?: unknown; returnedSentAt?: Record<string, string>; byUser?: Record<string, string> } | undefined;
    // Given back, and not changed since: by its hour then, or by its writer's own presses. Somebody else's later press says nothing about his change.
    if (stop && Array.isArray(stop.returned) && stop.returned.includes(m.id)) {
      const sentAt = stop.returnedSentAt?.[m.id];
      if ((sentAt && Date.parse(sentAt) >= Date.parse(m.saidAt)) || after([{ userId: stop.userId, pressedAt: stop.requestedAt }, ...Object.entries(stop.byUser ?? {}).map(([userId, pressedAt]) => ({ userId, pressedAt }))])) return true;
    }
    // An empty `pending`: that press found no turn, and the mark only holds what it gave back.
    const presses: Press[] = Array.isArray(stop?.pending) && !stop.pending.length ? [] : [...effectivePersonStopPresses(run)];
    if (stop?.lastPressedAt) presses.push({ userId: stop.lastUserId === undefined ? stop.userId : stop.lastUserId, pressedAt: stop.lastPressedAt });
    const recorded = recordedUserStop(run), cancellation = readRunCancellation(marks), reason = cancellation?.reason ?? run.error ?? "";
    const typed = marks[STOPPED_IN_CHAT_BY] as string | undefined, otherWork = noStop.some(mark => marks[mark] != null) || reason.startsWith("Cancelled by a user's subtree");
    // The last press can be somebody else's: then the boundary is his, and the first one keeps its own hour.
    if (recorded && !otherWork) presses.push({ userId: recorded.initiator.id, pressedAt: stop?.lastPressedAt ? recorded.recordedAt : userStopBoundaryAt(run)?.toISOString() });
    if (typed && !otherWork) presses.push({ userId: typed, pressedAt: (marks[STOPPED_IN_CHAT_AT] as string | undefined) ?? cancellation?.recordedAt ?? run.finishedAt?.toISOString() });
    else if (!recorded && run.status === "cancelled" && !otherWork && (["user", "board"].includes(String(marks.cancelledByActorType)) || reason.startsWith("Stopped from ")))
      presses.push({ userId: marks.cancelledByUserId as string | undefined, pressedAt: cancellation?.recordedAt ?? run.finishedAt?.toISOString() });
    const retry = marks.retirementRetryStop as { userId?: string | null; requestedAt?: string } | undefined;
    if (retry) presses.push({ userId: retry.userId, pressedAt: retry.requestedAt });
    // HQ's list names everybody who pressed. Without it a turn that was at work can have been stopped by more people than the record says.
    // A start that never began is cancelled in one step, by the one who is named.
    const listed = Boolean(stop?.byUser) || Array.isArray(marks.personStopPresses);
    if (row.began && !listed && presses.some(press => press.pressedAt && micros(press.pressedAt) >= micros(m.saidAt))) unsure = true;
    return after(presses);
  });
  return { stopped, unsure: unsure && !stopped };
}

/** A pause that a person or an agent has set. A budget, an unfinished setup and what HQ holds by itself is none. */
const bySomebody = (reason: SQL) => sql`coalesce(${reason}, 'manual') not in ('budget', 'system', 'setup')`;

/** Which messages and answers to read: those of a time, on certain tasks if named, or certain ones by their ids. */
export type Wanted = { from: Date; until?: Date; issueIds?: readonly string[] } | { ids: readonly string[]; /** Turns whose end didn't confirm that they had read it. */ notBy?: readonly string[] };

const uuids = (ids: readonly string[]) => sql`any(${sql.param([...ids])}::uuid[])`;
/** Whether `at` is in the time asked for. There is no limit on how many: what is left out here is never heard of. */
const within = (what: Wanted, at: SQL, id: SQL, issueId: SQL) => "ids" in what ? sql`${id} = ${uuids(what.ids)}`
  : sql`(${at} >= ${what.from.toISOString()}::timestamptz${what.until ? sql` and ${at} < ${what.until.toISOString()}::timestamptz` : sql``}${what.issueIds ? sql` and ${issueId} = ${uuids(what.issueIds)}` : sql``})`;
/** The same for a card, through the index on the millisecond it was closed. */
const closedWithin = (what: Wanted) => "ids" in what ? sql`x.id = ${uuids(what.ids)}`
  : sql`(date_trunc('milliseconds', x.resolved_at, 'UTC') >= date_trunc('milliseconds', ${what.from.toISOString()}::timestamptz, 'UTC') and ${within(what, sql`x.resolved_at`, sql`x.id`, sql`x.issue_id`)})`;

/** The tasks above `issueId` and itself: a pause on any of them holds it (getActivePauseHoldGate). */
export const taskAndAbove = (issueId: SQL) => sql`(with recursive up(id, path) as (select ${issueId}::uuid, array[${issueId}::uuid] union all
  select parent.parent_id, up.path || parent.parent_id from up join issues parent on parent.id = up.id where parent.parent_id is not null and cardinality(up.path) < 100 and not parent.parent_id = any(up.path)) select id from up)`;

/** SQL: this change (`activity_log l`) gave the task an agent, and it had none before. */
export const gaveAnAgent = sql`l.entity_type = 'issue' and l.action = 'issue.updated' and l.details->'_previous' ? 'assigneeAgentId'
  and l.details#>>'{_previous,assigneeAgentId}' is null and l.details->>'assigneeAgentId' is not null`;

/** The open tasks where a message can wait for longer than a day: those without an agent, or that got one a while ago, and those that are
 * paused, or were until then: by the agent, by the company, or by a pause on the task or one above it. */
export async function tasksHeldSince(db: Pick<Db, "execute">, since: Date): Promise<string[]> {
  const from = sql`${since.toISOString()}::timestamptz`;
  return [...await db.execute<{ id: string }>(sql`with recursive under(id) as (
      select h.root_issue_id from issue_tree_holds h where h.mode = 'pause' and (h.status = 'active' or h.released_at >= ${from})
      union select child.id from issues child join under on child.parent_id = under.id),
    resumed as (select distinct l.entity_id from companies co join activity_log l on l.company_id = co.id and l.created_at >= ${from} where l.entity_type = 'agent' and l.action = 'agent.resumed'),
    given as (select distinct l.entity_id from companies co join activity_log l on l.company_id = co.id and l.created_at >= ${from} where ${gaveAnAgent})
    select i.id::text as id from issues i join companies co on co.id = i.company_id left join agents a on a.id = i.assignee_agent_id
    where co.status <> 'archived' and ((a.id is null and i.hidden_at is null and i.status not in ('done', 'cancelled')) or i.id::text in (select entity_id from given) or co.status = 'paused' or co.last_resumed_at >= ${from} or a.status = 'paused' or a.id::text in (select entity_id from resumed) or i.id in (select id from under))`)].map(row => row.id);
}

/** People's messages and answers for which an agent's turn is due, with the time a turn received each. */
export async function readPersonMessages(db: Pick<Db, "execute">, what: Wanted): Promise<Said[]> {
  const notBy = "ids" in what ? what.notBy ?? [] : [];
  const rows = [...await db.execute<Omit<Said, "stopped" | "unsure"> & { stops: StoppedRun[] | null; typed: Press[] | null }>(sql`with m as materialized (
      select 'message' as kind, issue_comments.id::text as key, issue_comments.id, issue_comments.company_id, issue_comments.issue_id, issue_comments.created_at as at, greatest(issue_comments.created_at, issue_comments.updated_at) as said_at, issue_comments.created_at, issue_comments.author_user_id as writer,
        issue_comments.chat_delivery_intent as intent, null::text as policy, false as question, false as connection, not own.direct as inbound
      from companies co join issue_comments on issue_comments.company_id = co.id and ${within(what, sql`issue_comments.created_at`, sql`issue_comments.id`, sql`issue_comments.issue_id`)}
        cross join lateral (select case when issue_comments.author_user_id is not null then ${directHumanCommentCondition()} else false end as direct) own
      where co.status <> 'archived' and issue_comments.deleted_at is null and issue_comments.author_agent_id is null and issue_comments.created_by_run_id is null
        and issue_comments.origin = 'comment' and issue_comments.conversation_session_generation is null and btrim(issue_comments.body) <> '/new' and ${notByService(sql`issue_comments.author_user_id`)}
        -- Or it came through Slack or another chat and was meant for the agent. What GitHub sends is mostly not a person's.
        and (own.direct or exists (select 1 from chat_actions inbound join chat_endpoints e on e.id = inbound.endpoint_id and e.provider <> 'github'
            where inbound.company_id = issue_comments.company_id and inbound.kind = 'inbound_wakeup'
              and inbound.payload->>'issueId' = issue_comments.issue_id::text and inbound.payload->>'commentId' = issue_comments.id::text))
        and ${currentConversationCommentCondition()}
      union all
      select 'answer', x.id::text, x.id, x.company_id, x.issue_id, x.resolved_at, x.resolved_at, x.resolved_at, x.resolved_by_user_id, null, x.continuation_policy, x.kind = 'ask_user_questions', x.kind = 'connection_intent', false
      from companies co join issue_thread_interactions x on x.company_id = co.id and x.status <> 'pending' and x.resolved_at is not null and ${closedWithin(what)}
      where co.status <> 'archived' and x.resolved_by_user_id is not null and x.resolved_by_agent_id is null and x.resolved_by_run_id is null and ${notByService(sql`x.resolved_by_user_id`)}
        -- HQ has told whoever answered that this starts nobody, and why. It goes along with their next message.
        and not exists (select 1 from issue_comments c where c.company_id = x.company_id and c.issue_id = x.issue_id and c.client_request_id = 'answer-started-nobody:' || x.id)
        -- A tool's approval first runs the tool, and a question nobody waits for has no delivery: neither owes a turn now. Of an answer
        -- that HQ may not send to the provider, or that belongs to a conversation ended with /new, the person has been told already. One
        -- that a person's Stop holds goes with that person's next step (question-response-delivery.ts).
        and case when x.kind = 'ask_user_questions' then x.status = 'answered' and exists (select 1 from issue_question_response_deliveries d where d.interaction_id = x.id
            and d.status <> 'held' and not (d.status = 'failed' and coalesce(d.last_error_code, '') = any(${sql.param([...PROVIDER_INPUT_NOT_SENT_CODES, "conversation_session_reset"])}::text[])))
          -- Of these HQ itself starts nobody for an agent's setup, for the agent who had the task before, and where it has closed the delivery without a start.
          when x.kind = 'connection_intent' then x.status in ('accepted', 'rejected') and x.payload->>'agentSetup' is distinct from 'true'
            and x.payload->>'requestingAgentId' = (select t.assignee_agent_id::text from issues t where t.id = x.issue_id)
            and exists (select 1 from connection_intent_deliveries d where d.interaction_id = x.id and (d.delivered_at is null or exists (select 1 from agent_wakeup_requests w
              where w.company_id = x.company_id and w.idempotency_key = ${connectionStartKey(sql`x`)} and w.error is distinct from ${QUEUED_MESSAGE_DISCARD_REASON})))
          else x.kind in ('request_confirmation', 'request_checkbox_confirmation', 'suggest_tasks', 'request_decision_view')
            and x.status in ('accepted', 'rejected', 'answered') and x.payload->'toolAction' is null
            and (x.continuation_policy = 'wake_assignee' or (x.continuation_policy = 'wake_assignee_on_accept' and x.status <> 'rejected')
              or (x.status = 'rejected' and x.kind = 'request_confirmation' and x.payload#>>'{target,type}' = 'issue_document' and x.payload#>>'{target,key}' = 'plan')) end
      union all
      -- A card that is answered item by item stays open until the last one, and each time the agent is due a turn.
      select 'answer', x.id::text || ':' || (extract(epoch from v.at) * 1000)::bigint, x.id, x.company_id, x.issue_id, v.at, v.at, v.at, v.writer, null, x.continuation_policy, false, false, false
      from companies co join issue_thread_interactions x on x.company_id = co.id and x.kind = 'request_item_verdicts' and x.continuation_policy in ('wake_assignee', 'wake_assignee_on_accept')
          and (${"ids" in what ? closedWithin(what) : sql`(x.status = 'pending' or (x.status <> 'pending' and x.resolved_at is not null and ${closedWithin({ ...what, until: undefined })}))`})
        cross join lateral (select (item->>'resolvedAt')::timestamptz as at, max(item->>'resolvedByUserId') as writer
          from jsonb_array_elements(case when jsonb_typeof(x.result->'items') = 'array' then x.result->'items' else '[]'::jsonb end) item
          where item ? 'resolvedByUserId' and not item ? 'resolvedByAgentId' and not item ? 'resolvedByRunId' and item->>'resolvedAt' is not null and ${notByService(sql`item->>'resolvedByUserId'`)} group by 1) v
      where co.status <> 'archived' and (x.status = 'answered' or (x.status = 'pending' and x.continuation_policy = 'wake_assignee')) and ${within(what, sql`v.at`, sql`x.id`, sql`x.issue_id`)}
    )
    select m.kind, m.key, m.id::text as id, m.company_id::text as "companyId", m.issue_id::text as "issueId", m.at::text as at, m.said_at::text as "saidAt", m.writer, m.question, m.connection, m.inbound,
      i.identifier, i.status as "issueStatus", i.conversation_agent_id is not null as chat, coalesce(a.id::text, '') as "agentId", a.name as "agentName", a.reports_to::text as "leadId",
      a.adapter_type as "adapterType", a.runtime_config as "runtimeConfig",
      case when (co.status = 'paused' and ${bySomebody(sql`co.pause_reason`)}) or (p.paused_at is not null and ${bySomebody(sql`p.pause_reason`)})
          or (a.status = 'paused' and (a.lifecycle_holds ? 'manual' or a.lifecycle_holds ? 'company_paused' or (${bySomebody(sql`a.pause_reason`)}
            and not (a.pause_reason is null and a.lifecycle_state in ('preparing', 'verifying', 'resuming'))))) then 'somebody'
        when co.status = 'paused' or p.paused_at is not null or a.status = 'paused' then 'hq' end as pause,
      coalesce(m.intent->>'mode' = 'queue' and m.intent->>'state' = 'pending' and exists (select 1 from heartbeat_runs own where own.id::text = m.intent->>'runId'
        and own.status in ('queued', 'running', 'scheduled_retry')), false) as "ownQueue",
      heard.at::text as "heardAt", heard.id::text as "heardRunId", coalesce(how.over, false) as "heardOver", coalesce(how.entered, false) as entered, stop.runs as stops, typed.presses as typed, coalesce(since.live, false) as live, coalesce(since.well, false) as "endedWell", since.ended_at::text as "endedAt"
    from m join issues i on i.id = m.issue_id and i.company_id = m.company_id left join agents a on a.id = i.assignee_agent_id join companies co on co.id = m.company_id
      left join projects p on p.id = i.project_id
      -- Oldest first, and no further than the first run that received it: a busy task has hundreds of later ones.
      left join lateral (select t.at, t.id from (${eachBinding(binding => sql`select heard.at, heard.id from (${runsSince(sql`r.id, r.created_at, ${receivedAt} as at`, binding)}${notBy.length ? sql` and r.id <> all(${sql.param([...notBy])}::uuid[])` : sql``} order by r.created_at offset 0) heard
          where heard.at is not null limit 1`)}) t order by t.at limit 1) heard on true
      left join lateral (select r.finished_at is not null as over, not coalesce(${beganWith} or ${lookedAt} is not null, false)
        and exists (select 1 from heartbeat_run_events en where ${named(sql`m.id::text`)}) as entered from heartbeat_runs r where r.id = heard.id) how on true
      left join lateral (select bool_or(t.status in ('queued', 'running', 'scheduled_retry')) as live,
          bool_or(t.status = 'succeeded' and (t.id = heard.id or t.started_at >= m.at)) as well, max(t.finished_at) as ended_at
        from (${eachBinding(binding => runsSince(sql`r.id, r.status, r.started_at, r.finished_at`, binding))}) t) since on true
      left join lateral (select jsonb_agg(to_jsonb(t)) as runs from (${stoppedRuns}) t) stop on true
      left join lateral (${typedStops}) typed on true
    -- Finished before its turn, too. A message on a task that was cancelled already is a note, and the page says so.
    where i.conversation_agent_id is not null or (i.hidden_at is null and (i.status in ('backlog', 'todo', 'in_progress', 'done') or (i.status = 'cancelled' and m.at < i.cancelled_at)
      or (i.status in ('blocked', 'in_review') and ${wasForWork})))
    order by m.at, m.id`)];
  return rows.map(({ stops, typed, ...m }) => ({ ...m, ...stoppedByWriter(m, stops ?? [], typed ?? []) }));
}


export type SteeredInputSign = "read" | "not_read" | "not_known";

/**
 * Whether the model really got a message that was put into a turn, once that turn is over: the query of the org's test lead (32 of 35
 * right, three times "not known", never wrong). Only for a driver that names its inputs. It reads the run's whole log: ask it once.
 */
export async function steeredInputSign(db: Pick<Db, "select">, runId: string, messageId: string): Promise<SteeredInputSign> {
  const [run] = await db.select({ sign: sql<SteeredInputSign>`(with e as materialized (
      select seq, event_type, payload#>>'{prpEvent,turnId}' as t, payload#>>'{prpEvent,itemId}' as i, payload#>>'{prpEvent,payload,kind}' as k,
        (payload#>>'{prpEvent,payload,usage,runDelta,requests}')::bigint as n
      from heartbeat_run_events where run_id = ${runId}::uuid and source_event_id is not null
        and event_type in ('item.started', 'item.completed', 'run.result.accepted')
    ), m as (select t, seq from e where event_type = 'item.started' and k = 'userMessage' and i = t || ':input:' || ${messageId}::text)
    select case when not exists (select from m) then 'not_read'
      when heartbeat_runs.status <> 'succeeded' then 'not_known'
      when exists (select from m join e s using (t) join e f using (t) where s.event_type = 'item.completed' and s.k = 'usage' and s.seq > m.seq
        and s.n > coalesce((select max(e.n) from e where e.t = m.t and e.seq < m.seq and e.k = 'usage'), 0)
        and f.event_type = 'run.result.accepted' and f.seq > s.seq) then 'read'
      else 'not_known' end)` }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
  return run?.sign ?? "not_known";
}
