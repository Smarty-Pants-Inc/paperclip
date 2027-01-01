import { and, eq, gt, inArray, isNull, max, or, sql } from "drizzle-orm";
import {
  activityLog,
  agents,
  agentWakeupRequests,
  companyMemberships,
  heartbeatRuns,
  issueComments,
  issues,
  personStopReceipts,
  principalPermissionGrants,
  userCompanyPreferences,
  type Db,
} from "@paperclipai/db";
import { isAgentStatusInvokable } from "@paperclipai/shared";
import { forbidden, HttpError } from "../errors.js";
import { logActivity } from "./activity-log.js";
import { memberIssueReadSqlCondition, primaryAgentOwners } from "./authorization.js";
import { standingPersonBlock } from "./native-runtime/person-block.fork.js";
import { activeNonViewerPrimaryAgentPreference } from "./owner-primary-agent-answers.js";
import { evaluatePersonMessageOrigin } from "./person-message-origin.js";
import { personEverSetSwitch } from "./primary-agent.js";
import { readRunCancellation, subtreeHoldCancellationReason } from "./run-cancellation.js";
import { liveExecutionOwnerCondition, newestAttemptFirst, taskAttemptCondition } from "./task-retry-eligibility.js";
import { resolveCoreTrustPreset } from "./trust-preset-resolver.js";
import { personPressedRetryReceiptSql, type AgentTaskRetryPresser } from "./task-retry-presser.js";

/**
 * A person's own main agent presses Retry for that person (the owner pass), and an agent that is nobody's main agent
 * presses by a `tasks:retry` grant. Which one decides is a fact of now: on anyone's current main agent in the company
 * (any preference row that names it, whatever the membership's state) only the owner pass decides; on any other agent
 * only a grant decides. One exception, so that nobody loses Retry before they could use the switch: a grant that a person
 * saved for their own main agent goes on counting, as a grant, until that person sets the switch for the first time, on
 * or off (retryGrantCounts).
 *
 * The owner pass, all of which must hold (each refusal has its own code):
 * 1. the actor: an agent with a standard credential, by its own running run's token (an API key only names a run, and a run
 *    that was stopped or paused does not count in the moment it goes on), not low trust, with no outside authorizer;
 * 2. whose run: the run's one responsible person P, not by the company's default;
 * 3. the binding: the agent is P's current main agent here, and P is an active member with a role other than viewer
 *    (the company access gate can be report-only, so the pass reads this itself, and under the lock for share);
 * 4. P's own switch is on in this company, and P confirmed its wider meaning once (a switch turned on under the
 *    earlier label keeps that label's meaning only);
 * 5. the agent's own read and change of the task (the route);
 * 6. P himself could press it now: the route's read and change, run for P as a member of the company (a stored instance
 *    admin role does not count, before a delayed dispatch too);
 * 7. a plain Retry: a key and an observed run, no model choice and no optional mode;
 * 8. the cap (the count row);
 * 9. not a person's own chat with an agent (a task from a connected chat, Slack or GitHub, is a task like any other);
 * 10. the task answers to P, P can open it by P's own access (no instance reach), the attempt is the exact eligible one,
 *     and its agent is no other person's main agent;
 * 11. not a scheduled retry;
 * 12. not work that a person stopped or set to Blocked, whoever that was, unless P's own newer message started the
 *     pressing turn.
 * Conditions 3, 4 and 10 to 12 are read again under the task's lock when the Retry is admitted, and the switch basis is
 * read again before a delayed dispatch (delegatedRetryStillHolds). The route never makes P its caller.
 *
 * A grant is asked one thing of condition 12's kind (grantRetryHeldByPerson): what a person stopped or set to Blocked stays so
 * until a person, whoever that is, has done something on the task afterwards.
 */

export type OwnerAgentRetryCode =
  | "delegation_not_enabled"
  | "delegation_not_confirmed"
  | "retry_run_not_running"
  | "retry_run_low_trust"
  | "retry_run_outside_authorizer"
  | "retry_run_not_for_person"
  | "retry_run_person_by_default"
  | "retry_not_persons_main_agent"
  | "retry_person_viewer_or_inactive"
  | "retry_plain_only"
  | "retry_scheduled_not_delegable"
  | "task_answers_to_another_person"
  | "task_owner_not_shown"
  | "retry_person_cannot_open_task"
  | "retry_attempt_not_eligible"
  | "retry_stopped_by_person"
  | "retry_blocked_by_person"
  | "retry_target_is_another_persons_agent"
  | "retry_grant_on_main_agent";

const MESSAGES: Record<OwnerAgentRetryCode, string> = {
  delegation_not_enabled:
    "This person has not turned on their switch in this company, so their main agent cannot press Retry for them. Leave the Retry and say why on the task.",
  delegation_not_confirmed:
    'This person\'s switch was turned on under its earlier meaning (cards and approvals only). Their main agent presses Retry for them only after they confirm the wider meaning. Only the person can confirm it: signed in, on their main agent\'s page, under "My Smarty acts with my authority here". Leave the Retry and say why on the task.',
  retry_run_not_running:
    "An agent presses Retry for a person only from its own running run that nobody has stopped or paused, with that run's own token. An agent API key does not count.",
  retry_run_low_trust: "A low-trust run cannot press Retry for a person.",
  retry_run_outside_authorizer: "This run acts for an outside authorizer, so it cannot press Retry for a person.",
  retry_run_not_for_person: "This run is not responsible to a person, so it cannot press Retry for one.",
  retry_run_person_by_default:
    "This run's person came from the company's default, not from the person, so it cannot press Retry for them.",
  retry_not_persons_main_agent: "This agent is not the current main agent of the run's person, so it cannot press Retry for them.",
  retry_person_viewer_or_inactive:
    "This person is a viewer here, or no longer an active member, so their main agent cannot press Retry for them. Leave the Retry and say why on the task.",
  retry_plain_only: "An agent presses only a plain Retry: no model choice and no optional mode. Leave the Retry and say why on the task.",
  retry_scheduled_not_delegable:
    "This run is a scheduled retry. A person's switch doesn't let their main agent bring it forward. Leave the Retry and say why on the task.",
  task_answers_to_another_person: "This task answers to another person. Leave the Retry and say why on the task.",
  task_owner_not_shown:
    "This task does not show that it answers to the person: it is not their own chat, and it does not name them as its responsible member. An assignment alone does not count. Leave the Retry and say why on the task.",
  retry_person_cannot_open_task:
    "The person cannot open this task themselves now, so their main agent cannot press Retry on it for them. Leave the Retry and say why on the task.",
  retry_attempt_not_eligible: "The stopped run is not this person's own eligible attempt. Leave the Retry and say why on the task.",
  retry_stopped_by_person:
    "A person stopped this work. An agent presses Retry on it only in a turn that the person it presses for started with a new message of their own, sent after that Stop. Leave the Retry and say why on the task.",
  retry_blocked_by_person:
    "A person set this task to Blocked. An agent presses Retry on it only in a turn that the person it presses for started with a new message of their own, sent after that. Leave the Retry and say why on the task.",
  retry_target_is_another_persons_agent: "The agent that would run again is another person's main agent. Leave the Retry and say why on the task.",
  retry_grant_on_main_agent:
    "This agent is a person's main agent, so that person's own switch decides, and its Retry grant does not count now.",
};

export function ownerAgentRetryRefusal(code: OwnerAgentRetryCode, details: Record<string, unknown> = {}) {
  return forbidden(MESSAGES[code], { code, ...details });
}

/** What an agent reads whose press by a grant meets a person's Stop or Blocked. */
const GRANT_HELD_MESSAGE = "A person stopped this. Only a person can start it again.";

export function grantRetryRefusal(code: GrantRetryHold) {
  return forbidden(GRANT_HELD_MESSAGE, { code });
}

export function refusalCode(error: unknown): string | null {
  if (!(error instanceof HttpError)) return null;
  const details = error.details as Record<string, unknown> | undefined;
  return typeof details?.code === "string" ? details.code : null;
}

/** Whether any person's preference row names this agent as their main agent here, in any membership state. */
export async function isAnyonesMainAgent(db: Db, companyId: string, agentId: string) {
  const [row] = await db.select({ userId: userCompanyPreferences.userId }).from(userCompanyPreferences)
    .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.primaryAgentId, agentId))).limit(1);
  return Boolean(row);
}

/**
 * Whether a `tasks:retry` grant that `grantorUserId` saved for this agent counts now: the agent is nobody's main agent, or
 * it is the grantor's own, no other person's row names it too, and the grantor never set their switch, on or off. From
 * the first setting on only the switch decides. Under a lock the rows are held for share, so a setting waits or is seen.
 */
export async function retryGrantCounts(db: Db, input: { companyId: string; agentId: string; grantorUserId: string }, lock = false) {
  const query = db.select({ userId: userCompanyPreferences.userId, enabled: userCompanyPreferences.primaryAgentAnswersEnabled })
    .from(userCompanyPreferences).where(and(eq(userCompanyPreferences.companyId, input.companyId),
      eq(userCompanyPreferences.primaryAgentId, input.agentId)));
  const owners = lock ? await query.for("share") : await query;
  if (owners.some(owner => owner.userId !== input.grantorUserId || owner.enabled)) return false;
  return owners.length === 0 || !await personEverSetSwitch(db, input.companyId, input.grantorUserId);
}

/** Whether a preference row of anyone but `userId` names this agent, in any membership state. */
async function isAnotherPersonsMainAgent(db: Db, companyId: string, agentId: string, userId: string) {
  const [row] = await db.select({ userId: userCompanyPreferences.userId }).from(userCompanyPreferences)
    .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.primaryAgentId, agentId),
      sql`${userCompanyPreferences.userId} <> ${userId}`)).limit(1);
  return Boolean(row);
}

/** Condition 4: P's switch is on and P confirmed, signed in, its wider meaning once. A switch turned on under the earlier
 * label keeps that label's meaning only (cards and approvals); it does not let the agent press Retry. */
async function switchState(db: Db, companyId: string, userId: string, lock = false) {
  const query = db.select({ enabled: userCompanyPreferences.primaryAgentAnswersEnabled,
    confirmedAt: userCompanyPreferences.primaryAgentAuthorityConfirmedAt }).from(userCompanyPreferences)
    .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, userId)));
  const [row] = lock ? await query.for("share") : await query;
  return row?.enabled !== true ? "off" as const : row.confirmedAt ? "on" as const : "unconfirmed" as const;
}
async function switchOn(db: Db, companyId: string, userId: string, lock = false) {
  const state = await switchState(db, companyId, userId, lock);
  if (state === "off") throw ownerAgentRetryRefusal("delegation_not_enabled", { forUserId: userId });
  if (state === "unconfirmed") throw ownerAgentRetryRefusal("delegation_not_confirmed", { forUserId: userId });
  return true;
}

/** Condition 3's membership: P is an active member with a role other than viewer, while the binding holds (held for
 * share under a lock, with the binding). The company access gate can be report-only, so the pass decides it itself. */
async function activeNonViewer(db: Db, companyId: string, userId: string, agentId: string, lock = false) {
  if (!await activeNonViewerPrimaryAgentPreference(db, { companyId, userId, agentId, lock }))
    throw ownerAgentRetryRefusal("retry_person_viewer_or_inactive", { forUserId: userId });
}

export type OwnerAgentRetryActor = {
  /** How the server authenticated the request: only `agent_jwt`, the run's own token, proves the run. */
  source: string | null | undefined;
  agentId: string; companyId: string; runId?: string | null; keyScope?: { kind?: string } | null;
  onBehalfOfUserId?: string | null; authorizingUserId?: string | null;
};

/** Conditions 1 to 4, at the door: the actor, whose run, the binding and the switch. Returns P. */
export async function ownerAgentRetryPerson(db: Db, actor: OwnerAgentRetryActor): Promise<{ forUserId: string; runId: string }> {
  const runId = actor.runId?.trim();
  // An API key names a run in a header, so it is answered as a key with no run.
  if (!runId || actor.source !== "agent_jwt") throw ownerAgentRetryRefusal("retry_run_not_running");
  if (actor.authorizingUserId) throw ownerAgentRetryRefusal("retry_run_outside_authorizer");
  const [run] = await db.select({ status: heartbeatRuns.status, responsibleUserId: heartbeatRuns.responsibleUserId,
    contextSnapshot: heartbeatRuns.contextSnapshot,
    // A run goes on for a moment after a Stop or a Pause, until its turn is interrupted (the same marks as origin_ended). A Stop
    // that found no turn takes its mark away again and leaves the run going: then its receipt or its recorded press is left.
    stopped: sql<boolean>`(coalesce(${heartbeatRuns.resultJson} ?| array['personStop', 'personStopHeld', 'pauseTurnStop', 'pauseStop', 'treeHoldTurnStop',
      'personStopPresses'], false) or exists (select 1 from ${personStopReceipts} where ${personStopReceipts.runId} = ${heartbeatRuns.id}))`,
  }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, actor.companyId), eq(heartbeatRuns.agentId, actor.agentId)))
    .limit(1);
  if (!run || run.status !== "running" || run.stopped) throw ownerAgentRetryRefusal("retry_run_not_running");
  const [agent] = await db.select({ status: agents.status, companyId: agents.companyId, permissions: agents.permissions })
    .from(agents).where(and(eq(agents.id, actor.agentId), eq(agents.companyId, actor.companyId))).limit(1);
  if (!agent || !isAgentStatusInvokable(agent.status)) throw ownerAgentRetryRefusal("retry_run_not_running");
  const context = (run.contextSnapshot ?? {}) as Record<string, unknown>;
  const policy = context.executionPolicy && typeof context.executionPolicy === "object" && !Array.isArray(context.executionPolicy)
    ? context.executionPolicy as Record<string, unknown> : {};
  const trust = resolveCoreTrustPreset({ companyId: actor.companyId, agent, project: null, issue: null,
    run: Object.keys(policy).length > 0 ? { companyId: actor.companyId, executionPolicy: policy } : null });
  if (trust.kind !== "standard") throw ownerAgentRetryRefusal("retry_run_low_trust");
  const forUserId = run.responsibleUserId;
  if (!forUserId || (actor.onBehalfOfUserId && actor.onBehalfOfUserId !== forUserId))
    throw ownerAgentRetryRefusal("retry_run_not_for_person");
  if (context.executionIdentityCause === "company_default") throw ownerAgentRetryRefusal("retry_run_person_by_default");
  const owners = await primaryAgentOwners(db, actor.companyId, actor.agentId);
  if (!owners.some(owner => owner.userId === forUserId)) throw ownerAgentRetryRefusal("retry_not_persons_main_agent");
  await activeNonViewer(db, actor.companyId, forUserId, actor.agentId);
  await switchOn(db, actor.companyId, forUserId);
  return { forUserId, runId };
}

/**
 * "Answers to P": the task names P as its responsible member, or it is P's own chat, and no column names another person,
 * the person assignee included. An assignment to P alone is no reason, and neither is the instigator, a project's
 * decision owner or the company's default. It is read on the task as it stands now: how P came to be its responsible
 * member, and who was taken off it before, is not asked. Whether P can open the task is a check of its own.
 */
export async function taskAnswersTo(db: Db, input: { companyId: string; issueId: string; userId: string }) {
  const [row] = await db.select({
    conversationAgentId: issues.conversationAgentId, conversationUserId: issues.conversationUserId,
    assigneeUserId: issues.assigneeUserId, responsibleUserId: issues.responsibleUserId,
  }).from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).limit(1);
  if (!row) return { ok: false as const, code: "task_owner_not_shown" as const };
  const named = [row.conversationUserId, row.assigneeUserId, row.responsibleUserId].filter((id): id is string => Boolean(id));
  if (named.some(id => id !== input.userId)) return { ok: false as const, code: "task_answers_to_another_person" as const };
  const ownChat = row.conversationAgentId !== null && row.conversationUserId === input.userId;
  return ownChat || row.responsibleUserId === input.userId
    ? { ok: true as const } : { ok: false as const, code: "task_owner_not_shown" as const };
}

/** P can open the task now, by P's own access: the agent may read more than P, and P's instance reach is not counted.
 * A task can name P as its responsible member while it is in a place that P cannot open. */
async function personCanOpenTask(db: Db, input: { companyId: string; issueId: string; userId: string }) {
  const [row] = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, input.companyId),
    eq(issues.id, input.issueId), memberIssueReadSqlCondition(sql`${input.userId}`))).limit(1);
  return Boolean(row);
}

/** The attempt Retry itself selects for this task (the same order admission uses). */
export async function latestTaskAttempt(db: Db, issue: { id: string; companyId: string }, observedRunId: string | null) {
  const [latest] = await db.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId, status: heartbeatRuns.status,
    responsibleUserId: heartbeatRuns.responsibleUserId, contextSnapshot: heartbeatRuns.contextSnapshot })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, issue.companyId),
      or(eq(heartbeatRuns.issueId, issue.id), eq(heartbeatRuns.nativeIssueId, issue.id),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issue.id}`), taskAttemptCondition()))
    .orderBy(...(observedRunId ? [sql`case when ${heartbeatRuns.id}::text = ${observedRunId}
      and ${liveExecutionOwnerCondition(issue.companyId, issue.id)} then 0 else 1 end`] : []),
      ...newestAttemptFirst()).limit(1);
  return latest ?? null;
}

const record = (value: unknown) => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/**
 * When a person last stopped this attempt (their press, not the end of the run), or null when nobody did. Which person it was
 * doesn't matter, and neither does what the Stop still found: a press that came too late says the same. A Pause is no Stop:
 * while it holds, Retry is refused anyway, and when it is lifted the product goes on by itself. A Stop without a readable time
 * counts from the run's end, and without that from no time that a message could be newer than.
 */
async function personStoppedAttemptAt(db: Db, run: { id: string; companyId: string }): Promise<number | null> {
  const [row] = await db.select({ finishedAt: heartbeatRuns.finishedAt,
    marks: sql<Record<string, unknown>>`jsonb_strip_nulls(jsonb_build_object(${sql.join(["personStop", "personStopHeld", "personStopPresses",
      "retirementRetryStop", "cancelledByActorType", "cancelledByUserId", "cancellation"].map(key => sql`${key}::text, ${heartbeatRuns.resultJson}->${key}`), sql`, `)}))`,
    receipt: sql<boolean>`exists (select 1 from ${personStopReceipts} where ${personStopReceipts.runId} = ${heartbeatRuns.id})`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id))).limit(1);
  if (!row) return null;
  const { marks } = row, cancellation = readRunCancellation(marks);
  const presses = Array.isArray(marks.personStopPresses) ? marks.personStopPresses.map(press => record(press).pressedAt) : [];
  const stopped = Boolean(marks.personStop || marks.personStopHeld || marks.retirementRetryStop || presses.length || row.receipt);
  const cancelled = (["user", "board"].includes(String(marks.cancelledByActorType)) || typeof marks.cancelledByUserId === "string"
    || cancellation?.initiator.type === "user") && cancellation?.reason !== subtreeHoldCancellationReason("pause");
  if (!stopped && !cancelled) return null;
  const times = (values: unknown[]) => values.map(value => typeof value === "string" ? Date.parse(value) : NaN).filter(Number.isFinite);
  const pressed = times([...presses, record(marks.personStop).requestedAt, record(marks.personStopHeld).pressedAt, record(marks.retirementRetryStop).requestedAt]);
  // The cancellation is written after the press, when the turn has been ended, so it counts only where no press is recorded.
  const at = pressed.length ? pressed : cancelled ? times([cancellation?.recordedAt]) : [];
  return at.length ? Math.max(...at) : row.finishedAt?.getTime() ?? Infinity;
}

export type GrantRetryHold = "retry_stopped_by_person" | "retry_blocked_by_person";

/**
 * What a person decided that stands against an agent's press on this attempt, and when: their Stop of it, and their Blocked that
 * stands on the task now. Not a Blocked that names the tasks to wait for: then the end of those decides, for a Retry too.
 */
async function personDecisions(db: Db, issue: { id: string; companyId: string }, attemptId: string) {
  const stoppedAt = await personStoppedAttemptAt(db, { id: attemptId, companyId: issue.companyId });
  const [state] = await db.select({ id: issues.id, companyId: issues.companyId, status: issues.status,
    blockedTransitionAt: issues.blockedTransitionAt }).from(issues)
    .where(and(eq(issues.companyId, issue.companyId), eq(issues.id, issue.id))).limit(1);
  const blockedAt = state ? (await standingPersonBlock(db, state))?.getTime() ?? null : null;
  return [{ code: "retry_stopped_by_person" as const, at: stoppedAt }, { code: "retry_blocked_by_person" as const, at: blockedAt }]
    .filter((decision): decision is { code: GrantRetryHold; at: number } => decision.at !== null);
}

/**
 * Whether any person has done something on the task since this time that lets its work go on: written a message, pressed Retry
 * themselves, or changed the status. Not the comment that came with their Blocked, not a status that puts the task aside, and
 * not the one that the Stop of a waiting run writes in their name (stopped-waiting-task.ts).
 */
async function personActedSince(db: Db, issue: { id: string; companyId: string }, since: number): Promise<boolean> {
  if (!Number.isFinite(since)) return false;
  const after = new Date(since);
  const [wrote] = await db.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, issue.companyId), eq(issueComments.issueId, issue.id), gt(issueComments.createdAt, after),
    isNull(issueComments.deletedAt), sql`${issueComments.authorUserId} is not null`, isNull(issueComments.authorAgentId),
    isNull(issueComments.derivedAuthorAgentId), isNull(issueComments.createdByRunId),
    sql`not exists (select 1 from ${activityLog} said where said.company_id = ${issue.companyId} and said.entity_type = 'issue'
      and said.entity_id = ${issue.id} and said.action = 'issue.comment_added' and said.details->>'commentId' = ${issueComments.id}::text
      and (said.details#>>'{changes,status,to}' = 'blocked' or said.details->'changes' ?| array['unblockDescriptor', 'blockedByIssueIds']))`)).limit(1);
  if (wrote) return true;
  const [pressed] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.reason, "task_retry"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`, gt(agentWakeupRequests.requestedAt, after),
    personPressedRetryReceiptSql({ payload: sql`${agentWakeupRequests.payload}`, requestedByActorType: sql`${agentWakeupRequests.requestedByActorType}`,
      requestedByActorId: sql`${agentWakeupRequests.requestedByActorId}` }))).limit(1);
  if (pressed) return true;
  const was = sql`coalesce(${activityLog.details}#>>'{_previous,status}', ${activityLog.details}->>'previousStatus')`;
  const became = sql`coalesce(${activityLog.details}->>'status', ${activityLog.details}#>>'{patch,status}')`;
  const [changed] = await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, issue.companyId),
    eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issue.id), eq(activityLog.actorType, "user"), gt(activityLog.createdAt, after),
    or(and(eq(activityLog.action, "issue.updated"), sql`${was} <> ${became}`, sql`${became} in ('todo', 'in_progress', 'in_review')`,
      sql`coalesce(${activityLog.details}->>'reason', '') <> 'stopped_while_waiting'`),
    // "Retry now" on a planned retry. The same row from the Retry route can be an agent's press; a person's has its receipt above.
    and(eq(activityLog.action, "issue.scheduled_retry_retry_now"), sql`${activityLog.details}->>'source' is distinct from 'task_retry'`)))).limit(1);
  return Boolean(changed);
}

/**
 * Why an agent's press by a grant may not start this task now, or null: a person stopped its newest attempt or set it to Blocked,
 * and no person has done anything there since. Asked at the door, under the task's lock, and before a waiting press starts. A
 * stale press is left to Retry's own stale answer.
 */
export async function grantRetryHeldByPerson(db: Db, issue: { id: string; companyId: string; assigneeAgentId: string | null },
  observedRunId: string | null): Promise<GrantRetryHold | null> {
  const latest = await latestTaskAttempt(db, issue, observedRunId);
  if (!latest || latest.id !== observedRunId || latest.agentId !== issue.assigneeAgentId) return null;
  for (const decision of await personDecisions(db, issue, latest.id))
    if (!await personActedSince(db, issue, decision.at)) return decision.code;
  return null;
}

/** Whether P's own message started the pressing turn and is newer than this time. The test for the message is the one for cards. */
async function personWroteSince(db: Db, input: { companyId: string; agentId: string; runId: string; forUserId: string }, since: number) {
  const origin = await evaluatePersonMessageOrigin(db, { companyId: input.companyId, agentId: input.agentId, runId: input.runId,
    personUserId: input.forUserId, promotedChatMessage: true });
  if (!origin.ok) return false;
  const [newest] = await db.select({ at: max(issueComments.createdAt) }).from(issueComments).where(and(
    eq(issueComments.companyId, input.companyId), inArray(issueComments.id, [...new Set([origin.originCommentId, ...origin.openingCommentIds])])));
  return Boolean(newest?.at && newest.at.getTime() > since);
}

/**
 * Condition 10 (the task answers to P, P can open it, the exact eligible attempt, the target), 11 (not a scheduled
 * retry) and 12 (neither stopped nor set to Blocked by a person), on the task as read now. For 12, a press names its run, and an
 * accepted Retry the time at which it was accepted: a Stop or a Blocked from before that was judged then. A stale press (another attempt is the latest, or the assignee changed) is left to
 * Retry's own stale answer; an attempt that ran for someone else, or for P by the company's default, is refused.
 */
export async function ownerAgentRetryTask(db: Db, input: {
  issue: { id: string; companyId: string; assigneeAgentId: string | null }; forUserId: string; observedRunId: string | null;
  pressing: { agentId: string; runId: string } | { acceptedAt: Date };
}) {
  const answers = await taskAnswersTo(db, { companyId: input.issue.companyId, issueId: input.issue.id, userId: input.forUserId });
  if (!answers.ok) throw ownerAgentRetryRefusal(answers.code, { forUserId: input.forUserId });
  if (!await personCanOpenTask(db, { companyId: input.issue.companyId, issueId: input.issue.id, userId: input.forUserId }))
    throw ownerAgentRetryRefusal("retry_person_cannot_open_task", { forUserId: input.forUserId });
  const latest = await latestTaskAttempt(db, input.issue, input.observedRunId);
  if (!latest || latest.id !== input.observedRunId || latest.agentId !== input.issue.assigneeAgentId) return { stale: true as const };
  if (latest.status === "scheduled_retry") throw ownerAgentRetryRefusal("retry_scheduled_not_delegable");
  const cause = (latest.contextSnapshot as Record<string, unknown> | null)?.executionIdentityCause;
  if (latest.responsibleUserId !== input.forUserId || cause === "company_default")
    throw ownerAgentRetryRefusal("retry_attempt_not_eligible", { forUserId: input.forUserId });
  if (await isAnotherPersonsMainAgent(db, input.issue.companyId, latest.agentId, input.forUserId))
    throw ownerAgentRetryRefusal("retry_target_is_another_persons_agent", { forUserId: input.forUserId });
  for (const { code, at } of await personDecisions(db, input.issue, latest.id))
    if ("acceptedAt" in input.pressing ? at > input.pressing.acceptedAt.getTime()
      : !await personWroteSince(db, { companyId: input.issue.companyId, forUserId: input.forUserId, ...input.pressing }, at))
      throw ownerAgentRetryRefusal(code, { forUserId: input.forUserId });
  return { stale: false as const, attemptStatus: latest.status };
}

/**
 * Read again in the admission's transaction, under the task's lock: the binding, P's active non-viewer membership and
 * the switch (both held for share), and conditions 10 to 12 on the attempt admission selected. For a grant: it still counts
 * for this agent (retryGrantCounts), and no person's Stop or Blocked stands against it (grantRetryHeldByPerson).
 */
export async function delegatedRetryAdmissionCheck(db: Db, input: {
  issue: { id: string; companyId: string; assigneeAgentId: string | null }; presser: AgentTaskRetryPresser;
  latest: { id: string; status: string };
}) {
  const { issue, presser } = input;
  if (presser.basis === "grant") {
    if (!await retryGrantCounts(db, { companyId: issue.companyId, agentId: presser.agentId, grantorUserId: presser.forUserId }, true))
      throw ownerAgentRetryRefusal("retry_grant_on_main_agent");
    const held = await grantRetryHeldByPerson(db, issue, input.latest.id);
    if (held) throw grantRetryRefusal(held);
    return;
  }
  const owners = await primaryAgentOwners(db, issue.companyId, presser.agentId);
  if (!owners.some(owner => owner.userId === presser.forUserId)) throw ownerAgentRetryRefusal("retry_not_persons_main_agent");
  await activeNonViewer(db, issue.companyId, presser.forUserId, presser.agentId, true);
  await switchOn(db, issue.companyId, presser.forUserId, true);
  await ownerAgentRetryTask(db, { issue, forUserId: presser.forUserId, observedRunId: input.latest.id,
    pressing: { agentId: presser.agentId, runId: presser.runId } });
}

/**
 * The recheck before an agent's accepted Retry is dispatched. It reads the original basis only, for the same agent and
 * the same person; no other basis rescues it. Not read again: the pressing run, the cap, the key.
 * - switch: the agent is still P's current main agent, P is an active member with a role other than viewer (held for
 *   share), P's switch is on, the task still answers to P and P can still open it, the attempt is still this receipt's
 *   and P's, its agent is no other person's main agent, and no person has stopped it, or set the task to Blocked,
 *   since the Retry was accepted;
 * - grant: the same grant row, unscoped, by the same grantor, who is still an active member; the grant still counts for
 *   this agent (retryGrantCounts), and no person's Stop or Blocked stands against it (grantRetryHeldByPerson);
 * - both: the task is no person's own chat with an agent (P's own change right is the caller's existing check).
 */
export async function delegatedRetryStillHolds(db: Db, input: {
  companyId: string; issueId: string; presser: AgentTaskRetryPresser; sourceRunId: string;
  /** The Retry's own receipt (its intent's `generationId`). */
  receiptId: string;
}): Promise<boolean> {
  const { presser } = input;
  const [issue] = await db.select({ id: issues.id, companyId: issues.companyId, assigneeAgentId: issues.assigneeAgentId,
    conversationAgentId: issues.conversationAgentId })
    .from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).limit(1);
  if (!issue || issue.conversationAgentId) return false;
  if (presser.basis === "grant") {
    if (!presser.grantId) return false;
    const [grant] = await db.select({ id: principalPermissionGrants.id }).from(principalPermissionGrants)
      .innerJoin(companyMemberships, and(eq(companyMemberships.companyId, principalPermissionGrants.companyId),
        eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, principalPermissionGrants.grantedByUserId),
        eq(companyMemberships.status, "active")))
      .where(and(eq(principalPermissionGrants.id, presser.grantId), eq(principalPermissionGrants.companyId, input.companyId),
        eq(principalPermissionGrants.principalType, "agent"), eq(principalPermissionGrants.principalId, presser.agentId),
        eq(principalPermissionGrants.permissionKey, "tasks:retry"),
        eq(principalPermissionGrants.grantedByUserId, presser.forUserId),
        sql`coalesce(${principalPermissionGrants.scope}, '{}'::jsonb) = '{}'::jsonb`)).limit(1);
    if (!grant || !await retryGrantCounts(db, { companyId: input.companyId, agentId: presser.agentId, grantorUserId: presser.forUserId },
      true)) return false;
    // The exact eligible attempt, on this basis too: still the latest attempt, and its agent still the assignee.
    const latest = await latestTaskAttempt(db, issue, input.sourceRunId);
    return latest?.id === input.sourceRunId && latest.agentId === issue.assigneeAgentId
      && !await grantRetryHeldByPerson(db, issue, input.sourceRunId);
  }
  const owners = await primaryAgentOwners(db, input.companyId, presser.agentId);
  if (!owners.some(owner => owner.userId === presser.forUserId)) return false;
  if (!await activeNonViewerPrimaryAgentPreference(db, { companyId: input.companyId, userId: presser.forUserId,
    agentId: presser.agentId, lock: true })) return false;
  if (await switchState(db, input.companyId, presser.forUserId, true) !== "on") return false;
  const [receipt] = await db.select({ acceptedAt: agentWakeupRequests.requestedAt }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.id, input.receiptId))).limit(1);
  if (!receipt) return false;
  try {
    const task = await ownerAgentRetryTask(db, { issue, forUserId: presser.forUserId, observedRunId: input.sourceRunId, pressing: receipt });
    return !task.stale;
  } catch (error) {
    if (refusalCode(error)) return false;
    throw error;
  }
}

export type TaskRetryPressOutcome = "accepted" | "joined" | "saved_result" | "stale" | "refused" | "error";

/** The outcome of one counted press, written after the Retry service answers, with the same key as the count row. A press by a
 * grant that the door refuses for a person's Stop or Blocked isn't counted and names no key, so no replay answers with it. */
export async function recordTaskRetryPressOutcome(db: Db, input: {
  companyId: string; issueId: string; presser: AgentTaskRetryPresser; idempotencyKey: string | null;
  outcome: TaskRetryPressOutcome; code?: string | null; requestId?: string | null; joinedRequestId?: string | null;
}) {
  await logActivity(db, { companyId: input.companyId, actorType: "agent", actorId: input.presser.agentId,
    agentId: input.presser.agentId, runId: input.presser.runId, action: "issue.retry_press_outcome", entityType: "issue",
    entityId: input.issueId, details: { idempotencyKey: input.idempotencyKey, outcome: input.outcome,
      ...(input.code ? { code: input.code } : {}), ...(input.requestId ? { requestId: input.requestId } : {}),
      ...(input.joinedRequestId ? { joinedRequestId: input.joinedRequestId } : {}),
      onBehalfOfUserId: input.presser.forUserId, pressedBy: input.presser } });
}
