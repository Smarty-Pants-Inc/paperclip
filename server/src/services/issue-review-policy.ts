import { and, asc, desc, eq, inArray, isNotNull, or, sql } from "drizzle-orm";
import {
  activityLog,
  approvals,
  decisionEffectExecutions,
  decisions,
  heartbeatRuns,
  issueApprovals,
  issues,
  issueThreadInteractions,
  userCompanyPreferences,
  type Db,
} from "@paperclipai/db";
import { ISSUE_STATUSES, type IssueReviewPolicy } from "@paperclipai/shared";
import { forbidden } from "../errors.js";

export interface IssueReviewVerdictActor {
  type: "agent" | "user";
  id: string;
  /**
   * A person's own primary agent answering for that person (their switch on, their own message started the run).
   * The policy lets it in only where it lets the person in, never on a review that the person, this agent or
   * another of the person's primary agents sent, and never where somebody set the review to `human_only`.
   */
  forUserId?: string | null;
}

export interface IssueReviewRequester extends IssueReviewVerdictActor {
  reviewInteractionId: string | null;
}

interface ReviewPolicyIssue {
  id: string;
  companyId: string;
  reviewPolicy?: IssueReviewPolicy | null;
  createdByAgentId?: string | null;
  createdByUserId?: string | null;
}

export async function resolveIssueReviewRequester(
  db: Db,
  issue: ReviewPolicyIssue,
): Promise<IssueReviewRequester | null> {
  const transition = await db
    .select({
      actorType: activityLog.actorType,
      actorId: activityLog.actorId,
      details: activityLog.details,
    })
    .from(activityLog)
    .where(and(
      eq(activityLog.companyId, issue.companyId),
      eq(activityLog.entityType, "issue"),
      eq(activityLog.entityId, issue.id),
      eq(activityLog.action, "issue.updated"),
      sql`(
        (
          ${activityLog.details} ->> 'status' = 'in_review'
          AND ${activityLog.details} -> '_previous' ->> 'status' IS NOT NULL
          AND ${activityLog.details} -> '_previous' ->> 'status' <> 'in_review'
        )
        OR
        (
          ${activityLog.details} -> 'changes' -> 'status' ->> 'to' = 'in_review'
          AND ${activityLog.details} -> 'changes' -> 'status' ->> 'from' IS NOT NULL
          AND ${activityLog.details} -> 'changes' -> 'status' ->> 'from' <> 'in_review'
        )
      )`,
    ))
    .orderBy(desc(activityLog.createdAt), desc(activityLog.id))
    .limit(1)
    .then((rows) => rows[0] ?? null);

  if (transition?.actorType === "agent" || transition?.actorType === "user") {
    const reviewInteractionId = typeof transition.details?.reviewInteractionId === "string"
      ? transition.details.reviewInteractionId
      : null;
    return { type: transition.actorType, id: transition.actorId, reviewInteractionId };
  }
  if (issue.createdByAgentId && !issue.createdByUserId) {
    return { type: "agent", id: issue.createdByAgentId, reviewInteractionId: null };
  }
  if (issue.createdByUserId && !issue.createdByAgentId) {
    return { type: "user", id: issue.createdByUserId, reviewInteractionId: null };
  }
  return null;
}

export async function isIssueReviewVerdictInteraction(
  db: Db,
  input: {
    issue: ReviewPolicyIssue;
    interaction: {
      id: string;
      createdByAgentId?: string | null;
      createdByUserId?: string | null;
    };
  },
): Promise<boolean> {
  const requester = await resolveIssueReviewRequester(db, input.issue);
  if (!requester) return false;
  if (requester.reviewInteractionId && requester.reviewInteractionId !== input.interaction.id) return false;
  // Older review transitions did not persist the interaction binding. In that
  // case, an unattributed confirmation is ambiguous and must fail closed.
  // Confirmations attributed to an unrelated writer remain independently
  // resolvable, while requester-created confirmations inherit the issue policy.
  if (!requester.reviewInteractionId
    && !input.interaction.createdByAgentId
    && !input.interaction.createdByUserId) {
    return true;
  }
  return requester.type === "agent"
    ? input.interaction.createdByAgentId === requester.id
    : input.interaction.createdByUserId === requester.id;
}

const IN_REVIEW = "in_review";
/** The entries that a new task gets, where the server that makes it writes one on the task. */
const CREATIONS: readonly string[] = ["issue.created", "issue.child_created", "channel.post_created"];

/** A card on the task, or an approval that is linked to it, with whoever raised it. */
type ReviewItem = { kind: "card" | "approval"; id: string; createdByAgentId?: string | null; createdByUserId?: string | null; createdAt: Date };
type ReviewSender = { type: "agent" | "user"; id: string };
type TaskReview = {
  /** The card that the review names, when it names one. */
  cardId: string | null;
  /** Null when the log does not say who sent the task for review, or not that this review began. */
  sender: ReviewSender | null;
  /** Its beginning was logged as the issue route logs it. Such a review ends only by an entry of that form too, as it always did. */
  ordinary: boolean;
  /** Of such a review that an agent or a person sent by name, the ordinary check asks who did. */
  sentByName: boolean;
  /** When it began. Null when the log does not say that this review began. */
  since: Date | null;
  /** When it ended. Null while it goes on, and when nobody can say. */
  until: Date | null;
  over: boolean;
};

/**
 * Every review of the task that the server knows of, however the task came into it, for the questions about a person's own
 * primary agent. Each part of the server that moves a task logs it in its own form. The forms that are read here say who sent the
 * task and when the review ended. Whatever else says that the task was in review, and a task that is in review now with nothing
 * that says how, is a review too, with no known sender: a form that a later build adds keeps its cards with the person until
 * somebody teaches this function to read it. So is the beginning of a task when no entry says in which status it began, until the
 * first entry that shows the task elsewhere: not every part of the server names the status there, or when the task moves on.
 */
async function reviewsOf(db: Db, issue: ReviewPolicyIssue & { status: string }): Promise<TaskReview[]> {
  // A decision's own entry says what it did to the task. It stands on the decision.
  const effects = await db.select({ id: decisionEffectExecutions.activityLogId }).from(decisionEffectExecutions)
    .innerJoin(decisions, and(eq(decisions.id, decisionEffectExecutions.decisionId), eq(decisions.companyId, issue.companyId)))
    .where(and(eq(decisionEffectExecutions.targetIssueId, issue.id), eq(decisionEffectExecutions.effectType, "update_issue_status"),
      isNotNull(decisionEffectExecutions.activityLogId)));
  const said = sql`${activityLog.details}::text`;
  // Two fields hold the status of another task. Two more repeat this one's beside a change of something else.
  const own = sql`(${activityLog.details} - array['childStatus','watchdogIssueStatus'])`;
  const entries = await db.select({
    action: activityLog.action,
    at: activityLog.createdAt,
    ordinaryTo: sql<string | null>`coalesce(${activityLog.details} #>> '{changes,status,to}', ${activityLog.details} ->> 'status')`,
    ordinaryFrom: sql<string | null>`coalesce(${activityLog.details} #>> '{changes,status,from}', ${activityLog.details} #>> '{_previous,status}')`,
    otherTo: sql<string | null>`coalesce(${activityLog.details} ->> 'toStatus', ${activityLog.details} #>> '{patch,status}')`,
    otherFrom: sql<string | null>`coalesce(${activityLog.details} ->> 'fromStatus', ${activityLog.details} ->> 'previousStatus')`,
    // The status itself in any place and form, and a reason that names it. Not a sentence: a title or a comment can hold the word too.
    statesReview: sql<boolean>`(${own} - array['sourceIssueStatus','resolvedByStatus'])::text ~ '"[^" ]*\\min_review\\M[^" ]*"'`,
    namesReview: sql<boolean>`${own}::text ~ '"[^" ]*in_review[^" ]*"'`,
    cardId: sql<string | null>`case when jsonb_typeof(${activityLog.details} -> 'reviewInteractionId') = 'string' then ${activityLog.details} ->> 'reviewInteractionId' end`,
    // It lists what it changed, and the status is not in the list.
    keepsStatus: sql<boolean | null>`jsonb_typeof(${activityLog.details} -> 'changes') = 'object' and ${activityLog.details} #> '{changes,status}' is null`,
    actorType: activityLog.actorType,
    actorId: activityLog.actorId,
    // Behind the server or a plugin stands an agent or its run, or the person that the plugin acts for.
    agentId: sql<string | null>`coalesce(${activityLog.agentId}, ${heartbeatRuns.agentId})`,
    pluginUserId: sql<string | null>`case when ${activityLog.actorType} = 'plugin' then ${activityLog.details} ->> 'initiatingUserId' end`,
  }).from(activityLog)
    .leftJoin(heartbeatRuns, and(eq(heartbeatRuns.id, activityLog.runId), eq(heartbeatRuns.companyId, activityLog.companyId)))
    .where(and(eq(activityLog.companyId, issue.companyId),
      or(and(eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issue.id)),
        effects.length ? inArray(activityLog.id, effects.map((effect) => effect.id!)) : undefined),
      sql`(${said} like '%tatus"%' or ${said} like '%in_review%')`))
    .orderBy(asc(activityLog.createdAt), asc(activityLog.id));

  const status = (value: string | null) => (ISSUE_STATUSES as readonly string[]).includes(value ?? "") ? value : null;
  const reviews: TaskReview[] = [];
  const unread = () => reviews.push({ cardId: null, sender: null, ordinary: false, sentByName: false, since: null, until: null, over: false });
  const began = entries.some((entry) => CREATIONS.includes(entry.action) && status(entry.ordinaryTo ?? entry.otherTo));
  if (!began) {
    // The database counts every change of a task's status. One without any has the status it began with, and that is read below.
    const [task] = await db.select({ moves: issues.statusVersion }).from(issues).where(and(eq(issues.companyId, issue.companyId), eq(issues.id, issue.id)));
    if (task?.moves !== 0) unread();
  }
  for (const entry of entries) {
    const to = status(entry.ordinaryTo ?? entry.otherTo), from = status(entry.ordinaryFrom ?? entry.otherFrom);
    const goesOn = reviews.some((review) => !review.over);
    if (to === IN_REVIEW && (from ? from !== IN_REVIEW : CREATIONS.includes(entry.action))) {
      // The task was elsewhere just before, so an earlier review is over by now. Nobody can say since when.
      for (const review of reviews) {
        review.over = true;
        if (!review.ordinary) review.until ??= entry.at;
      }
      const byName = entry.actorType === "agent" || entry.actorType === "user" ? { type: entry.actorType, id: entry.actorId } as const : null;
      const ordinary = entry.action === "issue.updated" && entry.ordinaryTo !== null && entry.ordinaryFrom !== null;
      reviews.push({
        cardId: entry.cardId,
        sender: byName ?? (entry.agentId ? { type: "agent", id: entry.agentId } : entry.pluginUserId ? { type: "user", id: entry.pluginUserId } : null),
        ordinary,
        sentByName: ordinary && byName !== null,
        since: entry.at,
        until: null,
        over: false,
      });
      continue;
    }
    // A change of something else says nothing new of a review that goes on, also when it repeats the status or its text holds the word.
    if (!(goesOn && entry.keepsStatus)
      && (to === IN_REVIEW ? !from || !goesOn : from === IN_REVIEW ? !goesOn : entry.statesReview || (entry.namesReview && !goesOn))) unread();
    const ordinaryEnd = entry.action === "issue.updated" && entry.ordinaryTo !== null && entry.ordinaryTo !== IN_REVIEW;
    // Another entry can hold the status of something else, such as a run.
    const ends = to !== null && to !== IN_REVIEW && (from !== null || ["issue.updated", "decision.effect_executed"].includes(entry.action));
    for (const review of reviews) {
      if (ends) review.over = true;
      if (review.ordinary ? ordinaryEnd : ends) review.until ??= entry.at;
    }
  }
  if (issue.status === IN_REVIEW && !reviews.some((review) => !review.over)) unread();
  return reviews;
}

/**
 * Whether this card or approval can be what the review asked. A card that the review names is told by its id. Of a review that
 * named none, everything counts that its sender, or nobody by name, had raised by the time it ended, as while the task was in
 * review; of a review with no known sender, everybody's. Anything else is an ordinary one: another agent's, and one that was
 * raised later.
 */
function reviewAsked(review: TaskReview, item: ReviewItem): boolean {
  if (review.cardId) return review.cardId === item.id;
  const itsOwn = !review.sender || (!item.createdByAgentId && !item.createdByUserId) || raisedBy(item, review.sender);
  return itsOwn && (!review.until || item.createdAt <= review.until);
}

type Raised = Pick<ReviewItem, "createdByAgentId" | "createdByUserId">;
const raisedBy = (item: Raised, by: ReviewSender) => (by.type === "agent" ? item.createdByAgentId : item.createdByUserId) === by.id;

/** Every card on the task and every approval that is linked to it: who raised it, and from when to when it waited there. */
async function waitedOn(db: Db, task: { id: string; companyId: string }): Promise<Array<Raised & { from: Date; until: Date | null }>> {
  const cards = await db.select({
    createdByAgentId: issueThreadInteractions.createdByAgentId,
    createdByUserId: issueThreadInteractions.createdByUserId,
    from: issueThreadInteractions.createdAt,
    waits: sql<boolean>`${issueThreadInteractions.status} = 'pending'`,
    until: issueThreadInteractions.resolvedAt,
  }).from(issueThreadInteractions)
    .where(and(eq(issueThreadInteractions.companyId, task.companyId), eq(issueThreadInteractions.issueId, task.id)));
  const linked = await db.select({
    createdByAgentId: approvals.requestedByAgentId,
    createdByUserId: approvals.requestedByUserId,
    from: issueApprovals.createdAt,
    waits: sql<boolean>`${approvals.status} in ('pending', 'revision_requested')`,
    until: approvals.decidedAt,
  }).from(issueApprovals)
    .innerJoin(approvals, and(eq(approvals.id, issueApprovals.approvalId), eq(approvals.companyId, issueApprovals.companyId)))
    .where(and(eq(issueApprovals.companyId, task.companyId), eq(issueApprovals.issueId, task.id)));
  // Without a time at which it was settled, nobody can say that it still waited later on.
  return [...cards, ...linked].map(({ waits, until, ...item }) => ({ ...item, until: waits ? null : until ?? item.from }));
}

/**
 * Whether the review can only have asked by what others had raised, and this was there. A review that names no card, and whose
 * known sender had nothing of its own waiting on the task as it began, asks by whatever was waiting there at that moment.
 */
function askedByOthers(review: TaskReview, item: ReviewItem, waited: Awaited<ReturnType<typeof waitedOn>>): boolean {
  const { sender, since } = review;
  if (review.cardId || !sender || !since || item.createdAt > since) return false;
  return !waited.some((other) => raisedBy(other, sender) && other.from <= since && (!other.until || other.until > since));
}

/**
 * What a review leaves to the person when their own primary agent answers a card or an approval for them, on any of its tasks. The
 * caller asks only about what that agent couldn't answer without the person's switch.
 *
 * A review that only a person may accept stays theirs whatever the task's status is by then. So does every approval on a task with
 * that setting, whoever asked for it, in review or not. While a task is in a review that its sender may not decide, their agent
 * decides nothing that the person or one of their agents sent, and nothing whose sender the server cannot tell. The issue route
 * names the review's card, or its sender's are the ones, or, when the sender had none waiting, the ones that others had. The other
 * forms name none, so there anything can be what the review asked.
 */
export async function assertReviewLeavesItemToOwnerAgent(
  db: Db,
  input: { companyId: string; taskIds: string[]; item: ReviewItem; agentId: string; forUserId: string },
): Promise<void> {
  const { companyId, item } = input;
  const tasks = await db
    .select({ id: issues.id, companyId: issues.companyId, status: issues.status, reviewPolicy: issues.reviewPolicy })
    .from(issues)
    .where(and(eq(issues.companyId, companyId), inArray(issues.id, input.taskIds), inArray(issues.reviewPolicy, ["human_only", "not_creator"])));
  for (const task of tasks) {
    const onlyPeople = task.reviewPolicy === "human_only";
    if (onlyPeople && item.kind === "approval") throw onlyAPersonMayReview();
    if (!onlyPeople && task.status !== IN_REVIEW) continue;
    const reviews = await reviewsOf(db, task), waited = await waitedOn(db, task);
    const asked = (review: TaskReview) => reviewAsked(review, item) || askedByOthers(review, item, waited);
    if (onlyPeople) {
      if (reviews.some(asked)) throw onlyAPersonMayReview();
      continue;
    }
    for (const review of reviews) {
      if (review.over || !(asked(review) || (!review.cardId && !review.sentByName))) continue;
      if (!review.sender) throw reviewSenderUnknown("not_creator");
      if (await isPersonOrTheirAgent(db, companyId, input.agentId, input.forUserId, review.sender)) throw reviewSentByVerdictActor("not_creator");
    }
  }
}

function onlyAPersonMayReview() {
  return forbidden(
    "Only a signed-in person can approve or reject this review; an agent cannot submit the verdict. "
      // Fork: the person hears from their own agent that the review waits for them, and why.
      + "If a person asked you for this, tell them in this chat that the review waits for them, because it is set so that only a person may accept it.",
    {
      code: "review_policy_denied",
      policy: "human_only",
      allowedActor: "authenticated_user_with_issue_write_access",
      remediation: "Ask a person with access to this task to approve or reject it in Paperclip.",
    },
  );
}

function reviewSenderUnknown(policy: IssueReviewPolicy) {
  return forbidden(
    "Someone other than whoever sent this task for review must decide it, and Paperclip could not tell who sent it.",
    {
      code: "review_policy_denied",
      policy,
      allowedActor: "writer_other_than_review_requester",
      remediation: "Move the task out of review and back into review so Paperclip records who sent it, then have someone else submit the verdict.",
    },
  );
}

function reviewSentByVerdictActor(policy: IssueReviewPolicy) {
  return forbidden(
    "Whoever sent this task for review cannot also approve or reject it; someone else must submit the verdict.",
    {
      code: "review_policy_denied",
      policy,
      allowedActor: "writer_other_than_review_requester",
      remediation: "Have someone else with access to this task submit the verdict.",
    },
  );
}

export async function assertIssueReviewVerdictActorAllowed(
  db: Db,
  input: {
    issue: ReviewPolicyIssue;
    actor: IssueReviewVerdictActor;
    reviewPolicy?: IssueReviewPolicy | null;
  },
): Promise<void> {
  const policy = input.reviewPolicy ?? input.issue.reviewPolicy ?? "anyone";
  if (policy === "anyone") return;

  if (policy === "human_only") {
    if (input.actor.type === "user") return;
    throw onlyAPersonMayReview();
  }

  const requester = await resolveIssueReviewRequester(db, input.issue);
  if (!requester) throw reviewSenderUnknown(policy);
  const sentByActor = requester.type === input.actor.type && requester.id === input.actor.id;
  const sentForPerson = input.actor.type === "agent" && input.actor.forUserId
    ? await reviewSentByPersonOrTheirAgents(db, input.issue, input.actor.id, input.actor.forUserId)
    : false;
  if (!sentByActor && !sentForPerson) return;

  throw reviewSentByVerdictActor(policy);
}

/**
 * Whether the review was sent by the person, by this agent, or by another primary agent of the person. A person's own
 * primary agent never gives the verdict on such a review for them. Read in the task's company only: the requester is
 * an agent of that company, and a person's primary agent there is always one of its own agents, so no other company's
 * rows are read.
 */
async function reviewSentByPersonOrTheirAgents(
  db: Db,
  issue: ReviewPolicyIssue,
  agentId: string,
  personUserId: string,
): Promise<boolean> {
  const requester = await resolveIssueReviewRequester(db, issue);
  return !requester || isPersonOrTheirAgent(db, issue.companyId, agentId, personUserId, requester);
}

async function isPersonOrTheirAgent(
  db: Db,
  companyId: string,
  agentId: string,
  personUserId: string,
  sender: ReviewSender,
): Promise<boolean> {
  if (sender.type === "user") return sender.id === personUserId;
  if (sender.id === agentId) return true;
  const [owned] = await db
    .select({ id: userCompanyPreferences.id })
    .from(userCompanyPreferences)
    .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, personUserId),
      eq(userCompanyPreferences.primaryAgentId, sender.id)))
    .limit(1);
  return Boolean(owned);
}
