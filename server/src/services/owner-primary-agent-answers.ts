import { and, eq, gte, inArray, lte, ne, or, sql } from "drizzle-orm";
import {
  agents,
  approvalComments,
  approvals,
  companies,
  companyMemberships,
  heartbeatRuns,
  issueComments,
  issues,
  issueThreadInteractions,
  userCompanyPreferences,
  userInboxAgentPolicies,
  type Db,
} from "@paperclipai/db";
import {
  isAgentStatusInvokable,
  normalizeIssueThreadInteractionResolverPolicy,
  type InteractionResolverGovernance,
  type IssueThreadInteractionKind,
} from "@paperclipai/shared";
import { approvalSubmittedByAgentId } from "../lib/approval-records.js";
import { canActorReadApproval, issueReadSqlCondition, primaryAgentOwners, type AuthorizationActor } from "./authorization.js";
import { isChangeConsentCard } from "./change-consent-gate.js";
import { isCloudManagedInstance } from "./cloud-instance.js";
import { connectedAppQuestionLink } from "./connected-app-questions.js";
import { issueApprovalService } from "./issue-approvals.js";
import {
  conversationInteractionResponderAllowed,
  evaluateIssueThreadInteractionResolverAudience,
  OWN_CLICK_REQUIRED_MESSAGE,
  type IssueThreadInteractionResolverAudienceInput,
} from "./issue-thread-interaction-resolution.js";
import { audienceIsPersonal, OWNER_PRIMARY_AGENT_INTERACTION_KINDS, recordStillNames } from "./owner-answer-record.js";
import { evaluatePersonMessageOrigin, type PersonMessageOriginCode, type PersonMessageOriginResult } from "./person-message-origin.js";
import { RUN_CONTENT_DELETED_MARKER } from "./tool-access/connections/run-session-reset.js";
import { resolveCoreTrustPreset } from "./trust-preset-resolver.js";

/**
 * A person's own primary agent answers that person's cards and approvals, on its own server, when the person has
 * turned on their own switch for this company. The server proves only eligibility: which run may answer which card.
 * It never proves that the person named the card or the option; the agent answers as the person said, or by its
 * own judgment where the person's words allow it, and leaves a card for the person when it needs their word.
 *
 * The checks, all of which must hold (every check of today still runs in the routes and services as before):
 * - the actor: an agent with a standard credential, by its own live run's token, active, with no outside authorizer
 *   (low trust is refused by the routes' containment check before this runs);
 * - the binding: the agent is the current primary agent of the run's responsible person P in this company, and P
 *   is an active member with a role other than viewer;
 * - the kind is on the first list (below), and the card is not a connected app's question (its answer is the server's
 *   answer to that app, so it stays the person's; told apart by the gateway's stored link, connected-app-questions.ts);
 * - the card is P's: addressed to P, or unaddressed with the fresh audience naming P for one of the listed reasons,
 *   never `requester`, never a stale or unowned escalation, the pool, the company or a budget owner; and P himself,
 *   signed in, could answer it now by the ordinary rules;
 * - P's own switch is on, read again under the card's lock;
 * - P's inbox agent policy is not `disabled`, and an `allowlist` names the agent;
 * - the run was started by P's own message in P's own chat with this agent, and by nothing else;
 * - the card or approval was P's when it was made, by the record the server wrote then, and the user assignee, project,
 *   parent, channel and responsible person of its task and of every task above it, and an approval's links, have not
 *   changed since (owner-answer-record.ts);
 * - the card or approval was there, as it is now, before the newest of P's own messages that the turn began with
 *   (thereBeforeMessage): what came up later waits for P's next message;
 * - P has not written again in the chat since that message (wroteAgain): P's newest word goes first. An answer that is
 *   already saved stays;
 * - P has not written on this card or approval, or on a task of it, since that message (wroteOnIt): P's word there is about
 *   this item, so it alone stays P's and the others go on;
 * - P did not raise the card himself, by any sign-in: the review rule that keeps the sender of a task from deciding it
 *   holds for his agent too, also after that rule or the sender was changed;
 * - none of P's primary agents raised the card, requested the approval or submitted it (read in the card's
 *   company: a card's creator is an agent of that company, and so is P's primary agent there);
 * - the card is not marked `own_click_required`;
 * - the card does not ask P to consent to a change of another agent or of a skill (change-consent-gate.ts): the consent
 *   is P's own, and an older server's gate would count the agent's acceptance as P's;
 * - an approval is linked to a task, as the approval's own wake finds it;
 * - a company cap of `human_only` for that kind of card, or a quality review, keeps the card on-card (as the relay).
 *
 * The outcome is `not_applicable` when the actor is not P's own primary agent answering a card of P's (the route then
 * gives today's refusal and code), `refused` with this check's own code, or `eligible` with P and the message that
 * started the run.
 */

/**
 * Approval types on the first list, when a plain site made the approval (see approvalFromPlainSite) and it is linked to
 * a task. With no linked task, the run that the approval wakes would not take the person as the one it runs for, so the
 * approval stays the person's own (refused with `approval_without_linked_task`).
 */
export const OWNER_PRIMARY_AGENT_APPROVAL_TYPES = ["request_board_approval", "approve_ceo_strategy"] as const;

/**
 * Approvals are sorted by the site that inserted them. Four statements insert an approval:
 * - the approvals service's `create` (services/approvals.ts), which has seven callers: the approvals route
 *   (POST /companies/{companyId}/approvals, routes/approvals.ts), the only one for these two types, whose whole effect
 *   is the approval row, its task links and the requester's wake: plain; and six that make a `hire_agent` (the hire
 *   routes in routes/agents.ts, twice; services/muse-invitations.ts; services/dot-invitations.ts;
 *   services/plugin-managed-agents.ts; services/built-in-agents.ts): not on the list;
 * - the tool gateway's formal approval of a high-risk tool call (services/tool-gateway.ts), marked
 *   `payload.source: "tool_gateway"`: not plain (its tool action is decided with it);
 * - a record review (services/coordination/reviews.ts), marked `payload.kind: "record_requirement_review"`: not plain;
 * - a budget override (services/budgets.ts), type `budget_override_required`: not on the list.
 * Hires (`hire_agent`) are not on the list. A row that carries either marker is never treated as plain.
 */
export function approvalFromPlainSite(approval: { type: string; payload: Record<string, unknown> | null }) {
  if (!(OWNER_PRIMARY_AGENT_APPROVAL_TYPES as readonly string[]).includes(approval.type)) return false;
  const payload = readObject(approval.payload);
  return payload.source !== "tool_gateway" && payload.kind !== "record_requirement_review";
}

export type OwnerPrimaryAgentRefusalCode =
  | PersonMessageOriginCode
  | "delegation_not_enabled"
  | "inbox_management_disabled"
  | "inbox_agent_not_allowed"
  | "interaction_creator_excluded"
  | "approval_requester_excluded"
  | "card_raised_by_owner_agent"
  | "card_raised_by_person"
  | "not_recorded_as_theirs"
  | "newer_than_their_message"
  | "person_wrote_again"
  | "person_wrote_on_it"
  | "own_click_required"
  | "change_consent_his_own"
  | "app_question_his_own"
  | "approval_without_linked_task";

export type OwnerPrimaryAgentAnswerOutcome =
  | { kind: "not_applicable" }
  | {
      kind: "refused";
      status: 403;
      code: OwnerPrimaryAgentRefusalCode;
      message: string;
      details: Record<string, unknown>;
    }
  | {
      kind: "eligible";
      forUserId: string;
      agentId: string;
      runId: string;
      originCommentId: string;
      audienceReason: string;
    };

export type OwnerPrimaryAgentActor = AuthorizationActor;

export type OwnerPrimaryAgentInteractionCard = {
  sourceKind: "issue_thread_interaction";
  interaction: IssueThreadInteractionResolverAudienceInput["interaction"] & {
    id: string;
    kind: string;
    payload?: unknown;
    ownClickRequired?: boolean | null;
  };
  issue: { id: string; companyId: string; conversationAgentId?: string | null; conversationUserId?: string | null };
  governedAction: boolean;
  additionalRestriction?: IssueThreadInteractionResolverAudienceInput["additionalRestriction"];
};

export type OwnerPrimaryAgentApprovalCard = {
  sourceKind: "approval";
  approval: {
    id: string;
    companyId: string;
    type: string;
    payload: Record<string, unknown> | null;
    requestedByAgentId: string | null;
    requestedByUserId: string | null;
    ownClickRequired?: boolean | null;
  };
};

const NOT_APPLICABLE = { kind: "not_applicable" } as const;

const REFUSAL_MESSAGES: Record<Exclude<OwnerPrimaryAgentRefusalCode, PersonMessageOriginCode>, string> = {
  delegation_not_enabled:
    "This person has not turned on \"My primary agent may answer my cards and approvals\" in this company, so only they can answer it.",
  inbox_management_disabled: "This person has turned off agent management of their inbox.",
  inbox_agent_not_allowed: "This agent is not on the list of agents this person allows to manage their inbox.",
  interaction_creator_excluded:
    "This agent raised this card itself, so it cannot answer it. The person answers it on the card, or tells this agent in its own chat so it can record their reply.",
  approval_requester_excluded: "This agent requested this approval itself, so it cannot decide it.",
  card_raised_by_owner_agent:
    "This agent or another primary agent of this person raised this card, so it waits for the person's own answer: they answer it on the card, or tell the agent that raised it in its own chat so it can record their reply.",
  card_raised_by_person: "This person raised this card themself, so their agent cannot answer it for them.",
  not_recorded_as_theirs:
    "The server has no record that this was the person's own when it was made, the person's primary agent made it or sent it in again, "
    + "or its task or a task above it has since changed its user assignee, project, parent, channel or responsible person, "
    + "or its links have changed. Only the person answers it.",
  newer_than_their_message:
    "This came up, or changed, after the person wrote the message that this turn answers, so this turn cannot answer it, also if they "
    + "told you beforehand to approve what comes up. Their next message counts: finish the turn, and ask them to write again in this "
    + "chat, or to answer it themselves.",
  person_wrote_again:
    "The person has written again in this chat since the message that this turn answers, so this turn cannot answer for them any more. "
    + "Finish the turn. Their newer message comes next, if it has not had its own turn yet: go by it there. If it has, ask them to "
    + "write again.",
  person_wrote_on_it:
    "The person has written on this card or approval, or on its task, since the message that this turn answers. Read what they wrote "
    + "there. This one stays theirs until they write again in this chat; the others are not affected.",
  own_click_required: OWN_CLICK_REQUIRED_MESSAGE,
  change_consent_his_own:
    "This card asks the person to consent to a change of another agent or of a skill. Only the person answers it, on the card.",
  app_question_his_own:
    "A connected app asked this question, and its answer goes back to the app as the person's own. Only the person answers it, on the card.",
  approval_without_linked_task:
    "This approval is not linked to a task, so only the person can decide it.",
};

function refused(
  code: OwnerPrimaryAgentRefusalCode,
  details: Record<string, unknown>,
  message?: string,
): OwnerPrimaryAgentAnswerOutcome {
  return {
    kind: "refused",
    status: 403,
    code,
    message: message ?? (REFUSAL_MESSAGES as Record<string, string>)[code] ?? code,
    details: { ownerPrimaryAgentCheck: code, ...details },
  };
}

function readObject(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

/**
 * P's primary agent in the card's company. Read in that company only: a card's creator and an approval's requester are
 * agents of the card's company, and a person's primary agent in a company is always one of that company's own agents,
 * so P's primary agents elsewhere could never match, and no other company's rows are read.
 */
async function personPrimaryAgentIds(db: Db, companyId: string, userId: string): Promise<Set<string>> {
  const rows = await db
    .select({ primaryAgentId: userCompanyPreferences.primaryAgentId })
    .from(userCompanyPreferences)
    .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, userId)));
  return new Set(rows.map((row) => row.primaryAgentId).filter((id): id is string => Boolean(id)));
}

/**
 * Whether the card or approval was there, as it is now, before the newest of P's own messages that the turn began with
 * (by the time P sent it, not the turn's start), so that P could have seen it when P wrote. Equal or unknown times say no.
 *
 * - The turn began with the message that started it and the ones that waited with it. A message that joined the run counts
 *   only if it was sent before the turn started.
 * - An approval counts from the later of its two dates: one that is sent in again keeps the date it was made.
 * - A card too: the few places that change an open card (its addressee, a server's own line in its summary, a
 *   connection's card that is asked again) set its second date. Text that goes with a removed connection leaves its own
 *   date in the payload. The answer to one item of a card with many sets the second date as well. When this run gave the
 *   last one for P, the date the card was made counts: the run could give it only while nothing newer was there. After any
 *   other answer to an item, the card counts as changed.
 * - Read to the millisecond, the shortest step that every one of these dates keeps.
 */
async function thereBeforeMessage(
  db: Db,
  input: { companyId: string; runId: string; forUserId: string; origin: Extract<PersonMessageOriginResult, { ok: true }>;
    source: { kind: "card" | "approval"; id: string; payload?: unknown } },
): Promise<boolean> {
  const { companyId, origin, source } = input;
  const textRemoved = source.kind === "card" ? readObject(source.payload)[RUN_CONTENT_DELETED_MARKER] : undefined;
  const removedAt = textRemoved === undefined ? null : Date.parse(String(textRemoved));
  if (removedAt !== null && Number.isNaN(removedAt)) return false;
  const cardItems = sql`case when jsonb_typeof(${issueThreadInteractions.result} -> 'items') = 'array'
    then ${issueThreadInteractions.result} -> 'items' else '[]'::jsonb end`;
  const since = source.kind === "approval"
    ? sql`(select greatest(${approvals.createdAt}, ${approvals.updatedAt}) from ${approvals}
        where ${approvals.companyId} = ${companyId} and ${approvals.id} = ${source.id})`
    : sql`(select case when date_trunc('milliseconds', ${issueThreadInteractions.updatedAt})
            = (select max((item ->> 'resolvedAt')::timestamptz) from jsonb_array_elements(${cardItems}) item
                where item ->> 'resolvedByRunId' = ${input.runId} and item ->> 'resolvedForUserId' = ${input.forUserId})
          then ${issueThreadInteractions.createdAt}
          else greatest(${issueThreadInteractions.createdAt}, ${issueThreadInteractions.updatedAt}) end
        from ${issueThreadInteractions}
        where ${issueThreadInteractions.companyId} = ${companyId} and ${issueThreadInteractions.id} = ${source.id})`;
  const [message] = await db
    .select({ id: issueComments.id })
    .from(issueComments)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issueComments.companyId), eq(heartbeatRuns.id, input.runId)))
    .where(and(
      eq(issueComments.companyId, companyId),
      eq(issueComments.issueId, origin.issueId),
      inArray(issueComments.id, origin.verifiedCommentIds),
      or(inArray(issueComments.id, origin.openingCommentIds), lte(issueComments.createdAt, heartbeatRuns.startedAt)),
      removedAt === null ? undefined : gte(issueComments.createdAt, new Date(removedAt + 1)),
      sql`date_trunc('milliseconds', ${since}) < date_trunc('milliseconds', ${issueComments.createdAt})`,
    ))
    .limit(1);
  return Boolean(message);
}

/** P's own messages that the turn began with: the ones that opened it, and one that joined it only if P sent it before the start. */
function messagesItBeganWith({ companyId, runId, origin }: { companyId: string; runId: string; origin: Extract<PersonMessageOriginResult, { ok: true }> }) {
  return sql`select message.id, date_trunc('milliseconds', message.created_at) as sent_at
        from issue_comments message join heartbeat_runs run on run.company_id = message.company_id and run.id = ${runId}::uuid
        where message.company_id = ${companyId}::uuid and message.issue_id = ${origin.issueId}::uuid
          and message.id = any(${sql.param(origin.verifiedCommentIds)}::uuid[])
          and (message.id = any(${sql.param(origin.openingCommentIds)}::uuid[]) or message.created_at <= run.started_at)`;
}

/**
 * Whether the chat holds a message under P's name that is not older than the newest one the turn began with. Any sign-in's
 * counts, a connected assistant's too: it only refuses, and it may be P's "stop" from elsewhere. An agent's or the server's
 * message does not, nor one that was deleted or taken back. Read for each answer anew, before the lock and under it.
 */
async function wroteAgain(
  db: Db,
  input: { companyId: string; runId: string; forUserId: string; origin: Extract<PersonMessageOriginResult, { ok: true }> },
): Promise<boolean> {
  const { companyId, forUserId, origin } = input;
  const [row] = await db.execute<{ again: boolean }>(sql`
    with began as (${messagesItBeganWith(input)})
    select not exists (select 1 from began) or exists (
      select 1 from issue_comments later
        where later.company_id = ${companyId}::uuid and later.issue_id = ${origin.issueId}::uuid
          and later.author_user_id = ${forUserId} and later.author_agent_id is null and later.derived_author_agent_id is null
          and later.deleted_at is null and later.id not in (select id from began)
          and later.created_at >= (select max(sent_at) from began)
    ) as again`);
  return row?.again !== false;
}

/**
 * Whether P has written on this very card or approval since the newest message that the turn began with: a comment on the
 * approval, on a task that it is linked to, or on the card's task. Whatever it says and whoever sent it under P's name, it is
 * P's newer word about this item, and nothing there wakes the agent. An edited comment counts from its last change, a deleted
 * one not at all, equal times do. The chat itself is left out: its newest message has a rule of its own (wroteAgain).
 */
async function wroteOnIt(
  db: Db,
  input: { companyId: string; runId: string; forUserId: string; origin: Extract<PersonMessageOriginResult, { ok: true }> },
  item: { approvalId: string | null; taskIds: string[] },
): Promise<boolean> {
  const { companyId, forUserId, origin } = input;
  const [row] = await db.execute<{ wrote: boolean }>(sql`
    with began as (${messagesItBeganWith(input)}), words as (
      select greatest(said.created_at, said.updated_at) as said_at from issue_comments said
        where said.company_id = ${companyId}::uuid and said.issue_id = any(${sql.param(item.taskIds)}::uuid[]) and said.issue_id <> ${origin.issueId}::uuid
          and said.author_user_id = ${forUserId} and said.author_agent_id is null and said.derived_author_agent_id is null and said.deleted_at is null
      union all
      select greatest(noted.created_at, noted.updated_at) from ${approvalComments} noted
        where noted.company_id = ${companyId}::uuid and noted.approval_id = ${item.approvalId}::uuid
          and noted.author_user_id = ${forUserId} and noted.author_agent_id is null
    )
    select not exists (select 1 from began) or exists (
      select 1 from words where date_trunc('milliseconds', said_at) >= (select max(sent_at) from began)) as wrote`);
  return row?.wrote !== false;
}

async function companyCapRequiresHuman(db: Db, companyId: string, kind: string) {
  const [company] = await db
    .select({ governance: companies.interactionResolverGovernance })
    .from(companies)
    .where(eq(companies.id, companyId));
  const cap = (company?.governance as InteractionResolverGovernance | null | undefined)?.[kind as IssueThreadInteractionKind]?.cap;
  return cap !== undefined && normalizeIssueThreadInteractionResolverPolicy(cap) === "human_only";
}

/**
 * Evaluate one answer by an agent. `lock` reads P's switch row for share inside the caller's transaction, so a
 * concurrent change of the switch waits for the answer (the routes run it again under the card's lock).
 */
export async function evaluateOwnerPrimaryAgentAnswer(
  db: Db,
  input: {
    actor: OwnerPrimaryAgentActor;
    companyId: string;
    card: OwnerPrimaryAgentInteractionCard | OwnerPrimaryAgentApprovalCard;
    lock?: boolean;
  },
): Promise<OwnerPrimaryAgentAnswerOutcome> {
  const { actor, companyId, card } = input;
  // The actor: an agent with a standard credential in this company, with no outside authorizer.
  if (actor.type !== "agent" || !actor.agentId || !actor.runId?.trim()) return NOT_APPLICABLE;
  // Only the run's own token proves the run. An API key names one in a header, so it is answered as a key with no run.
  if (actor.source !== "agent_jwt") return NOT_APPLICABLE;
  // The agent's own company is the card's: an agent of another company is never anyone's agent here.
  if (actor.companyId !== companyId) return NOT_APPLICABLE;
  // A credential that acts for no person is no person's agent: nothing is read for it.
  const actingFor = actor.onBehalfOfUserId?.trim();
  if (!actingFor) return NOT_APPLICABLE;
  if (actor.authorizingUserId) return NOT_APPLICABLE;
  if (actor.keyScope && actor.keyScope.kind !== "standard") return NOT_APPLICABLE;
  const agentId = actor.agentId;
  const runId = actor.runId.trim();

  // The kind is on the first list; everything else keeps today's refusal.
  if (card.sourceKind === "issue_thread_interaction") {
    if (card.governedAction) return NOT_APPLICABLE;
    if (!OWNER_PRIMARY_AGENT_INTERACTION_KINDS.includes(card.interaction.kind as IssueThreadInteractionKind)) {
      return NOT_APPLICABLE;
    }
  } else {
    if (!(OWNER_PRIMARY_AGENT_APPROVAL_TYPES as readonly string[]).includes(card.approval.type)) return NOT_APPLICABLE;
    if (!approvalFromPlainSite(card.approval)) return NOT_APPLICABLE;
  }

  // The live run, and the person it is for.
  const [run] = await db
    .select({
      status: heartbeatRuns.status,
      responsibleUserId: heartbeatRuns.responsibleUserId,
      contextSnapshot: heartbeatRuns.contextSnapshot,
    })
    .from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
    .limit(1);
  if (!run || run.status !== "running" || !run.responsibleUserId || run.responsibleUserId !== actingFor) return NOT_APPLICABLE;
  const forUserId = run.responsibleUserId;

  const [agent] = await db
    .select({ status: agents.status, companyId: agents.companyId, permissions: agents.permissions })
    .from(agents)
    .where(and(eq(agents.id, agentId), eq(agents.companyId, companyId)))
    .limit(1);
  if (!agent || !isAgentStatusInvokable(agent.status)) return NOT_APPLICABLE;
  // Not low trust: the agent's own policy, and the run's, must both be the standard preset.
  const runExecutionPolicy = readObject(readObject(run.contextSnapshot).executionPolicy);
  const trust = resolveCoreTrustPreset({
    companyId,
    agent,
    project: null,
    issue: null,
    run: Object.keys(runExecutionPolicy).length > 0 ? { companyId, executionPolicy: runExecutionPolicy } : null,
  });
  if (trust.kind !== "standard") return NOT_APPLICABLE;

  // The company gate can be report-only. Require a current non-viewer membership here and hold it
  // together with the primary-agent binding and switch during the locked recheck.
  const preferenceQuery = db
    .select({ enabled: userCompanyPreferences.primaryAgentAnswersEnabled })
    .from(userCompanyPreferences)
    .innerJoin(companyMemberships, and(
      eq(companyMemberships.companyId, userCompanyPreferences.companyId),
      eq(companyMemberships.principalType, "user"),
      eq(companyMemberships.principalId, userCompanyPreferences.userId),
      eq(companyMemberships.status, "active"),
      ne(companyMemberships.membershipRole, "viewer"),
    ))
    .where(and(
      eq(userCompanyPreferences.companyId, companyId),
      eq(userCompanyPreferences.userId, forUserId),
      eq(userCompanyPreferences.primaryAgentId, agentId),
    ));
  const [preference] = input.lock ? await preferenceQuery.for("share") : await preferenceQuery;
  if (!preference) return NOT_APPLICABLE;

  // The agent may see more than the person. Check the person's read independently of the fresh audience.
  // On a cloud-managed instance admin rights come from the request's stack role, which is not stored for the person.
  // A stored instance_admin row counts for nothing there, as in the agent's Inbox read: this check can be narrower
  // than the person's own read, never wider.
  const person: AuthorizationActor = {
    type: "board", userId: forUserId, companyIds: [companyId], isInstanceAdmin: false, source: "board_key",
    ...(isCloudManagedInstance() ? { ignoreInstanceAdmin: true } : {}),
  };

  // The card is P's, by the fresh audience, and P himself could answer it now.
  let audienceReason: string | null;
  if (card.sourceKind === "issue_thread_interaction") {
    const interaction = card.interaction;
    if (interaction.addresseeUserId) {
      audienceReason = interaction.addresseeUserId === forUserId ? "addressee" : null;
    } else {
      const { resolveAttentionCardAudience } = await import("./attention-receipts.js");
      const fresh = await resolveAttentionCardAudience(db, companyId,
        { sourceKind: "issue_thread_interaction", sourceId: interaction.id }, Date.now(), { fresh: true });
      audienceReason = audienceIsPersonal(fresh?.audience, forUserId);
    }
    if (!audienceReason) return NOT_APPLICABLE;
    // Being addressed to the person does not give them access to the task.
    const [readable] = await db.select({ id: issues.id }).from(issues).where(and(
      eq(issues.companyId, companyId), eq(issues.id, card.issue.id), await issueReadSqlCondition(db, person),
    ));
    if (!readable) return NOT_APPLICABLE;
    const personDecision = evaluateIssueThreadInteractionResolverAudience({
      actor: { type: "user", userId: forUserId },
      interaction,
      additionalRestriction: card.additionalRestriction,
      governedAction: card.governedAction,
    });
    if (!personDecision.allowed) return NOT_APPLICABLE;
    if (!conversationInteractionResponderAllowed(card.issue, forUserId)) return NOT_APPLICABLE;
    // A connected app's question is off the first list whatever the switch says: it stays the person's.
    const appQuestion = await connectedAppQuestionLink(db, { companyId, issueId: card.issue.id, id: interaction.id });
    if (appQuestion) {
      return refused("app_question_his_own", { forUserId, audienceReason, appQuestionSource: appQuestion.source });
    }
  } else {
    // The route checks the agent on entry. Recheck under lock, including all linked and payload tasks.
    if (input.lock && !await canActorReadApproval(db, actor, card.approval.id, companyId)) return NOT_APPLICABLE;
    if (!await canActorReadApproval(db, person, card.approval.id, companyId)) return NOT_APPLICABLE;
    const { resolveAttentionCardAudience } = await import("./attention-receipts.js");
    const fresh = await resolveAttentionCardAudience(db, companyId,
      { sourceKind: "approval", sourceId: card.approval.id }, Date.now(), { fresh: true });
    audienceReason = audienceIsPersonal(fresh?.audience, forUserId);
    if (!audienceReason || audienceReason === "addressee") return NOT_APPLICABLE;
    // assertMayResolveApproval for P: an approval another person's primary agent requested is theirs to decide.
    if (card.approval.requestedByAgentId && card.approval.requestedByAgentId !== agentId) {
      const requesterOwners = await primaryAgentOwners(db, companyId, card.approval.requestedByAgentId);
      if (requesterOwners.length > 0 && !requesterOwners.some((owner) => owner.userId === forUserId)) return NOT_APPLICABLE;
    }
  }

  const baseDetails = { forUserId, audienceReason };
  if (!preference.enabled) return refused("delegation_not_enabled", baseDetails);

  // P's inbox agent policy is a further limit.
  const [policy] = await db
    .select({ mode: userInboxAgentPolicies.mode, allowedAgentIds: userInboxAgentPolicies.allowedAgentIds })
    .from(userInboxAgentPolicies)
    .where(and(eq(userInboxAgentPolicies.companyId, companyId), eq(userInboxAgentPolicies.userId, forUserId)));
  if (policy?.mode === "disabled") return refused("inbox_management_disabled", baseDetails);
  if (policy?.mode === "allowlist" && !policy.allowedAgentIds.includes(agentId)) {
    return refused("inbox_agent_not_allowed", baseDetails);
  }

  // Origin A: P's own message in P's own chat with this agent started the run, and nothing else joined it. A message of
  // P's that waited behind a running turn and was promoted by the queue counts too: the answers ask for it.
  const origin = await evaluatePersonMessageOrigin(db, { companyId, agentId, runId, personUserId: forUserId,
    promotedChatMessage: true });
  if (!origin.ok) return refused(origin.code, baseDetails, origin.message);

  // None of P's primary agents raised it.
  const ownAgents = await personPrimaryAgentIds(db, companyId, forUserId);
  if (card.sourceKind === "issue_thread_interaction") {
    const interaction = card.interaction;
    // This agent, its run, or any other primary agent of the person raised it: the person's own word is needed.
    if (interaction.createdByAgentId === agentId || (interaction.sourceRunId && interaction.sourceRunId === runId)
      || (interaction.createdByAgentId && ownAgents.has(interaction.createdByAgentId))) {
      return refused("card_raised_by_owner_agent", baseDetails);
    }
    if (interaction.createdByUserId === forUserId && !interaction.createdByAgentId) return refused("card_raised_by_person", baseDetails);
    if (interaction.ownClickRequired) return refused("own_click_required", baseDetails);
    if (isChangeConsentCard(interaction)) return refused("change_consent_his_own", baseDetails);
    if (!await recordStillNames(db, forUserId, { kind: "card", companyId, id: interaction.id })) {
      return refused("not_recorded_as_theirs", baseDetails);
    }
    // The relay's own limits: a company cap of human_only for this kind, or a quality review, stays on-card.
    const payload = readObject(interaction.payload);
    if (payload.qualityReview || await companyCapRequiresHuman(db, companyId, interaction.kind)) return NOT_APPLICABLE;
    // Last, so that what these two say to do ("finish the turn", "their next message counts") helps.
    if (await wroteAgain(db, { companyId, runId, forUserId, origin })) return refused("person_wrote_again", baseDetails);
    if (await wroteOnIt(db, { companyId, runId, forUserId, origin }, { approvalId: null, taskIds: [card.issue.id] })) {
      return refused("person_wrote_on_it", baseDetails);
    }
    if (!await thereBeforeMessage(db, { companyId, runId, forUserId, origin, source: { kind: "card", id: interaction.id, payload } })) {
      return refused("newer_than_their_message", baseDetails);
    }
  } else {
    // Older approvals can name a different requester. Check both identities again under the approval lock.
    const submittedBy = await approvalSubmittedByAgentId(db, card.approval);
    for (const raisedBy of [card.approval.requestedByAgentId, submittedBy]) {
      if (raisedBy === agentId) return refused("approval_requester_excluded", baseDetails);
      if (raisedBy && ownAgents.has(raisedBy)) return refused("card_raised_by_owner_agent", baseDetails);
    }
    if (card.approval.ownClickRequired) return refused("own_click_required", baseDetails);
    // The wake's own query: a task that only the payload names is not linked. After it only the record, so every other
    // refusal keeps its code.
    const linkedTasks = await issueApprovalService(db).listIssuesForApproval(card.approval.id, { companyId });
    if (linkedTasks.length === 0) return refused("approval_without_linked_task", baseDetails);
    if (!await recordStillNames(db, forUserId, { kind: "approval", companyId, id: card.approval.id })) {
      return refused("not_recorded_as_theirs", baseDetails);
    }
    if (await wroteAgain(db, { companyId, runId, forUserId, origin })) return refused("person_wrote_again", baseDetails);
    if (await wroteOnIt(db, { companyId, runId, forUserId, origin }, { approvalId: card.approval.id, taskIds: linkedTasks.map(({ id }) => id) })) {
      return refused("person_wrote_on_it", baseDetails);
    }
    if (!await thereBeforeMessage(db, { companyId, runId, forUserId, origin, source: { kind: "approval", id: card.approval.id } })) {
      return refused("newer_than_their_message", baseDetails);
    }
  }

  return { kind: "eligible", forUserId, agentId, runId, originCommentId: origin.originCommentId, audienceReason };
}
