import { and, asc, eq, inArray, or } from "drizzle-orm";
import {
  agentApiKeys,
  agentWakeupRequests,
  agents,
  heartbeatRuns,
  issueComments,
  issues,
  nativeRunResults,
  primaryAgentLinks,
  type Db,
} from "@paperclipai/db";
import {
  PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES as ACT_CODES,
  PRIMARY_AGENT_LINK_REFUSAL_CODES as CODES,
  PRIMARY_AGENT_LINK_STORED_BLOCKS,
  agentApiKeyScopeSchema,
  isUuidLike,
  type AgentApiKeyScope,
  type PrimaryAgentLinkForAgent,
} from "@paperclipai/shared";
import { HttpError } from "../errors.js";
import { agentRunWritesRevoked } from "../agent-run-cancellation.js";
import { currentPrimaryAgentLinkSender, primaryAgentOwners, type AuthorizationActor } from "./authorization.js";
import { readNativeReviewAssignmentContext } from "./native-runtime/native-review-participant.js";
import { nativeRunKeyScope } from "./native-runtime/native-skill-test-scope.js";
import { evaluatePrimaryAgentLink, type PrimaryAgentLinkEvaluation } from "./primary-agent-links.js";
import { resolveActorSourceTrustForIssue } from "./source-trust.js";

/**
 * The sending side's checks for every call a primary agent makes over one of its person's links, in one place: a
 * live, task-bound run; a standard credential; the run's one responsible person is the link's person and the agent is
 * that person's current primary agent; the same again after the half's lock; a run that has not finished; a source
 * that is not low trust; and a half that is usable with both generations confirmed. Acts add where they may start
 * (`primaryAgentLinkActOrigin`). Messages take the same checks from here.
 */

/** The calling agent as the request authenticated it. */
export type PrimaryAgentLinkSenderActor = {
  companyId: string;
  agentId: string;
  runId: string;
  agentApiKeyId?: string | null;
  keyScope?: AgentApiKeyScope | null;
  onBehalfOfUserId?: string | null;
  authorizingUserId?: string | null;
  source?: AuthorizationActor["source"];
};

/** A refusal of an agent's own link route, answered as `{ error, code }`. */
export class PrimaryAgentLinkSenderRefusal extends HttpError {
  constructor(status: number, readonly code: string, message: string) {
    super(status, message, { code });
  }
}

export const refusePrimaryAgentLinkSender = (status: number, code: string, message: string) =>
  new PrimaryAgentLinkSenderRefusal(status, code, message);
const refuse = refusePrimaryAgentLinkSender;

function runTask(run: typeof heartbeatRuns.$inferSelect) {
  return run.nativeIssueId ?? run.issueId ?? run.contextSnapshot?.issueId ?? run.contextSnapshot?.taskId;
}

/** Only a standard agent credential uses links: never a scoped, bridged or test key. */
export function primaryAgentLinkStandardScope(actor: PrimaryAgentLinkSenderActor) {
  const scope = agentApiKeyScopeSchema.safeParse(actor.keyScope ?? { kind: "standard" });
  if (!scope.success || scope.data.kind !== "standard") {
    throw refuse(403, CODES.scopedCredential, "Only a standard agent credential can use primary agent links.");
  }
  return scope.data;
}

export type PrimaryAgentLinkRunContext = {
  run: typeof heartbeatRuns.$inferSelect;
  agent: typeof agents.$inferSelect;
  source: typeof issues.$inferSelect;
  responsibleUserId: string;
};

/** The live, task-bound run this call comes from, checked as a chat send checks it. With `lock`, the run and its task stay locked. */
export async function primaryAgentLinkLiveRun(tx: Db, actor: PrimaryAgentLinkSenderActor, lock: boolean): Promise<PrimaryAgentLinkRunContext> {
  if (![actor.companyId, actor.agentId, actor.runId].every(isUuidLike)) {
    throw refuse(403, CODES.runNotTaskBound, "An authenticated task run is required.");
  }
  const runWhere = and(eq(heartbeatRuns.id, actor.runId), eq(heartbeatRuns.companyId, actor.companyId), eq(heartbeatRuns.agentId, actor.agentId));
  const query = tx.select({ run: heartbeatRuns, agent: agents }).from(heartbeatRuns)
    .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, heartbeatRuns.companyId)))
    .where(runWhere);
  const [context] = lock ? await query.for("no key update") : await query;
  const sourceId = context && runTask(context.run);
  if (!context || typeof sourceId !== "string" || !isUuidLike(sourceId)) {
    throw refuse(403, CODES.runNotTaskBound, "Primary agent links require a task-bound run.");
  }
  const sourceQuery = tx.select().from(issues).where(and(eq(issues.id, sourceId), eq(issues.companyId, actor.companyId)));
  const [source] = lock ? await sourceQuery.for("update") : await sourceQuery;
  if (!source || context.run.status !== "running" || agentRunWritesRevoked(context.run)
    || source.assigneeAgentId !== actor.agentId || source.executionRunId !== actor.runId
    || (source.checkoutRunId && source.checkoutRunId !== actor.runId)
    || ["paused", "terminated", "pending_approval", "error"].includes(context.agent.status)) {
    throw refuse(403, CODES.runNotTaskBound, "This run no longer owns its task.");
  }
  if (nativeRunKeyScope({ contextSnapshot: context.run.contextSnapshot, issueId: source.id, workMode: source.workMode }).kind === "skill_test"
    || source.workMode !== "standard" || ["done", "cancelled"].includes(source.status)
    || readNativeReviewAssignmentContext(context.run.contextSnapshot)) {
    throw refuse(403, CODES.runNotTaskBound, "Primary agent links require an ordinary task in standard execution mode.");
  }
  const responsibleUserId = context.run.responsibleUserId?.trim() || null;
  if (!responsibleUserId) throw refuse(403, CODES.notAPrimaryAgent, "This run works for no one; only a person's primary agent can use their links.");
  return { run: context.run, agent: context.agent, source, responsibleUserId };
}

/**
 * The run's one responsible person, for whom this agent is now the primary agent, with the credential matching:
 * standard scope, issued for that person, not narrowed to anyone else, and (for a key) still live.
 */
export async function primaryAgentLinkBindPerson(
  tx: Db, actor: PrimaryAgentLinkSenderActor, context: PrimaryAgentLinkRunContext, scope: AgentApiKeyScope, lockKey: boolean,
) {
  const owners = await primaryAgentOwners(tx, actor.companyId, actor.agentId);
  if (owners.length === 0) throw refuse(403, CODES.notAPrimaryAgent, "Only a person's primary agent can use their links.");
  const person = context.responsibleUserId;
  if (!owners.some((owner) => owner.userId === person)
    || (actor.onBehalfOfUserId && actor.onBehalfOfUserId !== person)
    || (actor.authorizingUserId && actor.authorizingUserId !== person)) {
    throw refuse(403, CODES.responsiblePersonMismatch, "This run works for someone this agent is not the primary agent of.");
  }
  if (actor.agentApiKeyId) {
    const query = tx.select().from(agentApiKeys).where(and(eq(agentApiKeys.id, actor.agentApiKeyId),
      eq(agentApiKeys.companyId, actor.companyId), eq(agentApiKeys.agentId, actor.agentId)));
    const [key] = lockKey ? await query.for("share") : await query;
    const keyScope = key && !key.revokedAt && agentApiKeyScopeSchema.safeParse(key.scopeConfig ?? { kind: "standard" });
    if (!key || !keyScope || !keyScope.success || JSON.stringify(keyScope.data) !== JSON.stringify(scope)) {
      throw refuse(403, CODES.scopedCredential, "The agent key was revoked or its authority changed.");
    }
    if ((key.responsibleUserId?.trim() || null) !== person) {
      throw refuse(403, CODES.responsiblePersonMismatch, "The agent key works for another person than this run.");
    }
  }
  return person;
}

export function primaryAgentLinkAuthorizationActor(actor: PrimaryAgentLinkSenderActor, scope: AgentApiKeyScope): AuthorizationActor {
  return { type: "agent", companyId: actor.companyId, agentId: actor.agentId, runId: actor.runId, keyId: actor.agentApiKeyId,
    keyScope: scope, source: actor.source ?? "agent_jwt", onBehalfOfUserId: actor.onBehalfOfUserId ?? undefined,
    authorizingUserId: actor.authorizingUserId ?? undefined } as AuthorizationActor;
}

/** The refusal for a half that cannot be used now: stopped (a stored stop), needing a re-issue, or paused. */
export function primaryAgentLinkBlockedRefusal(evaluation: PrimaryAgentLinkEvaluation) {
  const blocks = evaluation.blocks;
  if (blocks.some((block) => PRIMARY_AGENT_LINK_STORED_BLOCKS.includes(block))) {
    return refuse(409, CODES.linkStopped, "This link is stopped.");
  }
  if (blocks.length === 1 && blocks[0] === "needs_reissue") return refuse(409, CODES.needsReissue, "This link needs an instance admin to re-issue it.");
  return refuse(409, CODES.linkPaused, "This link is paused.");
}

export type PrimaryAgentLinkSenderCheck = {
  context: PrimaryAgentLinkRunContext;
  person: string;
  evaluation: PrimaryAgentLinkEvaluation;
  scope: AgentApiKeyScope;
};

/**
 * Every sending check, inside the caller's transaction, with the half's row lock held at the end: the run, the person
 * and the credential; the link is this person's (else `not_link_person` or `responsible_person_mismatch`); then,
 * after the lock, the run, the person, the credential and the current sender again; a run that has not finished; and
 * a source that is not low trust. The half's own state (usable, confirmed) is left to the caller, which decides
 * whether a repeat may still be answered.
 */
export async function checkPrimaryAgentLinkSender(
  tx: Db, actor: PrimaryAgentLinkSenderActor, linkId: string, scope: AgentApiKeyScope,
): Promise<PrimaryAgentLinkSenderCheck> {
  const initial = await primaryAgentLinkLiveRun(tx, actor, false);
  await primaryAgentLinkBindPerson(tx, actor, initial, scope, false);
  const [linkRow] = await tx.select().from(primaryAgentLinks).where(and(eq(primaryAgentLinks.id, linkId), eq(primaryAgentLinks.companyId, actor.companyId)));
  if (!linkRow) throw refuse(404, "not_found", "Link not found.");
  if (linkRow.userId !== initial.responsibleUserId) {
    const owners = await primaryAgentOwners(tx, actor.companyId, actor.agentId);
    if (!owners.some((owner) => owner.userId === linkRow.userId)) throw refuse(403, CODES.notLinkPerson, "This link belongs to a person this agent is not the primary agent of.");
    throw refuse(403, CODES.responsiblePersonMismatch, "This run works for another person than the link's.");
  }
  const evaluation = await evaluatePrimaryAgentLink(tx, actor.companyId, linkId, { lock: true });
  if (!evaluation) throw refuse(404, "not_found", "Link not found.");
  // After the lock: the run, the person, the credential and the sender, again.
  const context = await primaryAgentLinkLiveRun(tx, actor, true);
  const person = await primaryAgentLinkBindPerson(tx, actor, context, scope, true);
  if (person !== evaluation.link.userId
    || !await currentPrimaryAgentLinkSender(tx, primaryAgentLinkAuthorizationActor(actor, scope), actor.companyId, evaluation.link)) {
    throw refuse(403, CODES.notLinkPerson, "This agent is not the current primary agent of the link's person.");
  }
  const [finished] = await tx.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, actor.companyId), eq(nativeRunResults.runId, actor.runId), eq(nativeRunResults.schemaStatus, "accepted"),
  )).limit(1);
  if (finished) throw refuse(403, CODES.runNotTaskBound, "Use the link before finishing the run.");
  const sourceTrust = await resolveActorSourceTrustForIssue({ db: tx, issue: context.source,
    actor: { actorType: "agent", actorId: actor.agentId, agentId: actor.agentId, runId: actor.runId } });
  if (sourceTrust) throw refuse(403, CODES.sourcePrivate, "Output of a low-trust run cannot be sent to another company.");
  return { context, person, evaluation, scope };
}

/** The calling primary agent's own links, for the run's one responsible person. Nothing about the other company but its label. */
export async function listPrimaryAgentLinksForAgent(db: Db, actor: PrimaryAgentLinkSenderActor): Promise<PrimaryAgentLinkForAgent[]> {
  const scope = primaryAgentLinkStandardScope(actor);
  const context = await primaryAgentLinkLiveRun(db, actor, false);
  const person = await primaryAgentLinkBindPerson(db, actor, context, scope, false);
  const rows = await db.select({ id: primaryAgentLinks.id }).from(primaryAgentLinks).where(and(
    eq(primaryAgentLinks.companyId, actor.companyId), eq(primaryAgentLinks.userId, person),
  )).orderBy(asc(primaryAgentLinks.madeAt), asc(primaryAgentLinks.id));
  const links: PrimaryAgentLinkForAgent[] = [];
  for (const { id } of rows) {
    const evaluation = await evaluatePrimaryAgentLink(db, actor.companyId, id, { record: false });
    if (!evaluation || evaluation.link.primaryAgentId !== actor.agentId) continue;
    const { link, blocks } = evaluation;
    const stopped = blocks.some((block) => PRIMARY_AGENT_LINK_STORED_BLOCKS.includes(block));
    const state: PrimaryAgentLinkForAgent["state"] = stopped ? "stopped"
      : blocks.some((block) => block !== "needs_reissue") ? "paused"
        : blocks.includes("needs_reissue") ? "needs_reissue"
          : link.peerRefusal ? (link.peerRefusal === "stopped" ? "stopped" : "paused")
            : evaluation.pairConfirmed ? "open" : "waiting_for_peer";
    links.push({ linkId: link.id, peerCompanyLabel: link.peerCompanyLabel, state, threadIssueId: link.threadIssueId });
  }
  return links;
}

// ---- Where an act may start ----

const CONVERSATION_COMMENT_KEY = "conversation-comment:";

type WakeReceipt = typeof agentWakeupRequests.$inferSelect;

/** One recorded input of the run, read only from the server's own receipt: a person's chat message in this chat, or not. */
function personChatMessage(receipt: WakeReceipt, chatId: string, person: string): string | null {
  const key = receipt.idempotencyKey ?? "";
  const commentId = key.startsWith(CONVERSATION_COMMENT_KEY) ? key.slice(CONVERSATION_COMMENT_KEY.length) : null;
  if (!commentId || !isUuidLike(commentId)) return null;
  if (receipt.requestedByActorType !== "user" || receipt.requestedByActorId !== person) return null;
  if (receipt.reason !== "issue_commented" || receipt.payload?.issueId !== chatId || receipt.payload?.commentId !== commentId) return null;
  return commentId;
}

/** Why a run's initiating receipt is not a person's chat message, for its own refusal code. */
function originKind(run: typeof heartbeatRuns.$inferSelect, receipt: WakeReceipt) {
  const key = receipt.idempotencyKey ?? "";
  const reason = receipt.reason ?? "";
  if (run.contextSnapshot?.retryOfRunId || key.startsWith("task-retry:") || /retry/i.test(reason)) return ACT_CODES.originRetry;
  if (/continu/i.test(reason) || /continu/i.test(key) || run.contextSnapshot?.continuationOf) return ACT_CODES.originContinuation;
  if (["timer", "routine", "automation", "schedule"].includes(receipt.source) || /monitor|routine|schedule|timer|heartbeat/i.test(reason)) {
    return ACT_CODES.originScheduled;
  }
  return ACT_CODES.originNotPerson;
}

/**
 * Where an act may start: only when the server's own records show that this run's initiating delivery was a message the
 * person wrote in the person's own chat with this primary agent, in this company. The run's task is that chat; its
 * initiating wake receipt is the chat's delivery of one comment, requested by the person, for this chat; every other
 * receipt delivered into the run, and every comment the run names, is the person's own message in the same chat. A
 * missing record, a routine, monitor or continuation wake, a retry, or any input the person did not write refuses it.
 * A later wake the person did not start cannot act: the primary agent asks the person again.
 */
export async function primaryAgentLinkActOrigin(tx: Db, input: { context: PrimaryAgentLinkRunContext; agentId: string; person: string }) {
  const { run, source } = input.context;
  if (source.conversationAgentId !== input.agentId || source.conversationUserId !== input.person || source.companyId !== run.companyId) {
    throw refuse(403, ACT_CODES.originNotChat, "An act starts only from the person's own chat with this primary agent.");
  }
  if (!run.wakeupRequestId) throw refuse(403, ACT_CODES.originMissing, "This run has no recorded start; ask the person again in their chat.");
  const receipts = await tx.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    or(eq(agentWakeupRequests.runId, run.id), eq(agentWakeupRequests.id, run.wakeupRequestId)),
  )).orderBy(asc(agentWakeupRequests.requestedAt));
  const initiating = receipts.find((receipt) => receipt.id === run.wakeupRequestId);
  if (!initiating || (initiating.runId !== null && initiating.runId !== run.id)) {
    throw refuse(403, ACT_CODES.originMissing, "This run has no recorded start; ask the person again in their chat.");
  }
  if (run.contextSnapshot?.retryOfRunId) throw refuse(403, ACT_CODES.originRetry, "A retried run cannot act; ask the person again in their chat.");
  if (!personChatMessage(initiating, source.id, input.person)) {
    const code = originKind(run, initiating);
    throw refuse(403, code, "This run was not started by the person's own message in their chat; ask the person again.");
  }
  const commentIds = new Set<string>();
  for (const receipt of receipts) {
    const commentId = personChatMessage(receipt, source.id, input.person);
    if (!commentId) throw refuse(403, ACT_CODES.originMixedInputs, "This run also holds input the person did not write; ask the person again.");
    commentIds.add(commentId);
  }
  const named = [run.contextSnapshot?.wakeCommentIds, run.contextSnapshot?.wakeCommentId, run.contextSnapshot?.commentId].flat()
    .filter((value): value is string => typeof value === "string");
  for (const id of named) {
    if (!isUuidLike(id)) throw refuse(403, ACT_CODES.originMixedInputs, "This run also holds input the person did not write; ask the person again.");
    commentIds.add(id);
  }
  const comments = await tx.select({ id: issueComments.id, authorUserId: issueComments.authorUserId, authorAgentId: issueComments.authorAgentId,
    issueId: issueComments.issueId, companyId: issueComments.companyId })
    .from(issueComments).where(inArray(issueComments.id, [...commentIds]));
  if (comments.length !== commentIds.size || comments.some((comment) => comment.issueId !== source.id || comment.companyId !== run.companyId
    || comment.authorUserId !== input.person || comment.authorAgentId)) {
    throw refuse(403, ACT_CODES.originMixedInputs, "This run also holds input the person did not write; ask the person again.");
  }
}
