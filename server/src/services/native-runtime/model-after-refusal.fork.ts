import { and, desc, eq, gt, inArray, sql } from "drizzle-orm";
import { models as claudeModels } from "@paperclipai/adapter-claude-local";
import { models as codexModels } from "@paperclipai/adapter-codex-local";
import { activityLog, agents, chatConversations, connectionGrants, type Db, heartbeatRuns, issueComments, issues, statusDecisions, toolConnections } from "@paperclipai/db";
import { type AiConnectionBinding, aiConnectionBindingSchema, aiConnectionMetadataSchema, type InstanceGeneralSettings, type ModelAfterRefusalEntry, type ModelAfterRefusalList, type ModelAfterRefusalReviewers, type ProviderFailure, readProviderFailure } from "@paperclipai/shared";
import { HttpError, unprocessable } from "../../errors.js";
import { logger } from "../../middleware/logger.js";
import { parseObject } from "../../adapters/utils.js";
import { hasPiTaskModelChoice, isNativePiAgent, assertAgentTaskModelPolicy, validatePiGatewayModelSelection } from "../../adapters/pi-model-selection.js";
import { persistActivity, publishActivity, type ActivityPublication } from "../activity-log.js";
import { isConversation } from "../agent-conversations.js";
import { aiConnectionService } from "../ai-connections.js";
import { sameModelRoute } from "../heartbeat/model-route.fork.js";
import { isQualifiedPiSessionModel } from "../heartbeat/session-fingerprint-inputs.js";
import { instanceSettingsService } from "../instance-settings.js";
import { insertIssueComment } from "../issue-comment-writes.js";
import { issueContextUsage } from "../issue-context-usage.js";
import { getModelAnswerNames } from "../model-answer-names.fork.js";
import { stableHash } from "../tool-catalog-hash.js";
import { isOpenAiFlagRefusal, isPiPolicyRefusal, PROVIDER_POLICY_REFUSAL } from "./native-provider-failure.js";
import { type PiRefusal, readRefusedRunsBefore } from "./native-provider-failure-evidence.js";
import { isFailedTurnContinuationRun } from "./native-failed-turn-continuation.js";
import { applyPiChatModelCorrection } from "./pi-chat-model-retry.js";
import { PI_TASK_LEVEL_KEYS } from "./provider-profile.js";

/**
 * Fork: after a provider refused a task's turn, the task goes on by itself on another model, in the same conversation. The
 * company's list (general setting `modelAfterRefusal`) names the model that follows a refusing one; an empty list changes nothing.
 *
 * A model that the list has an entry for, to one that has not refused the text, gets a refused text no second time: it goes on
 * there at the first refusal, or the task is held. An entry with `sameModelFirst` lets an OpenAI model's first flag after some work
 * have its one more turn before it acts. Without such an entry the model that ran decides. A Claude model's refusal holds the
 * task, because it repeats. An OpenAI model's first flag is often a false alarm that the same model passes on the next try: after
 * some work it gets one more turn, and the second flag in a row holds the task. A text that is flagged before any work is not asked
 * again. Any other model has no rule here.
 *
 * The second model is written where a person sees and changes it: the task's own model choice. It holds for the rest of the
 * conversation: a new one, or another model in the agent's settings, ends it (modelAfterRefusalForRun). A choice that a person
 * made is never replaced. When the second model refuses too, the task is held; it never goes to a third.
 *
 * After one refusal the text may go once to another model, of the same provider or of another one, and never back to a model that
 * refused it. So the server changes a task's model once, however many turns have worked since and in whatever conversation. The next
 * refusal holds the task, whichever model it comes from, and an entry that leads to a model which has refused on this task does not act.
 *
 * A gateway can answer a name with another model, and two names with one. The model that answered counts, as the provider names
 * it: the list is read by it first and by the asked name second, and a next name that the refusing model answers is passed over.
 *
 * Work whose text must stay with its model, such as tests that try to break in to one's own protection, carries a mark on the task or
 * on the agent (KEEPS_ITS_MODEL). The server then changes no model, whatever the list says.
 *
 * A review of a pull request has entries of its own, because it must not come from the model that wrote the work: it never takes
 * the entries of other work. Without one it stops, and what waited for that turn does not ask the refused text again.
 *
 * An entry can say how many tasks it may move in a day. After them a task is held as without a list, and the task says why.
 *
 * An entry can name the AI connection of the next model. Another connection is another account, which otherwise ends a
 * conversation (conversation-keep-rule.fork.ts, no. 3). This step alone keeps it, and only between two connections that the
 * company shares, never from or to a person's own login. The connection belongs to the choice: it ends with it.
 */
export type ServerConnection = {
  binding: AiConnectionBinding;
  /** The accounts this conversation ran on before, by their grants. */
  heldBy: string[];
};

export type ModelAfterRefusal = {
  from: string; to: string; effort: Effort | null;
  /** The model that refused, by both its names. */
  refused: Asked;
  /** The task's settings this was decided on. The committer compares them under the task's lock. */
  overridesDigest: string;
  /** The agent's own model, level and connection at that moment: a later change of them ends the choice. */
  agentChoice: string;
  connection: ServerConnection | null;
  /** Whose conversation this is. Another agent, or another conversation of the same one, does not take the choice over. */
  conversation: { agentId: string; sessionId: string | null };
  /** The entry of the list that says so, and how many changes it may make in a day. */
  entry: Pick<ModelAfterRefusalEntry, "from" | "to" | "review" | "perDay">;
  /** One line for the person who reads the task: the model changed, and the conversation went to the next one's provider with it. */
  notice: string;
};

/** What a refused turn asks of the task. */
export type RefusedTurn = {
  /** OpenAI's flag after some work. */
  flagged: boolean;
  /** The refused runs before it in the row. Without one a first flag goes on once on the same model. */
  before: string[];
  next: ModelAfterRefusal | null;
  /** Why the task is held, for the person or agent who reads it. */
  stop: string | null;
  /** A review: its stop says so. */
  review: boolean;
};

type Effort = NonNullable<ModelAfterRefusalEntry["effort"]>;
const EFFORTS: readonly unknown[] = ["off", "minimal", "low", "medium", "high", "xhigh", "max"] satisfies Effort[];
const ACTOR = "model-after-refusal", CHOSEN = "model_after_refusal", ENDED = "model_after_refusal_ended";
type Run = typeof heartbeatRuns.$inferSelect;
type Issue = typeof issues.$inferSelect;

/** Tasks only in this version: a chat stays as it is. */
export const refusalRuleCovers = (issue: Parameters<typeof isConversation>[0]) => !isConversation(issue);

/** A model by the name it was asked for, and by the name it answered to when that is known. Both as route/model. */
type Asked = { asked: string; answered: string | null };
const same = (a: Asked, b: Asked) => a.asked === b.asked || (a.answered ?? a.asked) === (b.answered ?? b.asked);

function answeredBy(asked: string, name: string | null): Asked {
  // A provider can add a date to the name of the model that was asked for: that is the same model.
  const id = name?.trim().replace(/-(?:\d{8}|\d{4}-\d{2}-\d{2})$/, "");
  return { asked, answered: id ? `${asked.slice(0, asked.indexOf("/"))}/${id}` : null };
}

const idOf = (model: string) => model.slice(model.lastIndexOf("/") + 1);
/** Both providers' refusals carry one code, so the model that ran tells them apart. */
function familyOf({ asked, answered }: Asked, failure: ProviderFailure | null): "claude" | "openai" | null {
  for (const model of answered ? [answered, asked] : [asked]) {
    if (/^claude-/.test(idOf(model))) return "claude";
    if (/^(?:gpt-|codex-|o\d)/.test(idOf(model))) return "openai";
  }
  return isOpenAiFlagRefusal(failure) ? "openai" : null;
}

/** The model's name as the page writes it: the operator's own name for the asked one, then the label of the model lists. */
function modelName({ asked, answered }: Asked) {
  const id = (model: string) => model.slice(model.indexOf("/") + 1), answering = id(answered ?? asked);
  return getModelAnswerNames().find(answer => answer.saved === id(asked))?.shown
    ?? [...claudeModels, ...codexModels].find(entry => entry.id === answering)?.label ?? answering;
}

const reason = (failure: ProviderFailure | null) => {
  const line = failure?.message.trim().split(/\r?\n/)[0]?.trim() ?? "";
  return line ? ` ("${Array.from(line).slice(0, 200).join("")}")` : "";
};
const providerOf = (run: Run) =>
  parseObject((run.runnerProfileJson as { nativeExecutionInput?: { provider?: unknown } } | null)?.nativeExecutionInput?.provider);
const modelOf = (run: Run) => {
  const { model } = providerOf(run);
  return isQualifiedPiSessionModel(model) ? model : null;
};
const launchedModel = sql<string | null>`${heartbeatRuns.runnerProfileJson} #>> '{nativeExecutionInput,provider,model}'`;
const answeringModel = sql<string | null>`${heartbeatRuns.runnerProfileJson} #>> '{providerResponseModel,name}'`;
/** How many of the newest runs are looked at for the last answer to a name. A refusal is rare, and the reads stop there. */
const RECENT_RUNS = 300;

/** What answered last to this name among the newest runs of the task, or of the company. */
async function lastAnswer(db: Db, companyId: string, asked: string, taskId: string | null): Promise<string | null> {
  const recent = db.select({ asked: launchedModel.as("asked"), name: answeringModel.as("name"), at: heartbeatRuns.createdAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), taskId ? eq(heartbeatRuns.nativeIssueId, taskId) : undefined))
    .orderBy(desc(heartbeatRuns.createdAt)).limit(RECENT_RUNS).as("recent");
  const [found] = await db.select({ name: recent.name }).from(recent).where(and(eq(recent.asked, asked), sql`${recent.name} is not null`)).orderBy(desc(recent.at)).limit(1);
  return found?.name ?? null;
}

/** Which model refused this run: the provider's word on the refused turn, then with its counts, then its last answer to that name on this task. */
async function refusingModel(db: Db, run: Run, refusal: PiRefusal): Promise<Asked | null> {
  const asked = modelOf(run), counted = parseObject(parseObject(run.runnerProfileJson).providerResponseModel).name;
  return asked ? answeredBy(asked, refusal.answeredModel ?? (typeof counted === "string" ? counted : await lastAnswer(db, run.companyId, asked, run.nativeIssueId))) : null;
}

/** The mark: a label of the task (`kvLabels`), or an entry with the same name and value in the agent's `metadata`. */
export const KEEPS_ITS_MODEL = { key: "model-change", value: "never" } as const;
const keepsItsModel = (issue: Pick<Issue, "kvLabels">, agent: { metadata: unknown }) =>
  [issue.kvLabels, parseObject(agent.metadata)].some(marks => Object.hasOwn(marks, KEEPS_ITS_MODEL.key) && marks[KEEPS_ITS_MODEL.key] === KEEPS_ITS_MODEL.value);

/** A company's list: the models alone, or beside what counts as a review there. */
const modelsOf = (list: ModelAfterRefusalList | undefined): readonly ModelAfterRefusalEntry[] => Array.isArray(list) ? list : list?.models ?? [];
const reviewersOf = (list: ModelAfterRefusalList | undefined): ModelAfterRefusalReviewers => Array.isArray(list) ? {} : list?.reviewers ?? {};

/** A review: a task that GitHub's own thread of a pull request opened, any work of an agent that the company's list names, or a
 * task with the label that it names. Nothing else is known as one. */
async function isReview(db: Db, issue: Issue, { agents: reviewerIds, taskLabel }: ModelAfterRefusalReviewers): Promise<boolean> {
  if (reviewerIds?.includes(issue.assigneeAgentId!) || (taskLabel && Object.hasOwn(issue.kvLabels, taskLabel.key) && issue.kvLabels[taskLabel.key] === taskLabel.value)) return true;
  const [thread] = await db.select({ id: chatConversations.id }).from(chatConversations).where(and(eq(chatConversations.companyId, issue.companyId),
    eq(chatConversations.issueId, issue.id), sql`${chatConversations.externalThreadId} like 'github:%' and ${chatConversations.externalThreadId} not like '%:issue:%'`)).limit(1);
  return thread !== undefined;
}

/** Whether this run's refusal holds a review for a person. A task that was in review or in the backlog stays there. A message of a person that comes after it starts the task again. */
export async function heldAfterRefusedReview(db: Db, input: { companyId: string; issueId: string; runId: string }): Promise<boolean> {
  const [issue] = await db.select({ issue: issues }).from(issues).innerJoin(statusDecisions, and(eq(statusDecisions.issueId, issues.id), eq(statusDecisions.companyId, issues.companyId)))
    .where(and(eq(issues.id, input.issueId), eq(issues.companyId, input.companyId), inArray(issues.status, ["blocked", "in_review", "backlog"]),
      eq(statusDecisions.runId, input.runId), eq(statusDecisions.reasonCode, PROVIDER_POLICY_REFUSAL))).limit(1);
  if (!issue) return false;
  return isReview(db, issue.issue, reviewersOf((await instanceSettingsService(db).getGeneral()).modelAfterRefusal?.[input.companyId]));
}

/** How many tasks of the company this entry moved in the last 24 hours, by the tasks' own history. */
export async function changesOfEntry(db: Pick<Db, "select">, companyId: string, entry: ModelAfterRefusal["entry"]): Promise<number> {
  // The literals are those of activity_log_company_issue_created_idx.
  const [row] = await db.select({ count: sql<number>`count(*)::int` }).from(activityLog).where(and(eq(activityLog.companyId, companyId),
    sql`${activityLog.entityType} = 'issue' and ${activityLog.action} = 'issue.updated'`, gt(activityLog.createdAt, new Date(Date.now() - 24 * 60 * 60_000)),
    eq(activityLog.actorType, "system"), eq(activityLog.actorId, ACTOR), sql`${activityLog.details}->>'source' = ${CHOSEN}`,
    sql`${activityLog.details}->'entry' @> ${JSON.stringify({ from: entry.from, to: entry.to })}::jsonb`,
    sql`(${activityLog.details}->'entry' ? 'review') = ${entry.review === true}`));
  return row!.count;
}

/** Every model that refused a turn of this task, whoever ran it and in whatever conversation. */
async function refusedOnTask(db: Db, issue: Pick<Issue, "id" | "companyId">): Promise<Asked[]> {
  const failure = sql<unknown>`${heartbeatRuns.resultJson}->'providerFailure'`;
  const runs = await db.select({ asked: launchedModel, name: answeringModel, failure }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, issue.companyId),
    eq(heartbeatRuns.nativeIssueId, issue.id), sql`${failure} is not null`));
  const models = new Map(runs.flatMap(({ asked, name, failure }) => isQualifiedPiSessionModel(asked) && isPiPolicyRefusal(readProviderFailure(failure)) ? [[`${asked} ${name}`, { asked, name }] as const] : []));
  return Promise.all([...models.values()].map(async ({ asked, name }) => answeredBy(asked, name ?? await lastAnswer(db, issue.companyId, asked, issue.id))));
}

/** The server's one change of this task's model: the model that had refused and the next one, as far as the history tells them. */
type Change = { from: Asked; to: Asked } | "unknown";
/** That change, or null. A change to a name that the refusing model itself answered was none. */
async function changeMade(db: Db, issue: Pick<Issue, "id" | "companyId">, known: readonly Asked[]): Promise<Change | null> {
  const changes = await db.select({ details: activityLog.details }).from(activityLog).where(and(eq(activityLog.companyId, issue.companyId), eq(activityLog.entityType, "issue"),
    eq(activityLog.entityId, issue.id), eq(activityLog.action, "issue.updated"), eq(activityLog.actorId, ACTOR), sql`${activityLog.details}->>'source' = ${CHOSEN}`));
  for (const { details } of changes) {
    const to = parseObject(parseObject(details?.assigneeAdapterOverrides).adapterConfig).model, refused = details?.refused as Asked | undefined;
    if (typeof to !== "string" || !refused) return "unknown";
    const model = known.find(one => one.asked === to) ?? answeredBy(to, await lastAnswer(db, issue.companyId, to, issue.id));
    if (!same(refused, model)) return { from: refused, to: model };
  }
  return null;
}

/** That change in one sentence, for the person who reads why the task is held. */
function wentOn(change: Change): string {
  const next = change === "unknown" ? null : familyOf(change.to, null);
  const another = change !== "unknown" && familyOf(change.from, null) === next;
  return `It went on once on ${next === "claude" ? `${another ? "another" : "a"} Claude model` : next === "openai" ? `${another ? "another" : "an"} OpenAI model` : "another model"}.`;
}

type NextModel = { entry: ModelAfterRefusalEntry; model: Asked };
/** The next model by the list: the first entry for the refusing model, by the name that answered and then by the asked one, that leads to
 * a model which has not refused this task's text. Whose it is does not matter. A next name that the refusing model itself answers leads
 * to the entries after it. Without one: the models that the entries lead to, which have all refused. */
async function nextModel(db: Db, companyId: string, list: readonly ModelAfterRefusalEntry[], refusing: Asked, refused: readonly Asked[]): Promise<NextModel | { passed: string[] }> {
  const seen = new Set<ModelAfterRefusalEntry>(), from = [refusing];
  for (let at = from.shift(); at; at = from.shift()) {
    const { answered, asked } = at;
    for (const entry of [...list.filter(item => item.from === answered), ...list.filter(item => item.from === asked)]) {
      if (seen.has(entry)) continue;
      seen.add(entry);
      const model = answeredBy(entry.to, await lastAnswer(db, companyId, entry.to, null));
      if (!refused.some(one => same(one, model))) return { entry, model };
      if (same(refusing, model)) from.push(model);
    }
  }
  return { passed: [...seen].map(entry => entry.to) };
}

/** What the log says of an error: its class and code. Its message can hold a provider's or a person's own words. */
function errorLabels(error: unknown) {
  const code = [(error as { details?: { code?: unknown } } | null)?.details?.code, (error as { code?: unknown } | null)?.code].find(value => typeof value === "string" && /^[\w.-]{1,80}$/.test(value));
  return { errorClass: error instanceof Error ? error.constructor.name : typeof error, errorCode: code ?? null, ...(error instanceof HttpError ? { errorStatus: error.status } : {}) };
}

const STEP = "Change the text and start a fresh session, or give the work to another agent.";

/** The model and level that these settings (an agent's, or a task's own) name. */
const modelChoiceOf = (settings: unknown) => {
  const config = parseObject(parseObject(settings).adapterConfig);
  return stableHash(Object.fromEntries(["model", ...PI_TASK_LEVEL_KEYS].map(key => [key, config[key] ?? null])));
};

/** Every writer of the task's settings that names them leaves them in the task's history, newest first here. */
const settingsHistory = (db: Pick<Db, "select">, issue: Pick<Issue, "id" | "companyId">) => db.select({ type: activityLog.actorType, id: activityLog.actorId,
  details: activityLog.details }).from(activityLog).where(and(
  eq(activityLog.companyId, issue.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issue.id),
  inArray(activityLog.action, ["issue.updated", "issue.reassigned"]), sql`${activityLog.details} ? 'assigneeAdapterOverrides'`,
)).orderBy(desc(activityLog.createdAt), desc(activityLog.id));

const agentChoiceOf = (agent: { adapterConfig: unknown; runtimeConfig: unknown }) =>
  stableHash([modelChoiceOf(agent), parseObject(agent.runtimeConfig).aiConnection ?? null]);

/** Room that one shortening of the conversation needs: what Pi keeps free for it by default. */
const ROOM_TO_SHORTEN = 16_384;

const withConnection = <A extends { runtimeConfig: unknown }>(agent: A, connection: ServerConnection | null | undefined): A =>
  connection ? { ...agent, runtimeConfig: { ...parseObject(agent.runtimeConfig), aiConnection: connection.binding } } : agent;

/** The company's own account on this connection of the company's. Null for a person's login, another company's or none. */
async function sharedConnection(db: Pick<Db, "select">, companyId: string, connectionId: string): Promise<{ binding: AiConnectionBinding; name: string } | null> {
  const [found] = await db.select({ name: toolConnections.name, config: toolConnections.config, grantId: connectionGrants.id }).from(toolConnections)
    .innerJoin(connectionGrants, and(eq(connectionGrants.connectionId, toolConnections.id), eq(connectionGrants.companyId, companyId), eq(connectionGrants.kind, "organization")))
    .where(and(eq(toolConnections.id, connectionId), eq(toolConnections.companyId, companyId), eq(toolConnections.connectionPurpose, "ai"))).limit(1);
  const metadata = aiConnectionMetadataSchema.safeParse(found?.config.ai).data;
  const binding = found && metadata && aiConnectionBindingSchema.safeParse({ provider: metadata.provider, method: metadata.method, mode: "shared", connectionId, grantId: found.grantId }).data;
  return binding ? { binding, name: found.name } : null;
}

/** When the list is saved: each connection it names is one that this company shares. */
export async function assertModelAfterRefusalConnections(db: Pick<Db, "select">, lists: InstanceGeneralSettings["modelAfterRefusal"]) {
  for (const [companyId, list] of Object.entries(lists ?? {})) {
    for (const { connectionId, to } of modelsOf(list)) {
      if (connectionId && !await sharedConnection(db, companyId, connectionId)) throw unprocessable(`The connection named for ${to} is not an AI connection that this company shares.`);
    }
    const reviewerIds = [...new Set(reviewersOf(list).agents ?? [])];
    const known = reviewerIds.length ? new Set((await db.select({ id: agents.id }).from(agents).where(and(eq(agents.companyId, companyId), inArray(agents.id, reviewerIds)))).map(agent => agent.id)) : new Set<string>();
    const unknown = reviewerIds.filter(id => !known.has(id));
    if (unknown.length) throw unprocessable(`These reviewers are not agents of this company: ${unknown.join(", ")}.`);
  }
}

/** Why the conversation has no room on the next model, or null. Its size is the provider's last count of it. */
async function noRoom(db: Db, run: Run, contextWindow: number): Promise<string | null> {
  const usage = await issueContextUsage(db, run.companyId, { id: run.nativeIssueId!, assigneeAgentId: run.agentId });
  if (usage && usage.sessionId === run.nativeSessionId) return usage.usedTokens + ROOM_TO_SHORTEN <= contextWindow ? null
    : `the conversation has ${usage.usedTokens} tokens and does not fit it with room for one shortening (it holds ${contextWindow})`;
  // Without a count only a conversation that no turn has answered yet is known to be small.
  const [answered] = run.nativeSessionId ? await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.nativeSessionId, run.nativeSessionId), eq(heartbeatRuns.status, "succeeded"))).limit(1) : [];
  return answered ? "the size of the conversation is not known" : null;
}

type HistoryEntry = Awaited<ReturnType<typeof settingsHistory>>[number];
/** The server's choice stands: its entry is the last, and the task still names that model. */
const isServersChoice = (last: HistoryEntry | undefined, overrides: unknown) => last?.type === "system" && last.id === ACTOR && last.details?.source === CHOSEN
  && modelChoiceOf(last.details.assigneeAdapterOverrides) === modelChoiceOf(overrides);

const conversationOf = (choice: HistoryEntry) => parseObject(choice.details?.conversation) as { agentId?: string; sessionId?: string | null };
const connectionOf = (choice: HistoryEntry | undefined) => (choice?.details?.connection ?? null) as ServerConnection | null;

/** Who wrote the task's settings last. Without an entry they are from the task's creation. What cannot be told counts as a person's. */
async function lastWriter(db: Db, issue: Issue): Promise<"agent" | "server" | "person"> {
  const [last] = await settingsHistory(db, issue).limit(1);
  if (isServersChoice(last, issue.assigneeAdapterOverrides)) return "server";
  if (last?.type === "system" && last.id === ACTOR && last.details?.source === CHOSEN) return "person";
  // An ended choice put back what stood before it: that is its writer's again.
  const [writer] = last?.type === "system" && last.id === ACTOR
    ? (await settingsHistory(db, issue).limit(50)).filter(entry => !(entry.type === "system" && entry.id === ACTOR)) : [last];
  if (writer) return writer.type === "agent" ? "agent" : "person";
  return issue.createdByAgentId && !issue.createdByUserId ? "agent" : "person";
}

/** Decided before the status decision, from this run's own typed refusal, before or after output. */
export async function readRefusedTurn(db: Db, input: { run: Run; issue: Issue; failure: ProviderFailure | null; refusal: PiRefusal }): Promise<RefusedTurn | null> {
  const { run, issue, failure, refusal } = input;
  if (!refusalRuleCovers(issue)) return null;
  const from = modelOf(run);
  const refusing = from ? await refusingModel(db, run, refusal) : null;
  const family = refusing && issue.assigneeAgentId === run.agentId ? familyOf(refusing, failure) : null;
  const before = await readRefusedRunsBefore(db, run);
  const result: RefusedTurn = { flagged: (family === "openai" || isOpenAiFlagRefusal(failure)) && !refusal.beforeWork, before: before.map(row => row.run.id), next: null, stop: null, review: false };
  const firstFlag = family === "openai" && before.length === 0 && !refusal.beforeWork;
  // After a first flag in a turn that had done some work nothing is held as long as the list names nobody: it goes on once on the same model.
  let onceMore = firstFlag;
  const held = (stop: string) => onceMore ? result : { ...result, stop: `${stop} ${STEP}` };
  const companyList = (await instanceSettingsService(db).getGeneral()).modelAfterRefusal?.[issue.companyId], entries = modelsOf(companyList);
  if (issue.assigneeAgentId !== run.agentId) return result;
  const [agent] = await db.select().from(agents).where(and(eq(agents.id, run.agentId), eq(agents.companyId, run.companyId)));
  if (!agent || !isNativePiAgent(agent)) return result;
  const review = await isReview(db, issue, reviewersOf(companyList)), list = entries.filter(entry => (entry.review === true) === review);
  result.review = review;
  if (!from || !refusing) return result;
  const times = family === "openai" && before.length > 0 ? " twice" : "";
  const refused = `${modelName(refusing)} refused the task's text${times}${reason(failure)}.`;
  // Without a list no model changes, but a Claude model that refused after some work is not asked again: its refusal repeats.
  if (entries.length === 0 || (list.length === 0 && !review)) return family === "claude" && !refusal.beforeWork ? held(refused) : result;
  if (keepsItsModel(issue, agent)) return family ? held(`${refused} This work is marked to stay on its model.`) : result;

  const earlier = (await Promise.all(before.map(async row => ({ run: row.run, model: await refusingModel(db, row.run, row.refusal) })))).flatMap(({ run, model }) => model ? [{ run, model }] : []);
  const known = [refusing, ...earlier.map(row => row.model)], change = await changeMade(db, issue, known), once = change ? ` ${wentOn(change)}` : "";
  const other = earlier.find(row => !same(row.model, refusing));
  if (other) {
    const first = readProviderFailure(other.run.resultJson?.providerFailure);
    return held(`${modelName(other.model)} refused the task's text${reason(first)}, and ${modelName(refusing)} refused it too${reason(failure)}.${once}`);
  }
  if (!family) return result;
  // Anthropic: this one needs another prompt, and another model does not help.
  // Nor does another turn on the same model: it is held also at a first flag.
  if (refusal.category === "reasoning_extraction") return { ...result, stop: `${refused} This refusal asks for other words, not another model. ${STEP}` };
  // One change for one task, also when a turn has worked since, or the choice was ended before the second model could run. After it no
  // model is asked again, also not by a first flag.
  if (change) return { ...result, stop: `${refused}${once} ${STEP}` };
  const after = await nextModel(db, run.companyId, list, refusing, [...known, ...await refusedOnTask(db, issue)]);
  if ("passed" in after) {
    if (after.passed.length) logger.warn({ runId: run.id, issueId: issue.id, agentId: agent.id, from, passed: after.passed }, "The listed models after a refusal have refused this task's text themselves");
    return held(`${refused} The company's list names no model after it${review ? " for a review" : ""}${after.passed.length ? " that has not refused this task" : ""}.`);
  }
  // The entry can ask for the same model once more before it acts. The second flag then finds onceMore false.
  if (onceMore && after.entry.sameModelFirst) return result;
  // From here on the list names who comes next: the same model is not asked a second time, whatever stands in the way.
  onceMore = false;
  const writer = hasPiTaskModelChoice(issue.assigneeAdapterOverrides) ? await lastWriter(db, issue) : null;
  if (writer === "person") return held(`${refused} A person chose the task's model, so it was not changed.`);
  const { entry, model: next } = after;
  const level = providerOf(run).piRpcThinkingLevel;
  const effort = entry.effort ?? (EFFORTS.includes(level) ? level as Effort : null);
  const overrides = applyPiChatModelCorrection(issue.assigneeAdapterOverrides, entry.to, effort);
  // An entry without effect must be seen by who keeps the list: in the log, and beside the reason the task stops for.
  const notUsed = (why: string, error?: unknown) => {
    logger.warn({ runId: run.id, issueId: issue.id, agentId: agent.id, from, to: entry.to, effort, why,
      ...(error ? errorLabels(error) : {}) }, "The listed model after a refusal is not used");
    return held(`${refused} The company's list names ${modelName(next)} for this, but it was not used: ${why}.`);
  };
  if (entry.perDay && await changesOfEntry(db, run.companyId, entry) >= entry.perDay) return notUsed(`today's limit of ${entry.perDay} ${entry.perDay === 1 ? "change" : "changes"} is reached`);
  // The connection in force: the one of an earlier choice in this conversation, else the agent's own.
  const [last] = await settingsHistory(db, issue).limit(1);
  let connection = isServersChoice(last, issue.assigneeAdapterOverrides) ? connectionOf(last) : null, over = "";
  const current = connection?.binding ?? aiConnectionBindingSchema.safeParse(parseObject(agent.runtimeConfig).aiConnection).data;
  if (entry.connectionId && !(current && "connectionId" in current && current.connectionId === entry.connectionId)) {
    if (current?.mode !== "shared") return notUsed("it is on another AI connection, and this agent does not run on one that the company shares");
    const named = await sharedConnection(db, run.companyId, entry.connectionId);
    if (!named) return notUsed("its AI connection is not one that this company shares");
    connection = { binding: named.binding, heldBy: [...connection?.heldBy ?? [], current.grantId] };
    over = ` over the connection "${named.name}"`;
    try {
      await aiConnectionService(db).select({ companyId: run.companyId, agentId: agent.id, userId: run.responsibleUserId, adapterType: agent.adapterType,
        runnerProvider: "pi_rpc", model: entry.to, binding: named.binding });
    } catch (error) { return notUsed("this agent cannot use its AI connection now", error); }
  }
  const target = withConnection(agent, connection);
  if (!isQualifiedPiSessionModel(entry.to) || !sameModelRoute(from, entry.to)) return notUsed("it is on another route, where the conversation could not go on");
  try {
    // The same check as for an agent that gives this task to this agent. A policy that cannot be read refuses too.
    assertAgentTaskModelPolicy(target, overrides, "task_reassign");
  } catch (error) {
    const connection = error instanceof HttpError ? (error.details as { providerFamily?: unknown } | undefined)?.providerFamily : undefined;
    return notUsed(`the model policy does not allow it at ${effort ?? "the agent's level"} for this agent${typeof connection === "string" ? ` on its ${connection} connection` : ""}`, error);
  }
  try { await validatePiGatewayModelSelection(db, target, run.responsibleUserId, overrides); }
  catch (error) { return notUsed("the agent's AI connection does not offer it", error); }
  const full = entry.contextWindow ? await noRoom(db, run, entry.contextWindow) : null;
  if (full) return notUsed(full);
  const who = family === "openai" ? `OpenAI refused this text${times}.` : `${modelName(refusing)} refused this turn.`;
  return { ...result, next: { from, to: entry.to, effort, refused: refusing, overridesDigest: stableHash(issue.assigneeAdapterOverrides ?? null), agentChoice: agentChoiceOf(agent),
    connection, conversation: { agentId: run.agentId, sessionId: run.nativeSessionId },
    entry: { from: entry.from, to: entry.to, ...(entry.review ? { review: true } : {}), ...(entry.perDay ? { perDay: entry.perDay } : {}) }, notice: `${who} The work goes on with ${modelName(next)}${over}. The whole conversation goes along.` } };
}

const history = (issue: Pick<Issue, "id" | "companyId">, runId: string) => ({ companyId: issue.companyId, actorType: "system" as const, actorId: ACTOR,
  entityType: "issue", entityId: issue.id, runId });

/** In the status decision's own transaction, with the task locked: the choice, its line and the continuation come together or
 * not at all. Null when somebody changed the task's settings, or the agent's, since the decision, or another task took the last
 * change that the entry may make in a day. The decision is then made again. */
export async function writeModelAfterRefusal(tx: Db, input: { issue: Issue; runId: string; change: ModelAfterRefusal }): Promise<{
  overrides: Record<string, unknown>; publications: ActivityPublication[];
} | null> {
  const { issue, change } = input;
  if (stableHash(issue.assigneeAdapterOverrides ?? null) !== change.overridesDigest || !issue.assigneeAgentId) return null;
  const [agent] = await tx.select().from(agents).where(and(eq(agents.id, issue.assigneeAgentId), eq(agents.companyId, issue.companyId))).for("share");
  if (!agent || agentChoiceOf(agent) !== change.agentChoice || keepsItsModel(issue, agent)) return null;
  const { perDay, ...entry } = change.entry;
  if (perDay) {
    // One after the other: two refused tasks at the same moment must not both take the last change of the day.
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`model-after-refusal:${issue.companyId}:${entry.from}:${entry.to}`}, 0))`);
    if (await changesOfEntry(tx, issue.companyId, change.entry) >= perDay) return null;
  }
  const overrides = applyPiChatModelCorrection(issue.assigneeAdapterOverrides, change.to, change.effort);
  const [comment] = await insertIssueComment(tx, { companyId: issue.companyId, issueId: issue.id, authorType: "system",
    body: change.notice, presentation: { kind: "system_notice", tone: "neutral", detailsDefaultOpen: false } });
  const activity = history(issue, input.runId);
  // A second choice of the server's in one conversation: the end puts back what stood before the first.
  const [last] = await settingsHistory(tx, issue).limit(1);
  const before = isServersChoice(last, issue.assigneeAdapterOverrides) ? last!.details!.before : issue.assigneeAdapterOverrides;
  return { overrides, publications: [
    (await persistActivity(tx, { ...activity, action: "issue.updated", details: { assigneeAdapterOverrides: overrides, source: CHOSEN, agentChoice: change.agentChoice, before: before ?? null, refused: change.refused, connection: change.connection, conversation: change.conversation, entry,
      _previous: { assigneeAdapterOverrides: issue.assigneeAdapterOverrides ?? null } } })).publication,
    (await persistActivity(tx, { ...activity, action: "issue.comment_added", details: { commentId: comment!.id, source: CHOSEN } })).publication,
  ] };
}

/** The task's settings with the model and level of `before` in place of the server's. Null when nothing else is chosen. */
function withoutServerChoice(overrides: unknown, before: unknown): Issue["assigneeAdapterOverrides"] {
  const current = parseObject(overrides), config = { ...parseObject(current.adapterConfig) }, earlier = parseObject(parseObject(before).adapterConfig);
  for (const key of ["model", ...PI_TASK_LEVEL_KEYS]) {
    if (earlier[key] === undefined) delete config[key]; else config[key] = earlier[key];
  }
  const { adapterConfig: _config, ...rest } = current;
  const result = { ...rest, ...(Object.keys(config).length ? { adapterConfig: config } : {}) };
  return Object.keys(result).length ? result : null;
}

/**
 * At the start of a run: the server's choice of a second model holds only for the conversation it was made in, and only while
 * the agent's own settings name what they named then. Otherwise what stood on the task before it is put back (`ended`). While
 * it holds, the run uses its connection. Undefined when the server chose nothing. The continuation that the choice was made
 * for, and a run that is taken up again after a restart, never end it.
 */
export async function modelAfterRefusalForRun(db: Db, input: { run: Run; agent: typeof agents.$inferSelect;
  issue: Pick<Issue, "id" | "assigneeAgentId" | "assigneeAdapterOverrides"> | null; newConversation: boolean }): Promise<{
  ended?: { overrides: Issue["assigneeAdapterOverrides"] }; connection?: ServerConnection | null } | undefined> {
  const { run, agent } = input;
  const issue = input.issue && { ...input.issue, companyId: agent.companyId };
  if (!issue || issue.assigneeAgentId !== agent.id || !isNativePiAgent(agent) || !hasPiTaskModelChoice(issue.assigneeAdapterOverrides)) return undefined;
  const [choice] = await settingsHistory(db, issue).limit(1);
  if (!choice?.details || !isServersChoice(choice, issue.assigneeAdapterOverrides)) return undefined;
  const holds = { connection: connectionOf(choice) };
  // The task came to another agent: that one's conversation was never refused, and it runs on its own model.
  if (conversationOf(choice).agentId === agent.id && (!input.newConversation && choice.details.agentChoice === agentChoiceOf(agent)
    || parseObject(run.runnerProfileJson).nativeExecutionInput || await isFailedTurnContinuationRun(db, run, issue.id))) return holds;
  const ended = await db.transaction(async tx => {
    const [current] = await tx.select().from(issues).where(and(eq(issues.id, issue.id), eq(issues.companyId, issue.companyId))).for("update");
    const [last] = await settingsHistory(tx as unknown as Db, issue).limit(1);
    // Somebody was faster: what the task says now counts.
    if (!current || !last?.details || !isServersChoice(last, current.assigneeAdapterOverrides)) return { overrides: current?.assigneeAdapterOverrides ?? null };
    const overrides = withoutServerChoice(current.assigneeAdapterOverrides, last.details.before);
    await tx.update(issues).set({ assigneeAdapterOverrides: overrides, updatedAt: new Date() }).where(eq(issues.id, issue.id));
    const { publication } = await persistActivity(tx as unknown as Db, { ...history(issue, run.id), action: "issue.updated", details: { assigneeAdapterOverrides: overrides,
      source: ENDED, _previous: { assigneeAdapterOverrides: current.assigneeAdapterOverrides ?? null } } });
    return { overrides, publication };
  });
  if (ended.publication) publishActivity(ended.publication);
  return { ended: { overrides: ended.overrides } };
}

/** Whether the next turn of the task runs on another model than the one that refused it: by the task's own choice, else by the agent's
 * settings. The server's choice counts only while it holds (modelAfterRefusalForRun). What cannot be told counts as the same model. */
export async function goesToAnotherModel(db: Db, issue: Pick<Issue, "id" | "companyId" | "assigneeAgentId"> & Partial<Pick<Issue, "assigneeAdapterOverrides">>, refusedRunId: string): Promise<boolean> {
  const [agent] = await db.select().from(agents).where(and(eq(agents.id, issue.assigneeAgentId!), eq(agents.companyId, issue.companyId)));
  const [run] = await db.select({ model: launchedModel }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, refusedRunId), eq(heartbeatRuns.companyId, issue.companyId)));
  if (!agent || !run?.model) return false;
  if (!isNativePiAgent(agent)) return true;
  const overrides = issue.assigneeAdapterOverrides !== undefined ? issue.assigneeAdapterOverrides
    : (await db.select({ overrides: issues.assigneeAdapterOverrides }).from(issues).where(and(eq(issues.id, issue.id), eq(issues.companyId, issue.companyId))))[0]?.overrides;
  const [choice] = await settingsHistory(db, issue).limit(1);
  const ended = isServersChoice(choice, overrides) && (conversationOf(choice!).agentId !== agent.id || choice!.details?.agentChoice !== agentChoiceOf(agent));
  const chosen = parseObject(parseObject(ended ? withoutServerChoice(overrides, choice!.details!.before) : overrides).adapterConfig).model;
  const next = [chosen, agent.adapterConfig.model].map(model => typeof model === "string" ? model.trim() : model).find(isQualifiedPiSessionModel);
  return next !== undefined && next !== run.model;
}

/**
 * Whether only the prepared run can tell which account it uses: the task goes on over the server's connection, or the run opens a
 * new conversation on the agent's own. modelAfterRefusalForRun decides that, once for each start. A question that is asked before
 * it (the wait for a used-up allowance) must not guess, or the wait and the turn look at two different accounts.
 */
export async function accountOpenUntilPrepared(db: Db, run: Run, agent: typeof agents.$inferSelect): Promise<boolean> {
  const issueId = run.issueId ?? run.nativeIssueId ?? parseObject(run.contextSnapshot).issueId;
  if (typeof issueId !== "string" || !isNativePiAgent(agent)) return false;
  const [issue] = await db.select().from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, agent.companyId), eq(issues.assigneeAgentId, agent.id)));
  if (!issue || !hasPiTaskModelChoice(issue.assigneeAdapterOverrides)) return false;
  const [choice] = await settingsHistory(db, issue).limit(1);
  return isServersChoice(choice, issue.assigneeAdapterOverrides) && connectionOf(choice) !== null;
}

export { withConnection as withServersConnection };
