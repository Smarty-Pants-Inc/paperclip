import { and, desc, eq, gt, inArray, or, sql } from "drizzle-orm";
import { models as claudeModels } from "@paperclipai/adapter-claude-local";
import { models as codexModels } from "@paperclipai/adapter-codex-local";
import { activityLog, agents, agentWakeupRequests, chatConversations, connectionGrants, type Db, heartbeatRunEvents, heartbeatRuns, issueComments, issues, toolConnections } from "@paperclipai/db";
import { agentHarnessType, type AiConnectionBinding, aiConnectionBindingSchema, aiConnectionMetadataSchema, type InstanceGeneralSettings, type ModelAfterRefusalEntry, type ModelAfterRefusalList, type ModelAfterRefusalReviewers, type ProviderFailure, readProviderFailure } from "@paperclipai/shared";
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
import { AFTER_A_REFUSAL, AFTER_ANOTHER_REFUSAL, isOpenAiFlagRefusal, isPiPolicyRefusal, OTHER_WORDS } from "./native-provider-failure.js";
import { lastTurnRefused, type PiRefusal, readRefusedRunsBefore } from "./native-provider-failure-evidence.js";
import { freshSessionSince, freshSessionBegun, holdRefusedTask } from "./refused-conversation.fork.js";
import { personRequestedStart } from "../refused-task-hold.fork.js";
import { redactNativeReplyText } from "../../redaction.js";
import { isFailedTurnContinuationRun } from "./native-failed-turn-continuation.js";
import { applyPiChatModelCorrection } from "./pi-chat-model-retry.js";
import { PI_TASK_LEVEL_KEYS } from "./provider-profile.js";

/**
 * Fork: after a provider refused a turn, nothing starts by itself on the same model, in a task or in a chat. The task is held, says in one
 * sentence who declined, and waits for a person. A chat ends its turn the same way, and the next message starts it.
 *
 * One step is left to the server, for tasks only: the company's list (general setting `modelAfterRefusal`) names the model that follows
 * a refusing one. The task then goes on there at the first refusal, in the same conversation. An empty list changes no model.
 *
 * The second model is written where a person sees and changes it: the task's own model choice. A choice that a person made is never
 * replaced. When the second model refuses too, the task is held; it never goes to a third.
 *
 * The server's choice holds until something else is meant to run the task, and then only a model takes over that has not refused it. So
 * a new conversation that nobody asked for, a change of the agent's settings, another agent and an agent's own word on the task's model
 * do not lead back to a model that has refused: the choice stays, and where the agent cannot run on it, nothing starts and the task is
 * held (modelAfterRefusalForRun). A person who begins a fresh session begins it on the agent's own model.
 *
 * A later successful turn on a model clears its refusal, not the list's one-change record. The server changes a task's
 * model once, however many turns have worked since and in whatever conversation, also when
 * the new name was answered by the model that had refused. The next refusal holds the task, whichever model it comes from, and an entry
 * that leads to a model which has refused on this task does not act.
 *
 * A gateway can answer a name with another model, and two names with one. The model that answered counts, as the provider names it with
 * its counts or in the refusal itself: the list is read by it first and by the asked name second, and a next name that the refusing
 * model answers is passed over. An entry says itself that its two models are two. It says nothing of a third one that refused earlier on
 * this task: where nobody has said yet which model answers one of the two names, two names of one provider count as the same model.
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
  /** Whose model refused. */
  provider: "claude" | "openai" | null;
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
  /** The refused runs before it in the row. */
  before: string[];
  /** The one thing that still goes on by itself: the listed model. */
  next: ModelAfterRefusal | null;
  /** Who declined, and why the task is held, for the person or agent who reads it. */
  stop: string;
  /** A review: its stop says so. */
  review: boolean;
};

type Effort = NonNullable<ModelAfterRefusalEntry["effort"]>;
const EFFORTS: readonly unknown[] = ["off", "minimal", "low", "medium", "high", "xhigh", "max"] satisfies Effort[];
const ACTOR = "model-after-refusal", CHOSEN = "model_after_refusal", ENDED = "model_after_refusal_ended";
/** The same choice, written again: for another agent, after a change of the agent's settings, or over an agent's word. */
const KEPT = "model_after_refusal_kept";
type Run = typeof heartbeatRuns.$inferSelect;
type Issue = typeof issues.$inferSelect;

/** A model by the name it was asked for, and by the name it answered to when that is known. Both as route/model. */
type Asked = { asked: string; answered: string | null };
// A provider may answer an alias, a dated id or a name on another transport. Compare all known identities,
// including the requested id of one turn against the answer on another.
const identities = (one: Asked) => [one.asked, one.answered].flatMap(name => name ? [idOf(name)] : []);
const same = (a: Asked, b: Asked) => identities(a).some(id => identities(b).includes(id));
const catalog = new Set<string>([...claudeModels, ...codexModels].map(entry => entry.id));
function canBeSame(a: Asked, b: Asked) {
  const known = (one: Asked) => !!one.answered || catalog.has(idOf(one.asked));
  return !(known(a) && known(b)) && (!familyOf(a, null) || !familyOf(b, null) || familyOf(a, null) === familyOf(b, null));
}

function answeredBy(asked: string, name: string | null): Asked {
  // A provider can add a date to the name of the model that was asked for: that is the same model.
  const id = name?.trim().replace(/-(?:\d{8}|\d{4}-\d{2}-\d{2})$/, "");
  return { asked, answered: id ? `${asked.slice(0, asked.indexOf("/"))}/${idOf(id)}` : null };
}

const idOf = (model: string) => model.slice(model.lastIndexOf("/") + 1).trim().toLowerCase().replace(/-(?:\d{8}|\d{4}-\d{2}-\d{2})$/, "");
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
  const id = idOf, answering = id(answered ?? asked);
  if (!answering) return "A model";
  return redactNativeReplyText(getModelAnswerNames().find(answer => answer.saved === id(asked))?.shown
    ?? [...claudeModels, ...codexModels].find(entry => entry.id === answering)?.label ?? answering);
}

const reason = (failure: ProviderFailure | null) => {
  const line = redactNativeReplyText(failure?.message ?? "").trim().split(/\r?\n/)[0]?.trim() ?? "";
  return line ? ` ("${Array.from(line).slice(0, 200).join("")}")` : "";
};
const providerOf = (run: Run) =>
  parseObject((run.runnerProfileJson as { nativeExecutionInput?: { provider?: unknown } } | null)?.nativeExecutionInput?.provider);
const modelOf = (run: Run) => {
  const { model } = providerOf(run);
  return isQualifiedPiSessionModel(model) ? model : null;
};
const launchedModel = sql<string | null>`${heartbeatRuns.runnerProfileJson} #>> '{nativeExecutionInput,provider,model}'`;
/** The model that answered a run, as the refusal itself names it, else as the provider names it with its counts. The run's id is written
 * out: inside the subquery a bare column name would be the event's own. */
const answeringModel = sql<string | null>`coalesce(case when ${heartbeatRuns.resultJson}->'providerFailure' is not null then (
  select refused.payload #>> '{prpEvent,payload,error,responseModel}' from ${heartbeatRunEvents} refused
  where refused.company_id = "heartbeat_runs"."company_id" and refused.run_id = "heartbeat_runs"."id" and refused.event_type = 'turn.failed' and refused.payload #>> '{prpEvent,sourceKind}' = 'runner'
  order by refused.seq desc limit 1) end,
  ${heartbeatRuns.runnerProfileJson} #>> '{providerResponseModel,name}')`;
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

/** A successful turn ends the refusal of that model, not the others. The list's one change is recorded separately. */
async function refusedOnTask(db: Db, issue: Pick<Issue, "id" | "companyId">): Promise<Asked[]> {
  const failure = sql<unknown>`${heartbeatRuns.resultJson}->'providerFailure'`;
  const runs = await db.select({ asked: launchedModel, name: answeringModel, failure, status: heartbeatRuns.status })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.nativeIssueId, issue.id),
      or(eq(heartbeatRuns.status, "succeeded"), sql`${failure} is not null`))).orderBy(heartbeatRuns.createdAt, heartbeatRuns.id);
  // A missing profile is not evidence that the next name is different.
  const models = new Map<string, Asked>();
  for (const row of runs) {
    const asked = row.asked?.trim() ?? "";
    if (row.status === "succeeded" && asked) {
      const worked = answeredBy(asked, row.name);
      for (const [key, previous] of models) {
        // A gateway may have changed the model behind an alias. Known, different answers override a matching request.
        if (!previous.asked) continue;
        const cleared = previous.answered && worked.answered
          ? idOf(previous.answered) === idOf(worked.answered)
          : same(previous, worked);
        if (cleared) models.delete(key);
      }
      continue;
    }
    if (!isPiPolicyRefusal(readProviderFailure(row.failure))) continue;
    models.set(`${asked} ${row.name}`, { asked, answered: row.name });
  }
  return Promise.all([...models.values()].map(async ({ asked, answered }) =>
    answeredBy(asked, answered ?? (asked ? await lastAnswer(db, issue.companyId, asked, issue.id) : null))));
}

/** The server's one change of this task's model: the model that had refused and the next one, as far as the history tells them. */
type Change = { from: Asked; to: Asked } | "unknown";
/** The entry in the task's history that this change left, or none. */
const changeOf = (db: Db, issue: Pick<Issue, "id" | "companyId">) => db.select({ details: activityLog.details }).from(activityLog).where(and(
  eq(activityLog.companyId, issue.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issue.id), eq(activityLog.action, "issue.updated"),
  eq(activityLog.actorId, ACTOR), sql`${activityLog.details}->>'source' = ${CHOSEN}`)).orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(1);
/** Whether the server has changed this task's model once. It does not take that choice along to another agent when both have refused. */
export const wasTakenToAnotherModel = async (db: Db, issue: Pick<Issue, "id" | "companyId">) => (await changeOf(db, issue)).length > 0;
/** That change, or null. It counts whichever model answered the new name. */
async function changeMade(db: Db, issue: Pick<Issue, "id" | "companyId">, known: readonly Asked[]): Promise<Change | null> {
  const [change] = await changeOf(db, issue);
  if (!change) return null;
  const to = parseObject(parseObject(change.details?.assigneeAdapterOverrides).adapterConfig).model, refused = change.details?.refused as Asked | undefined;
  if (typeof to !== "string" || !refused) return "unknown";
  return { from: refused, to: known.find(one => one.asked === to) ?? answeredBy(to, await lastAnswer(db, issue.companyId, to, issue.id)) };
}

/** That change in one sentence, for the person who reads why the task is held. */
function wentOn(change: Change): string {
  if (change !== "unknown" && same(change.from, change.to)) return "It went on once under another name, and the same model answered.";
  return change === "unknown" ? "It went on once on another model." : `It went on once on ${modelName(change.to)}.`;
}

type NextModel = { entry: ModelAfterRefusalEntry; model: Asked };
/** An explicit list entry identifies its pair, never a third name. Known answers take precedence over a row. */
async function nextModel(db: Db, companyId: string, list: readonly ModelAfterRefusalEntry[], refusing: Asked, refused: readonly Asked[]): Promise<NextModel | { passed: number; why: "untold" | null }> {
  const seen = new Set<ModelAfterRefusalEntry>(), from = [refusing], earlier = refused.filter(one => !same(one, refusing));
  let why: "untold" | null = null;
  for (let at = from.shift(); at; at = from.shift()) {
    const { answered, asked } = at;
    for (const entry of [...list.filter(item => item.from === answered), ...list.filter(item => item.from === asked)]) {
      if (seen.has(entry)) continue;
      seen.add(entry);
      const model = answeredBy(entry.to, await lastAnswer(db, companyId, entry.to, null));
      if (!refused.some(one => same(one, model))) {
        if (earlier.some(one => !one.asked || canBeSame(one, model) ||
            ((!one.answered || !model.answered) && familyOf(one, null) === familyOf(model, null)))) why = "untold";
        else return { entry, model };
      }
      if (same(refusing, model)) from.push(model);
    }
  }
  return { passed: seen.size, why };
}

/** What the log says of an error: its class and code. Its message can hold a provider's or a person's own words. */
function errorLabels(error: unknown) {
  const code = [(error as { details?: { code?: unknown } } | null)?.details?.code, (error as { code?: unknown } | null)?.code].find(value => typeof value === "string" && /^[\w.-]{1,80}$/.test(value));
  return { errorClass: error instanceof Error ? error.constructor.name : typeof error, errorCode: code ?? null, ...(error instanceof HttpError ? { errorStatus: error.status } : {}) };
}

const CHAT_STEP = "Write it in other words, or begin a new conversation.";

/** The model and level that these settings (an agent's, or a task's own) name. */
const modelChoiceOf = (settings: unknown) => {
  const config = parseObject(parseObject(settings).adapterConfig);
  return stableHash(Object.fromEntries(["model", ...PI_TASK_LEVEL_KEYS].map(key => [key, config[key] ?? null])));
};

/** Every writer of the task's settings that names them leaves them in the task's history, newest first here. */
const settingsHistory = (db: Pick<Db, "select">, issue: Pick<Issue, "id" | "companyId">) => db.select({ type: activityLog.actorType, id: activityLog.actorId,
  at: activityLog.createdAt, details: activityLog.details }).from(activityLog).where(and(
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
const isServersChoice = (last: HistoryEntry | undefined, overrides: unknown) => last?.type === "system" && last.id === ACTOR && (last.details?.source === CHOSEN || last.details?.source === KEPT)
  && modelChoiceOf(last.details.assigneeAdapterOverrides) === modelChoiceOf(overrides);

const conversationOf = (choice: HistoryEntry) => parseObject(choice.details?.conversation) as { agentId?: string; sessionId?: string | null };
const connectionOf = (choice: HistoryEntry | undefined) => (choice?.details?.connection ?? null) as ServerConnection | null;

/** Who wrote the task's settings last. Without an entry they are from the task's creation. What cannot be told counts as a person's. */
async function lastWriter(db: Db, issue: Pick<Issue, "id" | "companyId" | "assigneeAdapterOverrides"> & Partial<Pick<Issue, "createdByAgentId" | "createdByUserId">>): Promise<"agent" | "server" | "person"> {
  const [last] = await settingsHistory(db, issue).limit(1);
  if (isServersChoice(last, issue.assigneeAdapterOverrides)) return "server";
  if (last?.type === "system" && last.id === ACTOR && last.details?.source !== ENDED) return "person";
  // An ended choice put back what stood before it: that is its writer's again.
  const [writer] = last?.type === "system" && last.id === ACTOR
    ? (await settingsHistory(db, issue).limit(50)).filter(entry => !(entry.type === "system" && entry.id === ACTOR)) : [last];
  if (writer) return writer.type === "agent" ? "agent" : "person";
  return issue.createdByAgentId && !issue.createdByUserId ? "agent" : "person";
}

/** Why this agent may not or cannot run on this model over this connection, or null. */
async function cannotUse(db: Db, input: { agent: typeof agents.$inferSelect; connection: ServerConnection | null; model: string; effort: Effort | null;
  overrides: Record<string, unknown>; userId: string | null }): Promise<{ why: string; error: unknown } | null> {
  const { agent, connection, overrides, userId } = input;
  if (connection) {
    try {
      await aiConnectionService(db).select({ companyId: agent.companyId, agentId: agent.id, userId, adapterType: agent.adapterType,
        runnerProvider: "pi_rpc", model: input.model, binding: connection.binding });
    } catch (error) { return { why: "the agent's AI connection can't be used right now", error }; }
  }
  const target = withConnection(agent, connection);
  try {
    // The same check as for an agent that gives this task to this agent. A policy that cannot be read refuses too.
    assertAgentTaskModelPolicy(target, overrides, "task_reassign");
  } catch (error) {
    const family = error instanceof HttpError ? (error.details as { providerFamily?: unknown } | undefined)?.providerFamily : undefined;
    return { why: `the company's rules don't allow that model at ${input.effort ? `${input.effort} for this agent` : "this agent's level"}${typeof family === "string" ? ` on its ${family} connection` : ""}`, error };
  }
  try { await validatePiGatewayModelSelection(db, target, userId, overrides); }
  catch (error) { return { why: "the agent's AI connection doesn't offer that model", error }; }
  return null;
}

/** Decided before the status decision, from this run's own typed refusal, before or after output. */
export async function readRefusedTurn(db: Db, input: { run: Run; issue: Issue; failure: ProviderFailure | null; refusal: PiRefusal }): Promise<RefusedTurn> {
  const { run, issue, failure, refusal } = input;
  const from = modelOf(run);
  const refusing = from ? await refusingModel(db, run, refusal) : null;
  const family = refusing ? familyOf(refusing, failure) : null;
  const before = await readRefusedRunsBefore(db, run);
  const said = (text: string) => refusing ? `${modelName(refusing)} refused ${text}${reason(failure)}.`
    : `The provider refused ${text}${refusing ? ` on ${modelName(refusing)}` : ""}${reason(failure)}.`;
  // This alone holds the task or the chat. Whatever is not known below, nothing goes to the same model again.
  const result: RefusedTurn = { before: before.map(row => row.run.id), next: null, stop: `${said("the task's text")} ${AFTER_A_REFUSAL}`, review: false };
  if (isConversation(issue)) return { ...result, stop: `${said("this message")} ${CHAT_STEP}` };
  const stage = run.contextSnapshot?.wakeReason;
  if (issue.assigneeAgentId !== run.agentId || stage === "execution_review_requested" || stage === "execution_approval_requested") {
    const [reviewer] = await db.select({ name: agents.name }).from(agents).where(and(eq(agents.id, run.agentId), eq(agents.companyId, issue.companyId)));
    const history = await refusedOnTask(db, issue);
    if (refusing && !history.some(one => same(one, refusing))) history.push(refusing);
    const both = history.some(one => !same(one, history[0]!));
    const how = stage === "execution_approval_requested" ? "choose one under Approvers."
      : stage === "execution_review_requested" ? "choose one under Reviewers." : "write here which one.";
    result.review = true;
    result.stop = `${refusalNames(history)} refused this task's text${both ? "" : ` in ${reviewer?.name ?? "the agent"}'s review`}. Give the review to an agent on another model: ${how}`;
    return result;
  }
  const [agent] = await db.select().from(agents).where(and(eq(agents.id, run.agentId), eq(agents.companyId, run.companyId)));
  if (!agent || !isNativePiAgent(agent)) return result;
  const companyList = (await instanceSettingsService(db).getGeneral()).modelAfterRefusal?.[issue.companyId], entries = modelsOf(companyList);
  const review = await isReview(db, issue, reviewersOf(companyList)), list = entries.filter(entry => (entry.review === true) === review);
  result.review = review;
  if (!from || !refusing) return result;
  const refused = said("the task's text"), held = (stop: string, helps = AFTER_A_REFUSAL): RefusedTurn => ({ ...result, stop: `${stop} ${helps}` });

  const earlier = (await Promise.all(before.map(async row => ({ run: row.run, model: await refusingModel(db, row.run, row.refusal) })))).flatMap(({ run, model }) => model ? [{ run, model }] : []);
  const known = [refusing, ...earlier.map(row => row.model)], change = await changeMade(db, issue, known), once = change ? ` ${wentOn(change)}` : "";
  if (entries.length > 0 && keepsItsModel(issue, agent)) return held(`${refused} This work is marked to stay on its model.`);
  const other = earlier.find(row => !same(row.model, refusing));
  if (other) {
    const first = readProviderFailure(other.run.resultJson?.providerFailure);
    return held(`${modelName(other.model)} refused the task's text${reason(first)}, and ${modelName(refusing)} refused it too${reason(failure)}.${once}`, change ? AFTER_ANOTHER_REFUSAL : undefined);
  }
  // Anthropic: this one needs another prompt, and another model does not help.
  if (refusal.category === "reasoning_extraction") return held(`${refused} This refusal asks for other words, not another model.`, OTHER_WORDS);
  // One change for one task, also when a turn has worked since, or the choice was ended before the second model could run.
  if (change || list.length === 0 && (!review || entries.length === 0)) return held(`${refused}${once}`, change ? AFTER_ANOTHER_REFUSAL : undefined);
  const after = await nextModel(db, run.companyId, list, refusing, [...known, ...await refusedOnTask(db, issue)]);
  if ("passed" in after) {
    // No model's name in the log: the list is the company's own.
    if (after.passed) logger.warn({ runId: run.id, issueId: issue.id, agentId: agent.id, passed: after.passed, why: after.why }, "The listed models after a refusal have refused this task's text themselves or can be one that did");
    return held(`${refused} The company's list names no model after it${review ? " for a review" : ""}${after.why ? " that is known to be another one than those that refused this task"
      : after.passed ? " that has not refused this task" : ""}.`);
  }
  const writer = hasPiTaskModelChoice(issue.assigneeAdapterOverrides) ? await lastWriter(db, issue) : null;
  if (writer === "person") return held(`${refused} A person chose the task's model, so it was not changed.`);
  const { entry, model: next } = after;
  const level = providerOf(run).piRpcThinkingLevel;
  const effort = entry.effort ?? (EFFORTS.includes(level) ? level as Effort : null);
  const overrides = applyPiChatModelCorrection(issue.assigneeAdapterOverrides, entry.to, effort);
  // An entry without effect must be seen by who keeps the list: in the log, and beside the reason the task stops for.
  // By its place in the list, not by name: the list is the company's own.
  const notUsed = (why: string, error?: unknown) => {
    logger.warn({ runId: run.id, issueId: issue.id, agentId: agent.id, entry: entries.indexOf(entry) + 1, effort, why,
      ...(error ? errorLabels(error) : {}) }, "The listed model after a refusal is not used");
    return held(`${refused} The company's list names ${modelName(next)} for this, but it was not used: ${why}.`);
  };
  if (entry.perDay && await changesOfEntry(db, run.companyId, entry) >= entry.perDay) return notUsed(`today's limit of ${entry.perDay} ${entry.perDay === 1 ? "change" : "changes"} is reached`);
  let connection: ServerConnection | null = null, over = "";
  const current = aiConnectionBindingSchema.safeParse(parseObject(agent.runtimeConfig).aiConnection).data;
  if (entry.connectionId && !(current && "connectionId" in current && current.connectionId === entry.connectionId)) {
    if (current?.mode !== "shared") return notUsed("it is on another AI connection, and this agent does not run on one that the company shares");
    const named = await sharedConnection(db, run.companyId, entry.connectionId);
    if (!named) return notUsed("its AI connection is not one that this company shares");
    connection = { binding: named.binding, heldBy: [current.grantId] };
    over = ` over the connection "${named.name}"`;
  }
  if (!isQualifiedPiSessionModel(entry.to) || !sameModelRoute(from, entry.to)) return notUsed("it is on another route, where the conversation could not go on");
  const barred = await cannotUse(db, { agent, connection, model: entry.to, effort, overrides, userId: run.responsibleUserId });
  if (barred) return notUsed(barred.why, barred.error);
  const full = entry.contextWindow ? await noRoom(db, run, entry.contextWindow) : null;
  if (full) return notUsed(full);
  const who = `${modelName(refusing)} refused this turn.`;
  return { ...result, next: { from, to: entry.to, effort, provider: family, refused: refusing, overridesDigest: stableHash(issue.assigneeAdapterOverrides ?? null), agentChoice: agentChoiceOf(agent),
    connection, conversation: { agentId: run.agentId, sessionId: run.nativeSessionId },
    entry: { from: entry.from, to: entry.to, ...(entry.review ? { review: true } : {}), ...(entry.perDay ? { perDay: entry.perDay } : {}) }, notice: `${who} The work goes on with ${modelName(next)}${over}. The whole conversation goes along.` } };
}

const changeActivity = (issue: Pick<Issue, "id" | "companyId">, runId: string) => ({ companyId: issue.companyId, actorType: "system" as const, actorId: ACTOR,
  entityType: "issue", entityId: issue.id, runId });

/** In the status decision's own transaction, with the task locked: the choice, its line and the continuation come together or
 * not at all. Null when somebody changed the task's settings, or the agent's, since the decision, or another task took the last
 * change that the entry may make in a day. The decision is then made again. */
export async function writeModelAfterRefusal(tx: Db, input: { issue: Issue; runId: string; change: ModelAfterRefusal }): Promise<{
  overrides: Record<string, unknown>; publications: ActivityPublication[];
} | null> {
  const { issue, change } = input;
  if (stableHash(issue.assigneeAdapterOverrides ?? null) !== change.overridesDigest || !issue.assigneeAgentId || await wasTakenToAnotherModel(tx, issue)) return null;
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
  const activity = changeActivity(issue, input.runId);
  return { overrides, publications: [
    (await persistActivity(tx, { ...activity, action: "issue.updated", details: { assigneeAdapterOverrides: overrides, source: CHOSEN, agentChoice: change.agentChoice, before: issue.assigneeAdapterOverrides ?? null, refused: change.refused, provider: change.provider, connection: change.connection, conversation: change.conversation, entry,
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

type OfTask = Pick<Issue, "id" | "companyId" | "assigneeAgentId" | "assigneeAdapterOverrides">;
const namedModel = (overrides: unknown) => {
  const { model } = parseObject(parseObject(overrides).adapterConfig);
  return typeof model === "string" && model.trim() ? model.trim() : null;
};

/** Whether a person named the model that stands on the task. The last writer of the task's settings counts, a plug-in's own entry included.
 * Settings that no entry explains are a person's, but not while an agent's request is asked about (`agentAsks`): then they are what it asks for. */
async function personNamedModel(db: Db, issue: OfTask, agentAsks: boolean): Promise<boolean> {
  if (!namedModel(issue.assigneeAdapterOverrides)) return false;
  const [last] = await db.select({ type: activityLog.actorType, id: activityLog.actorId, at: activityLog.createdAt, details: activityLog.details }).from(activityLog).where(and(eq(activityLog.companyId, issue.companyId),
    eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issue.id), inArray(activityLog.action, ["issue.updated", "issue.reassigned"]),
    sql`(${activityLog.details} ? 'assigneeAdapterOverrides' or ${activityLog.details}->'patch' ? 'assigneeAdapterOverrides')`)).orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(1);
  if (last && !(last.type === "system" && last.id === ACTOR)) return last.type === "user" || (last.type === "plugin" && last.details?.initiatingActorType === "user");
  return !agentAsks && !isServersChoice(last, issue.assigneeAdapterOverrides) && await lastWriter(db, issue) === "person";
}

type Details = NonNullable<HistoryEntry["details"]>;
/** The server's change of this task's model. Null without one, and when a person has named the task's model since. */
async function standingChange(db: Db, issue: OfTask, agentAsks = false): Promise<Details | null> {
  const [change] = await changeOf(db, issue);
  return change?.details && !await personNamedModel(db, issue, agentAsks) ? change.details : null;
}
const refusedBy = (change: Details) => (change.refused ?? null) as Asked | null;
/** Who refused, for a sentence that a person reads. */
const whoRefused = (change: Details) => refusedBy(change) ? modelName(refusedBy(change)!) : "A model";

/** The model that this agent runs on with these settings of the task, as far as anybody has said yet which one answers its name. */
async function modelWith(db: Db, agent: typeof agents.$inferSelect, overrides: unknown): Promise<Asked> {
  const { model: own } = parseObject(agent.adapterConfig), name = namedModel(overrides) ?? (typeof own === "string" ? own.trim() : "");
  if (name && isNativePiAgent(agent)) return answeredBy(name, await lastAnswer(db, agent.companyId, name, null));
  // A program of Claude's that names no model runs on a Claude model, and nobody has said on which.
  return { asked: ["claude_local", "claude_managed"].includes(agentHarnessType(agent.adapterType, parseObject(agent.adapterConfig))) ? "claude-" : "", answered: null };
}

/** Check every refusal, not just the one that led to a server choice. */
async function refusedAs(db: Db, issue: OfTask, model: Asked): Promise<Asked | undefined> {
  return (await refusedOnTask(db, issue)).find(one => same(one, model) || canBeSame(one, model));
}

/** What the task's settings are without the server's choice, and that choice while it stands. `personsOwn`: a person's fresh session ended it. */
async function belowServersChoice(db: Db, issue: OfTask): Promise<{ chosen: HistoryEntry | null; below: Issue["assigneeAdapterOverrides"]; personsOwn: boolean }> {
  const [last] = await settingsHistory(db, issue).limit(1), overrides = issue.assigneeAdapterOverrides;
  if (last?.details && isServersChoice(last, overrides)) return { chosen: last, below: withoutServerChoice(overrides, last.details.before), personsOwn: false };
  return { chosen: null, below: overrides, personsOwn: last?.type === "system" && last.id === ACTOR && last.details?.source === ENDED && last.details.byPerson === true
    && modelChoiceOf(last.details.assigneeAdapterOverrides) === modelChoiceOf(overrides) };
}

/** Whether a person began the conversation that this run opens: with a fresh session since the server's choice, or by a start of their own
 * that asks for one. A conversation that is gone in any other way is the server's doing. */
async function personBegan(db: Db, run: Run, issueId: string, choice: HistoryEntry): Promise<boolean> {
  if (await freshSessionBegun(db, { companyId: run.companyId, issueId, agentId: run.agentId }, choice.at)) return true;
  if (run.contextSnapshot?.forceFreshSession !== true || run.contextSnapshot.taskRetryRequestId || !run.wakeupRequestId) return false;
  const [wake] = await db.select({ by: agentWakeupRequests.requestedByActorType, source: agentWakeupRequests.source }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, run.companyId)));
  return wake?.by === "user" && wake.source === "on_demand";
}

/** Whether this agent, who does not have the task, may take a turn on it: a review reads the same text, and takes none of the task's
 * settings. A person who named a model on the task that the server itself may not choose has lifted this too. */
async function mayReview(db: Db, issue: OfTask, agent: typeof agents.$inferSelect): Promise<Details | null> {
  const history = await refusedOnTask(db, issue);
  if (!history.length) return null;
  const model = await modelWith(db, agent, null);
  const refused = history.find(one => same(one, model) || canBeSame(one, model));
  return refused ? { refused } : null;
}
/** The same, for the server's own look at reviews that never came. */
export async function reviewerMayStart(db: Db, input: { companyId: string; issueId: string; reviewerId: string }): Promise<boolean> {
  const [issue] = await db.select().from(issues).where(and(eq(issues.id, input.issueId), eq(issues.companyId, input.companyId)));
  const [agent] = await db.select().from(agents).where(and(eq(agents.id, input.reviewerId), eq(agents.companyId, input.companyId)));
  return !issue || !agent || await mayReview(db, issue, agent) === null;
}
/** Says once on the task why this agent's review does not start, and what helps. */
async function reviewStandsStill(db: Db, issue: OfTask, agent: typeof agents.$inferSelect, change: Details): Promise<string> {
  const model = await modelWith(db, agent, null), refusing = await refusedAs(db, issue, model) ?? refusedBy(change);
  const body = `${refusing ? modelName(refusing) : "A model"} refused this task's text. ${agent.name} runs on that model, or on one that may be the same, so the review doesn't start. Give the review to an agent on another model: write here which one.`;
  await db.transaction(async tx => {
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, issue.id), eq(issues.companyId, issue.companyId))).for("update");
    const [said] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, issue.companyId), eq(issueComments.issueId, issue.id),
      eq(issueComments.authorType, "system"), eq(issueComments.body, body))).limit(1);
    if (!said) await insertIssueComment(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id, authorType: "system", body,
      presentation: { kind: "system_notice", tone: "warning", detailsDefaultOpen: false } });
  });
  return body;
}

function refusalNames(history: Asked[]) {
  const first = history[0];
  if (!first) return "a model";
  const second = history.find(one => !same(first, one));
  return second ? `${modelName(first)} and ${modelName(second)} both` : modelName(first);
}

export async function refusalReminder(db: Db, issue: Pick<Issue, "companyId" | "id">, why: string) {
  const history = await refusedOnTask(db, issue);
  const who = refusalNames(history);
  const [last] = await db.select({ stop: sql<string>`${heartbeatRuns.resultJson}->>'afterRefusal'` }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.nativeIssueId, issue.id),
      sql`${heartbeatRuns.resultJson} ? 'afterRefusal'`)).orderBy(desc(heartbeatRuns.createdAt)).limit(1);
  const end = last?.stop?.endsWith(OTHER_WORDS) ? OTHER_WORDS : await wasTakenToAnotherModel(db, issue) ? AFTER_ANOTHER_REFUSAL : AFTER_A_REFUSAL;
  return why === "Nobody is reviewing this task"
    ? `${why}, and ${who} refused its text, so nothing goes on by itself. ${end}`
    : `${why}, but ${who} refused its text, and no turn has worked since. ${end}`;
}

async function personRequestedRun(db: Db, issue: OfTask, run: Run, last: Awaited<ReturnType<typeof lastTurnRefused>>) {
  if (!run.wakeupRequestId) return false;
  const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.id, run.wakeupRequestId),
    eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.agentId, run.agentId)));
  return !!wake && personRequestedStart(db, issue, { ...wake, wakeReason: run.contextSnapshot?.wakeReason }, last);
}

export type ModelForRun = {
  /** What the task's settings are from now on, where this start changed them. */
  settings?: { overrides: Issue["assigneeAdapterOverrides"] };
  /** The server's choice has ended with it: the run goes on on the agent's own model. */
  ended?: true;
  connection?: ServerConnection | null;
  /** This run may not start, and this is what a person reads. The task says so itself already. */
  held?: string;
};

/**
 * At the start of a run: which model the task runs on after a refusal. The server's choice of a second model holds in the conversation it
 * was made in, while the agent's own settings name what they named then. The continuation that the choice was made for, and a run that is
 * taken up again after a restart, never end it.
 *
 * Otherwise what stood on the task before it is put back (`ended`), if the task may start on that by itself, or if a person
 * began the conversation. If not, the server's choice stays, and is written again for other settings, for another agent and over an agent's
 * word on the task's model. Where this agent cannot run on it, nothing starts and the task is held. It is held, too, where the chosen model
 * has refused as well, unless the task still names that model for the agent it was chosen for: a person who writes there reads whom they
 * ask. While the choice holds, the run uses its connection. Undefined when the server chose nothing.
 */
export async function modelAfterRefusalForRun(db: Db, input: { run: Run; agent: typeof agents.$inferSelect;
  issue: Pick<Issue, "id" | "assigneeAgentId" | "assigneeAdapterOverrides"> | null; newConversation: boolean }): Promise<ModelForRun | undefined> {
  const { run, agent } = input;
  const issue = input.issue && { ...input.issue, companyId: agent.companyId };
  if (!issue) return undefined;
  const history = await refusedOnTask(db, issue);
  if (!history.length) return undefined;
  const reviewing = issue.assigneeAgentId !== agent.id;
  const model = await modelWith(db, agent, reviewing ? null : issue.assigneeAdapterOverrides);
  const previous = history.find(one => same(one, model) || canBeSame(one, model));
  if (reviewing) {
    if (!previous) return undefined;
    return { held: await reviewStandsStill(db, issue, agent, { refused: previous }) };
  }
  const { chosen, below, personsOwn } = await belowServersChoice(db, issue);
  const own = chosen && isNativePiAgent(agent) && conversationOf(chosen).agentId === agent.id ? chosen : null;
  const holds = own ? { connection: connectionOf(own) } : undefined;
  const change = await standingChange(db, issue);
  const first = history[0]!;
  const both = history.some(one => !same(first, one));
  const last = await lastTurnRefused(db, { companyId: issue.companyId, issueId: issue.id });
  const person = await personRequestedRun(db, issue, run, last);
  const reset = last && await freshSessionSince(db, { companyId: issue.companyId, issueId: issue.id, agentId: agent.id }, last.id);
  const byPerson = !!reset || (personsOwn && !last && person) || !!(chosen && input.newConversation && await personBegan(db, run, issue.id, chosen));
  if (!change) {
    if (!previous || byPerson || (person && (!both || await personNamedModel(db, issue, false)))) return undefined;
    const message = both
      ? `${refusalNames(history)} refused this task's text, so ${agent.name} doesn't start. ${AFTER_ANOTHER_REFUSAL}`
      : `${modelName(previous)} refused this task's text. ${agent.name} runs on that model, or on one that may be the same, so ${agent.name} doesn't start. ${AFTER_A_REFUSAL}`;
    const [current] = await db.select().from(issues).where(and(eq(issues.id, issue.id), eq(issues.companyId, issue.companyId)));
    if (current && current.status !== "in_review" && !isConversation(current)) await holdRefusedTask(db, current, message);
    return { held: message };
  }
  const stands = own?.details?.agentChoice === agentChoiceOf(agent);
  const listed = !history.some(one => !one.asked || same(one, model));
  if (holds && listed && (await isFailedTurnContinuationRun(db, run, issue.id) || (stands && !input.newConversation))) return holds;
  if (!byPerson && await refusedAs(db, issue, await modelWith(db, agent, below))) {
    if (holds && stands && (listed || person && both)) return holds;
    return keepsServersChoice(db, { run, agent, issue, change, below, named: false });
  }
  if (!chosen) return undefined;
  const ended = await db.transaction(async tx => {
    const [current] = await tx.select().from(issues).where(and(eq(issues.id, issue.id), eq(issues.companyId, issue.companyId))).for("update");
    const [last] = await settingsHistory(tx as unknown as Db, issue).limit(1);
    // Somebody was faster: what the task says now is judged again.
    if (!current || !last?.details || !isServersChoice(last, current.assigneeAdapterOverrides)) return { overrides: current?.assigneeAdapterOverrides ?? null, again: current };
    const overrides = withoutServerChoice(current.assigneeAdapterOverrides, last.details.before);
    await tx.update(issues).set({ assigneeAdapterOverrides: overrides, updatedAt: new Date() })
      .where(and(eq(issues.companyId, issue.companyId), eq(issues.id, issue.id)));
    const { publication } = await persistActivity(tx as unknown as Db, { ...changeActivity(issue, run.id), action: "issue.updated", details: { assigneeAdapterOverrides: overrides,
      source: ENDED, byPerson, _previous: { assigneeAdapterOverrides: current.assigneeAdapterOverrides ?? null } } });
    return { overrides, publication };
  });
  if (ended.again) return { settings: { overrides: ended.overrides }, ended: true, ...await modelAfterRefusalForRun(db, { ...input, issue: ended.again }) };
  if (ended.publication) publishActivity(ended.publication);
  return { settings: { overrides: ended.overrides }, ended: true };
}

/** The server's choice, written again for this agent with its settings of now. Where it cannot run there, the task is held instead. `named`: the
 * task names the choice for this agent now. */
async function keepsServersChoice(db: Db, input: { run: Run; agent: typeof agents.$inferSelect; issue: OfTask; change: Details; below: unknown; named: boolean }): Promise<ModelForRun> {
  const { run, agent, issue, change, below, named } = input;
  const { model: chosen, piRpcThinkingLevel: level } = parseObject(parseObject(change.assigneeAdapterOverrides).adapterConfig), model = String(chosen);
  const effort = EFFORTS.includes(level) ? level as Effort : null, connection = (change.connection ?? null) as ServerConnection | null;
  const next = answeredBy(model, await lastAnswer(db, issue.companyId, model, null)), overrides = applyPiChatModelCorrection(below, model, effort);
  const name = modelName(next);
  const barred = !isNativePiAgent(agent) ? { why: "it always runs on its own model", error: undefined }
      : await cannotUse(db, { agent, connection, model, effort, overrides, userId: run.responsibleUserId });
  // By name or by who answered: an entry of the list says itself that its two models are two.
  const both = !named && (await refusedOnTask(db, issue)).some(one => !one.asked || same(one, next)), first = whoRefused(change);
  const held = both ? `${first === name ? name : `${first} and ${name} both`} refused this task's text, so ${agent.name} doesn't start. ${AFTER_ANOTHER_REFUSAL}`
    : barred ? `${whoRefused(change)} refused this task's text, so ${name} works on it now. ${agent.name} can't run ${name}: ${barred.why}. `
    + `Give the work to an agent that can, or choose the task's model yourself.` : null;
  if (barred && !both) logger.warn({ runId: run.id, issueId: issue.id, agentId: agent.id, effort, why: barred.why, ...(barred.error ? errorLabels(barred.error) : {}) },
    "A refused task cannot go on on the model that the server chose for it");
  const written = await db.transaction(async tx => {
    const [current] = await tx.select().from(issues).where(and(eq(issues.id, issue.id), eq(issues.companyId, issue.companyId))).for("update");
    if (!current) return {};
    // Somebody was faster: what the task says now is judged again.
    if (current.assigneeAgentId !== issue.assigneeAgentId || stableHash(current.assigneeAdapterOverrides ?? null) !== stableHash(issue.assigneeAdapterOverrides ?? null)) return { again: current };
    // The choice was made for a different time or agent. Recheck both pins and the agent used for the
    // connection and policy checks while the task and the recipient's configuration are locked.
    const [recipient] = await tx.select().from(agents).where(and(eq(agents.companyId, issue.companyId),
      eq(agents.id, agent.id))).for("share");
    const stop = !recipient || recipient.adapterType !== agent.adapterType || agentChoiceOf(recipient) !== agentChoiceOf(agent)
      ? `${first} refused this task's text. The agent's settings changed. ${AFTER_A_REFUSAL}`
      : keepsItsModel(current, recipient)
        ? `${first} refused this task's text. This work is marked to stay on its model. ${AFTER_A_REFUSAL}`
        : held;
    if (stop !== null) {
      await holdRefusedTask(tx as unknown as Db, current, stop);
      return { stop };
    }
    await tx.update(issues).set({ assigneeAdapterOverrides: overrides, updatedAt: new Date() })
      .where(and(eq(issues.companyId, issue.companyId), eq(issues.id, issue.id)));
    await insertIssueComment(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id, authorType: "system",
      body: `${whoRefused(change)} refused this task's text before. The work stays on ${name}.`, presentation: { kind: "system_notice", tone: "neutral", detailsDefaultOpen: false } });
    return { publication: (await persistActivity(tx as unknown as Db, { ...changeActivity(issue, run.id), action: "issue.updated", details: { ...change, assigneeAdapterOverrides: overrides, source: KEPT,
      agentChoice: agentChoiceOf(agent), before: below ?? null, conversation: { agentId: agent.id, sessionId: null }, _previous: { assigneeAdapterOverrides: issue.assigneeAdapterOverrides ?? null } } })).publication };
  });
  if (written.again) return { settings: { overrides: written.again.assigneeAdapterOverrides }, ...await modelAfterRefusalForRun(db, { run, agent, issue: written.again, newConversation: true }) };
  if (written.publication) publishActivity(written.publication);
  return written.stop ? { held: written.stop } : { settings: { overrides }, connection };
}

/** Whether the next turn of the task runs on another model than the one that refused it: by the task's own choice, else by the agent's
 * settings. The server's choice counts only while it holds (modelAfterRefusalForRun). What cannot be told counts as the same model. */
export async function goesToAnotherModel(db: Db, issue: Pick<Issue, "id" | "companyId" | "assigneeAgentId"> & Partial<Pick<Issue, "assigneeAdapterOverrides">>): Promise<boolean> {
  const [agent] = await db.select().from(agents).where(and(eq(agents.id, issue.assigneeAgentId!), eq(agents.companyId, issue.companyId)));
  if (!agent) return false;
  const overrides = issue.assigneeAdapterOverrides !== undefined ? issue.assigneeAdapterOverrides
    : (await db.select({ overrides: issues.assigneeAdapterOverrides }).from(issues).where(and(eq(issues.id, issue.id), eq(issues.companyId, issue.companyId))))[0]?.overrides ?? null;
  const task = { ...issue, assigneeAdapterOverrides: overrides };
  const { chosen, below } = await belowServersChoice(db, task);
  const unchanged = chosen && conversationOf(chosen).agentId === agent.id && chosen.details?.agentChoice === agentChoiceOf(agent);
  // Dispatch drops a stale server override when the recipient can use a different model of its own.
  const model = await modelWith(db, agent, unchanged ? overrides : below);
  const history = await refusedOnTask(db, issue);
  if (!history.length || history.some(one => !one.asked || same(one, model))) return false;
  const [change] = await changeOf(db, issue);
  if (change?.details && namedModel(change.details.assigneeAdapterOverrides) === model.asked) return true;
  return !history.some(one => canBeSame(one, model));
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
  if (!issue) return false;
  const { chosen } = await belowServersChoice(db, issue);
  if (chosen) return connectionOf(chosen) !== null;
  // The server's choice, and its connection, can come back at this start.
  return Boolean((await standingChange(db, issue))?.connection);
}

export { withConnection as withServersConnection };
