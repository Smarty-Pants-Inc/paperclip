import { and, eq, gte, inArray, ne, or, sql } from "drizzle-orm";
import {
  type Db, companySecrets, companySkillSources, companySkills, connectionGrantMembers, connectionGrants, heartbeatRuns, issueComments, issues, personReadTrackedRuns, personScopedReads, personalCredentialHolders, runIdentityContexts, toolConnectionAppSnapshots,
  taskContentWithdrawals, toolConnectionAppSyncs, toolConnections,
} from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { managedAiSessionIdentityCompatible } from "./ai-connection-session.js";
import { heartbeatRunJsonKeys } from "./heartbeat/run-json-keys.js";

/**
 * Session-params key. A conversation on an organization AI grant (the company's own account) may continue for another
 * person only on this record, written when the task session row is saved: the people its runs were for (Steers
 * included), whether its whole history is known, and whether any of its runs read through its person's own permissions.
 * Earlier versions (before reads, prompt inputs and the whole session were counted) are not evidence: such a conversation
 * continues only for its writer.
 */
export const SHARED_AUDIENCE_KEY = "paperclipSharedAudience";

export interface SharedAudienceRecord {
  version: 4;
  /** The run whose save wrote it; a record naming another run than the session's last one is not evidence. */
  runId: string;
  /** Everyone the conversation's runs were for, carried forward from the conversation each run continued. */
  persons: string[];
  /** False once any run continued a conversation whose own record was missing: its earlier people are unknown. */
  historyKnown: boolean;
  /**
   * True once any of the conversation's runs read through its responsible person's own permissions (person_scoped_reads):
   * its context may hold what only that person may see, so it never continues for another person.
   */
  personScopedReads: boolean;
}

/** What a session save carries forward: the record of the conversation this run continued, if it continued one. */
export interface SharedAudienceCarry {
  continued: boolean;
  /** Null when the continued conversation had no valid record: its history is unknown. */
  previous: SharedAudienceRecord | null;
}

/** The record in saved session params, if it is valid evidence for the session whose last run is `lastRunId`. */
export function readSharedAudience(params: unknown, lastRunId: string | null | undefined): SharedAudienceRecord | null {
  const value = params && typeof params === "object" ? (params as Record<string, unknown>)[SHARED_AUDIENCE_KEY] : null;
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const record = value as Record<string, unknown>;
  if (record.version !== 4 || typeof record.runId !== "string" || !lastRunId || record.runId !== lastRunId) return null;
  if (!Array.isArray(record.persons) || !record.persons.every(person => typeof person === "string" && person.length > 0)) return null;
  if (typeof record.historyKnown !== "boolean" || typeof record.personScopedReads !== "boolean") return null;
  return { version: 4, runId: record.runId, persons: [...record.persons] as string[], historyKnown: record.historyKnown,
    personScopedReads: record.personScopedReads };
}

/**
 * The people who EVER held a person-owned credential in the company, by durable evidence that survives deletion:
 * - a user-kind connection grant, in any status (a personal GitHub App or OAuth grant, Notion, Vercel, Google, a
 *   personal AI account; a revoked grant keeps its row);
 * - a user-scope secret, deleted or not (the Arcade discovery key is one);
 * - a place in the audience of an organization grant limited to named people (connection_grant_members): only they
 *   may use it, so it is as private as a personal grant;
 * - personal_credential_holders, which database triggers fill for every insert and delete of any of these, in the
 *   writing transaction and through every cascade (an audience replacement deletes the old rows), so a credential
 *   removed later still names its holder;
 * - stored per-person account data a run can read: the person's account inventories and syncs, and an account-sync
 *   setting naming them.
 */
/** The tables peopleWhoEverHeldPersonalCredentials reads, and only through this list (the holder-table guard reads it too). */
export const PERSONAL_CREDENTIAL_TABLES = {
  connectionGrants, companySecrets, connectionGrantMembers, personalCredentialHolders, toolConnectionAppSnapshots, toolConnectionAppSyncs,
  toolConnections,
} as const;

export async function peopleWhoEverHeldPersonalCredentials(db: Db, companyId: string, persons: readonly (string | null | undefined)[])
  : Promise<Set<string>> {
  const { connectionGrants, companySecrets, connectionGrantMembers, personalCredentialHolders, toolConnectionAppSnapshots,
    toolConnectionAppSyncs, toolConnections } = PERSONAL_CREDENTIAL_TABLES;
  const people = [...new Set(persons.filter((person): person is string => typeof person === "string" && person.length > 0))];
  const held = new Set<string>();
  if (people.length === 0) return held;
  const add = (rows: { userId: string | null }[]) => { for (const row of rows) if (row.userId) held.add(row.userId); };
  add(await db.selectDistinct({ userId: connectionGrants.subjectUserId }).from(connectionGrants).where(and(
    eq(connectionGrants.companyId, companyId), eq(connectionGrants.kind, "user"), inArray(connectionGrants.subjectUserId, people))));
  add(await db.selectDistinct({ userId: companySecrets.ownerUserId }).from(companySecrets).where(and(
    eq(companySecrets.companyId, companyId), eq(companySecrets.scope, "user"), inArray(companySecrets.ownerUserId, people))));
  add(await db.selectDistinct({ userId: connectionGrantMembers.subjectId }).from(connectionGrantMembers).where(and(
    eq(connectionGrantMembers.companyId, companyId), eq(connectionGrantMembers.subjectType, "user"),
    inArray(connectionGrantMembers.subjectId, people))));
  add(await db.selectDistinct({ userId: personalCredentialHolders.userId }).from(personalCredentialHolders).where(and(
    eq(personalCredentialHolders.companyId, companyId), inArray(personalCredentialHolders.userId, people))));
  add(await db.selectDistinct({ userId: toolConnectionAppSnapshots.userId }).from(toolConnectionAppSnapshots).where(and(
    eq(toolConnectionAppSnapshots.companyId, companyId), inArray(toolConnectionAppSnapshots.userId, people))));
  add(await db.selectDistinct({ userId: toolConnectionAppSyncs.userId }).from(toolConnectionAppSyncs).where(and(
    eq(toolConnectionAppSyncs.companyId, companyId), inArray(toolConnectionAppSyncs.userId, people))));
  for (const person of people) {
    const [sync] = await db.select({ id: toolConnections.id }).from(toolConnections).where(and(eq(toolConnections.companyId, companyId),
      sql`${toolConnections.config}->'aggregatorDiscovery' ? ${person}`)).limit(1);
    if (sync) held.add(person);
  }
  return held;
}

/**
 * The native Paperclip tools whose result never depends on the responsible person's own permissions. Every other tool (a
 * task search, a task or document read, an API read, a skill, a connected tool) is answered through that person's
 * permissions, so its result may hold what only that person may see.
 * - workspace_list/read/write/run: the run's bound task workspace (runner-bridge-tools.ts), the same for any person who
 *   runs the task; a referenced project's workspace, which IS resolved with the person's access, marks the run when it
 *   is prepared (recordPreparedPersonScopedContext).
 * - list_task_attachments, read_task_attachment: only the bound task's own attachments, by company and task
 *   (runner-task-attachments.ts scope()), with no person in the query.
 * - get_identity: the agent, its permissions and tools, and the responsible person's own id and name (which list_people
 *   shows every member).
 * - list_people: every active user member of the company, with no person in the query.
 */
export const PERSON_AGNOSTIC_TOOLS = new Set([
  "workspace_list", "workspace_read", "workspace_write", "workspace_run",
  "list_task_attachments", "read_task_attachment", "get_identity", "list_people",
]);

/**
 * Record that this run read through its responsible person's own permissions: one row per run (an idempotent insert),
 * written before the read. `source` names the tool, or the prepared context ("preparation:..."). Only a run of that
 * company is marked; a binding naming no such run writes nothing and is refused by its own authorization as before.
 */
export async function recordPersonScopedRead(db: Db, input: { companyId: string; runId: string; source: string }): Promise<void> {
  if (PERSON_AGNOSTIC_TOOLS.has(input.source) || !isUuidLike(input.companyId) || !isUuidLike(input.runId)) return;
  await db.execute(sql`insert into ${personScopedReads} (company_id, run_id, first_source)
    select ${heartbeatRuns.companyId}, ${heartbeatRuns.id}, ${input.source} from ${heartbeatRuns}
    where ${heartbeatRuns.id} = ${input.runId}::uuid and ${heartbeatRuns.companyId} = ${input.companyId}::uuid
    on conflict do nothing`);
}

/**
 * Context a run is PREPARED with, outside any tool call, that is resolved through its responsible person's own
 * permissions, marks the run like a person-scoped read:
 * - a referenced project's workspace (heartbeat/workspaces.ts resolveAdditionalRunWorkspaces, whose actor is the
 *   person): only projects that person may read are placed;
 * - a skill from a source shared with some projects only (skill-access.ts visibleSourceIds: an access_scope 'projects'
 *   source is visible only through read access to a project it is bound to), selected as the person
 *   (heartbeat/execution-configuration.ts skillActor).
 */
export async function recordPreparedPersonScopedContext(db: Db, input: {
  companyId: string; runId: string; skillKeys: readonly string[]; referencedProjectIds: readonly (string | null | undefined)[];
}): Promise<void> {
  if (input.referencedProjectIds.some(id => typeof id === "string" && id.length > 0)) {
    await recordPersonScopedRead(db, { companyId: input.companyId, runId: input.runId, source: "preparation:referenced_project" });
    return;
  }
  const keys = [...new Set(input.skillKeys)];
  if (keys.length === 0) return;
  const [projectSkill] = await db.select({ key: companySkills.key }).from(companySkills)
    .innerJoin(companySkillSources, and(eq(companySkillSources.id, companySkills.accessSourceId),
      eq(companySkillSources.companyId, companySkills.companyId)))
    .where(and(eq(companySkills.companyId, input.companyId), inArray(companySkills.key, keys),
      ne(companySkillSources.accessScope, "company"))).limit(1);
  if (projectSkill) await recordPersonScopedRead(db, { companyId: input.companyId, runId: input.runId, source: "preparation:project_skill" });
}

/** The version of read counting a run's first claim stamps (person_read_tracked_runs). 2: task content withdrawals are logged too
 * (task_content_withdrawals); a run stamped before that counts as untracked. */
export const READ_TRACKING_VERSION = 2;

/**
 * Stamp, in the claim's transaction, that this release claimed the run before it ever started: every read it makes and
 * every prompt it is given are counted from the start. A run started before the upgrade, or claimed by an earlier build,
 * has no stamp.
 */
export async function stampReadTrackedRun(db: Db, input: { companyId: string; runId: string }): Promise<void> {
  await db.insert(personReadTrackedRuns).values({ companyId: input.companyId, runId: input.runId, trackingVersion: READ_TRACKING_VERSION })
    .onConflictDoNothing();
}

/**
 * The fields of a run's wake (buildPaperclipWakePayload, and the fields heartbeat adds to it) that carry only the run's
 * own task, or the server's and the agent's own settings, for any person who runs it. Every other field with content
 * (another task's summary or result, a plug-in's or a connected app's output, and any field added later) marks the run
 * before its prompt is built. The PR body lists each field, its source and why.
 */
export const TASK_OWN_WAKE_FIELDS = new Set([
  "reason", "addressedInteraction", "nativeStatusRetry", "runnerLost", "attachmentOmissions", "externalChatProvider",
  "githubReviewConfigurations", "recovery", "issue", "childIssueSummaryTruncated", "dispositionRepair",
  "livenessContinuation", "interactionKind", "interactionStatus", "interactionId", "sourceRunId",
  "externalChatQuestionResponse", "externalInteractionContinuation", "checkboxSelection", "checkedOutByHarness",
  "externalChatExecutionBound", "simplifiedEnglishInteractions", "dependencyBlockedInteraction", "treeHoldInteraction",
  "executionStage", "taskWatchdog", "skillTest", "continuationSummary", "commentIds", "latestCommentId",
  "carriedCommentIds", "comments", "annotationDeltas", "planReviewContext", "documentReviewContext", "commentWindow",
  "truncated", "fallbackFetchNeeded", "connectorSkillInstructions", "agentFilesNotice", "agentInstructionsUpdate",
  "finishedCalls", // Fork: names of the calls that this task's own refused turns had finished (native-provider-failure-evidence.ts).
  "answersOnTheWay", // Fork: titles of this agent's own cards in the task whose answer comes with the next turn (answers-not-brought.fork.ts).
  "settingsChangeNotice", // Fork: names of the agent's own changed settings (settings-change-notice.fork.ts).
  "savedFolderNotice", // Fork: which of the task's own repositories its new folder has (remote-workspace-missing-save.fork.ts).
  "questionResponse",
]);

/**
 * The sections of a run's task prompt, as task-context.ts assembles it (the task markdown's input, and the sections it adds around it), that carry
 * only the run's own task, its conversation's own settings, the server's settings or flags, for any person who runs it. Every other section with
 * content marks the run as the prompt is assembled: a parent task's title and description (`ancestors`), the tasks another run of the agent holds
 * (`tasksHeldByOtherRuns`), the agent's standing checks (`standingChecks`), a live call's guidance (`liveVoiceGuidance`), a responsibility's, an
 * automated task's or a person's dashboard guidance, an onboarding lookup of a person (`interviewLookup`), and any section added later. The PR body
 * lists each section, its source and why.
 */
export const TASK_OWN_PROMPT_SECTIONS = new Set([
  "companyPrefix", "coordinatorWorkspace", "personTimeZone", "conferenceRoomEnabled", "statusCardsEnabled", "responsibilitiesEnabled",
  "routineSuggestionsEnabled", "conversationConfirmations", "onboardingChat", "onboardingStartingPoint", "onboardingGreeting", "issue",
  "wakeComment", "wakeComments", "attachmentOmissions", "addressedInteraction", "externalChatProvider", "slackCommand", "nativeRunner",
  "interaction", "planReview", "acceptedPlanContinuation", "acceptedPlan", "taskPlan",
]);

/** Run-context key: the task prompt's sections beyond the run's own task, as task-context.ts assembled them. */
export const PROMPT_SECTIONS_BEYOND_TASK_KEY = "paperclipPromptSectionsBeyondTask" as const;

/** The task prompt's sections, by name, that carry content beyond the run's own task (TASK_OWN_PROMPT_SECTIONS). */
export function promptSectionsBeyondTask(sections: Record<string, unknown>): string[] {
  return Object.entries(sections).filter(([key, value]) => hasContent(value) && !TASK_OWN_PROMPT_SECTIONS.has(key)).map(([key]) => key);
}

const NESTED_TASK_KEYS = new Set(["issueId", "taskId", "childTaskId", "parentIssueId", "sourceIssueId"]);

/** Whether a value names, at any depth, a task (by one of NESTED_TASK_KEYS) other than `ownTaskId`; with no own task, any named task counts. */
function namesTaskOtherThan(value: unknown, ownTaskId: string | null, depth = 0): boolean {
  if (depth > 8 || value === null || typeof value !== "object") return false;
  if (Array.isArray(value)) return value.some(item => namesTaskOtherThan(item, ownTaskId, depth + 1));
  return Object.entries(value as Record<string, unknown>).some(([key, item]) =>
    (NESTED_TASK_KEYS.has(key) && typeof item === "string" && item.length > 0 && item !== ownTaskId) || namesTaskOtherThan(item, ownTaskId, depth + 1));
}

const hasContent = (value: unknown): boolean => value !== null && value !== undefined && value !== false && value !== ""
  && !(Array.isArray(value) && value.length === 0)
  && !(typeof value === "object" && !Array.isArray(value) && Object.keys(value as object).length === 0);

/**
 * What in a run's prompt is not its own task's: the wake fields outside TASK_OWN_WAKE_FIELDS that carry content; a child
 * task's review outcome carried in the execution continuation (read as the task's responsible person); the project
 * repositories the run was prepared with (authorized as the run's person); and any other input the caller names (a
 * native review's request). Empty when the prompt is the task's own.
 */
export function promptSourcesBeyondTask(input: { wake: unknown; projectRepositoryPaths?: readonly string[]; otherSources?: readonly string[] }): string[] {
  const wake = input.wake && typeof input.wake === "object" && !Array.isArray(input.wake) ? input.wake as Record<string, unknown> : {};
  const sources: string[] = [];
  const issue = wake.issue && typeof wake.issue === "object" ? wake.issue as Record<string, unknown> : {};
  const ownTaskId = typeof issue.id === "string" ? issue.id : null;
  for (const [key, value] of Object.entries(wake)) {
    if (!hasContent(value)) continue;
    if (key === "executionContinuation") {
      const outcomes = (value as Record<string, unknown>).interactionOutcomes;
      if (Array.isArray(outcomes) && outcomes.some(outcome => outcome && typeof outcome === "object" && hasContent(
        ((outcome as Record<string, unknown>).result as Record<string, unknown> | undefined)?.childTaskId))) sources.push(key);
      continue;
    }
    if (!TASK_OWN_WAKE_FIELDS.has(key)) sources.push(key);
    // Nested: an allowed field never carries another task. Every task it names inside (a comment's, an annotation's, a plan or document
    // review's `issueId`) must be the run's own task; otherwise the field marks the run. Keys outside a field's typed shape never reach a
    // Runner's prompt: it is built from the normalized wake (native-continuation.ts, normalizePaperclipWakePayload), whose nested shapes are fixed.
    else if (namesTaskOtherThan(value, ownTaskId)) sources.push(`${key}.issueId`);
  }
  if ((input.projectRepositoryPaths ?? []).length > 0) sources.push("projectRepositories");
  sources.push(...(input.otherSources ?? []));
  return sources;
}

const UUID_PATTERN = /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/gi;
const ISSUE_IDENTIFIER_PATTERN = /\b[A-Z][A-Z0-9]{0,15}-\d+\b/g;

/**
 * Whether server-built content names another task of the company: an issue id or an issue identifier, other than the run's own task, that
 * exists in the company. With no task of its own to compare, any such content counts.
 */
async function namesAnotherTask(db: Db, input: { companyId: string; issueId: string | null; content: unknown }): Promise<boolean> {
  if (!hasContent(input.content)) return false;
  const text = JSON.stringify(input.content);
  const own = input.issueId?.toLowerCase() ?? null;
  const ids = [...new Set((text.match(UUID_PATTERN) ?? []).map(id => id.toLowerCase()))].filter(id => id !== own);
  const identifiers = [...new Set(text.match(ISSUE_IDENTIFIER_PATTERN) ?? [])];
  if (!ids.length && !identifiers.length) return false;
  const [other] = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, input.companyId),
    own ? ne(issues.id, own) : undefined,
    or(ids.length ? inArray(issues.id, ids) : sql`false`, identifiers.length ? inArray(issues.identifier, identifiers) : sql`false`))).limit(1);
  return Boolean(other);
}

/**
 * The parts of a run's execution continuation (the wake's `executionContinuation`) that the server builds from earlier runs' results and
 * decisions, not from this task's own text: completed actions' results, recovery decisions, interaction outcomes and human responses. The
 * continuation marks the run when any of them names another task of the company (a completed action on another task, a child's review outcome);
 * its messages, objective, summary and files are this task's own.
 */
async function executionContinuationNamesAnotherTask(db: Db, companyId: string, continuation: unknown): Promise<boolean> {
  if (!continuation || typeof continuation !== "object" || Array.isArray(continuation)) return false;
  const envelope = continuation as Record<string, unknown>;
  const issueId = typeof envelope.issueId === "string" ? envelope.issueId : null;
  const items = (key: string, field: string) => Array.isArray(envelope[key])
    ? (envelope[key] as unknown[]).map(item => item && typeof item === "object" ? (item as Record<string, unknown>)[field] : item) : [];
  const content = [...items("completedActions", "result"), ...items("recoveryOutcomes", "decision"), ...items("interactionOutcomes", "result"),
    ...items("humanResponses", "result")].filter(hasContent);
  return namesAnotherTask(db, { companyId, issueId, content });
}

/** Mark the run, before its prompt is built, when the prompt carries anything that is not its own task's. */
export async function recordPromptSourcesBeyondTask(db: Db, input: {
  companyId: string; runId: string; wake: unknown; projectRepositoryPaths?: readonly string[]; otherSources?: readonly string[];
}): Promise<string[]> {
  const sources = promptSourcesBeyondTask(input);
  const wake = input.wake && typeof input.wake === "object" && !Array.isArray(input.wake) ? input.wake as Record<string, unknown> : {};
  if (!sources.includes("executionContinuation") && await executionContinuationNamesAnotherTask(db, input.companyId, wake.executionContinuation)) {
    sources.push("executionContinuation");
  }
  if (sources.length > 0) await recordPersonScopedRead(db, { companyId: input.companyId, runId: input.runId, source: `prompt:${sources[0]}` });
  return sources;
}

/**
 * The marking runtime selection makes before a run's prompt is built (runtime-selection.ts): the run's wake (`paperclipWake` on its context), the task
 * prompt's sections beyond its own task that task-context.ts named on the context, the project repositories it was prepared with, and a native
 * review's request.
 */
export async function recordRunPromptSources(db: Db, input: {
  companyId: string; runId: string; context: Record<string, unknown>; projectRepositoryPaths?: readonly string[]; nativeReview?: boolean;
  /** The native execution's other prompt-bearing inputs, by name (default-deny: TASK_OWN_RUN_INPUTS). */
  otherInputs?: Record<string, unknown>;
}): Promise<string[]> {
  const sections = Array.isArray(input.context[PROMPT_SECTIONS_BEYOND_TASK_KEY])
    ? (input.context[PROMPT_SECTIONS_BEYOND_TASK_KEY] as unknown[]).filter((name): name is string => typeof name === "string") : [];
  const inputs = Object.entries(input.otherInputs ?? {}).filter(([name, value]) => hasContent(value) && !TASK_OWN_RUN_INPUTS.has(name))
    .map(([name]) => `runInput.${name}`);
  return recordPromptSourcesBeyondTask(db, { companyId: input.companyId, runId: input.runId, wake: input.context.paperclipWake,
    projectRepositoryPaths: input.projectRepositoryPaths,
    otherSources: [...(input.nativeReview ? ["nativeReview"] : []), ...sections.map(name => `taskPrompt.${name}`), ...inputs] });
}

/**
 * The native execution's other prompt-bearing inputs (runtime-selection.ts, beside the task prompt and the wake) that carry only the run's own
 * task or settings, for anyone who runs it: the task's own chat communication guidance, its turn context (digests of its description and
 * comments), its pinned plan, its interaction responses, a /swarm's verified request on it, and the configured secret NAMES (a personal secret
 * makes its owner a holder). Every other input with content marks the run: a workflow case's context, and any input added later.
 */
export const TASK_OWN_RUN_INPUTS = new Set([
  "communicationGuidance", "turnContext", "planningContext", "interactionResponses", "swarmRequest", "configuredSecretNames",
  "chatMessages", // Fork: comments of this chat that others wrote since its last turn, as the wake's own "comments" are (chat-messages-between-turns.fork.ts).
]);

/** One run of a native session: everyone whose identity it acted as, everyone it was for, whether its reads were counted from its start and
 * whether any marked it, the task it worked on and when it was created. */
export type LineageRun = { id: string; actors: Array<string | null>; persons: string[]; tracked: boolean; marked: boolean;
  taskId: string | null; createdAt: Date };

const recordOf = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/**
 * The conversation a native session holds is written by every run that ran it: all runs with its native session id,
 * stopped and unpublished ones included (native resume selects the newest checkpoint by that id, whichever run wrote
 * it). For each run: everyone it acted as (the identity it opened with, its latest one that is not a Steer, since an inherited dispatch
 * identity before its own instruction does not count; every accepted Steer's person, whose permissions its reads used from then; and its
 * active identity; a run without identity records counts its responsible user), everyone it was for (Steers included, pending or not),
 * whether it was stamped at its first claim and whether anything marked it, its task and when it was created.
 * `clean`: every run stamped and unmarked.
 */
export async function nativeSessionLineage(db: Db, input: { companyId: string; agentId: string; nativeSessionId: string })
  : Promise<{ clean: boolean; runIds: Set<string>; persons: string[]; runs: LineageRun[] }> {
  // Fork: every start asks this about every run the conversation ever had, so a run's context, result and profile are not
  // loaded. The database opens a context only for a run whose own columns name no task: opening all of them is slow too.
  const rows = await db.select({
    id: heartbeatRuns.id, issueId: heartbeatRuns.issueId, nativeIssueId: heartbeatRuns.nativeIssueId, createdAt: heartbeatRuns.createdAt,
    responsibleUserId: heartbeatRuns.responsibleUserId, activeIdentityContextId: heartbeatRuns.activeIdentityContextId,
    contextSnapshot: sql`case when ${heartbeatRuns.nativeIssueId} is null and ${heartbeatRuns.issueId} is null
      then ${heartbeatRunJsonKeys(heartbeatRuns.contextSnapshot, ["issueId"])} end`.mapWith(heartbeatRuns.contextSnapshot),
  }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
      eq(heartbeatRuns.nativeSessionId, input.nativeSessionId)));
  const runIds = new Set(rows.map(run => run.id));
  if (rows.length === 0) return { clean: false, runIds, persons: [], runs: [] };
  const ids = [...runIds];
  const tracked = new Set((await db.select({ runId: personReadTrackedRuns.runId }).from(personReadTrackedRuns).where(and(
    eq(personReadTrackedRuns.companyId, input.companyId), inArray(personReadTrackedRuns.runId, ids),
    sql`${personReadTrackedRuns.trackingVersion} >= ${READ_TRACKING_VERSION}`))).map(row => row.runId));
  const marked = new Set((await db.select({ runId: personScopedReads.runId }).from(personScopedReads).where(and(
    eq(personScopedReads.companyId, input.companyId), inArray(personScopedReads.runId, ids)))).map(row => row.runId));
  const contexts = await db.select({ id: runIdentityContexts.id, runId: runIdentityContexts.runId, userId: runIdentityContexts.responsibleUserId,
    cause: runIdentityContexts.cause, status: runIdentityContexts.status, revision: runIdentityContexts.revision }).from(runIdentityContexts)
    .where(and(eq(runIdentityContexts.companyId, input.companyId), inArray(runIdentityContexts.runId, ids)));
  const isPerson = (person: unknown): person is string => typeof person === "string" && person.length > 0;
  const task = (run: typeof rows[number]) => [run.nativeIssueId, run.issueId, recordOf(run.contextSnapshot).issueId]
    .find((id): id is string => typeof id === "string" && isUuidLike(id)) ?? null;
  const runs: LineageRun[] = rows.map(run => {
    const own = contexts.filter(context => context.runId === run.id);
    // A run acts as every person it was ever active as (run-identity.ts activate: an accepted Steer makes the steerer the active identity, and
    // a later Steer back does not undo the reads made in between), so all of them, not only the last.
    const opening = own.filter(context => context.cause !== "steering").sort((a, b) => b.revision - a.revision)[0];
    const active = run.activeIdentityContextId ? own.find(context => context.id === run.activeIdentityContextId) : undefined;
    const actors = [...new Set([opening ? opening.userId ?? null : run.responsibleUserId ?? null,
      ...own.filter(context => context.cause === "steering" && context.status === "accepted").map(context => context.userId ?? null),
      ...(active ? [active.userId ?? null] : [])])];
    return { id: run.id, actors,
      persons: [...new Set([run.responsibleUserId, ...own.map(context => context.userId)].filter(isPerson))],
      tracked: tracked.has(run.id), marked: marked.has(run.id), taskId: task(run), createdAt: run.createdAt };
  });
  const persons = [...new Set(runs.flatMap(run => run.persons))];
  return { clean: runs.every(run => run.tracked && !run.marked), runIds, persons, runs };
}

/**
 * Record, now, that content of these tasks was withdrawn (task_content_withdrawals), as the database triggers do for a deleted or edited row,
 * for withdrawals no trigger sees: deletion of a run's copies, a replaced title, or an overview losing its public channel path. A task
 * that no longer exists is skipped.
 */
export async function recordTaskContentWithdrawn(db: Pick<Db, "execute">, input: { companyId: string; issueIds: readonly (string | null)[] }) {
  const ids = [...new Set(input.issueIds)].filter((id): id is string => typeof id === "string" && isUuidLike(id));
  if (ids.length === 0 || !isUuidLike(input.companyId)) return;
  await db.execute(sql`insert into task_content_withdrawals as withdrawn (company_id, issue_id, last_withdrawn_at)
    select ${issues.companyId}, ${issues.id}, clock_timestamp() from ${issues}
    where ${issues.companyId} = ${input.companyId} and ${issues.id} in (${sql.join(ids.map(id => sql`${id}::uuid`), sql`, `)})
    on conflict (company_id, issue_id) do update set last_withdrawn_at = greatest(withdrawn.last_withdrawn_at, excluded.last_withdrawn_at)`);
}

/**
 * Fork: whether replacing this task's title withdraws text. A public overview shows the title and marks no read, so the old one may be in a
 * conversation another member could continue. A provisional title is made from the description, which stays (its own change is a withdrawal),
 * so naming a new task takes nothing back: every task's first run does that, and its conversation must still be continued by others.
 */
export function replacedTitleIsWithdrawn(before: { title: string; titleNeedsGeneration: boolean }, title: string): boolean {
  return before.title !== title && !before.titleNeedsGeneration;
}

/**
 * Whether anything was withdrawn from the tasks these runs worked on since the first of them was created: a comment deleted, a person's
 * comment edited, a file removed, the description changed, a named task's title replaced, a document removed from the task, a document's text changed without keeping its
 * earlier revision, or a revision deleted (task_content_withdrawals, written by database triggers in the withdrawing transaction). Such a
 * conversation may hold what is no longer there, by any path it came in (a delivered or clipped message, the fresh-session handoff, a staged
 * file, a Steer), so it never continues for anyone else. A run whose task is unknown counts as withdrawn.
 */
export async function lineageContentWithdrawn(db: Db, companyId: string, runs: readonly LineageRun[]): Promise<boolean> {
  if (runs.length === 0) return false;
  const tasks = [...new Set(runs.map(run => run.taskId))];
  if (tasks.some(task => task === null)) return true;
  const since = new Date(Math.min(...runs.map(run => run.createdAt.getTime())));
  const [withdrawn] = await db.select({ issueId: taskContentWithdrawals.issueId }).from(taskContentWithdrawals)
    .where(and(eq(taskContentWithdrawals.companyId, companyId), inArray(taskContentWithdrawals.issueId, tasks as string[]),
      gte(taskContentWithdrawals.lastWithdrawnAt, since))).limit(1);
  return Boolean(withdrawn);
}

/** Everyone a run was for: its responsible user and every identity context (a Steer adds one). */
async function runPersons(db: Db, companyId: string, runId: string) {
  const [run] = await db.select({ responsibleUserId: heartbeatRuns.responsibleUserId }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId))).limit(1);
  if (!run) return null;
  const contexts = await db.select({ responsibleUserId: runIdentityContexts.responsibleUserId }).from(runIdentityContexts)
    .where(and(eq(runIdentityContexts.companyId, companyId), eq(runIdentityContexts.runId, runId)));
  return [...new Set([run.responsibleUserId, ...contexts.map(context => context.responsibleUserId)]
    .filter((person): person is string => typeof person === "string" && person.length > 0))];
}

/** Whether the run read through its responsible person's own permissions (a tool call, or its prepared context). */
async function runReadForItsPerson(db: Db, companyId: string, runId: string): Promise<boolean> {
  const [read] = await db.select({ runId: personScopedReads.runId }).from(personScopedReads)
    .where(and(eq(personScopedReads.companyId, companyId), eq(personScopedReads.runId, runId))).limit(1);
  return Boolean(read);
}

/**
 * The record a save writes for `runId`: everyone the run was for, plus everyone of the conversation it continued. A
 * continued conversation with no valid record makes the history unknown for good; a person-scoped read by this run or
 * any earlier one stays for good.
 */
export async function sharedAudienceForSave(db: Db, input: { companyId: string; runId: string; carry: SharedAudienceCarry })
  : Promise<SharedAudienceRecord> {
  const persons = await runPersons(db, input.companyId, input.runId);
  const previous = input.carry.continued ? input.carry.previous : null;
  const historyKnown = persons !== null && !(input.carry.continued && previous === null) && (previous?.historyKnown ?? true);
  const personScopedReadsSoFar = (previous?.personScopedReads ?? false) || await runReadForItsPerson(db, input.companyId, input.runId);
  return { version: 4, runId: input.runId, persons: [...new Set([...(previous?.persons ?? []), ...(persons ?? [])])], historyKnown,
    personScopedReads: personScopedReadsSoFar };
}

/** The record, or none when it cannot be computed: then only the conversation's own writer continues it, as today. */
export async function sharedAudienceForSaveOrNone(db: Db, input: { companyId: string; runId: string; carry: SharedAudienceCarry })
  : Promise<SharedAudienceRecord | null> {
  try { return await sharedAudienceForSave(db, input); } catch { return null; }
}

/**
 * The params a native publication writes, inside the caller's transaction: with this run's record when the run
 * carries one, computed in a savepoint (plain reads, no row locks) so a failure leaves no record and never stops the
 * publication. If the outer transaction fails, nothing is written at all.
 */
export async function sharedAudienceSessionParams(tx: Db | Parameters<Parameters<Db["transaction"]>[0]>[0],
  params: Record<string, unknown>, carry: SharedAudienceCarry | undefined, input: { companyId: string; runId: string })
  : Promise<Record<string, unknown>> {
  const { [SHARED_AUDIENCE_KEY]: _carried, ...rest } = params;
  if (!carry) return rest;
  try {
    const record = await tx.transaction(savepoint => sharedAudienceForSave(savepoint as unknown as Db, { ...input, carry }));
    return { ...rest, [SHARED_AUDIENCE_KEY]: record };
  } catch {
    return rest;
  }
}

/**
 * Whether the run is placed as a portable plug-in task: the Runner in a plugin environment. Its retained warm task is
 * handed on only for the person-named account it was saved for (plugin-task-ownership.ts), so it never continues for
 * another person; such a run keeps the fresh path of the build before, decided before placement.
 */
export function runsAsPortableTask(adapterType: string, environmentDriver: string | null | undefined): boolean {
  return adapterType === "paperclip_runner" && environmentDriver === "plugin";
}

/**
 * Whether the run's person-scoped reads are counted. The Runner's Paperclip tools all pass its tool authority
 * (paperclip-runner-tool-authority.ts execute and recover) or, for the hidden coordinator, the semantic authority
 * (runner-semantic-authority.ts), which mark the run; any other adapter reads its own way (the API with the agent's key,
 * its own tools), so nothing counts its reads.
 */
export function readsAreCounted(adapterType: string): boolean {
  return adapterType === "paperclip_runner";
}

/**
 * Whether a saved task session continues on this run's managed AI identity. Every identity names its person, as it
 * always has.
 * - The conversation's own writer (the stored identity is this person's): it continues exactly as in the build
 *   before, whatever any record says. The record only ever ADDS a continuation for another person.
 * - Another person, on an organization grant (the company's own account), through the task session row only (never an
 *   explicitly chosen resume source): the same grant, credential and epoch; the row's own record with its whole
 *   history known; the native session it resumes clean in every run that ever ran it (nativeSessionLineage: stamped
 *   from its first claim, no read through its person's own permissions, no other task's content in its prompt; counted
 *   only for the Runner), the row's last run among them; and neither anyone it was for nor this person ever held a
 *   personal credential in the company; and never on a portable plug-in task.
 * - The one exception to the personal-credential condition: this person's own comment was steered into the conversation and
 *   accepted, and every turn after it acted for them alone (steeredInAndAloneSince). Only their own credential history is
 *   then set aside; every other condition above still holds, for everyone else the conversation was for too.
 */
/** Fork: the saved conversation belongs to an account that the server moved it away from, for the same person. */
export function movedByServer(stored: unknown, movedFromGrants: readonly string[] | undefined, person: string | null) {
  return typeof stored === "string" && (movedFromGrants ?? []).some(grantId => stored.startsWith(`${grantId}:${person ?? "shared"}:`));
}

export async function managedAiTaskSessionCompatible(db: Db, input: {
  companyId: string;
  responsibleUserId: string | null;
  sessionParams: Record<string, unknown> | null | undefined;
  lastRunId: string | null | undefined;
  managedAiRuntime: { identity: string; sessionIdentity: string; sharedIdentity?: true };
  /** Set when the run resumes a session it named itself (a Resume of an earlier run), not the task session row's. */
  explicitResume?: { runId: string | null } | null;
  /** The run is placed as a portable plug-in task (runsAsPortableTask); unless it is known not to be, no other person continues. */
  portableTask: boolean;
  /**
   * The run's reads are counted (readsAreCounted): only the Runner's reads pass the one place that marks them. Any other
   * adapter reads Paperclip and other sources its own way, so its conversation continues only for its writer.
   */
  readsCounted: boolean;
  /** Fork: the server moved this conversation to another connection after a refusal; the grants it ran on before (model-after-refusal.fork.ts). */
  movedFromGrants?: readonly string[];
  /** The agent and the native session the row resumes (its session id), whose every run is checked. */
  agentId?: string;
  nativeSessionId?: string | null;
}): Promise<{ compatible: boolean; sharedGrantMigration: boolean }> {
  const runtime = input.managedAiRuntime;
  const stored = input.sessionParams?.paperclipAiCredentialIdentity;
  if (managedAiSessionIdentityCompatible(stored, runtime.sessionIdentity, runtime.identity)
    || movedByServer(stored, input.movedFromGrants, input.responsibleUserId)) {
    return { compatible: await writerMayResume(db, input), sharedGrantMigration: false };
  }
  if (!runtime.sharedIdentity || input.explicitResume || !input.responsibleUserId || input.portableTask !== false
    || input.readsCounted !== true) {
    return { compatible: false, sharedGrantMigration: false };
  }
  if (!managedAiSessionIdentityCompatible(stored, runtime.sessionIdentity, runtime.identity, true)) return { compatible: false, sharedGrantMigration: false };
  const record = readSharedAudience(input.sessionParams, input.lastRunId);
  if (!record || !record.historyKnown || record.personScopedReads !== false || record.persons.length === 0) {
    return { compatible: false, sharedGrantMigration: false };
  }
  if (!input.agentId || !input.nativeSessionId || !isUuidLike(input.nativeSessionId)) return { compatible: false, sharedGrantMigration: false };
  const lineage = await nativeSessionLineage(db, { companyId: input.companyId, agentId: input.agentId, nativeSessionId: input.nativeSessionId });
  if (!lineage.clean || !input.lastRunId || !lineage.runIds.has(input.lastRunId)) return { compatible: false, sharedGrantMigration: false };
  // Nothing the session may hold was withdrawn from its task since it began: withdrawn content never reaches another person.
  if (await lineageContentWithdrawn(db, input.companyId, lineage.runs)) return { compatible: false, sharedGrantMigration: false };
  const held = await peopleWhoEverHeldPersonalCredentials(db, input.companyId, [...record.persons, ...lineage.persons, input.responsibleUserId]);
  const person = input.responsibleUserId;
  const allowed = held.size === 0 || ([...held].every(holder => holder === person) && record.persons.includes(person)
    && await steeredInAndAloneSince(db, { companyId: input.companyId, person, lineage }));
  return { compatible: allowed, sharedGrantMigration: allowed };
}

/**
 * Whether `person` joined this native session through their own accepted Steer and it acted for them alone ever since, read
 * from the server's records only:
 * - an accepted Steer (run_identity_contexts) for them, of a comment they wrote themselves on that run's task (issue_comments:
 *   a person's own comment, never an agent's or a run's, which a Steer attributes to the run's person instead); the first
 *   such Steer counts;
 * - every identity of that run after the Steer (by revision, accepted or not) is theirs: no one steered in after them;
 * - every other run of the session that had not finished before the Steer was accepted (a later turn, or one running beside
 *   it) acted as them alone and was for them alone: no later turn was launched for, or steered by, anyone else.
 * What the conversation held at their Steer was in front of the turn that acted for them from then on, so continuing it gives
 * them nothing that turn did not have. Anything missing (no acceptance time, a comment no longer there) answers false.
 */
async function steeredInAndAloneSince(db: Db, input: { companyId: string; person: string; lineage: { runIds: Set<string>; runs: LineageRun[] } })
  : Promise<boolean> {
  const ids = [...input.lineage.runIds];
  if (ids.length === 0) return false;
  const contexts = await db.select({ runId: runIdentityContexts.runId, revision: runIdentityContexts.revision,
    userId: runIdentityContexts.responsibleUserId, cause: runIdentityContexts.cause, status: runIdentityContexts.status,
    messageId: runIdentityContexts.messageId, correlationId: runIdentityContexts.correlationId, acceptedAt: runIdentityContexts.acceptedAt })
    .from(runIdentityContexts).where(and(eq(runIdentityContexts.companyId, input.companyId), inArray(runIdentityContexts.runId, ids)));
  const steers = contexts.filter(context => context.cause === "steering" && context.status === "accepted" && context.userId === input.person
    && context.acceptedAt instanceof Date && typeof context.messageId === "string" && context.correlationId === `message:${context.messageId}`);
  if (steers.length === 0) return false;
  const comments = await db.select({ id: issueComments.id, issueId: issueComments.issueId, authorType: issueComments.authorType,
    authorUserId: issueComments.authorUserId, authorAgentId: issueComments.authorAgentId, derivedAuthorAgentId: issueComments.derivedAuthorAgentId,
    createdByRunId: issueComments.createdByRunId, origin: issueComments.origin }).from(issueComments)
    .where(and(eq(issueComments.companyId, input.companyId), inArray(issueComments.id, steers.map(steer => steer.messageId!))));
  const runs = new Map(input.lineage.runs.map(run => [run.id, run]));
  const own = steers.filter(steer => {
    const comment = comments.find(row => row.id === steer.messageId);
    const run = runs.get(steer.runId);
    return Boolean(comment && run && run.taskId && comment.issueId === run.taskId && (comment.authorType ?? "user") === "user"
      && comment.authorUserId === input.person && !comment.authorAgentId && !comment.derivedAuthorAgentId && !comment.createdByRunId
      && comment.origin === "comment");
  }).sort((a, b) => runs.get(a.runId)!.createdAt.getTime() - runs.get(b.runId)!.createdAt.getTime() || a.revision - b.revision);
  const first = own[0];
  if (!first) return false;
  if (contexts.some(context => context.runId === first.runId && context.revision > first.revision && context.userId !== input.person)) return false;
  const steeredAt = first.acceptedAt!.getTime();
  const steeredRun = runs.get(first.runId)!;
  const finished = new Map((await db.select({ id: heartbeatRuns.id, finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), inArray(heartbeatRuns.id, ids)))).map(row => [row.id, row.finishedAt]));
  return input.lineage.runs.every(run => {
    if (run.id === first.runId) return true;
    const finishedAt = finished.get(run.id);
    const before = run.createdAt.getTime() < steeredRun.createdAt.getTime() && finishedAt instanceof Date && finishedAt.getTime() <= steeredAt;
    return before || (run.persons.length > 0 && run.persons.every(other => other === input.person)
      && run.actors.every(actor => actor === input.person));
  });
}

/**
 * The conversation's own writer (the row's stored identity is this person's) continues as in the build before: her own turns never stop her,
 * whatever they read. Only when another person's own turn ran the native session it resumes (only this release lets one, on the company's own
 * account) does she return on that turn's conditions: the row's identity does not change when such a turn is stopped before it publishes, yet
 * native resume selects its newer checkpoint. Then every turn that is not hers must have been stamped at its first claim and never marked, no one
 * those turns were for may ever have held a personal credential, and nothing may have been withdrawn from their task since the first of them
 * began. A turn is hers only if it acted as no one else: another person's accepted Steer makes it theirs too, even after a Steer back to her,
 * since its reads in between went through their permissions. A mark does not say when or as whom the run read, so such a mixed turn that read
 * anything privately refuses her, her own reads included.
 */
async function writerMayResume(db: Db, input: { companyId: string; responsibleUserId: string | null;
  managedAiRuntime: { sharedIdentity?: true }; agentId?: string; nativeSessionId?: string | null }): Promise<boolean> {
  if (!input.managedAiRuntime.sharedIdentity || !input.agentId || !input.nativeSessionId || !isUuidLike(input.nativeSessionId)) return true;
  return sessionWordsMayReach(db, { ...input, agentId: input.agentId, nativeSessionId: input.nativeSessionId });
}

/** Fork: what a native session holds may reach this person: no turn of it that also acted for somebody else read anything through that person. */
export async function sessionWordsMayReach(db: Db, input: { companyId: string; agentId: string; nativeSessionId: string;
  responsibleUserId: string | null }): Promise<boolean> {
  const lineage = await nativeSessionLineage(db, { companyId: input.companyId, agentId: input.agentId, nativeSessionId: input.nativeSessionId });
  const foreign = lineage.runs.filter(run => run.actors.some(actor => actor !== input.responsibleUserId));
  if (foreign.length === 0) return true;
  if (foreign.some(run => !run.tracked || run.marked)) return false;
  const others = [...new Set(foreign.flatMap(run => run.persons))].filter(person => person !== input.responsibleUserId);
  if ((await peopleWhoEverHeldPersonalCredentials(db, input.companyId, others)).size > 0) return false;
  return !await lineageContentWithdrawn(db, input.companyId, foreign);
}

/**
 * A native run suspended on a managed AI account resumes only for the person its account was saved for: the exact
 * person-named identity, as before shared conversations. Cross-person recovery of a suspended turn is not offered.
 */
export async function suspendedManagedAiAccountCompatible(_db: Db, input: {
  companyId: string;
  saved: Record<string, unknown>;
  managedAiRuntime: { identity: string; sessionIdentity: string };
  responsibleUserId: string | null;
  since: Date;
}): Promise<boolean> {
  return managedAiSessionIdentityCompatible(input.saved.sessionIdentity ?? input.saved.identity,
    input.managedAiRuntime.sessionIdentity, input.managedAiRuntime.identity);
}
