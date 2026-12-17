import { and, eq, inArray, ne, or, sql } from "drizzle-orm";
import {
  type Db, issueComments, companySecrets, companySkillSources, companySkills, connectionGrantMembers, connectionGrants, heartbeatRuns, issues, personReadTrackedRuns, personScopedReads, personalCredentialHolders, runIdentityContexts, toolConnectionAppSnapshots,
  toolConnectionAppSyncs, toolConnections,
} from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { managedAiSessionIdentityCompatible } from "./ai-connection-session.js";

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
export async function peopleWhoEverHeldPersonalCredentials(db: Db, companyId: string, persons: readonly (string | null | undefined)[])
  : Promise<Set<string>> {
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

/** The version of read counting a run's first claim stamps (person_read_tracked_runs). */
export const READ_TRACKING_VERSION = 1;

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
  "reason", "addressedInteraction", "nativeStatusRetry", "attachmentOmissions", "externalChatProvider",
  "githubReviewConfigurations", "recovery", "issue", "childIssueSummaryTruncated", "dispositionRepair",
  "livenessContinuation", "interactionKind", "interactionStatus", "interactionId", "sourceRunId",
  "externalChatQuestionResponse", "externalInteractionContinuation", "checkboxSelection", "checkedOutByHarness",
  "externalChatExecutionBound", "simplifiedEnglishInteractions", "dependencyBlockedInteraction", "treeHoldInteraction",
  "executionStage", "taskWatchdog", "skillTest", "continuationSummary", "commentIds", "latestCommentId",
  "carriedCommentIds", "comments", "annotationDeltas", "planReviewContext", "documentReviewContext", "commentWindow",
  "truncated", "fallbackFetchNeeded", "connectorSkillInstructions", "agentFilesNotice", "agentInstructionsUpdate",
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
]);

/** One run of a native session: whose turn it was, everyone it was for, whether its reads were counted from its start and whether any marked it,
 * and the messages it delivered into the session (with the revision delivered, when the turn recorded one). */
export type LineageRun = { id: string; owner: string | null; persons: string[]; tracked: boolean; marked: boolean;
  delivered: Array<{ id: string; revision: string | null }>; startedAt: Date | null };

const recordOf = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/**
 * The messages a run delivered into its session: its wake comments, its first-turn queued input, the messages its sent prompt delivered
 * whole (with their revision), and the messages steered into its turn (a steered message counts like a comment).
 */
function deliveredMessages(run: typeof heartbeatRuns.$inferSelect,
  firstTurnCommentIds: (run: typeof heartbeatRuns.$inferSelect) => readonly string[]): Array<{ id: string; revision: string | null }> {
  const context = recordOf(run.contextSnapshot);
  const delivered = new Map<string, string | null>();
  const add = (id: unknown, revision: string | null = null) => {
    if (typeof id === "string" && isUuidLike(id)) delivered.set(id, revision ?? delivered.get(id) ?? null);
  };
  for (const id of Array.isArray(context.wakeCommentIds) ? context.wakeCommentIds : []) add(id);
  add(context.wakeCommentId);
  for (const id of firstTurnCommentIds(run)) add(id);
  for (const [id, receipt] of Object.entries(recordOf(recordOf(run.resultJson).queuedSteeringAcknowledgements)))
    if (recordOf(receipt).status === "acknowledged") add(id);
  for (const [id, revision] of Object.entries(recordOf(recordOf(run.runnerProfileJson).nativeDeliveredContinuationMessages)))
    add(id, typeof revision === "string" ? revision : null);
  return [...delivered].map(([id, revision]) => ({ id, revision }));
}

/**
 * The conversation a native session holds is written by every run that ran it: all runs with its native session id,
 * stopped and unpublished ones included (native resume selects the newest checkpoint by that id, whichever run wrote
 * it). For each run: whose turn it was (its active identity: after an accepted Steer the steerer's, whose permissions its later reads used; an
 * inherited dispatch identity before its own instruction does not count; a run without one counts its responsible user), everyone it was
 * for (Steers included), whether it was stamped at its first claim and whether anything marked it, and what it delivered.
 * `clean`: every run stamped and unmarked.
 */
export async function nativeSessionLineage(db: Db, input: { companyId: string; agentId: string; nativeSessionId: string })
  : Promise<{ clean: boolean; runIds: Set<string>; persons: string[]; runs: LineageRun[] }> {
  const rows = await db.select().from(heartbeatRuns)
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
  const contexts = await db.select({ id: runIdentityContexts.id, runId: runIdentityContexts.runId, userId: runIdentityContexts.responsibleUserId })
    .from(runIdentityContexts)
    .where(and(eq(runIdentityContexts.companyId, input.companyId), inArray(runIdentityContexts.runId, ids)));
  const isPerson = (person: unknown): person is string => typeof person === "string" && person.length > 0;
  // Read lazily: the first-turn receipt module sits above this one in the import graph.
  const { readFirstTurnQueuedInputReceipt } = await import("./native-runtime/first-turn-queued-input.js");
  const firstTurnCommentIds = (run: typeof heartbeatRuns.$inferSelect) => readFirstTurnQueuedInputReceipt(run)?.commentIds ?? [];
  const runs: LineageRun[] = rows.map(run => {
    const own = contexts.filter(context => context.runId === run.id);
    // The turn is the person's its active identity names (run-identity.ts activate: an accepted Steer makes the steerer the active identity).
    const active = run.activeIdentityContextId ? own.find(context => context.id === run.activeIdentityContextId) : undefined;
    return { id: run.id, owner: active ? active.userId ?? null : run.responsibleUserId ?? null,
      persons: [...new Set([run.responsibleUserId, ...own.map(context => context.userId)].filter(isPerson))],
      tracked: tracked.has(run.id), marked: marked.has(run.id), delivered: run.startedAt ? deliveredMessages(run, firstTurnCommentIds) : [], startedAt: run.startedAt };
  });
  const persons = [...new Set(runs.flatMap(run => run.persons))];
  return { clean: runs.every(run => run.tracked && !run.marked), runIds, persons, runs };
}

/**
 * Whether every message these runs delivered into the session still exists, is not deleted, and is unedited since it was delivered (the revision
 * the turn delivered, or, when the turn recorded none, the run's start). A conversation that holds a message its author has since deleted or
 * changed never continues for anyone else: the other person would see words that are no longer there.
 */
export async function lineageMessagesUnchanged(db: Db, companyId: string, runs: readonly LineageRun[]): Promise<boolean> {
  const wanted = runs.flatMap(run => run.delivered.map(message => ({ ...message, since: run.startedAt })));
  if (wanted.length === 0) return true;
  const rows = await db.select({ id: issueComments.id, updatedAt: issueComments.updatedAt, deletedAt: issueComments.deletedAt }).from(issueComments)
    .where(and(eq(issueComments.companyId, companyId), inArray(issueComments.id, [...new Set(wanted.map(message => message.id))])));
  const byId = new Map(rows.map(row => [row.id, row]));
  return wanted.every(message => {
    const row = byId.get(message.id);
    if (!row || row.deletedAt) return false;
    const limit = message.revision ? Date.parse(message.revision) : message.since?.getTime() ?? 0;
    return Number.isFinite(limit) && row.updatedAt.getTime() <= limit;
  });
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
 */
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
  /** The agent and the native session the row resumes (its session id), whose every run is checked. */
  agentId?: string;
  nativeSessionId?: string | null;
}): Promise<{ compatible: boolean; sharedGrantMigration: boolean }> {
  const runtime = input.managedAiRuntime;
  const stored = input.sessionParams?.paperclipAiCredentialIdentity;
  if (managedAiSessionIdentityCompatible(stored, runtime.sessionIdentity, runtime.identity)) {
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
  // Every message the session holds is still there, unedited: a deleted or changed message never reaches another person.
  if (!await lineageMessagesUnchanged(db, input.companyId, lineage.runs)) return { compatible: false, sharedGrantMigration: false };
  const held = await peopleWhoEverHeldPersonalCredentials(db, input.companyId, [...record.persons, ...lineage.persons, input.responsibleUserId]);
  const allowed = held.size === 0;
  return { compatible: allowed, sharedGrantMigration: allowed };
}

/**
 * The conversation's own writer (the row's stored identity is this person's) continues as in the build before: her own turns never stop her,
 * whatever they read. Only when another person's own turn ran the native session it resumes (only this release lets one, on the company's own
 * account) does she return on that turn's conditions: the row's identity does not change when such a turn is stopped before it publishes, yet
 * native resume selects its newer checkpoint. Then every turn that is not hers must have been stamped at its first claim and never marked, no one
 * those turns were for may ever have held a personal credential, and every message they delivered must still be there, unedited. A turn is hers by
 * its active identity: after another person's accepted Steer it is that person's, since its later reads go through their permissions. A mark does
 * not say when the run read, so such a turn that she herself read in before the Steer refuses her too.
 */
async function writerMayResume(db: Db, input: { companyId: string; responsibleUserId: string | null;
  managedAiRuntime: { sharedIdentity?: true }; agentId?: string; nativeSessionId?: string | null }): Promise<boolean> {
  if (!input.managedAiRuntime.sharedIdentity || !input.agentId || !input.nativeSessionId || !isUuidLike(input.nativeSessionId)) return true;
  const lineage = await nativeSessionLineage(db, { companyId: input.companyId, agentId: input.agentId, nativeSessionId: input.nativeSessionId });
  const foreign = lineage.runs.filter(run => run.owner !== input.responsibleUserId);
  if (foreign.length === 0) return true;
  if (foreign.some(run => !run.tracked || run.marked)) return false;
  const others = [...new Set(foreign.flatMap(run => run.persons))].filter(person => person !== input.responsibleUserId);
  if ((await peopleWhoEverHeldPersonalCredentials(db, input.companyId, others)).size > 0) return false;
  return lineageMessagesUnchanged(db, input.companyId, foreign);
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
