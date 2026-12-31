// Fork: what a person's Retry does to the task's conversation, in words. Whether it goes on is decided in retry-keeps-session.ts alone.
// The page asks before the press, and the run that Retry starts carries the reason to its "New session" line.
import { and, desc, eq, isNotNull, sql } from "drizzle-orm";
import { agentTaskSessions, agents, chatConversations, environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";
import { readProviderFailure } from "@paperclipai/shared";
import { isPiPolicyRefusal } from "./native-provider-failure.js";
import { heartbeatRunJsonKeys } from "../heartbeat/run-json-keys.js";
import { SESSION_KEYS_READ_BEFORE_RETRY } from "../heartbeat/workspaces.js";
import { retrySettingsWarning } from "../heartbeat/retry-settings.fork.js";
import { NATIVE_TURN_START_REFUSED, refusedStartKeepsSession } from "./native-turn-start-refusal.js";
import { retryDecision, type RetryFreshReason } from "./retry-keeps-session.js";

const REASONS: Readonly<Record<RetryFreshReason, string>> = {
  refused: "the AI provider refused the last message, and it still stands in the old conversation",
  rejected: "the AI provider rejected the last request itself",
  nothing_done: "the agent got nothing done in its last two tries there",
  outside_chat: "this task is connected to a chat outside Paperclip",
  other_program: "after a failed reply this agent can't go on in the old one",
  stopped: "the last try was stopped",
  timed_out: "the last try ran out of time",
  unusable: "the saved conversation can't be opened again",
  not_saved: "the last try ended before its turn was saved",
  another_person: "another person works on this task now", // PERSON_RESET_REASON
};
/** The line of the run itself says it as a fact (FOLDER_RESET_REASON). */
const ANOTHER_FOLDER = "the task may have to go on in another folder";
const NOT_SAVED_YET = "the agent's last answer isn't saved yet";
const KEY = "retryFreshReason";

/** A policy refusal has no task button, but its exact-run and card paths remain available. */
export function refusedRetryWarning() {
  return retryWarning(REASONS.refused);
}

export function exactRetryReason(result: Record<string, unknown> | null): RetryFreshReason | null {
  return isPiPolicyRefusal(readProviderFailure(result?.providerFailure)) ? "refused" : null;
}

/** Kept with the run while its new conversation stands. */
export function noteRetryFreshReason(context: Record<string, unknown>, why: RetryFreshReason | null): void {
  delete context[KEY];
  if (why && context.forceFreshSession === true) context[KEY] = why;
}

export function retryFreshReason(context: Record<string, unknown>, retryOfRunId: string | null): string | null {
  const why = context.forceFreshSession === true &&
    (typeof context.taskRetryRequestId === "string" || (retryOfRunId && context.previousRunId === retryOfRunId)) ? context[KEY] : null;
  return typeof why === "string" && Object.hasOwn(REASONS, why)
    ? REASONS[why as RetryFreshReason] : null;
}

export function retryWarning(reason: string | null = null) {
  return { message: `Retry may start a new conversation${reason ? ": " + reason : ""}. Your messages stay here. In a new conversation the agent gets the first and latest messages again, but not everything it did before.` };
}

/** Ask the same question as admission, but never pin a writer, open a credential, or create a run. */
export async function retryConversationBeforePress(db: Db, task: {
  companyId: string; issueId: string; agentId: string; runId: string; person?: string | null;
}) {
  const { companyId, issueId, agentId, runId } = task;
  const p = agentTaskSessions.sessionParamsJson;
  const [row] = await db.select({
    adapterType: agents.adapterType, lastRunId: agentTaskSessions.lastRunId,
    params: sql<Record<string, unknown>>`(select coalesce(jsonb_object_agg(picked.key, picked.value), '{}'::jsonb)
      from jsonb_each(${p}) picked where picked.key in (${sql.join(SESSION_KEYS_READ_BEFORE_RETRY.map(key => sql`${key}`), sql`, `)}))`,
    errorCode: heartbeatRuns.errorCode, error: heartbeatRuns.error, sessionIdAfter: heartbeatRuns.sessionIdAfter,
    person: heartbeatRuns.responsibleUserId,
    resultJson: heartbeatRunJsonKeys(heartbeatRuns.resultJson, ["nativeExactResumeRefusal"]),
  }).from(agents).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, runId)))
    .leftJoin(agentTaskSessions, and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, agentId),
      eq(agentTaskSessions.adapterType, agents.adapterType), eq(agentTaskSessions.taskKey, issueId)))
    .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId))).limit(1);
  if (!row || !row.params?.sessionId || row.adapterType !== "paperclip_runner") return retryWarning();
  const { runRefusedBackup } = await import("../fresh-continuation-fallback.js");
  if (runRefusedBackup(row)) return retryWarning(REASONS.unusable);
  let anotherPerson = false;
  const decision = await retryDecision(db, { ...task, adapterType: row.adapterType, sourceRunId: runId, pressed: true });
  if (decision.keep !== true && !(row.errorCode === NATIVE_TURN_START_REFUSED && await refusedStartKeepsSession(db, task))) {
    const { preTurnRetrySession } = await import("./pre-turn-session.js");
    const { untouchedWriter } = await import("./person-retry-checkpoint.fork.js");
    const preTurn = row.lastRunId !== runId && !row.sessionIdAfter ? await preTurnRetrySession(db, { ...task, retry: "task", preview: true }) : null;
    const writer = preTurn || row.lastRunId === runId || await hasOutsideChat(db, companyId, issueId) ? undefined
      : await untouchedWriter(db, { companyId, agentId, issueId, sourceId: runId });
    const firstLossId = preTurn ? preTurn.firstFailedStartId : writer?.uploads.at(-1);
    if (!firstLossId) return retryWarning(decision.keep === false && decision.why ? REASONS[decision.why] : null);
    // The run asks this again, for what was written until then. Only the person whose start failed goes on, and only alone.
    const { restartInputChangesPerson } = await import("../fresh-continuation-fallback.js");
    anotherPerson = await restartInputChangesPerson(db, { companyId, issueId, agentId, runId, responsibleUserId: task.person ?? row.person,
      context: {}, verifiedRetrySourceId: firstLossId });
  }
  const { retryWouldKeepTaskFolder } = await import("../fresh-workspace-continuation.js");
  if (!await retryWouldKeepTaskFolder(db, task)) return retryWarning(ANOTHER_FOLDER);
  if (await lastAnswerIsNotSaved(db, companyId, issueId, row.lastRunId)) return retryWarning(NOT_SAVED_YET);
  // A command that failed in setup can have touched the directory even if no turn began.
  if (row.errorCode === "setup_failed") return retryWarning(ANOTHER_FOLDER);
  if (anotherPerson) return retryWarning(REASONS.another_person);
  const change = await retrySettingsWarning(db, task, row);
  return change === null ? null : retryWarning(change);
}

/** There a Retry never takes over the last saved turn (personRetryCheckpoint). */
async function hasOutsideChat(db: Db, companyId: string, issueId: string): Promise<boolean> {
  const [chat] = await db.select({ id: chatConversations.id }).from(chatConversations)
    .where(and(eq(chatConversations.companyId, companyId), eq(chatConversations.issueId, issueId))).limit(1);
  return chat !== undefined;
}

/** Only the sandbox of the conversation's last run has its newest answer. A start that failed since then can have had another sandbox. */
async function lastAnswerIsNotSaved(db: Db, companyId: string, issueId: string, lastRunId: string | null): Promise<boolean> {
  if (!lastRunId) return false;
  const [lease] = await db.select({ companyId: environmentLeases.companyId, issueId: environmentLeases.issueId, providerLeaseId: environmentLeases.providerLeaseId })
    .from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.issueId, issueId),
      eq(environmentLeases.heartbeatRunId, lastRunId), isNotNull(environmentLeases.providerLeaseId)))
    .orderBy(desc(environmentLeases.acquiredAt), desc(environmentLeases.id)).limit(1);
  if (!lease) return false;
  const { newestAnswerIsOnlyInSandbox } = await import("./last-saved-turn.fork.js");
  return newestAnswerIsOnlyInSandbox(db, lease);
}
