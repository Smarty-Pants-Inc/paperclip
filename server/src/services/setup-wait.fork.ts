import { and, desc, eq, inArray, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueRecoveryActions, type Db } from "@paperclipai/db";
import { readRunFailureCause, type TaskInterruptionPresentation } from "@paperclipai/shared";
import { continuationCauseIsSystemOwned, isSetupFailureBeforeProviderWork } from "./continuation-cause.js";
import type { KnownInterruptions } from "./recovery/assigned-work-sweep.js";
import { REFUSED_INPUT_ERRORS } from "./provider-input-codes.fork.js";
import { readWorkspaceProviderFailure, workspaceProviderFailureMessage } from "./workspace-provider-failure.js";

// Fork: a run that could not get a computer, or whose workspace could not be set up. The assigned-work sweep tries the task again by itself for as long as the
// limit of unstarted continuations allows. The hold records the wait, so the task's card, the hold and the attention
// list say the same. The card's own state stays "failed": the sweep reads that state, and it must not read a retry
// that nobody scheduled.
const KEY = "setupWait" as const;

type SetupWait = {
  missing: "computer" | "workspace";
  /** Why the workspace could not be set up, in words written for people. Never a raw error. */
  why?: string;
  /** When the first run of this wait failed. */
  since: string;
  /** A person's message started that run. */
  personMessage: boolean;
  /** Set when Paperclip stopped trying. */
  stoppedAt?: string;
};
export type SetupWaitCard = NonNullable<TaskInterruptionPresentation["setupWait"]>;

const HOUR_MS = 60 * 60_000;

function duration(ms: number): string {
  const hours = Math.max(1, Math.round(ms / HOUR_MS));
  if (hours < 48) return hours === 1 ? "an hour" : `${hours} hours`;
  return `${Math.floor(hours / 24)} days`;
}

/** What starts the task again, for a person who has the button and for one who only reads. */
function stoppedMessage(what: string, wait: SetupWait) {
  const start = `${what} ${wait.personMessage ? "Your message is saved, but nothing starts" : "Nothing starts"} until`;
  return { message: `${start} you press Retry.`, readerMessage: `${start} someone who may retry this task does.` };
}

const ASK_ADMIN = "If it fails again, ask an admin to check the agent’s environment.";

/** What is saved with the hold and in the task's thread. It is read long after it was written, when the agent may be paused or the task
 * blocked, so while Paperclip still tries it only says what happened. That the task goes on is said where it is worked out anew. */
export function setupWaitRecord(wait: SetupWait): { title: string; message: string } {
  if (wait.stoppedAt) {
    const { title, message, checkEnvironment } = setupWaitCard(wait);
    return { title, message: checkEnvironment ? `${message} ${ASK_ADMIN}` : message };
  }
  const why = wait.missing === "workspace" && wait.why ? ` ${sentence(wait.why)}` : "";
  return { title: wait.missing === "computer" ? "No computer for this run" : "This run’s workspace couldn’t be set up",
    message: `${wait.missing === "computer" ? "This run couldn’t get a computer" : "This task’s workspace couldn’t be set up for this run"}, so no agent work started.${why}${
      wait.personMessage ? " Your message is saved." : ""}` };
}

const sentence = (text: string) => `${text.replace(/[.!?]+$/, "")}.`;

/** What a wait that nothing ends by itself says, in the attention list and on the task. */
export const setupWaitLeftText = (wait: SetupWait) => `${wait.missing === "computer" ? "This run couldn’t get a computer" : "This task’s workspace couldn’t be set up"}, and Paperclip isn’t trying again by itself.${
  wait.personMessage ? " Your message is saved." : ""} Look at the task to decide how it goes on.`;

export function setupWaitCard(wait: SetupWait, personBlocked = false): SetupWaitCard {
  if (personBlocked) return { state: "blocked", title: "This task is blocked",
    message: `Nothing starts until it’s unblocked.${wait.personMessage ? " Your message is saved." : ""}` };
  if (wait.missing === "workspace") {
    const why = wait.why ? ` ${sentence(wait.why)}` : "";
    if (wait.stoppedAt) return { state: "stopped", title: "This task’s workspace couldn’t be set up", checkEnvironment: true,
      ...stoppedMessage(`Paperclip tried for ${duration(Date.parse(wait.stoppedAt) - Date.parse(wait.since))} and stopped.${why}`, wait) };
    return { state: "waiting", title: "Waiting to start", message: `This task’s workspace couldn’t be set up yet, so no work has started.${why} ${
      wait.personMessage ? "Your message is saved, and Paperclip" : "Paperclip"} tries again automatically.` };
  }
  if (wait.stoppedAt) return { state: "stopped",
    title: `Still no computer after ${duration(Date.parse(wait.stoppedAt) - Date.parse(wait.since))}`,
    ...stoppedMessage("Paperclip has stopped trying.", wait) };
  return { state: "waiting", title: "Waiting for a computer", message: `This run couldn’t get a computer yet. ${wait.personMessage
    ? "Your message is saved, and the agent" : "The agent"} starts automatically as soon as there is one.` };
}

export function readSetupWait(evidence: unknown): SetupWait | null {
  const wait = evidence && typeof evidence === "object" ? (evidence as Record<string, unknown>)[KEY] as SetupWait | undefined : undefined;
  return wait && typeof wait.since === "string" ? wait : null;
}
export const setupWaitEvidence = (wait: SetupWait) => ({ [KEY]: wait });

const setupCommandFailed = (result: unknown) => Boolean(result && typeof result === "object" && (result as Record<string, unknown>).setupCommandFailure);

const runColumns = { status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, error: heartbeatRuns.error, resultJson: heartbeatRuns.resultJson,
  contextSnapshot: heartbeatRuns.contextSnapshot, runnerProfileJson: heartbeatRuns.runnerProfileJson, retryOfRunId: heartbeatRuns.retryOfRunId,
  wakeupRequestId: heartbeatRuns.wakeupRequestId, createdAt: heartbeatRuns.createdAt };

/** The wait that this failed run starts or carries on, or null when it failed for another reason. The run is read anew: the stranded sweep hands over
 * a row without the run's result, and that looked like another failure, which asks a person. */
export async function setupWaitOf(db: Pick<Db, "select">, scope: { companyId: string; issueId: string }, runId: string | null | undefined): Promise<SetupWait | null> {
  if (!runId) return null;
  const [run] = await db.select(runColumns).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.id, runId)));
  if (!run || !isSetupFailureBeforeProviderWork({ errorCode: run.errorCode, resultJson: run.resultJson })) return null;
  // Nor does the sweep try again after a plain refusal of the provider, such as a 403 or a 404.
  if (!continuationCauseIsSystemOwned(run)) return null;
  // The project's own setup command failed: its card names the command to fix.
  if (setupCommandFailed(run.resultJson) || REFUSED_INPUT_ERRORS.includes(run.error ?? "")) return null;
  const missing = readRunFailureCause(run.resultJson) === "lease_acquire_failed" ? "computer" as const : "workspace" as const;
  const why = missing === "workspace" ? workspaceProviderFailureMessage(readWorkspaceProviderFailure(run.resultJson)) : null;
  const now = { missing, ...(why ? { why } : {}) };
  const context = (run.contextSnapshot ?? {}) as Record<string, unknown>;
  const previousRunId = typeof context.previousRunId === "string" ? context.previousRunId : run.retryOfRunId;
  if (previousRunId) {
    const [previous] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, scope.companyId), eq(issueRecoveryActions.sourceIssueId, scope.issueId),
      sql`${issueRecoveryActions.evidence}->>'latestRunId' = ${previousRunId}`, sql`${issueRecoveryActions.evidence} ? ${KEY}`))
      .orderBy(desc(issueRecoveryActions.updatedAt)).limit(1);
    const wait = readSetupWait(previous?.evidence);
    if (wait && !wait.stoppedAt) return { since: wait.since, personMessage: wait.personMessage, ...now };
  }
  const [wake] = run.wakeupRequestId && typeof (context.wakeCommentId ?? context.commentId) === "string"
    ? await db.select({ actor: agentWakeupRequests.requestedByActorType }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.id, run.wakeupRequestId))) : [];
  return { ...now, since: run.createdAt.toISOString(), personMessage: wake?.actor === "user" };
}

/** The cards of the blocked tasks whose hold records a wait after `runId`. A person who blocked the task
 * decides about it: then nothing starts by itself, and the card says that. `interruptions` is what the caller already knows about these tasks. */
export async function setupWaitCards(db: Db, companyId: string, tasks: Array<{ issueId: string; runId: string }>,
  interruptions?: KnownInterruptions): Promise<Map<string, SetupWaitCard>> {
  if (!tasks.length) return new Map();
  const { blockDecisionSql } = await import("./interruption-block-release.js");
  const personBlocked = sql<boolean>`exists (select 1 from activity_log entry where entry.company_id = ${companyId}
    and entry.entity_type = 'issue' and entry.entity_id = ${issueRecoveryActions.sourceIssueId}::text and entry.actor_type = 'user'
    and entry.created_at >= ${issueRecoveryActions.createdAt}
    and ${blockDecisionSql({ action: sql`entry.action`, actorType: sql`entry.actor_type`, details: sql`entry.details` })})`;
  const rows = await db.select({ issueId: issueRecoveryActions.sourceIssueId, evidence: issueRecoveryActions.evidence, personBlocked })
    .from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      inArray(issueRecoveryActions.sourceIssueId, tasks.map(task => task.issueId)),
      inArray(issueRecoveryActions.status, ["active", "escalated"]), sql`${issueRecoveryActions.evidence} ? ${KEY}`));
  const runs = new Map(tasks.map(task => [task.issueId, task.runId]));
  // A wait that nothing ends by itself gets no card of its own: the failed run's card asks a person, as for any other failure.
  const promised = rows.flatMap(row => row.personBlocked || readSetupWait(row.evidence)?.stoppedAt ? [] : [row.issueId]);
  const quiet = promised.length ? await (await import("./recovery/quiet-setup-wait.fork.js")).tasksTriedAgain(db, companyId, promised, { interruptions }) : new Set<string>();
  return new Map(rows.flatMap(row => {
    const wait = readSetupWait(row.evidence);
    const evidence = row.evidence as Record<string, unknown>;
    return wait && (evidence.latestRunId ?? evidence.runId) === runs.get(row.issueId) && (row.personBlocked || wait.stoppedAt || quiet.has(row.issueId))
      ? [[row.issueId, setupWaitCard(wait, row.personBlocked)] as const] : [];
  }));
}
