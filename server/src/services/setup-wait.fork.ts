import { and, desc, eq, inArray, sql } from "drizzle-orm";
import { agentWakeupRequests, issueRecoveryActions, type Db, type heartbeatRuns } from "@paperclipai/db";
import { readRunFailureCause, type TaskInterruptionPresentation } from "@paperclipai/shared";
import { isSetupFailureBeforeProviderWork } from "./continuation-cause.js";
import { PROVIDER_INPUT_ID_HOLDS_VALUE, PROVIDER_INPUT_NOT_SENT_CODES } from "./provider-input-redaction.js";
import { readWorkspaceProviderFailure, workspaceProviderFailureMessage } from "./workspace-provider-failure.js";

// Fork: a run that could not get a computer, or whose workspace could not be set up. The assigned-work sweep tries the task again by itself for as long as the
// limit of unstarted continuations allows. The hold records the wait, so the task's card, the hold and the attention
// list say the same. The card's own state stays "failed": the sweep reads that state, and it must not read a retry
// that nobody scheduled.
const KEY = "setupWait" as const;

/** Input that the server refuses to send is no wait: the next try meets the same refusal. Setup records the refusal's own code as the run's error. */
export const REFUSED_INPUT_ERRORS: readonly string[] = [PROVIDER_INPUT_ID_HOLDS_VALUE, ...PROVIDER_INPUT_NOT_SENT_CODES];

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
  if (hours < 20) return hours === 1 ? "an hour" : `${hours} hours`;
  const days = Math.floor(hours / 24);
  return days <= 1 ? "a day" : `${days} days`;
}

const ASK_ADMIN = "If it fails again, ask an admin to check the agent’s environment.";
/** The hold's own text: the same words, for places that cannot show the card's link. */
export const setupWaitText = (card: SetupWaitCard) => card.checkEnvironment ? `${card.message} ${ASK_ADMIN}` : card.message;

export function setupWaitCard(wait: SetupWait, personBlocked = false): SetupWaitCard {
  if (personBlocked) return { state: "blocked", title: "This task is blocked",
    message: `Nothing starts until it’s unblocked.${wait.personMessage ? " Your message is saved." : ""}` };
  if (wait.missing === "workspace") {
    const why = wait.why ? ` ${wait.why.replace(/[.!?]+$/, "")}.` : "";
    if (wait.stoppedAt) return { state: "stopped", title: "This task’s workspace couldn’t be set up", checkEnvironment: true,
      message: `Paperclip tried for ${duration(Date.parse(wait.stoppedAt) - Date.parse(wait.since))} and stopped.${why} ${wait.personMessage
        ? "Your message is saved, but nothing starts" : "Nothing starts"} until you press Retry.` };
    return { state: "waiting", title: "Waiting to start", message: `This task’s workspace couldn’t be set up yet, so no work has started.${why} ${
      wait.personMessage ? "Your message is saved, and Paperclip" : "Paperclip"} tries again automatically.` };
  }
  if (wait.stoppedAt) return { state: "stopped",
    title: `Still no computer after ${duration(Date.parse(wait.stoppedAt) - Date.parse(wait.since))}`,
    message: `Paperclip has stopped trying. ${wait.personMessage ? "Your message is saved, but nothing starts" : "Nothing starts"} until you press Retry.` };
  return { state: "waiting", title: "Waiting for a computer", message: `This run couldn’t get a computer yet. ${wait.personMessage
    ? "Your message is saved, and the agent" : "The agent"} starts automatically as soon as there is one.` };
}

export function readSetupWait(evidence: unknown): SetupWait | null {
  const wait = evidence && typeof evidence === "object" ? (evidence as Record<string, unknown>)[KEY] as SetupWait | undefined : undefined;
  return wait && typeof wait.since === "string" ? wait : null;
}
export const setupWaitEvidence = (wait: SetupWait) => ({ [KEY]: wait });

const setupCommandFailed = (result: unknown) => Boolean(result && typeof result === "object" && (result as Record<string, unknown>).setupCommandFailure);

type FailedRun = Pick<typeof heartbeatRuns.$inferSelect, "id" | "errorCode"> & Partial<Pick<typeof heartbeatRuns.$inferSelect,
  "error" | "retryOfRunId" | "wakeupRequestId" | "createdAt">> & { contextSnapshot?: unknown; resultJson?: unknown };

/** The wait that this failed run starts or carries on, or null when it failed for another reason. */
export async function setupWaitOf(db: Pick<Db, "select">, scope: { companyId: string; issueId: string }, run: FailedRun | null | undefined): Promise<SetupWait | null> {
  if (!run || !isSetupFailureBeforeProviderWork({ errorCode: run.errorCode, resultJson: run.resultJson })) return null;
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
  return { ...now, since: (run.createdAt ?? new Date()).toISOString(), personMessage: wake?.actor === "user" };
}

/** The cards of the blocked tasks whose hold records a wait after `runId`. A person who blocked the task
 * decides about it: then nothing starts by itself, and the card says that. */
export async function setupWaitCards(db: Db, companyId: string, tasks: Array<{ issueId: string; runId: string }>): Promise<Map<string, SetupWaitCard>> {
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
  return new Map(rows.flatMap(row => {
    const wait = readSetupWait(row.evidence);
    const evidence = row.evidence as Record<string, unknown>;
    return wait && (evidence.latestRunId ?? evidence.runId) === runs.get(row.issueId)
      ? [[row.issueId, setupWaitCard(wait, row.personBlocked)] as const] : [];
  }));
}
