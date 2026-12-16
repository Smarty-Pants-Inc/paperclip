import { and, eq } from "drizzle-orm";
import { heartbeatRuns, nativeRunFinalizations, runIdentityContexts, type Db } from "@paperclipai/db";
import { hasAcknowledgedNativeRunStopRequest, hasRecordedUserStopRequest } from "../acknowledged-native-stop.js";
import { isAgentLifecycleStopRecord, isGovernancePauseStop } from "../governance-pause-stop.js";
import { readRunCancellation, recordedUserStop } from "../run-cancellation.js";
import { findNativeSessionResumeRunForKeep } from "./native-session-resume.js";
import { settledSnapshot } from "./native-stopped-session-publication.js";
import { continuationKeepsSession } from "./retry-keeps-session.js";
import { nativeRunTurnStopRequested } from "./status-decision-committer.js";

type Run = typeof heartbeatRuns.$inferSelect;

/**
 * Durable evidence that a person, a pause or a requested stop ended the run: the keys the continuation fold reads
 * (fresh-continuation-retry-fold.ts), the Stop and pause readers, and any acknowledged run-stop receipt. It is read
 * whatever the run's status: a Stop whose transport failed closed settles as `failed`, and still is a Stop.
 */
const STOP_OR_PAUSE_KEYS = ["personStop", "personStopHeld", "treeHoldTurnStop", "pauseTurnStop", "pauseStop", "cancelledByUserId"] as const;

export function runStoppedOrPaused(run: Pick<Run, "id" | "companyId" | "status" | "nativeIssueId" | "resultJson">): boolean {
  const result = run.resultJson ?? {};
  return STOP_OR_PAUSE_KEYS.some(key => result[key] != null)
    // A run that did not end cancelled but carries a cancellation (or the startup record every cancel writes) settled a cancel as something else.
    || (run.status !== "cancelled" && (result.startupCancellation != null || result.cancellation != null))
    || nativeRunTurnStopRequested(result) || recordedUserStop(run) !== null || hasRecordedUserStopRequest(run)
    || hasAcknowledgedNativeRunStopRequest(run) || isGovernancePauseStop(run) || isAgentLifecycleStopRecord(result);
}

/**
 * The one stopped source a person's message may continue: a run the system cancelled that nobody asked to stop, whose turn the executor
 * closed completely. Its own checkpoint is the stopped-session publication's settled snapshot (the audited reader), its cancellation is recorded,
 * unexpected and the system's, and its coordinator committed.
 */
async function sealedSystemCancel(tx: Db, run: Run): Promise<boolean> {
  if (run.status !== "cancelled" || runStoppedOrPaused(run) || !settledSnapshot(run)) return false;
  const cancellation = readRunCancellation(run.resultJson);
  if (!cancellation || cancellation.expected || cancellation.initiator.type !== "system"
    || cancellation.source === "operator" || cancellation.source === "queued_message") return false;
  const [coordinator] = await tx.select({ phase: nativeRunFinalizations.phase }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id))).limit(1);
  return coordinator?.phase === "committed";
}

/** Whether a run was only this person's: its responsible user and every identity context (a Steer adds one) name them alone. */
async function runOnlyFor(tx: Db, run: Run, person: string): Promise<boolean> {
  if (run.responsibleUserId !== person) return false;
  const contexts = await tx.select({ responsibleUserId: runIdentityContexts.responsibleUserId }).from(runIdentityContexts)
    .where(and(eq(runIdentityContexts.companyId, run.companyId), eq(runIdentityContexts.runId, run.id)));
  return contexts.every(context => context.responsibleUserId === person);
}

/**
 * The shared checks for a person who continues their own stopped Pi run: the run, and the run whose saved session a resume
 * would load when the held run did no provider work, were that person's alone and carry no Stop or pause evidence; whatever the
 * continuation delivers was written by that person; a cancelled run qualifies only as a sealed system cancel; then the shared
 * keep rule decides as for every other continuation (it refuses a task bound to an external chat).
 */
async function ownStoppedRunKeepsSession(tx: Db, input: {
  companyId: string; issueId: string; agentId: string; sourceRunId: string;
  /** The person continuing it; "held-run" for a continuation by the system, which keeps only the held run's own person's conversation. */
  person: string | "held-run" | undefined;
  deliveredAuthors?: readonly (string | null | undefined)[]; queuedSend?: boolean;
}): Promise<boolean> {
  if (!input.person) return false;
  // An author list that is given but empty or unreadable keeps nothing; a queued send keeps only with its authors given.
  if (input.deliveredAuthors !== undefined && input.deliveredAuthors.length === 0) return false;
  if (input.queuedSend && input.deliveredAuthors === undefined) return false;
  const [source] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.id, input.sourceRunId), eq(heartbeatRuns.agentId, input.agentId))).limit(1);
  const person = input.person === "held-run" ? source?.responsibleUserId : input.person;
  if (!source || !person || !source.nativeSessionId || runStoppedOrPaused(source) || !await runOnlyFor(tx, source, person)) return false;
  // Another person's text never enters the kept conversation: every delivered message must be this person's.
  if (input.deliveredAuthors?.some(author => author !== person)) return false;
  // The run whose saved session a resume would load when the held run did no provider work: the keep rule's own selection.
  const selected = await findNativeSessionResumeRunForKeep(tx, { companyId: input.companyId, agentId: input.agentId, issueId: input.issueId,
    normalizedSessionId: source.nativeSessionId, beforeCreatedAt: new Date(Date.now() + 60_000), olderThanRunId: source.id });
  const [owner] = selected ? await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.id, selected.id))).limit(1) : [];
  if (owner && (runStoppedOrPaused(owner) || !await runOnlyFor(tx, owner, person))) return false;
  return continuationKeepsSession(tx, { companyId: input.companyId, issueId: input.issueId, agentId: input.agentId, sourceRunId: source.id,
    releasedByPerson: person, acceptStoppedSource: run => sealedSystemCancel(tx, run) });
}

/**
 * Ours. Whether a person's MESSAGE that releases a run-stopped hold keeps the task's Pi session. Only that person's own held run: the person
 * who releases it must be the held run's responsible person, and the only one it was for. A Stop, a pause or a requested stop on the held run,
 * or on the run whose saved session a resume would load, is the person's direction and keeps it fresh, whatever status the run settled with.
 * A queued message sent on someone's behalf keeps it only if every delivered text is the releasing person's own.
 */
export async function holdReleaseKeepsSession(tx: Db, input: {
  companyId: string; issueId: string; agentId: string; sourceRunId: string;
  /** The person whose message releases the hold; undefined when the wake is not a person's, which never keeps. */
  releasedByPerson: string | undefined;
  /** The authors of every message this wake delivers (the wake comment, a queued message sent with it); empty keeps nothing. */
  deliveredAuthors?: readonly (string | null | undefined)[];
  /** The wake sends queued input (Send on a saved message): it keeps only with its authors given, all the releasing person. */
  queuedSend?: boolean;
}): Promise<boolean> {
  return ownStoppedRunKeepsSession(tx, { ...input, person: input.releasedByPerson });
}

/**
 * Ours. Whether a Restore of a held stopped run keeps the task's Pi session: the same checks as a message that releases the hold, for the
 * person who authorised it. A Restore the system resolved itself (no person) keeps only the held run's own person's conversation: the same
 * vetoes and the same person checks against that run's responsible person. It changes nothing for a Retry.
 */
export async function restoreKeepsSession(tx: Db, input: {
  companyId: string; issueId: string; agentId: string; sourceRunId: string;
  /** The person who authorised the Restore; undefined for a Restore the system resolved. */
  restoredByPerson: string | undefined;
  /** The authors of every owed message the restored wake delivers; empty keeps nothing. */
  deliveredAuthors?: readonly (string | null | undefined)[];
}): Promise<boolean> {
  return ownStoppedRunKeepsSession(tx, { ...input, person: input.restoredByPerson ?? "held-run" });
}
