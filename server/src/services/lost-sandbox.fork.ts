// Fork: a sandbox with files of a stopped run that aren't saved, and the provider says that it no longer exists. It says so in three ways: it
// answers a resume with "expired", it answers a stop with "destroyed", and that answer then stands on the lease as a receipt. The first counted as
// a passing fault: five tries in some 17 minutes, and then a person. The other two were believed at once.
//
// One such answer can be wrong. With a wrong key a provider finds no sandbox at all, and a resume is also answered with "expired" when the
// sandbox stands and only its marker is another one. So it counts, whichever way it came, when
//  - it is given twice for the same sandbox, at least 60 seconds apart, with no other answer in between, and each time the provider's own
//    list, asked without starting anything, says "destroyed" as well. "Unknown", an error and silence count for nothing;
//  - the same key sees another sandbox of the same environment. A key of the wrong account finds none, and its list is just as empty: an
//    empty list proves nothing. Where the environment has no other sandbox on record, it counts when neither the key nor the environment's settings
//    have changed since the provider gave out this very sandbox (sandbox-key-unchanged.fork.ts). Otherwise a person decides: the page says what is lost and from
//    which save Retry goes on, and after that person's own Retry the list has to say "destroyed" once more (only-sandbox-lost.fork.ts);
//  - fewer than three sandboxes were first reported gone within ten minutes. This one only postpones.
// Then the files count as not to be found, and the task goes on from its last save (workspace-recovery-fallback.ts). Otherwise the tries go
// on. A doubt about the key or the provider is no fault of the task and uses up none of its five tries: the provider is asked at growing
// distances for more than two hours. Then a person decides. A receipt that the list contradicts is taken back, and the files are fetched.
// Nothing is deleted for any of it, and the sandbox's lease keeps its record. A provider whose list can't be asked is treated as before: its
// "expired" is a passing fault with five tries, and its "destroyed" is believed.
import { createHash } from "node:crypto";
import { and, desc, eq, gt, inArray, isNotNull, ne, sql } from "drizzle-orm";
import { environmentLeases, executionWorkspaceSnapshots, heartbeatRuns, issueRecoveryActions, nativeHarnessBackups, type Db } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema, type Environment, type EnvironmentLease } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import type { EnvironmentRuntimeService } from "./environment-runtime.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import { readSystemRecovery, SystemRecoveryFailure, type RecoveryFailureCause, type SystemRecoveryState } from "./system-recovery-state.js";
import { updateSystemRecovery } from "./system-recovery.js";
import { createSystemRecovery } from "./system-recovery-state.js";
import { sameKeyGaveOutSandbox } from "./sandbox-key-unchanged.fork.js";
import { NO_OTHER_ON_RECORD, onlySandboxLostText, readOnlySandboxLost, SANDBOX_DOUBTS, sandboxDoubtEnded, type OnlySandboxLost } from "./only-sandbox-lost.fork.js";

const LABEL = "sandbox_absent";
/** How long after the first answer the provider is asked again, at the earliest. A person's Retry starts with a first answer again. */
export const ABSENCE_ASKED_AGAIN_AFTER_MS = 60_000;
/** So many sandboxes gone within so long: that can be the key or the provider, and until that time is over none of them counts as gone. */
export const ABSENT_AT_ONCE = 3, ABSENT_AT_ONCE_WITHIN_MS = 10 * 60_000;
/** How many of the environment's other sandboxes are asked for, the last used first, until one stands. */
const OTHERS_ASKED = 10;

/** What speaks of the key or the provider, and not of this task's sandbox. */
const DOUBTS = SANDBOX_DOUBTS;
/** A sandbox that was reported destroyed so lately still counts as one that the key could show. */
const ON_RECORD_AFTER_ITS_END_MS = 24 * 60 * 60_000;
/** So long the provider is asked while in doubt: for two hours at least, with the last distance on top. */
const DOUBT_LASTS_MS = 2 * 60 * 60_000, DOUBT_STEP_MAX_MS = 20 * 60_000;
export const inDoubtOfSandbox = (state: Pick<SystemRecoveryState, "failure"> | null | undefined) =>
  state?.failure?.cause?.label === LABEL && DOUBTS.includes(state.failure.cause.code ?? "");

/** A person who has mended the key presses Retry: the provider is asked again at once, or when 60 seconds have passed since the last question.
 * The newest run is often a later message's start that waited for these files, so all files of the task that wait in doubt count. */
export async function askInDoubtNow(tx: Db, task: { companyId: string; issueId: string; ownPressOf?: string }, now = Date.now()) {
  const source = { companyId: task.companyId, issueId: task.issueId };
  const holds = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, task.companyId),
    eq(issueRecoveryActions.sourceIssueId, task.issueId), sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' in ('scheduled', 'exhausted')`)).for("update");
  for (const { id, evidence } of holds) {
    const state = readSystemRecovery(evidence), due = Math.max(now, state?.providerCooldownAt ?? 0);
    if (!state || !inDoubtOfSandbox(state)) continue;
    // The page has said what is lost and from which save Retry goes on. Then the person's own press decides, if the provider says "destroyed" once more.
    const lost = task.ownPressOf && onlySandboxLostText(evidence) ? readOnlySandboxLost(evidence) : null;
    // Without that sentence the press gives up nothing: the provider is asked again, also when the two hours are over.
    if (state.state === "exhausted" ? !task.ownPressOf : !lost && (state.nextAttemptAt ?? 0) <= due) continue;
    const next: SystemRecoveryState = state.state === "exhausted" ? { ...createSystemRecovery(state.sourceRunId), revision: state.revision + 1,
      preservationOperationIds: state.preservationOperationIds, failure: state.failure, providerCooldownAt: state.providerCooldownAt, nextAttemptAt: due }
      : { ...state, revision: state.revision + 1, nextAttemptAt: Math.min(due, state.nextAttemptAt ?? due) };
    if (!await updateSystemRecovery(tx, { ...source, runId: state.sourceRunId, actionId: id }, state, next) || !lost) continue;
    const decided: OnlySandboxLost = { ...lost, decision: { actorId: task.ownPressOf!, at: new Date(now).toISOString(), afterAttempts: next.attempts,
      ...(sandboxDoubtEnded(evidence) ? { afterDoubt: true as const } : {}) } };
    await tx.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({ onlySandboxLost: decided })}::jsonb` })
      .where(eq(issueRecoveryActions.id, id));
  }
}

/** The person's Retry decides for exactly the next question. Any other answer to it than "destroyed", and it decides nothing. */
async function personDecided(db: Db, input: { companyId: string; actionId: string; tried: SystemRecoveryState }, mine: string) {
  const [hold] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.id, input.actionId)));
  const lost = readOnlySandboxLost(hold?.evidence);
  return lost?.sandbox === mine && lost.decision?.afterAttempts === input.tried.attempts - 1 ? lost.decision : null;
}

/** Writes down of which time the save is, so that the page can say it. Without a save nothing is said, until the two hours of asking are over. */
export async function sayOnlySandboxLost(db: Db, input: { companyId: string; runId: string; actionId: string; sandbox: string }, state: SystemRecoveryState) {
  const ended = sandboxDoubtEnded({ systemRecovery: state });
  if (!ended && state.failure?.cause?.code !== NO_OTHER_ON_RECORD) return;
  const { folder } = await savesBehindRun(db, input);
  if (!folder && !ended) return;
  const lost: OnlySandboxLost = { sandbox: input.sandbox, savedAt: folder?.createdAt.toISOString() ?? null };
  await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({ onlySandboxLost: lost })}::jsonb` }).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.id, input.actionId),
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,revision}' = ${String(state.revision)}`));
}

const fingerprint = (sandbox: string) => createHash("sha256").update(`${LABEL}:${sandbox}`).digest("hex");

export const lostWithTheirSandbox = (failure: SystemRecoveryState["failure"] | null | undefined) =>
  failure?.code === "source_unavailable" && failure.cause?.label === LABEL;

/** The files of this run were given up because its sandbox no longer exists: the workspace that goes on from its last save instead.
 * A message that waited for them had a start of its own, which never ran, and a Retry can name that one. Then the last run before it counts. */
export async function workspaceWithoutLostFiles(db: Pick<Db, "select">, input: { companyId: string; issueId: string; runId: string }): Promise<{ workspaceId: string } | undefined> {
  const [ran] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(boundRunIssueIdSql(), input.issueId),
    isNotNull(heartbeatRuns.startedAt), sql`${heartbeatRuns.createdAt} <= (select named.created_at from heartbeat_runs named where named.company_id = ${input.companyId} and named.id = ${input.runId}::uuid)`))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (!ran) return undefined;
  const holds = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, input.companyId),
    eq(issueRecoveryActions.sourceIssueId, input.issueId), sql`${issueRecoveryActions.evidence}->>'runId' = ${ran.id}`));
  return holds.filter(({ evidence }) => lostWithTheirSandbox(readSystemRecovery(evidence)?.failure))
    .map(({ evidence }) => evidence.retainedSourceFallback as { workspaceId: string } | undefined).find(Boolean);
}

/** Whether a person went on without the files of this run, because the provider could not show its sandbox. */
export async function givenUpByPerson(db: Pick<Db, "select">, input: { companyId: string; issueId: string; runId: string }): Promise<boolean> {
  const holds = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, input.companyId),
    eq(issueRecoveryActions.sourceIssueId, input.issueId), sql`${issueRecoveryActions.evidence}->>'runId' = ${input.runId}`));
  return holds.some(({ evidence }) => evidence.retainedSourceFallback && readOnlySandboxLost(evidence)?.decision);
}

/** The saves a task goes on from when this run's sandbox is gone: its work folder's, and its conversation's. */
export async function savesBehindRun(db: Db, input: { companyId: string; runId: string }) {
  const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  const reference = remoteWorkspaceRunReferenceSchema.safeParse(run?.runnerProfileJson?.remoteWorkspace);
  const [folder] = reference.success && reference.data.snapshotId ? await db.select().from(executionWorkspaceSnapshots).where(and(
    eq(executionWorkspaceSnapshots.companyId, input.companyId), eq(executionWorkspaceSnapshots.id, reference.data.snapshotId),
    eq(executionWorkspaceSnapshots.executionWorkspaceId, reference.data.workspaceId), eq(executionWorkspaceSnapshots.status, "committed"))) : [];
  const [conversation] = run?.nativeIssueId && run.nativeSessionId ? await db.select({ backup: nativeHarnessBackups }).from(nativeHarnessBackups)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, nativeHarnessBackups.companyId), eq(heartbeatRuns.id, nativeHarnessBackups.runId)))
    .where(and(eq(nativeHarnessBackups.companyId, input.companyId), eq(nativeHarnessBackups.issueId, run.nativeIssueId),
      eq(nativeHarnessBackups.status, "current"), eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.nativeSessionId, run.nativeSessionId)))
    .orderBy(desc(nativeHarnessBackups.createdAt)).limit(1) : [];
  return { folder: folder ?? null, conversation: conversation?.backup ?? null };
}

type Asked = { environmentRuntime: EnvironmentRuntimeService; environment: Environment; lease: EnvironmentLease };

/** What the provider's list says of a sandbox, asked with the very key and settings that found the lost one gone. Starts nothing.
 * "never asked": the provider, or its plug-in here, has no such list. */
export async function listedSandbox(input: Asked, sandbox: string): Promise<"active" | "stopped" | "destroyed" | "unknown" | "never asked"> {
  const ask = input.environmentRuntime.inspectRunLeaseAllocation;
  if (!ask) return "never asked";
  try {
    const seen = await ask({ environment: input.environment, lease: { ...input.lease, providerLeaseId: sandbox } });
    return !seen ? "never asked" : seen.providerLeaseId === sandbox ? seen.state : "unknown";
  } catch (error) {
    logger.warn({ err: error, providerLeaseId: sandbox }, "Could not ask the provider whether a sandbox stands");
    return "unknown";
  }
}

/** The lease says "destroyed", and the provider's list has the sandbox: it is stopped once more, and its files are fetched. */
export async function takeBackDestroyedReceipt(db: Db, lease: typeof environmentLeases.$inferSelect) {
  const [back] = await db.update(environmentLeases).set({ failureReason: null, updatedAt: new Date(),
    metadata: sql`${environmentLeases.metadata} - 'remoteExecutionTermination' - 'sandboxStopAndRetainReceipt'` }).where(and(
    eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.status, "released"),
    eq(environmentLeases.providerLeaseId, lease.providerLeaseId!),
    sql`${environmentLeases.metadata}#>>'{remoteExecutionTermination,state}' = 'destroyed'`)).returning();
  if (back) logger.error({ leaseId: lease.id, providerLeaseId: lease.providerLeaseId }, "The provider had reported a sandbox destroyed that it lists again. Its files are fetched: check the provider and its key");
  return back ?? null;
}

/** Whether the key finds any other sandbox that the environment has on record. Null: it has none on record. */
async function sameKeySeesAnother(db: Db, input: Asked): Promise<boolean | null> {
  const { environment, lease } = input;
  const others = await db.selectDistinctOn([environmentLeases.providerLeaseId], { id: environmentLeases.providerLeaseId, used: environmentLeases.lastUsedAt,
    changed: environmentLeases.updatedAt, ended: sql<boolean>`${environmentLeases.metadata}#>>'{remoteExecutionTermination,state}' is not distinct from 'destroyed'` })
    .from(environmentLeases).where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.environmentId, environment.id),
      eq(environmentLeases.provider, lease.provider!), ne(environmentLeases.providerLeaseId, lease.providerLeaseId!),
      inArray(environmentLeases.status, ["active", "retained", "released"])))
    .orderBy(environmentLeases.providerLeaseId, desc(environmentLeases.lastUsedAt));
  const standing = others.filter(({ ended }) => !ended);
  if (!standing.length && !others.some(({ changed }) => changed.getTime() > Date.now() - ON_RECORD_AFTER_ITS_END_MS)) return null;
  for (const { id } of standing.sort((a, b) => b.used.getTime() - a.used.getTime()).slice(0, OTHERS_ASKED)) {
    if (id && ["active", "stopped"].includes(await listedSandbox(input, id))) return true;
  }
  return false;
}

/** How many other sandboxes of the company were first reported gone within the last ten minutes. Not when they were last asked for: a bad
 * night only postpones, and each goes on by the other rules once ten minutes have passed. */
async function othersAbsentJustNow(db: Db, companyId: string, mine: string, now: number) {
  const recovery = sql`${issueRecoveryActions.evidence}->'systemRecovery'`, found = sql<string>`${recovery}#>>'{failure,evidenceFingerprint}'`;
  return (await db.selectDistinct({ found }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
    gt(issueRecoveryActions.updatedAt, new Date(now - ABSENT_AT_ONCE_WITHIN_MS)), sql`${recovery}#>>'{failure,cause,label}' = ${LABEL}`,
    sql`coalesce(${recovery}#>>'{failure,cause,code}', '') not in ('STILL_LISTED', 'LIST_GAVE_NO_ANSWER', 'NO_LIST_TO_ASK')`,
    sql`(${recovery}->>'firstFailureAt')::numeric > ${now - ABSENT_AT_ONCE_WITHIN_MS}::numeric`, sql`${found} <> ${mine}`))).length;
}

/** How this try ends when the provider has said that the sandbox no longer exists. That counts only when its list says "destroyed" in the same
 * try. The first time is a passing fault, as before. The second is the last word, unless something speaks against it: then the cause names
 * what. A list that gives no answer, or says that it doesn't know, counts for nothing: neither as gone nor as another answer in between. */
export async function judgeSandboxAbsence(db: Db, input: Asked & { companyId: string; runId: string; actionId: string; tried: SystemRecoveryState }, now = Date.now()):
  Promise<{ failure: SystemRecoveryFailure; evidenceFingerprint: string | undefined; cause: RecoveryFailureCause; retryAfterAt?: number; notBefore?: number; tried: SystemRecoveryState; sandbox: string }> {
  const { tried } = input, mine = fingerprint(input.lease.providerLeaseId!), before = tried.failure?.cause?.label === LABEL && tried.failure.evidenceFingerprint === mine;
  const since = tried.firstFailureAt ?? now;
  const waits = (code: string | null, counts = true) => ({ failure: new SystemRecoveryFailure("provider_unavailable", "retry_transient"),
    evidenceFingerprint: counts ? mine : undefined, cause: { label: LABEL, code, status: null }, tried, sandbox: mine, retryAfterAt: now + ABSENCE_ASKED_AGAIN_AFTER_MS });
  const doubts = (code: string, counts = true) => ({ ...waits(code, counts),
    // Our own patience, no wish of the provider: a person who has mended the key and presses Retry doesn't wait for it.
    notBefore: now + Math.min(DOUBT_STEP_MAX_MS, (now - since) / 2),
    // This try is given back, and the window reaches over the last question.
    tried: { ...tried, retriesUsed: Math.max(0, tried.retriesUsed - 1), firstFailureAt: since,
      deadlineAt: Math.max(tried.deadlineAt ?? 0, since + DOUBT_LASTS_MS + DOUBT_STEP_MAX_MS) } });
  const listed = await listedSandbox(input, input.lease.providerLeaseId!);
  if (listed === "active" || listed === "stopped") return waits("STILL_LISTED", false);
  const facts = { runId: input.runId, environmentId: input.environment.id, providerLeaseId: input.lease.providerLeaseId };
  const gaveUp = { failure: new SystemRecoveryFailure("source_unavailable", "use_alternative_strategy"), evidenceFingerprint: mine,
    cause: { label: LABEL, code: null, status: null }, tried, sandbox: mine };
  // The provider was asked for more than two hours, the page has named the doubt, and the person goes on without the files. Only the sandbox itself speaks against that.
  const person = await personDecided(db, input, mine);
  if (person?.afterDoubt) {
    logger.warn({ ...facts, listed, decidedBy: person.actorId }, "A person went on without the files of a sandbox that the provider can't show. The sandbox and its record stay as they are");
    return gaveUp;
  }
  if (listed === "never asked") return waits("NO_LIST_TO_ASK", false);
  if (listed !== "destroyed") return doubts("LIST_GAVE_NO_ANSWER", before);
  if (!before) return waits(null);
  const others = await othersAbsentJustNow(db, input.companyId, mine, now);
  if (others + 1 >= ABSENT_AT_ONCE) {
    logger.error({ ...facts, sandboxes: others + 1 }, "The provider reports several sandboxes gone at once. None of them is given up for now: check the provider and its key");
    return doubts("SEVERAL_AT_ONCE");
  }
  const seen = await sameKeySeesAnother(db, input), decision = seen === null ? person : null, sameKey = seen === null && !decision && await sameKeyGaveOutSandbox(db, input);
  // By itself the server believes only two whole answers in a row. After a question without one the two begin anew.
  if (sameKey && tried.failure?.cause?.code === "LIST_GAVE_NO_ANSWER") return waits(null);
  if (seen === null && !decision && !sameKey) {
    logger.error(facts, "The provider reports a sandbox gone, and there is no other sandbox that could show whether its key is right. Only a person's Retry gives it up");
    return doubts(NO_OTHER_ON_RECORD);
  }
  if (seen === false) {
    logger.error(facts, "The provider reports a sandbox gone, and its key sees no other sandbox either. It is not given up: check the provider and its key");
    return doubts("KEY_SEES_NO_OTHER");
  }
  logger.warn({ ...facts, ...(decision ? { decidedBy: decision.actorId } : {}) }, decision
    ? "The provider reports a sandbox gone again after a person's Retry. The task goes on from its last save"
    : "The provider reports a sandbox gone for the second time. The task goes on from its last save");
  return gaveUp;
}
