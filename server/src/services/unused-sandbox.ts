import { and, desc, eq, gt, inArray, ne, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import type { EnvironmentLease, RemoteWorkspaceAuthority } from "@paperclipai/shared";
import { readNativeHarnessBackupStamp, type NativeHarnessBackupStamp } from "./native-runtime/native-harness-backup-stamp.js";
import { PROVIDER_TURN_EVENT_TYPES } from "./native-runtime/failed-before-provider-turn.js";

/**
 * Whether a program of a repository or of an agent may still run in this sandbox. It could read the login that a clone
 * of this run uses there. That is so once another run held the sandbox, or this run published its workspace in it:
 * provision commands and agents start only after that.
 */
export async function sandboxWasUsed(db: Db, lease: Pick<EnvironmentLease, "companyId" | "provider" | "providerLeaseId">, runId: string): Promise<boolean> {
  const [used] = await db.select({ id: environmentLeases.id }).from(environmentLeases)
    .leftJoin(heartbeatRuns, eq(heartbeatRuns.id, environmentLeases.heartbeatRunId))
    .where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.providerLeaseId, lease.providerLeaseId!),
      sql`${environmentLeases.provider} is not distinct from ${lease.provider ?? null}`,
      sql`(${environmentLeases.heartbeatRunId} is distinct from ${runId} or coalesce(${environmentLeases.metadata} ? 'remoteWorkspaceId', false)
        or ${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,providerLeaseId}' = ${environmentLeases.providerLeaseId})`)).limit(1);
  return used !== undefined;
}

/** Whether every run that held this sandbox ended before it published a workspace or started anything there. Only a folder that
 * the next start makes again is in it, so it can go to the clean-up without a successor save. */
export async function onlyPreparationsRan(db: Db, { companyId, provider, providerLeaseId }: Sandbox): Promise<boolean> {
  if (!provider || !providerLeaseId) return false;
  const rows = await db.select({ runId: heartbeatRuns.id, status: heartbeatRuns.status,
    published: sql<boolean>`coalesce(${environmentLeases.metadata} ?| array['remoteWorkspaceId', 'nativeHarnessBackup'], false)
      or coalesce(${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,providerLeaseId}' = ${environmentLeases.providerLeaseId}, false)` }).from(environmentLeases)
    .leftJoin(heartbeatRuns, and(eq(heartbeatRuns.id, environmentLeases.heartbeatRunId), eq(heartbeatRuns.companyId, environmentLeases.companyId)))
    .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.provider, provider), eq(environmentLeases.providerLeaseId, providerLeaseId)));
  if (!rows.length) return false;
  const { nativeRunNeverLaunchedRunner } = await import("./environment-lease-release-deferral.js");
  for (const { runId, status, published } of rows) {
    if (!runId || published || !["failed", "cancelled", "timed_out", "interrupted"].includes(status!)
      || !await nativeRunNeverLaunchedRunner(db, runId, companyId)) return false;
  }
  return true;
}

/** A permanent refusal has no automatic retry to retire the empty sandbox. Hand only that attempt to the
 * usual cleanup on release, never the saved sandbox it was going to replace. */
export async function retireRefusedCloneSandbox(db: Db, lease: EnvironmentLease) {
  if (lease.status !== "failed" || lease.leasePolicy !== "reuse_by_environment" || !lease.heartbeatRunId
    || !Array.isArray(lease.metadata?.lowTrustClonePredecessors)) return;
  const [refused] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, lease.companyId), eq(heartbeatRuns.id, lease.heartbeatRunId),
    eq(heartbeatRuns.status, "failed"), eq(heartbeatRuns.errorCode, "low_trust_clone_login_refused")));
  if (!refused || !await onlyPreparationsRan(db, lease)) return;
  const { retireReplacedReusableSandboxLease } = await import("./reusable-sandbox-resume-replacement.js");
  await retireReplacedReusableSandboxLease({ db, lease, companyId: lease.companyId, heartbeatRunId: refused.id, turnsSaved: true });
}

/** Gives the sandboxes of earlier tries that failed in their clone to the clean-up. Their runs left them stopped as `failed`: no run
 * takes such a sandbox, and the search for orphans leaves it alone while the task has an open recovery action. For retryable faults
 * wait until the next try, since a pending clean-up of the previous run would hold up that try. */
export async function retireFailedCloneSandboxes(db: Db, scope: { companyId: string; environmentId: string; executionWorkspaceId: string | null;
  agentId: string | null; runId: string | null }) {
  const { companyId, environmentId, executionWorkspaceId, agentId, runId } = scope;
  if (!executionWorkspaceId || !agentId || !runId) return;
  const failed = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.environmentId, environmentId),
    eq(environmentLeases.executionWorkspaceId, executionWorkspaceId), eq(environmentLeases.leasePolicy, "reuse_by_environment"), eq(environmentLeases.status, "failed"),
    ne(environmentLeases.heartbeatRunId, runId), sql`${environmentLeases.metadata}->>'agentId' = ${agentId}`,
    sql`jsonb_typeof(${environmentLeases.metadata}->'lowTrustClonePredecessors') = 'array'`));
  const { retireReplacedReusableSandboxLease } = await import("./reusable-sandbox-resume-replacement.js");
  for (const lease of failed) {
    if (await onlyPreparationsRan(db, lease)) await retireReplacedReusableSandboxLease({ db, lease: lease as EnvironmentLease, companyId, heartbeatRunId: runId, turnsSaved: true });
  }
}

/** A run can take over and fail before publishing the folder. Use the location's
 * lease to identify the provider, but the latest holder to read the save. */
export async function currentSandboxHolder(db: Db, companyId: string, location: Omit<NonNullable<RemoteWorkspaceAuthority["location"]>, "remoteCwd">) {
  const origin = alias(environmentLeases, "workspace_origin");
  const [row] = await db.select({ lease: environmentLeases }).from(environmentLeases)
    .innerJoin(origin, and(eq(origin.id, location.leaseId), eq(origin.companyId, companyId),
      eq(origin.environmentId, location.environmentId), eq(origin.providerLeaseId, location.providerLeaseId),
      eq(origin.provider, environmentLeases.provider)))
    .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.environmentId, location.environmentId),
      eq(environmentLeases.providerLeaseId, location.providerLeaseId)))
    .orderBy(desc(environmentLeases.acquiredAt), desc(environmentLeases.createdAt)).limit(1);
  return row?.lease;
}

interface SandboxSession { sessionId: string | null; issueId: string | null; runIds: string[]; save: NativeHarnessBackupStamp | null }
type Sandbox = Pick<EnvironmentLease, "companyId" | "provider" | "providerLeaseId">;

/** The sessions that worked in this sandbox, the latest first. Tasks that share a folder share its sandbox, so there can
 * be several. Each is judged by its own save: the last holder's save says nothing about another session's turns. */
async function sessionsInSandbox(db: Db, { companyId, provider, providerLeaseId }: Sandbox): Promise<SandboxSession[]> {
  const rows = await db.select({ issueId: environmentLeases.issueId, stamp: sql<unknown>`${environmentLeases.metadata}->'nativeHarnessBackup'`,
    runId: heartbeatRuns.id, sessionId: heartbeatRuns.nativeSessionId }).from(environmentLeases)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, environmentLeases.heartbeatRunId), eq(heartbeatRuns.companyId, environmentLeases.companyId)))
    .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.provider, provider!), eq(environmentLeases.providerLeaseId, providerLeaseId!)))
    .orderBy(desc(environmentLeases.acquiredAt), desc(environmentLeases.createdAt));
  const saves = new Map<string, NativeHarnessBackupStamp>(), sessions = new Map<string, SandboxSession>();
  for (const row of rows) {
    const stamp = readNativeHarnessBackupStamp(row.stamp, providerLeaseId!), known = stamp && saves.get(stamp.normalizedSessionId);
    if (stamp && (!known || Date.parse(stamp.completedAt) > Date.parse(known.completedAt))) saves.set(stamp.normalizedSessionId, stamp);
    // A run without a session id stands for itself, and has no save.
    const session = sessions.get(row.sessionId ?? row.runId);
    if (session) session.runIds.push(row.runId);
    else sessions.set(row.sessionId ?? row.runId, { sessionId: row.sessionId, issueId: row.issueId, runIds: [row.runId], save: null });
  }
  return [...sessions.values()].map(session => ({ ...session, save: session.sessionId ? saves.get(session.sessionId) ?? null : null }));
}

/** Whether one of these runs recorded one of these events, or one after this save. */
async function recorded(db: Db, companyId: string, runIds: string[], events: string[], after?: string) {
  if (!runIds.length) return false;
  const [turn] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId),
    inArray(heartbeatRunEvents.runId, runIds), inArray(heartbeatRunEvents.eventType, events),
    after ? gt(heartbeatRunEvents.createdAt, new Date(after)) : undefined)).limit(1);
  return turn !== undefined;
}

/** A turn counts from the moment it was handed over: the server can stop before it hears of its start. A Runner that lives
 * for one turn saves before its run ends, so the end of a run says nothing here. A start that never got to a turn left
 * nothing behind. */
async function anyTurnUnsaved(db: Db, companyId: string, sessions: SandboxSession[]) {
  const { TURN_STARTED_EVENTS } = await import("./heartbeat/restart-interrupted-turn.js");
  for (const { runIds, save } of sessions) {
    if (await recorded(db, companyId, runIds, [...TURN_STARTED_EVENTS, ...PROVIDER_TURN_EVENT_TYPES], save?.completedAt)) return true;
  }
  return false;
}

/** Whether this sandbox can hold the only copy of a turn. It asks the database alone: a store that can't be read for a
 * moment must not keep a sandbox for good. */
export async function sandboxHasUnsavedTurns(db: Db, sandbox: Sandbox) {
  return !sandbox.provider || !sandbox.providerLeaseId || anyTurnUnsaved(db, sandbox.companyId, await sessionsInSandbox(db, sandbox));
}

/** Another open task's session goes on only here: a restore elsewhere accepts the save of a sandbox's last session alone.
 * A finished task's conversation is over, and its sandbox goes with the task anyway. */
async function anotherTaskGoesOn(db: Db, companyId: string, sessions: SandboxSession[], issueId: string | null) {
  const others = sessions.filter(session => session.save && session.issueId !== issueId).map(session => session.issueId);
  if (!others.length) return false;
  const finished = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId),
    inArray(issues.id, others.filter(id => id !== null)), inArray(issues.status, ["done", "cancelled"])));
  return others.some(id => !finished.some(issue => issue.id === id));
}

/** Whether this agent's work on the task went on in another session after this save. Nobody restores the save then. */
async function newerSessionWorked(db: Db, companyId: string, run: { issueId: string | null; agentId: string }, save: NativeHarnessBackupStamp) {
  if (!run.issueId) return false;
  const [turn] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRuns)
    .innerJoin(heartbeatRunEvents, and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, heartbeatRuns.id)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, run.issueId), eq(heartbeatRuns.agentId, run.agentId),
      ne(heartbeatRuns.nativeSessionId, save.normalizedSessionId), inArray(heartbeatRunEvents.eventType, PROVIDER_TURN_EVENT_TYPES),
      gt(heartbeatRunEvents.createdAt, new Date(save.completedAt)))).limit(1);
  return turn !== undefined;
}

/** Why a task can't leave this sandbox for a new one, or null. Its own session goes on in the new one from a save, so
 * that save has to be readable, and one that the restore there accepts: the last one of this sandbox, with no later work.
 * That is asked only of the session that the task is in now: an older one needs no more than that its turns are saved. */
export async function sandboxMustStay(db: Db, lease: typeof environmentLeases.$inferSelect, run: { runId: string; issueId: string | null; agentId: string }) {
  const { companyId, providerLeaseId } = lease, unsaved = "it holds a turn that is not saved";
  // The provider confirmed that the sandbox is gone: there is nothing left to keep.
  if ((lease.metadata?.remoteExecutionTermination as { state?: unknown } | undefined)?.state === "destroyed") return null;
  const { warmSessionBackupOwed } = await import("./environment-runtime.js");
  if (await warmSessionBackupOwed(db, lease, { earlierRuns: true })) return unsaved;
  if (!lease.provider || !providerLeaseId) return unsaved;
  const sessions = await sessionsInSandbox(db, lease);
  if (await anyTurnUnsaved(db, companyId, sessions)) return unsaved;
  if (await anotherTaskGoesOn(db, companyId, sessions, run.issueId)) return "another open task works in it";
  const own = sessions.find(session => session.save && session.issueId === run.issueId);
  if (!own?.save) return null;
  const last = readNativeHarnessBackupStamp(lease.metadata?.nativeHarnessBackup, providerLeaseId)?.manifestSha256 === own.save.manifestSha256;
  const { providerWorkAfterBackup } = await import("./native-runtime/native-retired-backup-source.js");
  const { verifyRecoverableNativeHarnessBackup } = await import("./native-runtime/native-harness-backup-storage.js");
  if (last && !await providerWorkAfterBackup(db, { companyId, normalizedSessionId: own.save.normalizedSessionId, currentRunId: run.runId, completedAt: own.save.completedAt })
    && await verifyRecoverableNativeHarnessBackup({ db, companyId, providerLeaseId, stamp: own.save }).catch(() => false)) return null;
  return await newerSessionWorked(db, companyId, run, own.save) ? null : last ? "its session can't go on from its save elsewhere" : "its last save is another one";
}

/** Candidates deliberately passed over for a clone. They remain available for session restore until a final workspace
 * save on their successor. The list goes on with the new sandbox, because that save can be a later run's. */
export type ClonePredecessor = { leaseId: string; providerLeaseId: string };

export function clonePredecessors(lease: Pick<EnvironmentLease, "metadata">): ClonePredecessor[] {
  const refs = lease.metadata?.lowTrustClonePredecessors;
  return Array.isArray(refs) ? refs.filter(ref => typeof ref?.leaseId === "string" && typeof ref.providerLeaseId === "string") : [];
}

/** Only the exact idle rows skipped by acquisition, never a later holder of the
 * same allocation. The normal retirement path guards file holds, hand-back and
 * the allocation lock around the provider call. One that can't go yet stays as
 * it is: a later save asks again, and otherwise it goes with its task. */
export async function retireClonePredecessors(db: Db, lease: EnvironmentLease, workspaceId: string, runId: string) {
  const refs = clonePredecessors(lease);
  if (!refs.length || !lease.provider || !lease.providerLeaseId || !lease.environmentId
    || lease.executionWorkspaceId !== workspaceId || lease.heartbeatRunId !== runId) return;
  const { retireReplacedReusableSandboxLease } = await import("./reusable-sandbox-resume-replacement.js");
  let here: SandboxSession[] | undefined;
  /** Whether a sandbox can go, asked once for each: a sandbox has a lease row for each run that used it. */
  const free = new Map<string, boolean>();
  const canGo = async (prior: Sandbox) => {
    const sessions = await sessionsInSandbox(db, prior);
    // The cleanup asks the rest (leftSandboxUnsaved), and only stops a sandbox that has to stay. Unmarked, one that a crash cut a
    // turn in would stay a candidate, and refuse every later clone of the task.
    if (await anyTurnUnsaved(db, lease.companyId, sessions) || await anotherTaskGoesOn(db, lease.companyId, sessions, lease.issueId)) return false;
    // The saved folder alone does not show that the session arrived: a run can end before its Runner took it over, or a
    // new session can have begun instead. Only a turn of the same session here shows it.
    const own = sessions.find(session => session.save && session.issueId === lease.issueId);
    if (!own) return true;
    here ??= await sessionsInSandbox(db, lease);
    return recorded(db, lease.companyId, here.find(session => session.sessionId === own.sessionId)?.runIds ?? [], PROVIDER_TURN_EVENT_TYPES);
  };
  for (const ref of refs) {
    if (ref.providerLeaseId === lease.providerLeaseId) continue;
    const [prior] = await db.select().from(environmentLeases).where(and(
      eq(environmentLeases.id, ref.leaseId), eq(environmentLeases.companyId, lease.companyId),
      eq(environmentLeases.provider, lease.provider), eq(environmentLeases.providerLeaseId, ref.providerLeaseId),
      eq(environmentLeases.environmentId, lease.environmentId), eq(environmentLeases.executionWorkspaceId, workspaceId),
      eq(environmentLeases.leasePolicy, "reuse_by_environment"), inArray(environmentLeases.status, ["released", "retained"]),
    )).for("update");
    if (!prior || prior.metadata?.agentId !== lease.metadata?.agentId) continue;
    if (!free.has(ref.providerLeaseId)) free.set(ref.providerLeaseId, await canGo(prior));
    if (!free.get(ref.providerLeaseId)) continue;
    await retireReplacedReusableSandboxLease({ db, lease: prior as EnvironmentLease, companyId: lease.companyId,
      heartbeatRunId: runId, replacementLeaseId: lease.id, turnsSaved: true });
  }
}
