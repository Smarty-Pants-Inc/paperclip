// Fork: the pass for the turns that broke off and whose sandbox nobody opens again (broken-off-turn.fork.ts). A newer review doesn't
// wait for the files of the one it overtook, and a Stop can leave no files to rescue: then nothing else would ever look there.
// It opens one stopped sandbox at a time, takes the record and stops it again. It never destroys one, never opens one that
// somebody works in, and holds nobody up: it begins when the task has been quiet for a while, and lets go when a message comes.
import { randomUUID } from "node:crypto";
import { and, asc, desc, eq, gt, inArray, isNotNull, ne, or, sql } from "drizzle-orm";
import type { Environment, EnvironmentLease } from "@paperclipai/shared";
import { agentWakeupRequests, environmentLeases, environments, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { isPendingCleanupInFlight } from "../environment-cleanup-state.js";
import { resolveEnvironmentExecutionTarget } from "../environment-execution-target.js";
import type { EnvironmentRuntimeService } from "../environment-runtime.js";
import { reusableSandboxKeptAfterReplacement } from "../reusable-sandbox-kept-marker.js";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { confirmSandboxRecoveryRestart, prepareStoppedSandboxForRecovery, SANDBOX_ALLOCATION_HOLDER_STATUSES,
  settleStopOnlyCleanup } from "../sandbox-stop-and-retain.js";
import { registerScopedDeadlineWork } from "../scoped-deadline-work.js";
import { BROKEN_OFF_KEY, brokenOffFailure, brokenOffWithoutRecordSql, markBrokenOffOwed, markNothingToTake, owesBrokenOffRecord, recordBrokenOffTurn, type NothingToTake } from "./broken-off-turn.fork.js";
import { hasDurableNativeHarnessStorage } from "./native-harness-backup-storage.js";

/** `quietMs`: so long after the turn broke off the pass begins. `rescueMs`: so long a rescue of its files that is still due goes first: it takes the record along. `ownSandboxMs`: so long the pass leaves a sandbox alone that the task's next start takes up again; the
 * turn is safe in it, and a message that came while it is open could end up in another one. `claimMs`: so long a claim on a sandbox holds without a sign of life: a message waits for it when this server is gone. `holdMs`: so long the pass keeps a sandbox at the most. A test can change these. */
export const brokenOffTurnPass = { quietMs: 10 * 60_000, rescueMs: 60 * 60_000, ownSandboxMs: 12 * 24 * 60 * 60_000, ownSandboxLookMs: 6 * 60 * 60_000, busyMs: 5 * 60_000, claimMs: 2 * 60_000, holdMs: 30 * 60_000 };
type Entry = { id: string; companyId: string; dueAt: number };
type Lease = typeof environmentLeases.$inferSelect;

/** The newest lease of the run's sandbox. Null: it never had one. */
async function sandboxOf(db: Db, companyId: string, runId: string): Promise<Lease | null> {
  const [own] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, runId),
    sql`${environmentLeases.provider} is not null and ${environmentLeases.provider} <> 'local' and ${environmentLeases.providerLeaseId} is not null`))
    .orderBy(desc(environmentLeases.createdAt)).limit(1);
  if (!own) return null;
  const [newest] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.provider, own.provider!),
    eq(environmentLeases.providerLeaseId, own.providerLeaseId!))).orderBy(desc(environmentLeases.createdAt), desc(environmentLeases.id)).limit(1);
  return newest!;
}

/** The task's next start would go on in this sandbox: it is one to be used again, for the folder the task has now, and the task has had no other since. */
async function taskTakesUpAgain(db: Db, lease: Lease, issueId: string): Promise<boolean> {
  if (!lease.leasePolicy.startsWith("reuse_") || reusableSandboxKeptAfterReplacement(lease)) return false;
  const [task] = await db.select({ folder: issues.executionWorkspaceId }).from(issues).where(and(eq(issues.companyId, lease.companyId), eq(issues.id, issueId)));
  if (!task || task.folder !== lease.executionWorkspaceId) return false;
  const [other] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.issueId, issueId),
    gt(environmentLeases.createdAt, lease.createdAt), isNotNull(environmentLeases.providerLeaseId), ne(environmentLeases.providerLeaseId, lease.providerLeaseId!))).limit(1);
  return !other;
}

/** Every start of the task that waits or runs, and every message it was given. One that joins a waiting start counts, too. */
async function startsOf(db: Db, companyId: string, issueId: string): Promise<string[]> {
  const wakes = await db.select({ id: agentWakeupRequests.id, joined: agentWakeupRequests.coalescedCount }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, sql`${agentWakeupRequests.status} in ('queued', 'deferred_issue_execution', 'claimed')`));
  const runs = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    inArray(heartbeatRuns.status, ["queued", "running"]), or(eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.issueId, issueId))));
  return [...wakes.map(({ id, joined }) => `${id} ${joined}`), ...runs.map(({ id }) => id)];
}

const LET_GO = "broken_off_turn_task_goes_on";
/** Ends with an error as soon as the task has a start that it did not have, when this server stops, or when the pass has had the sandbox for too long. */
function untilSomebodyComes(db: Db, companyId: string, issueId: string, before: string[], stops?: AbortSignal) {
  let over = false, timer: ReturnType<typeof setTimeout> | undefined;
  const until = Date.now() + brokenOffTurnPass.holdMs;
  const come = new Promise<never>((_resolve, reject) => {
    const look = async () => {
      // A look that fails says nothing. The next one is a second away.
      const now = await startsOf(db, companyId, issueId).catch(() => before);
      if (over) return;
      if (stops?.aborted || now.some(start => !before.includes(start))) return reject(new Error(LET_GO));
      if (Date.now() > until) return reject(new Error("broken_off_turn_took_too_long"));
      timer = setTimeout(() => void look(), 1_000);
    };
    void look();
  });
  come.catch(() => undefined);
  return { come, end: () => { over = true; clearTimeout(timer); } };
}

const stopState = (lease: Lease) => (lease.metadata?.remoteExecutionTermination as { state?: string } | undefined)?.state;

/** Opens the stopped sandbox of this lease, does the work, and stops it again. Null: somebody else has it, or is about to. */
async function whileOpen<T>(db: Db, runtime: EnvironmentRuntimeService, lease: Lease, issueId: string, work: (input: { runner: NonNullable<Parameters<typeof recordBrokenOffTurn>[0]["runner"]>;
  remoteCwd: string; assertHeld: () => Promise<void> }) => Promise<T>, stops?: AbortSignal): Promise<{ value: T } | null> {
  const token = randomUUID(), remoteCwd = lease.metadata?.remoteCwd;
  const [environment] = lease.environmentId ? await db.select().from(environments).where(eq(environments.id, lease.environmentId)) : [];
  if (!environment || typeof remoteCwd !== "string") throw new Error("broken_off_turn_sandbox_unknown");
  // Asked before the claim: whoever comes from here on may have to wait for it.
  const before = await startsOf(db, lease.companyId, issueId);
  let claimed = await db.transaction(async tx => {
    const [fresh] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.id, lease.id))).for("update");
    if (!fresh || isPendingCleanupInFlight(fresh.metadata)) return null;
    const [holder] = await tx.select({ id: environmentLeases.id }).from(environmentLeases).where(and(ne(environmentLeases.id, fresh.id), eq(environmentLeases.provider, fresh.provider!),
      eq(environmentLeases.providerLeaseId, fresh.providerLeaseId!), inArray(environmentLeases.status, [...SANDBOX_ALLOCATION_HOLDER_STATUSES]))).limit(1);
    // A start of the task may be about to take this sandbox.
    const [working] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, fresh.companyId),
      inArray(heartbeatRuns.status, ["queued", "running"]), or(eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.issueId, issueId)))).limit(1);
    if (holder || working && fresh.leasePolicy.startsWith("reuse_")) return null;
    // One write to the lease: a second one in the same transaction can wait for a writer that waits for this lease.
    return prepareStoppedSandboxForRecovery(tx as unknown as Db, fresh, { pendingCleanupAttemptId: token, pendingCleanupInFlight: true,
      pendingCleanupLeaseExpiresAtMs: Date.now() + brokenOffTurnPass.claimMs });
  });
  if (!claimed) return null;
  const mine = and(eq(environmentLeases.id, claimed.id), eq(environmentLeases.status, "pending_cleanup"), sql`${environmentLeases.metadata}->>'pendingCleanupAttemptId' = ${token}`);
  const assertHeld = async () => {
    const [held] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(mine);
    if (!held) throw new Error("broken_off_turn_claim_lost");
  };
  let renewal = Promise.resolve();
  const keepalive = setInterval(() => { renewal = renewal.then(async () => {
    await db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{pendingCleanupLeaseExpiresAtMs}', ${JSON.stringify(Date.now() + brokenOffTurnPass.claimMs)}::jsonb)` }).where(mine);
  }).catch(() => undefined); }, Math.min(30_000, brokenOffTurnPass.claimMs / 4));
  const somebody = untilSomebodyComes(db, lease.companyId, issueId, before, stops);
  try {
    const opened = await runtime.resumeBrokenOffTurnLease({ environment: environment as unknown as Environment, lease: claimed as EnvironmentLease, attemptId: token, remoteCwd });
    if (opened?.providerLeaseId !== claimed.providerLeaseId) throw new Error("broken_off_turn_sandbox_not_opened");
    const confirmed = await confirmSandboxRecoveryRestart(db, claimed, { attemptId: token });
    if (!confirmed) throw new Error("broken_off_turn_claim_lost");
    claimed = confirmed;
    const target = await resolveEnvironmentExecutionTarget({ db, companyId: claimed.companyId, adapterType: "paperclip_runner", environment, leaseId: claimed.id,
      leaseMetadata: claimed.metadata, lease: claimed as EnvironmentLease, environmentRuntime: runtime });
    if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner) throw new Error("broken_off_turn_sandbox_unknown");
    // What is still under way when somebody comes ends by itself: its sandbox stops, and without the claim it writes nothing down.
    const value = work({ runner: target.runner, remoteCwd, assertHeld });
    value.catch(() => undefined);
    return { value: await Promise.race([value, somebody.come]) };
  } finally {
    somebody.end(); clearInterval(keepalive); await renewal;
    // As after a rescue of files: a stop that nobody confirmed stays owed, and the ordinary clean-up asks for it again. It never destroys.
    const settled = await runtime.retryPendingSandboxTeardown({ environment: environment as unknown as Environment, lease: claimed as EnvironmentLease })
      .then(receipt => settleStopOnlyCleanup(db, claimed!, { attemptId: token, receipt }), () => null).catch(() => null);
    // Nor does the receipt of the stop before come back: a wake that failed can have started the sandbox all the same.
    if (!settled || !hasRemoteTerminationReceipt(settled)) await (async () => {
      const woken = await confirmSandboxRecoveryRestart(db, claimed!, { attemptId: token });
      if (woken) await settleStopOnlyCleanup(db, woken, { attemptId: token });
    })().catch(() => undefined);
  }
}

/** One turn. Null: nothing is owed for it any more. Otherwise when to look again. */
export async function takeBrokenOffTurn(db: Db, runtime: EnvironmentRuntimeService, input: { companyId: string; runId: string }, stops?: AbortSignal): Promise<Date | null> {
  const { companyId, runId } = input, later = (ms: number) => new Date(Date.now() + ms);
  if (!await owesBrokenOffRecord(db, input)) return null;
  const nothing = async (reason: NothingToTake) => { await markNothingToTake(db, input, reason); return null; };
  const [run] = await db.select({ issueId: heartbeatRuns.nativeIssueId, finishedAt: heartbeatRuns.finishedAt, controllerLeaseExpiresAt: heartbeatRuns.controllerLeaseExpiresAt }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  const lease = await sandboxOf(db, companyId, runId);
  if (!run?.issueId || !lease || stopState(lease) === "destroyed") return nothing("sandbox_gone");
  // This server or another one still ends the run.
  const [owned] = await db.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.runId, runId), isNotNull(nativeRunFinalizations.leaseOwner)));
  if (owned || run.controllerLeaseExpiresAt && run.controllerLeaseExpiresAt.getTime() > Date.now()) return later(brokenOffTurnPass.busyMs);
  if (run.finishedAt!.getTime() + brokenOffTurnPass.rescueMs > Date.now()) {
    const [rescue] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, run.issueId),
      inArray(issueRecoveryActions.status, ["active", "escalated"]), sql`${issueRecoveryActions.evidence}->>'runId' = ${runId}`,
      sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' not in ('complete', 'exhausted')`)).limit(1);
    if (rescue) return later(brokenOffTurnPass.busyMs);
  }
  if (run.finishedAt!.getTime() + brokenOffTurnPass.ownSandboxMs > Date.now() && await taskTakesUpAgain(db, lease, run.issueId)) return later(brokenOffTurnPass.ownSandboxLookMs);
  // Its stop or its clean-up is still under way, or it is in use.
  if (lease.status !== "released" || stopState(lease) !== "stopped") return later(brokenOffTurnPass.busyMs);
  try {
    const done = await whileOpen(db, runtime, lease, run.issueId, open => recordBrokenOffTurn({ db, ...input, providerLeaseId: lease.providerLeaseId!, ...open }), stops);
    if (!done) return later(brokenOffTurnPass.busyMs);
    if (done.value === "recorded" || done.value === "not_owed" || done.value === "no_store") return null;
    return null;
  } catch (error) {
    // Not a failed try. The task goes on, and the record is looked for again when it is quiet.
    if (brokenOffFailure(error) === LET_GO) return later(brokenOffTurnPass.busyMs);
    const [environment] = lease.environmentId ? await db.select().from(environments).where(eq(environments.id, lease.environmentId)) : [];
    const seen = environment ? await runtime.inspectRunLeaseAllocation({ environment: environment as unknown as Environment, lease: lease as EnvironmentLease }).catch(() => undefined) : undefined;
    if (seen?.state === "destroyed" && seen.providerLeaseId === lease.providerLeaseId) return nothing("sandbox_gone");
    logger.warn({ runId, reason: brokenOffFailure(error) }, "the conversation of a turn that broke off could not be recorded; it is tried again");
    return markBrokenOffOwed(db, input, brokenOffFailure(error));
  }
}

export function registerBrokenOffTurnWork(db: Db, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, runtime: EnvironmentRuntimeService,
  canRun: () => boolean, canRecover: () => Promise<boolean>) {
  type Scope = { companyId: string; runId?: string };
  return registerScopedDeadlineWork<Entry, Scope>(coordinator, {
    queue: DELIVERY_QUEUES.brokenOffTurns,
    // One sandbox at a time, the oldest first: the provider removes those first.
    batchSize: 1,
    // A sandbox that hangs holds up this pass alone, and none of the server's other background work.
    bypassConcurrencyLimit: true,
    decodeScope: hint => hint === "*" ? undefined : JSON.parse(hint) as Scope,
    matches: (entry, scope) => !scope || entry.companyId === scope.companyId && (!scope.runId || entry.id === scope.runId),
    async load(scope) {
      if (!hasDurableNativeHarnessStorage() || !await canRecover()) return [];
      const rows = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, finishedAt: heartbeatRuns.finishedAt,
        nextAt: sql<string | null>`${heartbeatRuns.resultJson}#>>${`{${BROKEN_OFF_KEY},nextAt}`}` }).from(heartbeatRuns)
        .where(and(brokenOffWithoutRecordSql("heartbeat_runs"), scope ? eq(heartbeatRuns.companyId, scope.companyId) : undefined, scope?.runId ? eq(heartbeatRuns.id, scope.runId) : undefined))
        .orderBy(asc(heartbeatRuns.finishedAt)).limit(1_000);
      return rows.map(row => ({ id: row.id, companyId: row.companyId, dueAt: Math.max(row.finishedAt!.getTime() + brokenOffTurnPass.quietMs, row.nextAt ? Date.parse(row.nextAt) || 0 : 0) }));
    },
    async check(entry, stops) {
      if (!await canRecover()) return { ...entry, dueAt: Date.now() + brokenOffTurnPass.busyMs };
      // A server that stops doesn't wait for a sandbox either. The turn stays owed, and the next server's clean-up stops what is still open.
      const stopped = new Promise<Date>(resolve => stops?.addEventListener("abort", () => resolve(new Date()), { once: true }));
      const next = await Promise.race([takeBrokenOffTurn(db, runtime, { companyId: entry.companyId, runId: entry.id }, stops), stopped]);
      return next ? { ...entry, dueAt: next.getTime() } : null;
    },
  }, canRun);
}
