import { setTimeout as delay } from "node:timers/promises";
import { lockAgentChange } from "../lib/agent-start-gate.js";
import { and, count, desc, eq, gt, inArray, isNotNull, isNull, lte, notInArray, or, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import {
  agentWakeupRequests,
  agents,
  browserUseRuns,
  browserUseSessions,
  companies,
  environmentLeases,
  heartbeatRuns,
  nativeRunFinalizations,
  outsideDatabaseRequestFence,
  sandboxCreationOperations,
} from "@paperclipai/db";
import type { CompanyStatus, CompanyStopStatus, PauseReason } from "@paperclipai/shared";
import { conflict, notFound, unprocessable } from "../errors.js";
import { logger } from "../middleware/logger.js";
import { cancelPrograms } from "./sandbox-program-stop.fork.js";
import { fenceActiveCompanyAgentStopsInTransaction } from "./agent-lifecycle.js";
import { logActivityAfterCommit } from "./activity-log.js";
import type { CompanyActivityActor } from "./companies.js";
import { notifyChatInboundWakeNotices } from "./chat-inbound-wake-notice-notifications.js";
import { notifyDeferredExecutionEligibility } from "./deferred-execution-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { environmentService } from "./environments.js";
import { httpErrorCode } from "./heartbeat/run-stop-errors.js";
import { mapWithConcurrency } from "./issue-comment-stats.js";
import { trackIdleWork } from "./task-admission.js";
import { sandboxWakeUnsettledForCompany } from "./own-sandbox-stop.fork.js";
import { keptSandboxRunning } from "./sandbox-stop-and-retain.js";
import { notifyExternalObjectRefresh } from "./external-object-refresh-notifications.js";
import { notifyGitHubCompanyChange } from "./github-connection-notifications.js";
import { EMERGENCY_STOP_REASON } from "./governance-pause-stop.js";
import { notifyCompanyRetentionWork } from "./retention-work-notifications.js";
import { notifyRunDispatch } from "./run-dispatch-notifications.js";
import { notifyStatusCardIssueChange } from "./status-card-notifications.js";
import { keptByCompanyStopSql, saveCompanyStopMessages } from "./pause-turn-before-cancel.js";
import { retryTransientLockContention } from "./transient-lock-contention.js";
import { promoteDeferredWorkIntents } from "./work-intent-outbox.js";
import { notifyMuseContactVerification } from "../modules/external-agents/index.js";

const TERMINAL_BROWSER_SESSION_STATUSES = ["stopped", "closed", "failed", "cancelled", "expired"] as const;
const TERMINAL_BROWSER_RUN_STATUSES = ["completed", "succeeded", "stopped", "failed", "cancelled"] as const;
const TERMINAL_FINALIZATION_PHASES = ["done", "completed", "failed", "cancelled", "terminal"] as const;
const UNCONFIRMED_LEASES_LIMIT = 25;
// Allow twice the five-minute provider timeout for a late reply, even after the run ends.
const SANDBOX_CREATION_GRACE_MS = 10 * 60_000;

export interface EmergencyStopDependencies {
  cancelRun?: (runId: string, reason?: string, options?: { errorCode?: string; nativeAckWaitMs?: number; finishRecordedStop?: boolean }) => Promise<unknown>;
  releaseLease?: (
    leaseId: string,
    status: "released" | "pending_cleanup",
    options?: { failureReason?: string; cleanupStatus?: "success" | "failed" | "pending" | "not_needed" },
  ) => Promise<unknown>;
}

// An agent's sandbox Test can need Stop without ever creating a run.
export function unconfirmedCompanyLease(companyId: string) {
  return and(
    eq(environmentLeases.companyId, companyId),
    or(
      inArray(environmentLeases.status, ["active", "pending_cleanup"]),
      and(
        eq(environmentLeases.status, "retained"),
        or(isNotNull(environmentLeases.providerLeaseId), sql`coalesce(${environmentLeases.cleanupStatus}, '') <> 'success'`),
      ),
      eq(environmentLeases.cleanupStatus, "failed"),
    ),
  );
}

export async function getCompanyStopStatus(db: Db, companyId: string): Promise<CompanyStopStatus> {
  const checkedAt = new Date();
  const unfinishedRun = inArray(heartbeatRuns.status, ["queued", "scheduled_retry", "running"]);
  const recentCreation = gt(sandboxCreationOperations.createdAt, new Date(checkedAt.getTime() - SANDBOX_CREATION_GRACE_MS));
  // Fork: a wake that is on its way counts here, and not where a company is deleted.
  const unconfirmedLeaseWhere = or(unconfirmedCompanyLease(companyId), sandboxWakeUnsettledForCompany(db, companyId));

  // The page also reads status independently of the press. A writer holding a company FK may still
  // commit a start. Probe without waiting, BEFORE counting so a writer that just finished is visible.
  const [clear] = await db.select({ stoppedAt: companies.stoppedAt }).from(companies)
    .where(and(eq(companies.id, companyId), eq(companies.pauseReason, "emergency_stop")))
    .for("update", { skipLocked: true });
  const [company, runCounts, browserSessionRow, controllerLeaseRow, pendingCreations, activeLeaseRows, receiptRow] = await Promise.all([
    db
      .select({
        id: companies.id,
        status: companies.status,
        pauseReason: companies.pauseReason,
        stopReason: companies.stopReason,
        stoppedAt: companies.stoppedAt,
      })
      .from(companies)
      .where(eq(companies.id, companyId))
      .limit(1)
      .then((rows) => rows[0]),
    db
      .select({
        queued: sql<number>`count(*) filter (where ${heartbeatRuns.status} = 'queued')::int`,
        scheduledRetry: sql<number>`count(*) filter (where ${heartbeatRuns.status} = 'scheduled_retry')::int`,
        running: sql<number>`count(*) filter (where ${heartbeatRuns.status} = 'running')::int`,
      })
      .from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), unfinishedRun))
      .then((rows) => rows[0] ?? { queued: 0, scheduledRetry: 0, running: 0 }),
    db
      .select({ value: count() })
      .from(browserUseSessions)
      .where(
        and(
          eq(browserUseSessions.companyId, companyId),
          notInArray(browserUseSessions.status, [...TERMINAL_BROWSER_SESSION_STATUSES]),
        ),
      )
      .then((rows) => rows[0] ?? { value: 0 }),
    db
      .select({ value: count() })
      .from(nativeRunFinalizations)
      .where(
        and(
          eq(nativeRunFinalizations.companyId, companyId),
          isNotNull(nativeRunFinalizations.leaseOwner),
          gt(nativeRunFinalizations.leaseExpiresAt, checkedAt),
          notInArray(nativeRunFinalizations.phase, [...TERMINAL_FINALIZATION_PHASES]),
        ),
      )
      .then((rows) => rows[0] ?? { value: 0 }),
    // Cleanup can keep retrying an unanswered request. Only its original creation time and run matter here.
    db
      .select({
        total: count(),
        blocking: sql<number>`count(*) filter (where ${recentCreation} or ${heartbeatRuns.id} is not null)::int`,
      })
      .from(sandboxCreationOperations)
      .leftJoin(heartbeatRuns, and(
        eq(heartbeatRuns.companyId, sandboxCreationOperations.companyId),
        eq(heartbeatRuns.id, sandboxCreationOperations.runId),
        unfinishedRun,
      ))
      .where(and(eq(sandboxCreationOperations.companyId, companyId), eq(sandboxCreationOperations.state, "pending")))
      .then(([counts]) => counts),
    db
      .select({
        id: environmentLeases.id,
        provider: environmentLeases.provider,
        providerLeaseId: environmentLeases.providerLeaseId,
        status: environmentLeases.status,
        cleanupStatus: environmentLeases.cleanupStatus,
        failureReason: environmentLeases.failureReason,
        total: sql<number>`count(*) over ()::int`,
        liveProviderSandboxes: sql<number>`count(*) filter (where ${environmentLeases.status} in ('active', 'pending_cleanup', 'retained') or ${environmentLeases.cleanupStatus} = 'failed') over ()::int`,
      })
      .from(environmentLeases)
      .where(unconfirmedLeaseWhere)
      .orderBy(desc(environmentLeases.updatedAt), desc(environmentLeases.id))
      .limit(UNCONFIRMED_LEASES_LIMIT),
    db
      .select({ value: count() })
      .from(environmentLeases)
      .innerJoin(companies, eq(companies.id, environmentLeases.companyId))
      .where(
        and(
          eq(environmentLeases.companyId, companyId),
          inArray(environmentLeases.status, ["released", "expired", "failed"]),
          or(
            eq(environmentLeases.cleanupStatus, "success"),
            sql`${environmentLeases.metadata}->'remoteExecutionTermination'->>'state' = 'destroyed'`,
            and(isNotNull(companies.stoppedAt), gt(environmentLeases.releasedAt, companies.stoppedAt)),
          ),
        ),
      )
      .then((rows) => rows[0] ?? { value: 0 }),
  ]);

  if (!company) {
    throw notFound("Company not found");
  }

  const queuedRuns = Number(runCounts.queued ?? 0);
  const scheduledRetryRuns = Number(runCounts.scheduledRetry ?? 0);
  const activeRuns = Number(runCounts.running ?? 0);
  const activeBrowserSessions = Number(browserSessionRow.value ?? 0);
  const activeControllerLeases = Number(controllerLeaseRow.value ?? 0);
  const unconfirmedLeaseCount = Number(activeLeaseRows[0]?.total ?? 0);
  const liveProviderSandboxes = Number(activeLeaseRows[0]?.liveProviderSandboxes ?? 0);
  const terminationReceipts = Number(receiptRow.value ?? 0);
  const admissionBlocked = company.status !== "active";
  const emergencyStopped = company.status === "paused" && company.pauseReason === "emergency_stop";
  const verifiedStopped =
    admissionBlocked &&
    (!emergencyStopped || (clear !== undefined && clear.stoppedAt?.getTime() === company.stoppedAt?.getTime())) &&
    queuedRuns === 0 &&
    scheduledRetryRuns === 0 &&
    activeRuns === 0 &&
    activeBrowserSessions === 0 &&
    activeControllerLeases === 0 &&
    pendingCreations.blocking === 0 &&
    liveProviderSandboxes === 0 &&
    unconfirmedLeaseCount === 0;

  return {
    companyId,
    companyStatus: company.status as CompanyStatus,
    emergencyStopped,
    pauseReason: (company.pauseReason as PauseReason | null) ?? null,
    stopReason: company.stopReason ?? null,
    stoppedAt: company.stoppedAt ?? null,
    admissionBlocked,
    queuedRuns,
    scheduledRetryRuns,
    activeRuns,
    activeBrowserSessions,
    activeControllerLeases,
    liveProviderSandboxes,
    terminationReceipts,
    olderPendingCreationCount: pendingCreations.total - pendingCreations.blocking,
    unconfirmedLeaseCount,
    unconfirmedLeases: activeLeaseRows.map((lease) => ({
      leaseId: lease.id,
      provider: lease.provider ?? null,
      providerLeaseId: lease.providerLeaseId ?? null,
      status: lease.status,
      cleanupStatus: lease.cleanupStatus ?? null,
      failureReason: lease.failureReason ?? null,
    })),
    verifiedStopped,
    checkedAt,
  };
}

const PRESS_ANSWER_MS = 3_000;

/** When PostgreSQL gives a transaction up for another one, it is rolled back whole and goes again by itself. */
function retryStopTransaction<T>(transaction: () => Promise<T>): Promise<T> {
  return retryTransientLockContention(transaction, 6);
}

/**
 * The requests that waited as the STOP was pressed, so that nothing of before it starts on Resume; a person's messages wait for the Resume.
 * First those that nobody holds, without waiting; then each of the others by itself. A step never holds one row while it waits for another,
 * so nobody can wait for it in a circle.
 */
async function cancelWaitingRequests(db: Db, companyId: string, ids: string[], stopMessage: string, now: Date) {
  const waiting = and(eq(agentWakeupRequests.companyId, companyId), isNull(agentWakeupRequests.runId), sql`not ${keptByCompanyStopSql}`,
    inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution", "claimed"]));
  const end = (batch: string[], skipLocked: boolean) => retryStopTransaction(() => db.transaction(async (tx) => {
    const rows = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
      .where(and(inArray(agentWakeupRequests.id, batch), waiting)).for("update", skipLocked ? { skipLocked: true } : undefined);
    if (!rows.length) return;
    await saveCompanyStopMessages(tx as unknown as Db, companyId, rows.map(({ id }) => id));
    await tx.update(agentWakeupRequests).set({ status: "cancelled", error: stopMessage, finishedAt: now, updatedAt: now })
      .where(and(inArray(agentWakeupRequests.id, rows.map(({ id }) => id)), waiting));
  }));
  for (let offset = 0; offset < ids.length; offset += 200) {
    const batch = ids.slice(offset, offset + 200);
    await end(batch, true);
    const held = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(inArray(agentWakeupRequests.id, batch), waiting));
    await mapWithConcurrency(held, 4, ({ id }) => end([id], false));
  }
}

/** This STOP still stands: nobody has resumed since. A repeated press keeps the first one's time. */
async function stopStands(db: Pick<Db, "select">, companyId: string, stoppedAt: Date, waitForWriters = false) {
  const row = db.select({ pauseReason: companies.pauseReason, stoppedAt: companies.stoppedAt }).from(companies).where(eq(companies.id, companyId));
  const [company] = await (waitForWriters ? row.for("update") : row);
  return company?.pauseReason === "emergency_stop" && company.stoppedAt?.getTime() === stoppedAt.getTime();
}

/**
 * A start admitted in the instant of the press may still have been writing its run. The harder lock waits until each of those is written and
 * nothing new can follow. It only reads while it holds the lock, so nobody can wait for it in a circle. Its sandbox is the STOP worker's.
 */
async function lateStarts(db: Db, companyId: string, stoppedAt: Date, known: { id: string }[]) {
  const seen = new Set(known.map(({ id }) => id));
  const read = async (tx: Pick<Db, "select">) =>
    (await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.status, ["queued", "scheduled_retry", "running"]))))
      .filter(({ id }) => !seen.has(id));
  return db.transaction(async (tx) => {
    // Not lock_timeout: that begins anew with each writer it waits for, and writers without a gap between them never let it end.
    await tx.execute(sql`set local statement_timeout = '5s'`);
    // If somebody has resumed already, what runs now is meant to.
    return await stopStands(tx, companyId, stoppedAt, true) ? read(tx) : [];
  }).catch(async (err: unknown) => {
    logger.warn({ err, companyId }, "Emergency STOP could not wait for every write; it looks at what is written");
    // Nothing holds the company here. Whoever resumes after the first question may have started something new, so whether the STOP still stands is asked last.
    const late = await read(db);
    return await stopStands(db, companyId, stoppedAt) ? late : [];
  });
}

// Post-commit external cancellation & lease teardown (never hold DB locks across provider I/O).
async function endRunsAndLeases(db: Db, companyId: string, stopMessage: string, captured: {
  runsToCancel: { id: string }[]; activeLeases: { id: string; providerLeaseId: string | null; leftToHolder: boolean }[];
}, deps: EmergencyStopDependencies) {
  const { cancelRun } = deps;
  const cancelDirectly = (run: { id: string }) => retryStopTransaction(async () => db
    .update(heartbeatRuns)
    .set({
      status: "cancelled",
      error: stopMessage,
      errorCode: "company_emergency_stop",
      finishedAt: new Date(),
      updatedAt: new Date(),
    })
    .where(
      and(
        eq(heartbeatRuns.id, run.id),
        eq(heartbeatRuns.companyId, companyId),
        inArray(heartbeatRuns.status, ["queued", "scheduled_retry", "running"]),
      ),
    )).then(() => undefined, (err: unknown) => logger.warn({ err, companyId, runId: run.id }, "Emergency STOP direct run cancellation failed"));
  if (!cancelRun) await mapWithConcurrency(captured.runsToCancel, 4, cancelDirectly);
  else {
    const cancelledHere = async (run: { id: string }, error: unknown) => {
      logger.warn({ err: error, companyId, runId: run.id }, "Emergency STOP run cancellation failed; falling back to direct DB cancellation");
      await cancelDirectly(run);
    };
    // Fork: every server hears of its Stops first. Only then are the answers waited for, all at the same time.
    const unanswered = (await mapWithConcurrency(captured.runsToCancel, 16, async run => {
      try { await retryTransientLockContention(async () => cancelRun(run.id, stopMessage, { errorCode: "company_emergency_stop", nativeAckWaitMs: 0 }), 3); }
      catch (error) {
        if (httpErrorCode(error) === "native_stop_pending") return [run];
        await cancelledHere(run, error);
      }
      return [];
    })).flat();
    await Promise.all(unanswered.map(async run => {
      try { await retryTransientLockContention(async () => cancelRun(run.id, stopMessage, { errorCode: "company_emergency_stop", finishRecordedStop: true }), 3); }
      catch (error) { await cancelledHere(run, error); }
    }));
  }

  const releaseLease = deps.releaseLease ?? environmentService(db).releaseLease;
  for (const lease of captured.activeLeases) {
    if (lease.leftToHolder) continue;
    try {
      if (lease.providerLeaseId) {
        await releaseLease(lease.id, "pending_cleanup", {
          failureReason: "company_emergency_stop",
          cleanupStatus: "pending",
        });
      } else {
        await releaseLease(lease.id, "released", {
          failureReason: "company_emergency_stop",
          cleanupStatus: "success",
        });
      }
    } catch (error) {
      logger.warn({ err: error, companyId, leaseId: lease.id }, "Emergency STOP environment lease release failed");
    }
  }
}

export async function emergencyStopCompany(
  db: Db,
  companyId: string,
  input: {
    reason?: string | null;
    actor: CompanyActivityActor;
    /** Set when the caller was not checked for the archive role. Stopping an archived company restores it. */
    refuseIfArchived?: boolean;
  },
  deps: EmergencyStopDependencies = {},
): Promise<CompanyStopStatus> {
  const now = new Date();
  const normalizedReason = input.reason?.trim() || null;
  const stopMessage = normalizedReason
    ? `${EMERGENCY_STOP_REASON}: ${normalizedReason}`
    : EMERGENCY_STOP_REASON;

  // Pending cleanups already have a worker. A sandbox kept between turns is stopped by
  // its holder or the emergency worker, never by a direct release from the button.
  const capture = async (tx: Db, runsToCancel: { id: string; agentId: string }[], browserSessions: { id: string }[], browserRuns: { id: string }[], before: Date | null = null) => {
    // Only read here, without a lock: what stands now is what this STOP ends. A repeated press finishes what the first one left waiting.
    const waitingRequests = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution", "claimed"]),
      isNull(agentWakeupRequests.runId), sql`not ${keptByCompanyStopSql}`, before ? lte(agentWakeupRequests.requestedAt, before) : undefined));
    const activeLeases = await tx.select({
      id: environmentLeases.id,
      providerLeaseId: environmentLeases.providerLeaseId,
      leftToHolder: sql<boolean>`coalesce(${keptSandboxRunning()}, false)`,
    }).from(environmentLeases).where(and(
      unconfirmedCompanyLease(companyId), inArray(environmentLeases.status, ["active", "retained"]),
    ));
    await logActivityAfterCommit(tx, {
      companyId,
      actorType: input.actor.actorType,
      actorId: input.actor.actorId,
      agentId: input.actor.agentId ?? null,
      runId: input.actor.runId ?? null,
      action: "company.emergency_stopped",
      entityType: "company",
      entityId: companyId,
      details: {
        stopReason: normalizedReason,
        ...(before ? { repeated: true } : {}),
        runsTargeted: runsToCancel.length,
        browserSessionsStopped: browserSessions.length,
        environmentLeasesTargeted: activeLeases.length,
      },
    });
    return { runsToCancel, activeLeases, waitingRequests, browserSessions: browserSessions.map(({ id }) => id), browserRuns: browserRuns.map(({ id }) => id),
      stoppedAt: before ?? now };
  };

  // The company alone comes first and is committed at once: from then on no start gets in. Everything else follows in steps of its own. The STOP
  // used to hold the company while it waited for an agent or a request, and whoever held that one waited for the company.
  const captured = await retryStopTransaction(() => db.transaction(async (tx) => {
    const [existing] = await tx
      .select({ id: companies.id, status: companies.status, pauseReason: companies.pauseReason, stoppedAt: companies.stoppedAt })
      .from(companies)
      .where(eq(companies.id, companyId))
      // Not the harder lock: every comment and event refers to the company, so it would wait for each one being written and make each wait.
      .for("no key update");
    if (!existing) throw notFound("Company not found");
    if (input.refuseIfArchived && existing.status === "archived") {
      throw conflict("This organization was archived. Reload and try again.", { code: "company_archived" });
    }

    await notifyDeliveryWork(tx, DELIVERY_QUEUES.emergencyStop, companyId);
    // Decide under the same lock as Resume, even when another server got the first press.
    // Don't restart the holder's deadline or sweep messages handed back by that stop.
    if (existing.status === "paused" && existing.pauseReason === "emergency_stop") {
      // A server without program support may have handled the first press.
      await cancelPrograms(tx as unknown as Db, companyId, { pause: true });
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.environmentCleanup);
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.browser);
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentLifecycle, companyId);
      return capture(tx as unknown as Db, [], [], [], existing.stoppedAt ?? now);
    }
    await notifyRunDispatch(tx, { companyId });
    await notifyGitHubCompanyChange(tx, companyId);
    await notifyDeferredExecutionEligibility(tx, { companyId });
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentTimers);
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.skillSourceSync);
    await notifyExternalObjectRefresh(tx, companyId);
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.routineSchedules);
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
    await notifyStatusCardIssueChange(tx, companyId);
    await notifyCompanyRetentionWork(tx, companyId);
    await notifyChatInboundWakeNotices(tx, { companyId });
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentLifecycle, companyId);

    await tx
      .update(companies)
      .set({
        status: "paused",
        pauseReason: "emergency_stop",
        pausedAt: now,
        stopReason: normalizedReason,
        stoppedAt: now,
        updatedAt: now,
      })
      .where(eq(companies.id, companyId));

    // Collect runs to cancel via heartbeat control post-commit (or directly if there is no hook).
    const runsToCancel = await tx
      .select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId })
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.companyId, companyId),
          inArray(heartbeatRuns.status, ["queued", "scheduled_retry", "running"]),
        ),
      );
    const browserSessions = await tx.select({ id: browserUseSessions.id }).from(browserUseSessions).where(and(
      eq(browserUseSessions.companyId, companyId), notInArray(browserUseSessions.status, [...TERMINAL_BROWSER_SESSION_STATUSES])));
    const browserRuns = await tx.select({ id: browserUseRuns.id }).from(browserUseRuns).where(and(
      eq(browserUseRuns.companyId, companyId), notInArray(browserUseRuns.status, [...TERMINAL_BROWSER_RUN_STATUSES])));
    return capture(tx as unknown as Db, runsToCancel, browserSessions, browserRuns);
  }));

  // The company stands still now. A step that fails leaves the others their turn, and none can undo the STOP.
  const step = (what: string, work: () => Promise<unknown>) => work()
    .catch((err: unknown) => logger.warn({ err, companyId }, `Emergency STOP could not ${what}`));
  const settle = async () => {
    // A program can outlive its turn, so its agent need not be among the working ones below.
    await step("stop the programs that run on after their turn", () => retryStopTransaction(() => db.transaction(async (tx) => {
      if (await stopStands(tx, companyId, captured.stoppedAt)) await cancelPrograms(tx as unknown as Db, companyId, { pause: true });
    })));
    // One agent a transaction: his row, and nothing of another agent's.
    await mapWithConcurrency([...new Set(captured.runsToCancel.map(({ agentId }) => agentId))], 4, agentId => step("mark a working agent as stopping",
      () => retryStopTransaction(() => db.transaction(async (tx) => {
        // His gate and row first: a Resume while somebody else held them has the last word.
        await lockAgentChange(tx, agentId);
        await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, agentId)).for("update");
        if (await stopStands(tx, companyId, captured.stoppedAt)) await fenceActiveCompanyAgentStopsInTransaction(tx as unknown as Db, companyId, "paused", agentId);
      }))));
    await step("cancel every waiting request",
      () => cancelWaitingRequests(db, companyId, captured.waitingRequests.map(({ id }) => id), stopMessage, now));

    // Request provider shutdown for active browser_use_sessions via the browser
    // worker (never overwrite provider-backed sessions to terminal without
    // provider confirmation, and never clear leaseToken while a worker owns it).
    await step("stop the browser sessions", () => retryStopTransaction(() => db.transaction(async (tx) => {
      const stopping = await tx
        .update(browserUseSessions)
        .set({
          status: "stopping",
          stopRequested: "end",
          error: stopMessage,
          nextPollAt: now,
          updatedAt: now,
        })
        .where(
          and(
            inArray(browserUseSessions.id, captured.browserSessions),
            isNotNull(browserUseSessions.providerSessionId),
            notInArray(browserUseSessions.status, [...TERMINAL_BROWSER_SESSION_STATUSES]),
          ),
        )
        .returning({ id: browserUseSessions.id });
      if (stopping.length > 0) await notifyDeliveryWork(tx, DELIVERY_QUEUES.browser);
    })));
    await step("close the browser sessions without a provider", () => retryStopTransaction(async () => db
      .update(browserUseSessions)
      .set({
        status: "closed",
        stopRequested: "end",
        error: stopMessage,
        updatedAt: now,
      })
      .where(
        and(
          inArray(browserUseSessions.id, captured.browserSessions),
          isNull(browserUseSessions.providerSessionId),
          notInArray(browserUseSessions.status, [...TERMINAL_BROWSER_SESSION_STATUSES]),
        ),
      )));
    await step("cancel the browser runs", () => retryStopTransaction(async () => db
      .update(browserUseRuns)
      .set({
        status: "cancelled",
      })
      .where(
        and(
          inArray(browserUseRuns.id, captured.browserRuns),
          notInArray(browserUseRuns.status, [...TERMINAL_BROWSER_RUN_STATUSES]),
        ),
      )));
  };

  // Fork: the person gets an answer after PRESS_ANSWER_MS at the latest, and it says what is not confirmed yet. A server that is
  // gone takes 20 s to be given up.
  const ended = outsideDatabaseRequestFence(() => trackIdleWork((async () => {
    await settle();
    await endRunsAndLeases(db, companyId, stopMessage, captured, deps);
    const late = await lateStarts(db, companyId, captured.stoppedAt, captured.runsToCancel);
    if (late.length) await endRunsAndLeases(db, companyId, stopMessage, { runsToCancel: late, activeLeases: [] }, deps);
  })()));
  const finished = await Promise.race([ended.then(() => true), delay(PRESS_ANSWER_MS, false, { ref: false })]);
  void ended.catch(error => logger.error({ err: error, companyId }, "Emergency STOP could not end its runs and leases"));
  const status = await getCompanyStopStatus(db, companyId);
  return finished ? status : { ...status, verifiedStopped: false };
}

export async function emergencyResumeCompany(
  db: Db,
  companyId: string,
  input: { reason?: string | null; actor: CompanyActivityActor },
): Promise<CompanyStopStatus> {
  const now = new Date();
  const normalizedReason = input.reason?.trim() || null;

  await retryStopTransaction(() => db.transaction(async (tx) => {
    const [existing] = await tx
      .select({ id: companies.id, status: companies.status, pauseReason: companies.pauseReason })
      .from(companies)
      .where(eq(companies.id, companyId))
      .for("update");
    if (!existing) throw notFound("Company not found");
    if (existing.status === "archived") {
      throw unprocessable("Archived companies cannot be resumed via Emergency Resume; use the normal company unarchive flow.");
    }
    if (existing.status !== "paused" || existing.pauseReason !== "emergency_stop") {
      throw unprocessable(
        "Company is not paused by Emergency STOP; use the normal status or budget incident resolution flow instead.",
      );
    }

    await notifyDeliveryWork(tx, DELIVERY_QUEUES.emergencyStop, companyId);
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.workspaceRecovery);
    // Browser admission takes a share of the company and requires an idle session with no stop request.
    // Fence reuse before admitting new work, even if the STOP worker hasn't reached these sessions yet.
    const fenced = await tx.update(browserUseSessions).set({ stopRequested: "end", nextPollAt: now, updatedAt: now })
      .where(and(eq(browserUseSessions.companyId, companyId), notInArray(browserUseSessions.status, [...TERMINAL_BROWSER_SESSION_STATUSES]),
        sql`${browserUseSessions.stopRequested} is distinct from 'end'`)).returning({ id: browserUseSessions.id });
    if (fenced.length) await notifyDeliveryWork(tx, DELIVERY_QUEUES.browser);
    await notifyMuseContactVerification(tx, { companyId });
    await notifyRunDispatch(tx, { companyId, everyTask: true });
    await notifyGitHubCompanyChange(tx, companyId);
    await notifyDeferredExecutionEligibility(tx, { companyId });
    await promoteDeferredWorkIntents(tx, { companyId, trigger: "pause_lifted" });
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentTimers);
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.skillSourceSync);
    await notifyExternalObjectRefresh(tx, companyId);
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.routineSchedules);
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
    await notifyStatusCardIssueChange(tx, companyId);
    await notifyCompanyRetentionWork(tx, companyId);
    await notifyChatInboundWakeNotices(tx, { companyId });
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentLifecycle, companyId);

    await tx
      .update(companies)
      .set({
        status: "active",
        pauseReason: null,
        // Fork: as any Resume. An agent can still be ending for a while, and his tasks must not be put to a person meanwhile.
        lastResumedAt: sql`clock_timestamp()`,
        pausedAt: null,
        stopReason: null,
        stoppedAt: null,
        updatedAt: now,
      })
      .where(eq(companies.id, companyId));

    await logActivityAfterCommit(tx, {
      companyId,
      actorType: input.actor.actorType,
      actorId: input.actor.actorId,
      agentId: input.actor.agentId ?? null,
      runId: input.actor.runId ?? null,
      action: "company.emergency_resumed",
      entityType: "company",
      entityId: companyId,
      details: {
        reason: normalizedReason,
        previousStatus: existing.status,
        previousPauseReason: existing.pauseReason,
      },
    });
  }));

  return getCompanyStopStatus(db, companyId);
}
