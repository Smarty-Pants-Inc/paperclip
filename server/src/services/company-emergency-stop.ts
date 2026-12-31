import { and, count, desc, eq, gt, inArray, isNotNull, isNull, notInArray, or, sql } from "drizzle-orm";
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
} from "@paperclipai/db";
import type { CompanyStatus, CompanyStopStatus, PauseReason } from "@paperclipai/shared";
import { conflict, notFound, unprocessable } from "../errors.js";
import { logger } from "../middleware/logger.js";
import { fenceActiveCompanyAgentStopsInTransaction } from "./agent-lifecycle.js";
import { logActivity } from "./activity-log.js";
import type { CompanyActivityActor } from "./companies.js";
import { notifyChatInboundWakeNotices } from "./chat-inbound-wake-notice-notifications.js";
import { notifyDeferredExecutionEligibility } from "./deferred-execution-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { environmentService } from "./environments.js";
import { mapWithConcurrency } from "./issue-comment-stats.js";
import { notifyExternalObjectRefresh } from "./external-object-refresh-notifications.js";
import { notifyGitHubCompanyChange } from "./github-connection-notifications.js";
import { notifyCompanyRetentionWork } from "./retention-work-notifications.js";
import { notifyRunDispatch } from "./run-dispatch-notifications.js";
import { notifyStatusCardIssueChange } from "./status-card-notifications.js";
import { retryTransientLockContention } from "./transient-lock-contention.js";
import { promoteDeferredWorkIntents } from "./work-intent-outbox.js";
import { notifyMuseContactVerification } from "../modules/external-agents/index.js";

const TERMINAL_BROWSER_SESSION_STATUSES = ["stopped", "closed", "failed", "cancelled", "expired"] as const;
const TERMINAL_BROWSER_RUN_STATUSES = ["completed", "succeeded", "stopped", "failed", "cancelled"] as const;
const TERMINAL_FINALIZATION_PHASES = ["done", "completed", "failed", "cancelled", "terminal"] as const;
const UNCONFIRMED_LEASES_LIMIT = 25;

export interface EmergencyStopDependencies {
  cancelRun?: (runId: string, reason?: string, options?: { errorCode?: string }) => Promise<unknown>;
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
  const unconfirmedLeaseWhere = unconfirmedCompanyLease(companyId);

  const [company, runCounts, browserSessionRow, controllerLeaseRow, activeLeaseRows, receiptRow] = await Promise.all([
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
      .where(
        and(
          eq(heartbeatRuns.companyId, companyId),
          inArray(heartbeatRuns.status, ["queued", "scheduled_retry", "running"]),
        ),
      )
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
    queuedRuns === 0 &&
    scheduledRetryRuns === 0 &&
    activeRuns === 0 &&
    activeBrowserSessions === 0 &&
    activeControllerLeases === 0 &&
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

/** When PostgreSQL gives a transaction up for another one, it is rolled back whole and goes again by itself. */
function retryStopTransaction<T>(transaction: () => Promise<T>): Promise<T> {
  return retryTransientLockContention(transaction, 6);
}

/**
 * The requests that waited as the STOP was pressed, so that nothing of before it starts on Resume. First those that nobody holds, without
 * waiting; then each of the others by itself. A step never holds one row while it waits for another, so nobody can wait for it in a circle.
 */
async function cancelWaitingRequests(db: Db, companyId: string, ids: string[], stopMessage: string, now: Date) {
  const waiting = and(eq(agentWakeupRequests.companyId, companyId), isNull(agentWakeupRequests.runId),
    inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution", "claimed"]));
  const cancelled = { status: "cancelled", error: stopMessage, finishedAt: now, updatedAt: now } as const;
  for (let offset = 0; offset < ids.length; offset += 200) {
    const batch = ids.slice(offset, offset + 200);
    await retryStopTransaction(() => db.transaction(async (tx) => {
      const free = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
        .where(and(inArray(agentWakeupRequests.id, batch), waiting)).for("update", { skipLocked: true });
      if (free.length) await tx.update(agentWakeupRequests).set(cancelled).where(inArray(agentWakeupRequests.id, free.map(({ id }) => id)));
    }));
    const held = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(inArray(agentWakeupRequests.id, batch), waiting));
    await mapWithConcurrency(held, 4, ({ id }) => retryStopTransaction(async () => db.update(agentWakeupRequests).set(cancelled)
      .where(and(eq(agentWakeupRequests.id, id), waiting))));
  }
}

/** This STOP still stands: nobody has resumed since, and nobody has pressed again. */
async function stopStands(db: Pick<Db, "select">, companyId: string, stoppedAt: Date, waitForWriters = false) {
  const row = db.select({ pauseReason: companies.pauseReason, stoppedAt: companies.stoppedAt }).from(companies).where(eq(companies.id, companyId));
  const [company] = await (waitForWriters ? row.for("update") : row);
  return company?.pauseReason === "emergency_stop" && company.stoppedAt?.getTime() === stoppedAt.getTime();
}

/**
 * A start admitted in the instant of the press may still have been writing its run or sandbox. The harder lock waits until each of those is
 * written and nothing new can follow. It only reads while it holds the lock, so nobody can wait for it in a circle.
 */
async function lateStarts(db: Db, companyId: string, stoppedAt: Date, known: ReadonlySet<string>) {
  const read = async (tx: Pick<Db, "select">) => {
    const runs = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.status, ["queued", "scheduled_retry", "running"])));
    const leases = await tx.select({ id: environmentLeases.id, providerLeaseId: environmentLeases.providerLeaseId }).from(environmentLeases)
      .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.status, "active")));
    return { runs: runs.filter(({ id }) => !known.has(id)), leases: leases.filter(({ id }) => !known.has(id)) };
  };
  return db.transaction(async (tx) => {
    // Not lock_timeout: that begins anew with each writer it waits for, and writers without a gap between them never let it end.
    await tx.execute(sql`set local statement_timeout = '5s'`);
    // If somebody has resumed already, what runs now is meant to.
    return await stopStands(tx, companyId, stoppedAt, true) ? read(tx) : null;
  }).catch(async (err: unknown) => {
    logger.warn({ err, companyId }, "Emergency STOP could not wait for every write; it looks at what is written");
    // Nothing holds the company here. Whoever resumes after the first question may have started something new, so whether the STOP still stands is asked last.
    const late = await read(db);
    return await stopStands(db, companyId, stoppedAt) ? late : null;
  });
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
    ? `Cancelled by company Emergency STOP: ${normalizedReason}`
    : "Cancelled by company Emergency STOP";

  // The company alone comes first and is committed at once: from then on no start gets in. Everything else follows in steps of its own. The STOP
  // used to hold the company while it waited for an agent or a request, and whoever held that one waited for the company.
  const captured = await retryStopTransaction(() => db.transaction(async (tx) => {
    const [existing] = await tx
      .select({ id: companies.id, status: companies.status })
      .from(companies)
      .where(eq(companies.id, companyId))
      // Not the harder lock: every comment and event refers to the company, so it would wait for each one being written and make each wait.
      .for("no key update");
    if (!existing) throw notFound("Company not found");
    if (input.refuseIfArchived && existing.status === "archived") {
      throw conflict("This organization was archived. Reload and try again.", { code: "company_archived" });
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

    // Only read here, without a lock: what stands now is what this STOP ends.
    const waitingRequests = await tx
      .select({ id: agentWakeupRequests.id })
      .from(agentWakeupRequests)
      .where(
        and(
          eq(agentWakeupRequests.companyId, companyId),
          inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution", "claimed"]),
          isNull(agentWakeupRequests.runId),
        ),
      );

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

    // Collect active and retained environment leases (Daytona sandboxes) to terminate post-commit.
    const activeLeases = await tx
      .select({
        id: environmentLeases.id,
        providerLeaseId: environmentLeases.providerLeaseId,
      })
      .from(environmentLeases)
      .where(
        and(
          eq(environmentLeases.companyId, companyId),
          or(
            eq(environmentLeases.status, "active"),
            and(
              eq(environmentLeases.status, "retained"),
              or(isNotNull(environmentLeases.providerLeaseId), sql`coalesce(${environmentLeases.cleanupStatus}, '') <> 'success'`),
            ),
          ),
        ),
      );

    await logActivity(tx as unknown as Db, {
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
        runsTargeted: runsToCancel.length,
        browserSessionsStopped: browserSessions.length,
        environmentLeasesTargeted: activeLeases.length,
      },
    });

    return { runsToCancel, activeLeases, waitingRequests, browserSessions: browserSessions.map(({ id }) => id), browserRuns: browserRuns.map(({ id }) => id) };
  }));

  // The company stands still now. A step that fails leaves the others their turn, and none can undo the STOP.
  const step = (what: string, work: () => Promise<unknown>) => work()
    .catch((err: unknown) => logger.warn({ err, companyId }, `Emergency STOP could not ${what}`));
  // One agent a transaction: his row, and nothing of another agent's.
  await mapWithConcurrency([...new Set(captured.runsToCancel.map(({ agentId }) => agentId))], 4, agentId => step("mark a working agent as stopping",
    () => retryStopTransaction(() => db.transaction(async (tx) => {
      // His row first: a Resume that came while somebody else held it has the last word, or its new turn would be ended.
      await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, agentId)).for("update");
      if (await stopStands(tx, companyId, now)) await fenceActiveCompanyAgentStopsInTransaction(tx as unknown as Db, companyId, "paused", agentId);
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

  // Post-commit external cancellation & lease teardown (never hold DB locks across provider I/O).
  const { cancelRun } = deps;
  const cancelRuns = async (runs: { id: string }[]) => {
    for (const run of runs) {
      const asked = cancelRun ? await retryTransientLockContention(async () => cancelRun(run.id, stopMessage, { errorCode: "company_emergency_stop" }), 3)
        .then(() => true, (error: unknown) => {
          logger.warn({ err: error, companyId, runId: run.id }, "Emergency STOP run cancellation failed; falling back to direct DB cancellation");
          return false;
        }) : false;
      if (!asked) {
        await retryStopTransaction(async () => db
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
          ))
          .catch((err: unknown) => logger.warn({ err, companyId, runId: run.id }, "Emergency STOP direct run cancellation failed"));
      }
    }
  };

  const releaseLease = deps.releaseLease ?? environmentService(db).releaseLease;
  const releaseLeases = async (leases: { id: string; providerLeaseId: string | null }[]) => {
    for (const lease of leases) {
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
  };
  await cancelRuns(captured.runsToCancel);
  await releaseLeases(captured.activeLeases);

  const late = await lateStarts(db, companyId, now, new Set([...captured.runsToCancel, ...captured.activeLeases].map(({ id }) => id)))
    .catch((err: unknown) => logger.warn({ err, companyId }, "Emergency STOP could not look for starts written while it was pressed"));
  if (late) {
    await cancelRuns(late.runs);
    await releaseLeases(late.leases);
  }

  return getCompanyStopStatus(db, companyId);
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
        pausedAt: null,
        stopReason: null,
        stoppedAt: null,
        updatedAt: now,
      })
      .where(eq(companies.id, companyId));

    await logActivity(tx as unknown as Db, {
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
