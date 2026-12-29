import { and, count, desc, eq, gt, inArray, isNotNull, isNull, notInArray, or, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import {
  agentWakeupRequests,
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
import { logActivity, logActivityAfterCommit } from "./activity-log.js";
import { resumeWorkspaceRecoveryClocks } from "./system-recovery.js";
import { releasedSandboxWake } from "./sandbox-wake.fork.js";
import { postgresErrorCode, retryDeadlockVictim } from "./transient-lock-contention.js";
import type { CompanyActivityActor } from "./companies.js";
import { notifyChatInboundWakeNotices } from "./chat-inbound-wake-notice-notifications.js";
import { notifyDeferredExecutionEligibility } from "./deferred-execution-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { environmentService } from "./environments.js";
import { notifyExternalObjectRefresh } from "./external-object-refresh-notifications.js";
import { notifyGitHubCompanyChange } from "./github-connection-notifications.js";
import { notifyCompanyRetentionWork } from "./retention-work-notifications.js";
import { notifyRunDispatch } from "./run-dispatch-notifications.js";
import { notifyStatusCardIssueChange } from "./status-card-notifications.js";
import { prepareEmergencySandboxStop, supportsEmergencySandboxStop } from "./sandbox-stop-and-retain.js";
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
    options?: { failureReason?: string; cleanupStatus?: "success" | "failed" | "pending" | "not_needed";
      expectedState?: { status: string; pendingCleanupAttemptId: string | null } },
  ) => Promise<unknown>;
}

// An agent's sandbox Test can need Stop without ever creating a run.
export function unconfirmedCompanyLease(companyId: string) {
  return and(
    eq(environmentLeases.companyId, companyId),
    or(
      inArray(environmentLeases.status, ["active", "pending_cleanup"]),
      releasedSandboxWake(),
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

// Never make the pause wait on a lease writer. The skipped rows are still
// active/retained (so stop-status counts them), not ordinary cleanup. Capture
// free rows and the list left to reconsider in the same transaction.
async function reserveCompanyLeases(db: Db, tx: Db, companyId: string, closeFrom: Date, except?: Set<string>) {
  const target = and(eq(environmentLeases.companyId, companyId), or(
    eq(environmentLeases.status, "active"),
    releasedSandboxWake(),
    and(eq(environmentLeases.status, "retained"),
      or(isNotNull(environmentLeases.providerLeaseId), sql`coalesce(${environmentLeases.cleanupStatus}, '') <> 'success'`)),
  ));
  const leases = await tx.select().from(environmentLeases).where(target)
    .orderBy(environmentLeases.id).for("update", { skipLocked: true });
  const locked = new Set(leases.map(lease => lease.id));
  const candidates = await tx.select({ id: environmentLeases.id }).from(environmentLeases).where(target);
  const busy = candidates.filter(row => !locked.has(row.id) && !except?.has(row.id));
  const ordinary = [];
  let closing = false;
  for (const lease of leases) {
    if (except?.has(lease.id)) continue;
    if (!supportsEmergencySandboxStop(db, lease)) {
      ordinary.push(lease);
      continue;
    }
    // Only explicit policy, never contention or a lost comparison, selects destroy.
    if (await prepareEmergencySandboxStop(tx, lease, closeFrom)) closing = true;
  }
  // The command guards hear of every press, also when it finds no free lease.
  // A later pass only has news for the owners of what it reserved itself.
  if (!except || closing) await notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeEmergencyClose, companyId);
  return { busy, ordinary, locked };
}

// Compare at the database's full precision, not a millisecond JS Date.
// The company lock serializes the comparison and reservation with Resume
// and a new press. Other company writes need not invalidate the stop.
const stopGeneration = sql<string>`extract(epoch from ${companies.stoppedAt})::text`;

async function reserveAfterWriters(db: Db, companyId: string, generation: string,
  capture: Awaited<ReturnType<typeof reserveCompanyLeases>>) {
  let { busy } = capture;
  const handled = capture.locked;
  while (busy.length) {
    // Wait for a real writer without holding any other row. Limit each wait:
    // a different writer can finish first, or the company can resume.
    const waiting = busy[0]!;
    try {
      await db.transaction(async tx => {
        await tx.execute(sql`set local lock_timeout = '1s'`);
        await tx.select({ id: environmentLeases.id }).from(environmentLeases)
          .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, waiting.id)))
          .for("update");
      });
    } catch (error) {
      if (postgresErrorCode(error) !== "55P03") throw error;
    }
    const next = await retryDeadlockVictim(() => db.transaction(async transaction => {
      const tx = transaction as unknown as Db;
      const [current] = await tx.select({ id: companies.id }).from(companies).where(and(
        eq(companies.id, companyId), eq(companies.status, "paused"), eq(companies.pauseReason, "emergency_stop"),
        eq(stopGeneration, generation),
      )).for("share");
      if (!current) return null;

      // The writer may have retired the row in favor of a successor. Select
      // current holders, never write back the old id. Only these late owners
      // need a fresh close window: the original deadline can already be past.
      const selected = await reserveCompanyLeases(db, tx, companyId, new Date(), handled);
      for (const lease of selected.ordinary) {
        // A positive non-stop policy still follows the ordinary path. Keep
        // the generation fence through this DB-only transition as well.
        await environmentService(tx).releaseLease(lease.id, lease.providerLeaseId ? "pending_cleanup" : "released", {
          failureReason: "company_emergency_stop",
          cleanupStatus: lease.providerLeaseId ? "pending" : "success",
        });
      }
      return selected;
    }));
    if (!next) return;
    for (const id of next.locked) handled.add(id);
    busy = next.busy;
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
    ? `Cancelled by company Emergency STOP: ${normalizedReason}`
    : "Cancelled by company Emergency STOP";

  const pause = () => db.transaction(async (tx) => {
    const [existing] = await tx
      .select({ id: companies.id, status: companies.status })
      .from(companies)
      .where(eq(companies.id, companyId))
      .for("update");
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

    const [stop] = await tx
      .update(companies)
      .set({
        status: "paused",
        pauseReason: "emergency_stop",
        // A repeated press changes the reservation generation, not the
        // beginning of the uninterrupted recovery pause.
        pausedAt: sql`case when ${companies.status} = 'paused' and ${companies.pauseReason} = 'emergency_stop'
          then coalesce(${companies.pausedAt}, ${companies.stoppedAt}, clock_timestamp()) else clock_timestamp() end`,
        stopReason: normalizedReason,
        stoppedAt: sql`clock_timestamp()`,
        updatedAt: now,
      })
      .where(eq(companies.id, companyId))
      .returning({ generation: stopGeneration });

    await fenceActiveCompanyAgentStopsInTransaction(tx as unknown as Db, companyId, "paused");

    // Cancel pending unstarted wakeup requests so nothing promotes after commit.
    await tx
      .update(agentWakeupRequests)
      .set({
        status: "cancelled",
        error: stopMessage,
        finishedAt: now,
        updatedAt: now,
      })
      .where(
        and(
          eq(agentWakeupRequests.companyId, companyId),
          inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution", "claimed"]),
          isNull(agentWakeupRequests.runId),
        ),
      );

    // Collect runs to cancel via heartbeat control post-commit (and immediately cancel queued/scheduled_retry if no hook).
    const runsToCancel = await tx
      .select({ id: heartbeatRuns.id, status: heartbeatRuns.status })
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.companyId, companyId),
          inArray(heartbeatRuns.status, ["queued", "scheduled_retry", "running"]),
        ),
      );

    if (!deps.cancelRun && runsToCancel.length > 0) {
      await tx
        .update(heartbeatRuns)
        .set({
          status: "cancelled",
          error: stopMessage,
          errorCode: "company_emergency_stop",
          finishedAt: now,
          updatedAt: now,
        })
        .where(
          and(
            eq(heartbeatRuns.companyId, companyId),
            inArray(heartbeatRuns.id, runsToCancel.map((row) => row.id)),
            inArray(heartbeatRuns.status, ["queued", "scheduled_retry", "running"]),
          ),
        );
    }

    // Request provider shutdown for active browser_use_sessions via the browser
    // worker (never overwrite provider-backed sessions to terminal without
    // provider confirmation, and never clear leaseToken while a worker owns it).
    const providerBrowserSessions = await tx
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
          eq(browserUseSessions.companyId, companyId),
          isNotNull(browserUseSessions.providerSessionId),
          notInArray(browserUseSessions.status, [...TERMINAL_BROWSER_SESSION_STATUSES]),
        ),
      )
      .returning({ id: browserUseSessions.id });

    if (providerBrowserSessions.length > 0) {
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.browser);
    }

    const localOnlyBrowserSessions = await tx
      .update(browserUseSessions)
      .set({
        status: "closed",
        stopRequested: "end",
        error: stopMessage,
        updatedAt: now,
      })
      .where(
        and(
          eq(browserUseSessions.companyId, companyId),
          isNull(browserUseSessions.providerSessionId),
          notInArray(browserUseSessions.status, [...TERMINAL_BROWSER_SESSION_STATUSES]),
        ),
      )
      .returning({ id: browserUseSessions.id });

    const cancelledBrowserSessions = [...providerBrowserSessions, ...localOnlyBrowserSessions];

    await tx
      .update(browserUseRuns)
      .set({
        status: "cancelled",
      })
      .where(
        and(
          eq(browserUseRuns.companyId, companyId),
          notInArray(browserUseRuns.status, [...TERMINAL_BROWSER_RUN_STATUSES]),
        ),
      );

    const capture = await reserveCompanyLeases(db, tx as unknown as Db, companyId, now);
    await logActivityAfterCommit(tx as unknown as Db, {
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
        browserSessionsStopped: cancelledBrowserSessions.length,
        environmentLeasesTargeted: capture.locked.size + capture.busy.length,
        environmentLeasesBusy: capture.busy.length,
      },
    });

    return { runsToCancel, generation: stop!.generation, ...capture };
  });

  const captured = await retryDeadlockVictim(pause);
  // The request owns the follow-up, but never ahead of cancellation. Even
  // a cancellation that needs its own busy lease must not delay the others.
  async function cancelRuns() {
    const cancelRun = deps.cancelRun;
    if (!cancelRun) return;
    const cancel = async (run: { id: string }) => {
      try {
        await cancelRun(run.id, stopMessage, { errorCode: "company_emergency_stop" });
      } catch (error) {
        logger.warn({ err: error, companyId, runId: run.id }, "Emergency STOP run cancellation failed; falling back to direct DB cancellation");
        await db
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
          );
      }
    };
    if (captured.busy.length) {
      await Promise.all(captured.runsToCancel.map(cancel));
    } else {
      for (const run of captured.runsToCancel) await cancel(run);
    }
  }

  const releaseLease = deps.releaseLease ?? environmentService(db).releaseLease;
  async function cancelAndRelease() {
    await cancelRuns();
    for (const lease of captured.ordinary) {
      try {
        if (lease.providerLeaseId) {
          await releaseLease(lease.id, "pending_cleanup", {
            failureReason: "company_emergency_stop",
            cleanupStatus: "pending",
            ...(lease.leasePolicy === "reuse_by_environment" ? { expectedState: { status: lease.status,
              pendingCleanupAttemptId: typeof lease.metadata?.pendingCleanupAttemptId === "string"
                ? lease.metadata.pendingCleanupAttemptId : null } } : {}),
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

  await Promise.all([
    cancelAndRelease(),
    reserveAfterWriters(db, companyId, captured.generation, captured),
  ]);
  return getCompanyStopStatus(db, companyId);
}

export async function emergencyResumeCompany(
  db: Db,
  companyId: string,
  input: { reason?: string | null; actor: CompanyActivityActor },
): Promise<CompanyStopStatus> {
  const normalizedReason = input.reason?.trim() || null;

  await db.transaction(async (tx) => {
    const [existing] = await tx
      .select({ id: companies.id, status: companies.status, pauseReason: companies.pauseReason,
        pausedAt: companies.pausedAt, stoppedAt: companies.stoppedAt })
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

    const now = new Date();
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeEmergencyClose, companyId);
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.workspaceRecovery);
    const pauseStart = existing.pausedAt ?? existing.stoppedAt;
    if (pauseStart) await resumeWorkspaceRecoveryClocks(tx as unknown as Db, companyId, pauseStart, now);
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
  });

  return getCompanyStopStatus(db, companyId);
}
