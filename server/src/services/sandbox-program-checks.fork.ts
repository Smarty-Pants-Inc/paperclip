import { randomUUID } from "node:crypto";
import { and, asc, desc, eq, gt, isNotNull, isNull, lte, ne, sql } from "drizzle-orm";
import { environmentLeases, executionWorkspaces, heartbeatRuns, issues, sandboxPrograms as jobs, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { EnvironmentRuntimeService } from "./environment-runtime.js";
import { environmentService, toEnvironmentLease } from "./environments.js";
import { resolveEnvironmentExecutionTarget } from "./environment-execution-target.js";
import { saveRemoteWorkspace } from "./remote-workspaces.js";
import { prepareSupersededWarmSandboxStop } from "./sandbox-stop-and-retain.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { prepareIssueMonitorUpdate, setTaskMonitorSchema } from "./issue-monitors.js";
import { CHECK_MS, guestProgram, programLimits, programOutcome, PROGRAM_DISABLED, type Program } from "./sandbox-program.fork.js";
import { disabledProgramAt, programCleanupNeeded } from "./sandbox-program-stop.fork.js";
import { ownsMonitor, programMonitor, programTask } from "./sandbox-program-monitor.fork.js";
import { logActivityAfterCommit } from "./activity-log.js";
import { logger } from "../middleware/logger.js";

type Lease = typeof environmentLeases.$inferSelect;
type Claimed = Program & { claim: string };
type Sandbox = Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
type Access = {
  target: (lease: Lease) => Promise<Sandbox | null>;
  storage?: Parameters<typeof saveRemoteWorkspace>[0]["storage"];
};

export function programAccess(db: Db, runtime: EnvironmentRuntimeService): Access {
  return { async target(row) {
    const lease = toEnvironmentLease(row);
    const environment = await environmentService(db).getById(row.environmentId!);
    if (!environment || environment.driver !== "sandbox" || environment.status !== "active" || !row.provider ||
        !row.metadata?.sandboxProviderPlugin || row.provider !== row.metadata.provider) return null;
    // No resume, acquire, repair or fallback to a local executor on this road.
    const target = await resolveEnvironmentExecutionTarget({ db, companyId: row.companyId, adapterType: "paperclip_runner",
      environment, leaseId: row.id, leaseMetadata: row.metadata, lease, environmentRuntime: runtime,
      preResolvedSandboxConfig: { provider: row.provider, reuseLease: true, runnerLifecycleMode: "warm" } });
    return target?.kind === "remote" && target.transport === "sandbox" && target.runner ? target : null;
  } };
}

function claimCondition(job: Claimed) {
  return and(eq(jobs.companyId, job.companyId), eq(jobs.id, job.id), eq(jobs.claim, job.claim));
}

// The lease changes on every turn. Never follow the issue to a replacement
// allocation, another plugin, another workspace, or a different assignee.
function sameBox(job: Program) {
  return and(eq(environmentLeases.companyId, job.companyId), eq(environmentLeases.issueId, job.issueId),
    eq(environmentLeases.environmentId, job.environmentId), eq(environmentLeases.executionWorkspaceId, job.workspaceId),
    eq(environmentLeases.provider, job.provider), eq(environmentLeases.providerLeaseId, job.providerLeaseId),
    eq(environmentLeases.leasePolicy, "reuse_by_environment"), sql`${environmentLeases.metadata}->>'agentId' = ${job.agentId}`,
    sql`${environmentLeases.metadata}->>'driver' = 'sandbox' and ${environmentLeases.metadata}->>'pluginId' = ${job.pluginId}`);
}

async function currentLease(db: Db, job: Program) {
  const [row] = await db.select().from(environmentLeases).where(sameBox(job))
    .orderBy(desc(environmentLeases.acquiredAt), desc(environmentLeases.createdAt)).limit(1);
  return row;
}

async function stop(db: Db, job: Claimed, lease: Lease | undefined) {
  await db.transaction(async tx => {
    const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, job.companyId), eq(issues.id, job.issueId))).for("update");
    const [row] = await tx.update(jobs).set({ outcome: "cancelled" }).where(claimCondition(job)).returning();
    if (!row) return;
    if (task && ownsMonitor(task, job.id)) {
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
      await tx.update(issues).set(prepareIssueMonitorUpdate(task, null, { type: "agent", agentId: job.agentId }))
        .where(eq(issues.id, job.issueId));
    }
    // Active turns belong to the normal Stop path; keep the cancellation
    // across their release. Emergency stop has its own holder protocol too.
    if (lease?.status === "active") return;
    // As at warm expiry, the acquiring turn can already be using this box
    // before its successor lease exists. Fence that gap in the stop CAS.
    if (lease?.status === "retained" && !await prepareSupersededWarmSandboxStop(tx as unknown as Db, lease,
      { sandboxProgramCancelled: true }, and(sameBox(job), sql`not exists (
        select 1 from heartbeat_runs r where r.company_id = ${job.companyId} and r.agent_id = ${job.agentId}
          and r.status = 'running' and (r.issue_id = ${job.issueId} or r.native_issue_id = ${job.issueId}))`,
      sql`not exists (select 1 from environment_leases l where l.id <> ${lease.id} and l.provider = ${job.provider}
        and l.provider_lease_id = ${job.providerLeaseId} and l.status in ('active','retained','pending_cleanup'))`))) return;
    await tx.delete(jobs).where(claimCondition(job));
  });
}

async function arm(db: Db, job: Claimed, outcome: string, observedExit = false) {
  await db.transaction(async tx => {
    const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, job.companyId), eq(issues.id, job.issueId))).for("update");
    if (!task || !await programTask(tx as unknown as Db, job)) return;
    const [ready] = await tx.update(jobs).set({ outcome, claim: null }).where(claimCondition(job)).returning();
    if (ready && observedExit && !job.outcome) await logActivityAfterCommit(tx, {
      companyId: job.companyId, actorType: "system", actorId: "sandbox-programs", runId: job.runId,
      action: "issue.sandbox_program_ended", entityType: "issue", entityId: job.issueId,
      details: { serviceName: programMonitor(ready).serviceName },
    });
    // A refused opening may put this task back in todo or blocked. The
    // result is durable, but only arm a monitor when it can be dispatched.
    if (!ready || !["in_progress", "in_review"].includes(task.status) || task.executionRunId || task.checkoutRunId ||
        (task.monitorWakeRequestedAt && task.monitorWakeRequestedAt.getTime() + 5 * CHECK_MS > Date.now())) return;
    // Serialize several results through the one native monitor. Never take
    // another result's slot or overwrite a new unrelated timer.
    if (task.monitorNextCheckAt && !ownsMonitor(task, job.id)) {
      const pending = await tx.select().from(jobs).where(and(eq(jobs.companyId, job.companyId), eq(jobs.issueId, job.issueId), isNull(jobs.outcome)));
      if (!pending.some(other => ownsMonitor(task, other.id))) return;
    }
    if (ownsMonitor(task, job.id) && task.monitorNotes === outcome) return;
    const monitor = setTaskMonitorSchema.parse({ idempotencyKey: job.id, monitor: programMonitor(ready) }).monitor;
    // The fallback instant can already be past after a long server outage.
    const patch = prepareIssueMonitorUpdate(task, monitor, { type: "agent", agentId: job.agentId }, job.createdAt);
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
    await tx.update(issues).set({ ...patch, updatedAt: new Date() }).where(eq(issues.id, job.issueId));
  });
}

async function disable(db: Db, job: Claimed, access: Access, lease?: Lease) {
  if (job.outcome?.endsWith(PROGRAM_DISABLED)) return arm(db, job, job.outcome);
  let confirmed = false;
  if (lease && ["active", "retained"].includes(lease.status) && !lease.metadata?.remoteExecutionTermination && !lease.metadata?.sandboxStopAndRetain) {
    const target = await access.target(lease);
    if (target?.runner && target.leaseId === lease.id && target.environmentId === job.environmentId &&
        target.remoteCwd === lease.metadata?.remoteCwd) {
      // Zero restores the ordinary TTL. No wake, fresh extension or Stop of
      // another turn. The wrapper ends only its own descendants.
      confirmed = await guestProgram(target.runner, target.remoteCwd, job, "disable") === "ended";
    }
    await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - 'sandboxProgramUntil'` })
      .where(and(sameBox(job), eq(environmentLeases.id, lease.id), sql`${environmentLeases.metadata} ? 'sandboxProgramUntil'`));
  }
  await arm(db, job, `Your program ${job.name} was ${PROGRAM_DISABLED}`, confirmed);
}

async function check(db: Db, job: Claimed, access: Access, now: Date) {
  const lease = await currentLease(db, job);
  if (job.outcome === "cancelled") return stop(db, job, lease);
  const task = await programTask(db, job);
  if (!task) return stop(db, job, lease);
  if (!programLimits()) return disable(db, job, access, lease);
  if (job.outcome) return arm(db, job, job.outcome);
  // A message owns its turn, including its ordinary final save. No lock is
  // held during a probe or capture. A new writer fences publication below.
  const expired = now.getTime() >= job.deadline.getTime() + 2 * CHECK_MS;
  if (task.executionRunId || task.checkoutRunId || lease?.status === "active") {
    if (expired && !task.executionRunId && !task.checkoutRunId) await arm(db, job, programOutcome(job, "lost"));
    return;
  }
  if (!lease?.heartbeatRunId || lease.status !== "retained" || lease.metadata?.remoteExecutionTermination ||
      lease.metadata?.sandboxStopAndRetain || lease.metadata?.reusableSandboxLeaseSuperseded) return arm(db, job, programOutcome(job, "lost"));
  const [run] = await db.select({ status: heartbeatRuns.status, stop: sql<boolean>`coalesce(${heartbeatRuns.resultJson} ? 'personStop', false)` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, job.companyId), eq(heartbeatRuns.id, lease.heartbeatRunId)));
  if (run?.stop || run?.status === "cancelled") return stop(db, job, lease);
  if (run?.status === "running" && !expired) return;
  const [workspace] = await db.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, job.companyId),
    eq(executionWorkspaces.id, job.workspaceId)));
  const authority = readRemoteWorkspaceAuthority(workspace?.metadata);
  if (!workspace || !authority?.location || authority.location.leaseId !== lease.id || authority.location.providerLeaseId !== job.providerLeaseId) {
    return arm(db, job, programOutcome(job, "lost"));
  }
  // The folder's clean authority is the save proof, not the model's exit.
  // An intervening opening can fail without leaving an unsaved writer.
  if (authority.writerRunId || authority.dirty || !authority.snapshotId || !run ||
      !["succeeded", "failed", "timed_out", "interrupted"].includes(run.status)) {
    if (expired) await arm(db, job, `${programOutcome(job, "lost")} Folder save unconfirmed.`);
    return;
  }
  const target = await access.target(lease);
  if (!target?.runner || target.leaseId !== lease.id || target.environmentId !== job.environmentId ||
      target.remoteCwd !== authority.location.remoteCwd) return arm(db, job, programOutcome(job, "lost"));
  const assertBinding = async (tx: Db) => {
    const [valid] = await tx.select({ id: jobs.id }).from(jobs).innerJoin(environmentLeases, sameBox(job))
      .where(and(claimCondition(job), isNull(jobs.outcome), eq(environmentLeases.id, lease.id), eq(environmentLeases.status, "retained")))
      .for("share");
    if (!valid) throw new Error("Sandbox program handed off");
  };
  await assertBinding(db);
  const line = await guestProgram(target.runner, target.remoteCwd, job, "check");
  if (line === "running") {
    // At the boundary the wrapper can still be renaming the final output.
    // Never publish success or capture a growing result from a live wrapper.
    if (now.getTime() < job.deadline.getTime() + CHECK_MS) return;
    return arm(db, job, programOutcome(job, "timeout"));
  }
  if (line !== "lost") {
    await saveRemoteWorkspace({ db, workspace, runId: lease.heartbeatRunId, target, storage: access.storage,
      lease: toEnvironmentLease(lease), assertOwned: () => assertBinding(db), idleProgram: { id: job.id, assertBinding } });
  }
  await arm(db, job, programOutcome(job, line), line !== "lost");
}

/** Advance the saved deadline BEFORE I/O. A dead controller costs one check,
 * not the result. An old reply cannot publish under a replacement claim. */
export async function checkSandboxPrograms(db: Db, access: Access, now = new Date(), stopsOnly = false) {
  if (!await programCleanupNeeded(db)) return;
  const disabled = !programLimits();
  const eligible = and(disabled ? sql`(${disabledProgramAt()}) <= ${now.toISOString()}::timestamptz` : lte(jobs.checkAt, now),
    stopsOnly ? eq(jobs.outcome, "cancelled") : undefined);
  const due = await db.select().from(jobs).where(eligible).orderBy(asc(jobs.checkAt)).limit(64);
  // One capture at a time for a given folder, even across controllers. Only
  // the short claim transaction is serialized; no lock spans guest I/O.
  const byFolder = new Map<string, Program[]>();
  for (const job of due) {
    const group = byFolder.get(job.workspaceId) ?? [];
    group.push(job);
    byFolder.set(job.workspaceId, group);
  }
  const pending = byFolder.values();
  async function worker() {
    for (const group of pending) for (const listed of group) {
      const claim = randomUUID();
      const [job] = await db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`program-check:${listed.workspaceId}`},0))`);
        const [busy] = await tx.select({ id: jobs.id }).from(jobs).where(and(eq(jobs.companyId, listed.companyId),
          eq(jobs.workspaceId, listed.workspaceId), ne(jobs.id, listed.id), isNotNull(jobs.claim), gt(jobs.checkAt, now))).limit(1);
        if (busy && !disabled && listed.outcome !== "cancelled") return [];
        return tx.update(jobs).set({ claim, checkAt: new Date(Math.max(Date.now(), now.getTime()) + CHECK_MS) })
          .where(and(eq(jobs.companyId, listed.companyId), eq(jobs.id, listed.id), eligible)).returning();
      });
      if (!job) continue;
      const owned = { ...job, claim };
      try {
        await check(db, owned, access, now);
        await db.update(jobs).set({ claim: null }).where(claimCondition(owned));
      } catch {
        // An unsuccessful check leaves its expiring claim for the next server.
        // Never wait three hours for an unreachable provider or broken save.
        logger.warn({ programId: job.id }, "Sandbox program check or folder save unconfirmed");
        if (!disabled && (listed.claim || now.getTime() >= job.deadline.getTime() + 2 * CHECK_MS) && job.outcome === null) {
          const lease = await currentLease(db, job);
          if (lease?.status !== "active") await arm(db, owned, `${programOutcome(job, "lost")} Folder save unconfirmed.`);
        }
      }
    }
  }
  await Promise.all(Array.from({ length: Math.min(4, byFolder.size) }, worker));
}
