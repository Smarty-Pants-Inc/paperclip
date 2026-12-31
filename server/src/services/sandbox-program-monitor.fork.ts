import { randomUUID } from "node:crypto";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { agents, agentWakeupRequests, companies, environmentLeases, environments, executionWorkspaces, heartbeatRuns,
  issues, nativeRunFinalizations, projects, sandboxPrograms, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { and, eq, isNull, sql } from "drizzle-orm";
import { programDeadline } from "./sandbox-program-budget.fork.js";
import { notifyEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { CHECK_MS, guestProgram, programLimits, programName, PROGRAM_DISABLED, PROGRAM_LIMIT_MS, PROGRAM_SERVICE, type Program } from "./sandbox-program.fork.js";

export type ProgramBinding = { companyId: string; agentId: string; issueId: string; runId: string;
  workspaceRoot?: string; programLeaseId?: string | null; programRunner?: Pick<CommandManagedRuntimeRunner, "execute"> };

// Keep the receipt's nextCheckAt stable even on early completion. Old servers
// see an ordinary fallback timer after the full check/save grace period.
export function programMonitor(job: Program) {
  return { serviceName: `${PROGRAM_SERVICE}:${job.id}`,
    nextCheckAt: new Date(job.createdAt.getTime() + PROGRAM_LIMIT_MS + 10 * CHECK_MS).toISOString(),
    notes: job.outcome ?? `Waiting for ${job.name} until ${job.deadline.toISOString()}; if there is no result, the sandbox may have been stopped.` };
}

/** Called under the native tool receipt's current issue and run locks. Do not
 * dispatch a remote command in that transaction, or on replay of its receipt. */
export async function reserveProgram(tx: Db, binding: ProgramBinding, task: typeof issues.$inferSelect,
  request: { nextCheckAt: string; notes: string }, db: Db) {
  const limits = programLimits();
  const { companyId, issueId, runId, agentId } = binding;
  if (!limits || !binding.programRunner || !binding.programLeaseId || !binding.workspaceRoot || task.id !== issueId || task.companyId !== companyId ||
      task.workMode !== "standard" || task.executionRunId !== runId || task.assigneeAgentId !== agentId || task.assigneeUserId ||
      task.status !== "in_progress" || task.monitorWakeRequestedAt) throw new Error("Requires this task's active warm sandbox");
  const name = programName(request.notes);
  const requested = Date.parse(request.nextCheckAt);
  // An agent can be working simultaneously on different tasks.
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`sandbox-program:${companyId}:${agentId}`},0))`);
  const current = await tx.select().from(sandboxPrograms).where(and(eq(sandboxPrograms.companyId, companyId), eq(sandboxPrograms.agentId, agentId)));
  if (current.length >= limits.count || current.some(p => p.issueId === issueId && (p.name === name || p.outcome))) {
    throw new Error("Sandbox program limit reached or result pending");
  }
  if (task.monitorNextCheckAt && !current.some(p => p.issueId === issueId && ownsMonitor(task, p.id))) {
    throw new Error("This task already has a monitor");
  }
  const rows = await tx.select({ lease: environmentLeases, workspace: executionWorkspaces }).from(environmentLeases)
    .innerJoin(executionWorkspaces, and(eq(executionWorkspaces.id, environmentLeases.executionWorkspaceId), eq(executionWorkspaces.companyId, companyId)))
    .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.issueId, issueId), eq(environmentLeases.heartbeatRunId, runId),
      eq(environmentLeases.id, binding.programLeaseId), eq(environmentLeases.status, "active"), eq(environmentLeases.leasePolicy, "reuse_by_environment"),
      sql`${environmentLeases.metadata}->>'agentId' = ${agentId}`)).for("update", { of: environmentLeases });
  const row = rows[0];
  const l = row?.lease, m = l?.metadata;
  const authority = readRemoteWorkspaceAuthority(row?.workspace.metadata);
  if (rows.length !== 1 || !row || !l?.environmentId || !l.providerLeaseId || !l.provider || l.provider === "local" ||
      m?.driver !== "sandbox" || m.provider !== l.provider || m.sandboxProviderPlugin !== true || typeof m.pluginId !== "string" || !m.pluginId ||
      typeof m.warmSandboxIdleTimeoutMs !== "number" || m.warmSandboxIdleTimeoutMs <= 0 || m.sandboxStopAndRetain ||
      authority?.writerRunId !== runId || authority.location?.environmentId !== l.environmentId || authority.location.leaseId !== l.id || authority.location.providerLeaseId !== l.providerLeaseId ||
      authority.location.remoteCwd !== binding.workspaceRoot) throw new Error("Program needs a reusable warm sandbox with a task folder");
  const now = Date.now();
  if (!Number.isFinite(requested) || requested <= now) throw new Error("Program end must be in the future");
  // Unique scheduled instants on the same task, including simultaneous declarations.
  const createdAt = new Date(Math.max(now, ...current.map(p => p.createdAt.getTime() + 1)));
  const deadline = await programDeadline(tx, binding, current, createdAt.getTime(), requested);
  await notifyEnvironmentCleanup(tx, { companyId, runId });
  const [job] = await tx.insert(sandboxPrograms).values({ id: randomUUID(), companyId, issueId, runId, agentId,
    workspaceId: row.workspace.id, environmentId: l.environmentId, provider: l.provider, providerLeaseId: l.providerLeaseId,
    pluginId: m.pluginId, name, deadline, createdAt, checkAt: new Date(now + CHECK_MS) }).returning();
  const until = Math.max(deadline.getTime(), ...current.filter(p => p.issueId === issueId).map(p => p.deadline.getTime()));
  await tx.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ sandboxProgramUntil: until })}::jsonb` })
    .where(eq(environmentLeases.id, l.id));
  if (!await programTask(tx, job!)) throw new Error("Sandbox program not permitted on a stopped task");
  return { monitor: programMonitor(job!), deadline: deadline.toISOString(), startMs: createdAt.getTime(), launch: async () => {
    // The receipt committed before the RPC. A pause/stop in between revokes it.
    const [live] = await db.select({ id: sandboxPrograms.id }).from(sandboxPrograms)
      .innerJoin(environmentLeases, and(eq(environmentLeases.id, l.id), eq(environmentLeases.companyId, companyId),
        eq(environmentLeases.status, "active"), eq(environmentLeases.heartbeatRunId, runId), eq(environmentLeases.providerLeaseId, l.providerLeaseId!)))
      .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "running")))
      .where(and(eq(sandboxPrograms.companyId, companyId), eq(sandboxPrograms.id, job!.id), sql`${sandboxPrograms.outcome} is null`));
    if (!live || (await programTask(db, job!))?.executionRunId !== runId) throw new Error("Sandbox program cancelled");
    return guestProgram(binding.programRunner!, binding.workspaceRoot!, job!, "launch");
  } };
}

function boundProgramLease() {
  return and(eq(environmentLeases.companyId, sandboxPrograms.companyId), eq(environmentLeases.issueId, sandboxPrograms.issueId),
    eq(environmentLeases.executionWorkspaceId, sandboxPrograms.workspaceId), eq(environmentLeases.leasePolicy, "reuse_by_environment"),
    eq(environmentLeases.environmentId, sandboxPrograms.environmentId), eq(environmentLeases.provider, sandboxPrograms.provider),
    eq(environmentLeases.providerLeaseId, sandboxPrograms.providerLeaseId),
    sql`${environmentLeases.metadata}->>'pluginId' = ${sandboxPrograms.pluginId} and ${environmentLeases.metadata}->>'agentId' = ${sandboxPrograms.agentId}::text`);
}

export async function savedProgramBorrow(db: Db, lease: typeof environmentLeases.$inferSelect, crash: string) {
  if (!lease.heartbeatRunId || lease.metadata?.remoteExecutionTermination || lease.metadata?.pendingCleanupInFlight) return null;
  const [row] = await db.select({ job: sandboxPrograms, metadata: executionWorkspaces.metadata }).from(sandboxPrograms)
    .innerJoin(environmentLeases, boundProgramLease())
    .innerJoin(executionWorkspaces, and(eq(executionWorkspaces.companyId, lease.companyId), eq(executionWorkspaces.id, sandboxPrograms.workspaceId)))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, lease.companyId), eq(heartbeatRuns.id, lease.heartbeatRunId),
      eq(heartbeatRuns.agentId, sandboxPrograms.agentId), eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.status, "failed")))
    .where(and(eq(sandboxPrograms.companyId, lease.companyId), eq(environmentLeases.id, lease.id), eq(environmentLeases.status, "active"),
      eq(environmentLeases.heartbeatRunId, heartbeatRuns.id), isNull(sandboxPrograms.outcome),
      sql`${sandboxPrograms.deadline} > now() and ${heartbeatRuns.errorCode} is distinct from ${crash}
        and not coalesce(${heartbeatRuns.resultJson} ?| array['personStop','personStopHeld','pauseStop','treeHoldTurnStop','pauseTurnStop','cancellation','startupCancellation','nativeCancellation'], false)`)).limit(1);
  const saved = readRemoteWorkspaceAuthority(row?.metadata);
  return row && saved?.snapshotId && !saved.dirty && !saved.writerRunId && saved.location?.leaseId === lease.id &&
    saved.location.providerLeaseId === lease.providerLeaseId && await programTask(db, row.job) ? row.job : null;
}

// A capture refusal names no offending path. Ask all outstanding wrappers
// on this exact allocation to yield; a finished wrapper keeps its real exit.
export async function yieldProgramsToWriter(db: Db, input: {
  companyId: string; workspaceId: string; runId: string; leaseId: string; cwd: string;
  runner: Pick<CommandManagedRuntimeRunner, "execute">;
}) {
  const jobs = await db.select({ program: sandboxPrograms }).from(sandboxPrograms)
    .innerJoin(environmentLeases, boundProgramLease())
    .where(and(eq(sandboxPrograms.companyId, input.companyId), eq(sandboxPrograms.workspaceId, input.workspaceId),
      isNull(sandboxPrograms.outcome), eq(environmentLeases.id, input.leaseId), eq(environmentLeases.status, "active"),
      eq(environmentLeases.heartbeatRunId, input.runId)));
  if (!jobs.length) return false;
  // Preserve the ordinary delayed retries. native-run-finalizer counts
  // workspace failures separately from model attempts; only a refusal on
  // its third attempt would exhaust that budget. Never invent a retry clock.
  const [owner] = await db.select({ detail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, input.runId),
      eq(nativeRunFinalizations.issueId, jobs[0]!.program.issueId)));
  const previous = owner?.detail?.workspaceFinalizeAttempt;
  if (typeof previous !== "number" || previous < 2) return false;
  await Promise.all(jobs.map(({ program }) => guestProgram(input.runner, input.cwd, program, "yield")));
  return true;
}

export async function programTask(db: Pick<Db, "select">, job: Program) {
  const [row] = await db.select({ task: issues, company: companies.status, stopped: companies.stoppedAt,
    agent: agents.status, environment: environments.status, paused: projects.pausedAt })
    .from(issues).innerJoin(companies, eq(companies.id, issues.companyId))
    .leftJoin(agents, and(eq(agents.id, job.agentId), eq(agents.companyId, job.companyId)))
    .leftJoin(environments, eq(environments.id, job.environmentId))
    .leftJoin(projects, and(eq(projects.id, issues.projectId), eq(projects.companyId, job.companyId)))
    .where(and(eq(issues.companyId, job.companyId), eq(issues.id, job.issueId),
      // A press during handoff can survive only as a receipt or a held
      // mark. Check both the launching turn and the new holder, including
      // during the gap before the new lease row appears.
      sql`not exists (select 1 from heartbeat_runs r where r.company_id = ${job.companyId} and r.agent_id = ${job.agentId}
        and (r.id = ${job.runId} or r.id = ${issues.executionRunId} or r.id in (
          select l.heartbeat_run_id from environment_leases l where l.company_id = ${job.companyId}
            and l.issue_id = ${job.issueId} and l.environment_id = ${job.environmentId} and l.execution_workspace_id = ${job.workspaceId}
            and l.provider = ${job.provider} and l.provider_lease_id = ${job.providerLeaseId} and l.status in ('active','retained')))
        and (r.result_json ?| array['personStop','personStopHeld','cancelledByUserId','pauseStop','pauseTurnStop','treeHoldTurnStop']
          or exists (select 1 from person_stop_receipts s where s.run_id = r.id)))`,
      sql`not exists (select 1 from issue_tree_hold_members m join issue_tree_holds h on h.id = m.hold_id
        where m.issue_id = ${job.issueId} and m.company_id = ${job.companyId} and h.company_id = m.company_id
          and h.status = 'active' and h.mode in ('pause','cancel'))`));
  if (!row || row.company !== "active" || row.stopped && row.stopped >= job.createdAt || row.paused || !row.agent ||
      ["paused", "terminated"].includes(row.agent) || row.environment !== "active" || ["done", "cancelled"].includes(row.task.status) ||
      row.task.assigneeAgentId !== job.agentId || row.task.assigneeUserId || row.task.hiddenAt) return null;
  return row.task;
}

export function ownsMonitor(task: { executionPolicy: Record<string, unknown> | null }, id: string) {
  const monitor = task.executionPolicy?.monitor as { serviceName?: unknown } | undefined;
  return monitor?.serviceName === `${PROGRAM_SERVICE}:${id}`;
}

export function monitorProgramId(service: unknown) {
  // A delayed internal fallback is not an ordinary timer during disable.
  return typeof service === "string" ? /^still-running:([a-f0-9-]{36})$/.exec(service)?.[1] : undefined;
}

export async function programDelivery(db: Pick<Db, "select">, companyId: string, issueId: string, agentId: string,
  id: string, key: string, notes: unknown) {
  if (!programLimits() && !(typeof notes === "string" && notes.endsWith(PROGRAM_DISABLED))) return "blocked";
  const [job] = await db.select().from(sandboxPrograms).where(and(eq(sandboxPrograms.companyId, companyId),
    eq(sandboxPrograms.issueId, issueId), eq(sandboxPrograms.agentId, agentId), sql`${sandboxPrograms.id}::text = ${id}`)).for("share");
  if (!job?.outcome || job.outcome === "cancelled" || job.outcome !== notes ||
    key !== `issue-monitor:${issueId}:${programMonitor(job).nextCheckAt}` || !await programTask(db, job)) return "blocked";
  const [receipt] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.reason, "issue_monitor_due"),
    eq(agentWakeupRequests.idempotencyKey, key), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    sql`${agentWakeupRequests.status} <> 'skipped'`)).limit(1);
  return receipt ? "delivered" : "ready";
}

// This expression is used for both the scheduled scan and its next deadline.
// A pending program isn't a timer wake; a saved one is immediately due. Keep
// the original monitor instant as the queue key and native continuation proof.
export function programMonitorAt() {
  if (!programLimits()) return sql`case when ${issues.executionPolicy}#>>'{monitor,serviceName}' ~ '^still-running:[a-f0-9-]{36}$'
    then case when ${issues.monitorNotes} like ${`%${PROGRAM_DISABLED}`} then to_timestamp(0) end else ${issues.monitorNextCheckAt} end`;
  return sql`case when ${issues.executionPolicy}#>>'{monitor,serviceName}' ~ '^still-running:[a-f0-9-]{36}$'
    then (select p.created_at from sandbox_programs p
      where p.company_id = ${issues.companyId} and p.issue_id = ${issues.id} and p.agent_id = ${issues.assigneeAgentId}
      and p.outcome is not null and p.outcome <> 'cancelled' and p.outcome = ${issues.monitorNotes}
      and 'still-running:' || p.id::text = ${issues.executionPolicy}#>>'{monitor,serviceName}')
    else ${issues.monitorNextCheckAt} end`;
}
