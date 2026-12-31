import { randomUUID } from "node:crypto";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { agents, agentWakeupRequests, companies, environmentLeases, environments, executionWorkspaces, heartbeatRuns,
  issues, nativeRunFinalizations, projects, sandboxPrograms, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { and, eq, isNotNull, isNull, sql } from "drizzle-orm";
import { logActivityAfterCommit } from "./activity-log.js";
import { notifyDeliveryWork, DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { prepareIssueMonitorUpdate, setTaskMonitorSchema } from "./issue-monitors.js";
import { EXIT_UNCONFIRMED, settleProgram } from "./sandbox-program-stop.fork.js";
import { programDeadline, exceedsTrialHours } from "./sandbox-program-budget.fork.js";
import { notifyEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { CHECK_MS, guestProgram, programEnvironments, programLimits, programName, PROGRAM_DISABLED, PROGRAM_TAKEN, PROGRAM_LIMIT_MS, PROGRAM_SERVICE, ProgramRefusal, type Program } from "./sandbox-program.fork.js";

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
      task.status !== "in_progress" || task.monitorWakeRequestedAt) throw new ProgramRefusal("A background test requires this task's active warm sandbox");
  const name = programName(request.notes);
  const requested = Date.parse(request.nextCheckAt);
  // One short lock covers both limits across tasks, agents and servers.
  // Take it before the reads; it ends with the receipt, before provider I/O.
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`sandbox-program:${companyId}`},0))`);
  const current = await tx.select().from(sandboxPrograms).where(and(eq(sandboxPrograms.companyId, companyId),
    eq(sandboxPrograms.agentId, agentId), isNotNull(sandboxPrograms.checkAt)));
  if (current.length >= limits.count || current.some(p => p.issueId === issueId && (p.name === name || p.outcome))) {
    throw new ProgramRefusal("The program limit was reached or a result is pending");
  }
  if (task.monitorNextCheckAt && !current.some(p => p.issueId === issueId && ownsMonitor(task, p.id))) {
    throw new ProgramRefusal("This task already has a monitor");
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
      authority.location.remoteCwd !== binding.workspaceRoot) throw new ProgramRefusal("A background test needs a reusable warm sandbox with a task folder");
  if (!programEnvironments().has(l.environmentId)) throw new ProgramRefusal("Background programs are not available in this environment");
  const [held] = await tx.select({ now: sql<string>`floor(extract(epoch from clock_timestamp()) * 1000)`,
    total: sql<number>`count(distinct (${sandboxPrograms.provider}, ${sandboxPrograms.pluginId}, ${sandboxPrograms.providerLeaseId}))::int`,
    same: sql<boolean>`bool_or(${sandboxPrograms.provider} = ${l.provider} and ${sandboxPrograms.pluginId} = ${m.pluginId}
      and ${sandboxPrograms.providerLeaseId} = ${l.providerLeaseId})` }).from(sandboxPrograms)
    .where(and(eq(sandboxPrograms.companyId, companyId), isNull(sandboxPrograms.outcome),
      sql`${sandboxPrograms.deadline} + interval '10 minutes' > clock_timestamp()`));
  const now = Number(held?.now);
  if (!Number.isSafeInteger(now) || now < (limits.since ?? 0) || now >= (limits.until ?? Infinity)) {
    throw new ProgramRefusal("Background programs are not available");
  }
  if (!held?.same && (held?.total ?? 0) >= limits.company) {
    throw new ProgramRefusal("The company is at its limit for held computers", "run it in your turn, or try again later");
  }
  if (!Number.isFinite(requested) || requested <= now) throw new ProgramRefusal("The program deadline must be in the future");
  // Unique scheduled instants on the same task, including simultaneous declarations.
  const createdAt = new Date(Math.max(now, ...current.map(p => p.createdAt.getTime() + 1)));
  const deadline = await programDeadline(tx, binding, current, createdAt.getTime(), requested);
  if (limits.hours !== undefined && await exceedsTrialHours(tx, companyId, limits.since!, now, limits.hours,
    { provider: l.provider, pluginId: m.pluginId, providerLeaseId: l.providerLeaseId, deadline })) {
    throw new ProgramRefusal("Background programs are not available within the remaining computer hours");
  }
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.sandboxProgramStops, companyId);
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
    const reply = await guestProgram(binding.programRunner!, binding.workspaceRoot!, job!, "launch");
    if (reply === "refused" || reply === "no wall") await undoRefusedLaunch(db, job!, l.id);
    return reply;
  } };
}

/** Only an explicit refusal before the script runs can release the reservation. A lost
 * reply leaves its monitor intact. Keep the receipt so replay cannot fork. */
async function undoRefusedLaunch(db: Db, job: Program, leaseId: string) {
  await db.transaction(async tx => {
    const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, job.companyId), eq(issues.id, job.issueId))).for("update");
    if (!task) return;
    const [removed] = await tx.update(sandboxPrograms).set({ ...settleProgram, outcome: "refused" }).where(and(eq(sandboxPrograms.companyId, job.companyId),
      eq(sandboxPrograms.id, job.id), isNull(sandboxPrograms.outcome))).returning();
    if (!removed) return;
    const remaining = await tx.select({ program: sandboxPrograms }).from(sandboxPrograms)
      .innerJoin(environmentLeases, boundProgramLease()).where(and(eq(environmentLeases.id, leaseId),
        eq(sandboxPrograms.companyId, job.companyId), isNull(sandboxPrograms.outcome)));
    const until = Math.max(0, ...remaining.map(r => r.program.deadline.getTime()));
    await notifyEnvironmentCleanup(tx, { companyId: job.companyId, runId: job.runId });
    await tx.update(environmentLeases).set({ metadata: until
      ? sql`${environmentLeases.metadata} || ${JSON.stringify({ sandboxProgramUntil: until })}::jsonb`
      : sql`${environmentLeases.metadata} - 'sandboxProgramUntil'` }).where(and(eq(environmentLeases.companyId, job.companyId),
        eq(environmentLeases.id, leaseId), eq(environmentLeases.heartbeatRunId, job.runId), eq(environmentLeases.status, "active")));
    if (ownsMonitor(task, job.id)) {
      const prior = remaining[0]?.program;
      const monitor = prior ? setTaskMonitorSchema.parse({ idempotencyKey: prior.id, monitor: programMonitor(prior) }).monitor : null;
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
      await tx.update(issues).set(prepareIssueMonitorUpdate(task, monitor, { type: "agent", agentId: job.agentId }, prior?.createdAt))
        .where(eq(issues.id, job.issueId));
    }
    await logActivityAfterCommit(tx, { companyId: job.companyId, actorType: "system", actorId: "sandbox-programs", runId: job.runId,
      action: "issue.sandbox_program_ended", entityType: "issue", entityId: job.issueId,
      details: { serviceName: programMonitor(job).serviceName, startRefused: true } });
  });
}

function boundProgramLease(scope: "task" | "folder" = "task") {
  return and(eq(environmentLeases.companyId, sandboxPrograms.companyId),
    scope === "task" ? eq(environmentLeases.issueId, sandboxPrograms.issueId) : undefined,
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
  // A second task of this agent may now own the very same folder. Its
  // finalizer and its waiting messages decide when the writer takes priority.
  // A takeover notice is not evidence the previous writer has exited.
  const jobs = await db.select({ program: sandboxPrograms, writer: environmentLeases.issueId }).from(sandboxPrograms)
    .innerJoin(environmentLeases, boundProgramLease("folder"))
    .where(and(eq(sandboxPrograms.companyId, input.companyId), eq(sandboxPrograms.workspaceId, input.workspaceId),
      sql`(${sandboxPrograms.outcome} is null or ${sandboxPrograms.outcome} = ${EXIT_UNCONFIRMED} or ${sandboxPrograms.outcome} = 'Your program ' || ${sandboxPrograms.name} || ' ' || ${PROGRAM_TAKEN})
        and ${sandboxPrograms.deadline} + interval '1 minute' > now()`,
      eq(environmentLeases.id, input.leaseId), eq(environmentLeases.status, "active"),
      eq(environmentLeases.heartbeatRunId, input.runId)));
  const writer = jobs[0]?.writer;
  if (!writer) return false;
  // Read the finalizer's durable workspace failures, not model attempts.
  // Allow one ordinary retry unless a person's message is already waiting.
  // The wake belongs to dispatch; observing it never consumes or edits it.
  const [owner] = await db.select({ detail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, input.runId),
      eq(nativeRunFinalizations.issueId, writer)));
  const previous = owner?.detail?.workspaceFinalizeAttempt;
  if (typeof previous !== "number" || previous < 1) {
    const w = agentWakeupRequests;
    const [waiting] = await db.select({ id: w.id }).from(w).innerJoin(companies, eq(companies.id, w.companyId))
      .where(and(eq(w.companyId, input.companyId), eq(w.requestedByActorType, "user"),
        sql`${w.payload}->>'issueId' = ${writer}`,
        sql`not (${w.requestedByActorId} = any(${companies.serviceAccountUserIds}))`,
        sql`(${w.reason} in ('issue_commented','issue_reopened_via_comment') or ${w.payload}->>'commentId' is not null
          or ${w.payload}#>>'{_paperclipWakeContext,wakeCommentIds,0}' is not null)`,
        sql`(${w.status} in ('deferred_issue_execution','queued','claimed') or (${w.status} = 'coalesced' and exists (
          select 1 from heartbeat_runs r where r.company_id = ${w.companyId} and r.id = ${w.runId} and r.status in ('queued','scheduled_retry'))))`))
      .limit(1);
    if (!waiting) return false;
  }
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
  if (!job?.checkAt || !job.outcome?.startsWith("Your program ") || job.outcome !== notes ||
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
  const paused = sql`when ${issues.executionPolicy}#>>'{monitor,serviceName}' = 'still-running:paused' and (
    exists (select 1 from agents a where a.company_id = "issues".company_id and a.id = "issues".assignee_agent_id and a.status = 'paused')
    or exists (select 1 from issue_tree_hold_members m join issue_tree_holds h on h.id = m.hold_id and h.company_id = m.company_id
      where m.company_id = "issues".company_id and m.issue_id = "issues".id and h.status = 'active' and h.mode in ('pause','cancel'))
    or exists (select 1 from projects p where p.company_id = "issues".company_id and p.id = "issues".project_id and p.paused_at is not null)
  ) then null`;
  if (!programLimits()) return sql`case ${paused} when ${issues.executionPolicy}#>>'{monitor,serviceName}' ~ '^still-running:[a-f0-9-]{36}$'
    then case when ${issues.monitorNotes} like ${`%${PROGRAM_DISABLED}`} then to_timestamp(0) end else ${issues.monitorNextCheckAt} end`;
  return sql`case ${paused} when ${issues.executionPolicy}#>>'{monitor,serviceName}' ~ '^still-running:[a-f0-9-]{36}$'
    then (select p.created_at from sandbox_programs p
      where p.company_id = ${issues.companyId} and p.issue_id = ${issues.id} and p.agent_id = ${issues.assigneeAgentId}
      and p.check_at is not null and p.outcome like 'Your program %' and p.outcome = ${issues.monitorNotes}
      and 'still-running:' || p.id::text = ${issues.executionPolicy}#>>'{monitor,serviceName}')
    else ${issues.monitorNextCheckAt} end`;
}
