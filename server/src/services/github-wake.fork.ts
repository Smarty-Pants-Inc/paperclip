import { randomUUID } from "node:crypto";
import {
  type Db, agents, agentWakeupRequests, companies, heartbeatRuns, issues, issueTreeHolds, projects,
} from "@paperclipai/db";
import { and, eq, gt, inArray, isNull, sql } from "drizzle-orm";
import { evaluateAgentInvokability } from "./agent-invokability.js";
import { readAgentReportingChain } from "../lib/agent-reporting-chain.js";
import { unprocessable } from "../errors.js";
import { registerDeadlineWork } from "./deadline-work.js";
import { timerLeadership } from "./scheduled-work.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { advanceIssueMonitors } from "./issue-monitor-wake-when.fork.js";
import { taskAndAbove } from "./task-ancestors.fork.js";
import type { IssueExecutionMonitorState } from "@paperclipai/shared";
import { eligibleDeferredMonitorCondition } from "./heartbeat/issue-monitor-deferral.js";
import { eventLine, lookAtGitHub, type GitHubWait } from "./github-wake-reader.fork.js";
import { parseGitHubWatch } from "./github-wake-name.fork.js";
import { eligibleIssueMonitorWait } from "./issue-monitors.js";
import { resolveCoreTrustPreset } from "./trust-preset-resolver.js";

const interval = 120_000;
const nextSlot = (now: number) => (Math.floor(now / interval) + 1) * interval;
type Issue = typeof issues.$inferSelect;
type WatchState = NonNullable<IssueExecutionMonitorState["github"]>;

function watches(issue: Issue, names: string[]): GitHubWait[] {
  return names.flatMap(name => {
    const watch = parseGitHubWatch(name);
    return watch ? [{ issue, watch }] : [];
  });
}

// Called after authorization and receipt replay, while the target is locked.
// Use the pool, not the mutation transaction, for credential work. A slow
// installation lookup may outlive the deadline but cannot use a released tx.
export async function bookGitHubWatches(db: Db, issue: Issue, names: string[], trusted: boolean) {
  const waits = watches(issue, names);
  if (waits.length !== names.length) throw unprocessable("Use repo#number or repo@<40-hex commit>:check name, optionally prefixed by owner/.");
  const notices: string[] = [], pending: string[] = [], unreadable: string[] = [];
  const bookedAt = Date.now();
  const state: WatchState = { booking: randomUUID(), agentId: issue.assigneeAgentId!, responsibleUserId: issue.responsibleUserId,
    bookedAt, nextPollAt: nextSlot(bookedAt), seen: [] };
  if (!waits.length) return { notices, names: [], state: null };
  const signal = AbortSignal.timeout(4_500);
  const answers = trusted ? await Promise.race([
    lookAtGitHub(db, waits, bookedAt, signal),
    new Promise<null>(resolve => signal.addEventListener("abort", () => resolve(null), { once: true })),
  ]) : null;
  for (const wait of waits) {
    const { name } = wait.watch;
    const observation = answers?.get(wait);
    const line = observation && eventLine(wait.watch, observation, false);
    if (line) { notices.push(line); continue; }
    if (!trusted || observation?.kind === "unreadable") {
      unreadable.push(name);
      continue;
    }
    if (observation?.kind === "running") state.seen.push(name);
    if (observation?.kind === "retry") state.nextPollAt = Math.max(state.nextPollAt, observation.after ?? 0);
    pending.push(name);
  }
  if (unreadable.length) notices.push(`Cannot read ${unreadable.join(", ")}; only the date counts for these references.`);
  // When all remaining names are unavailable keep the original date-only
  // receipt, but never arm a reader for those names.
  return { notices, names: pending.length ? pending : unreadable, state: pending.length ? state : null };
}

export function attachGitHubWatches(issue: Issue, patch: Partial<typeof issues.$inferInsert>, state: WatchState | null) {
  if (!state) return;
  const execution = patch.executionState ?? issue.executionState;
  patch.executionState = { ...execution, monitor: { ...execution?.monitor as object, github: state } };
}

const watchState = sql`${issues.executionState}->'monitor'->'github'`;
function eligible(now: Date) {
  return and(
    eq(companies.status, "active"), inArray(issues.status, ["in_progress", "in_review"]),
    isNull(issues.hiddenAt), isNull(issues.assigneeUserId), isNull(issues.monitorWakeRequestedAt),
    gt(issues.monitorNextCheckAt, now), eligibleDeferredMonitorCondition(now),
    isNull(projects.pausedAt),
    sql`${issues.executionPolicy} #>> '{monitor,wakeBooking,event}' is null`,
    sql`${issues.executionPolicy} #>> '{monitor,wakeBooking,agentId}' = ${issues.assigneeAgentId}::text`,
    sql`${watchState}->>'agentId' = ${issues.assigneeAgentId}::text`,
    sql`${watchState}->>'responsibleUserId' is not distinct from ${issues.responsibleUserId}`,
    sql`not exists (select 1 from ${issueTreeHolds} h where h.company_id = ${issues.companyId}
      and h.mode = 'pause' and h.status = 'active' and h.root_issue_id in ${taskAndAbove(sql`${issues.id}`)})`,
    sql`not exists (select 1 from issue_recovery_actions r where r.source_issue_id = ${issues.id}
      and r.status in ('active','escalated') and r.owner_type = 'board')`,
    sql`not exists (select 1 from ${heartbeatRuns} r where r.company_id = ${issues.companyId}
      and (r.native_issue_id = ${issues.id} or r.id in (${issues.executionRunId}, ${issues.checkoutRunId}))
      and r.status in ('queued','running','scheduled_retry'))`,
    sql`not exists (select 1 from ${agentWakeupRequests} w where w.company_id = ${issues.companyId}
      and w.agent_id = ${issues.assigneeAgentId} and w.status in ('queued','claimed','deferred_issue_execution')
      and coalesce(w.payload->>'issueId',w.payload->>'taskId') = ${issues.id}::text)`,
  );
}

function candidates(tx: Pick<Db, "select">, now: Date, condition: ReturnType<typeof sql>) {
  return tx.select({
    issue: issues,
    agent: { id: agents.id, companyId: agents.companyId, name: agents.name, reportsTo: agents.reportsTo,
      status: agents.status, permissions: agents.permissions },
    project: { companyId: projects.companyId, executionWorkspacePolicy: projects.executionWorkspacePolicy },
  }).from(issues).innerJoin(companies, eq(companies.id, issues.companyId))
    .innerJoin(agents, and(eq(agents.id, issues.assigneeAgentId), eq(agents.companyId, issues.companyId)))
    .leftJoin(projects, and(eq(projects.id, issues.projectId), eq(projects.companyId, issues.companyId)))
    .where(and(eligible(now), condition)).for("update", { of: issues, skipLocked: true });
}

type Candidate = Awaited<ReturnType<typeof candidates>>[number];
async function canStart(db: Pick<Db, "execute">, { issue, agent, project }: Candidate, now: Date) {
  return eligibleIssueMonitorWait(issue, agent.id, now)
    && resolveCoreTrustPreset({ companyId: issue.companyId, issue, agent, project }).kind === "standard"
    && evaluateAgentInvokability(agent, agent.reportsTo ? await readAgentReportingChain(db, agent) : []).invokable;
}

// Short, cluster-wide claim. Commit it BEFORE touching the network. A crash
// loses at most one look; the next slot and the original date are durable.
async function claim(db: Db, now: Date) {
  return db.transaction(async tx => {
    const [lock] = await tx.execute<{ held: boolean }>(sql`select pg_try_advisory_xact_lock(hashtext('github-monitor-look')) as held`);
    if (!lock?.held) return [];
    const rows = await candidates(tx, now, sql`${watchState}->'nextPollAt' <= to_jsonb(${now.getTime()}::bigint)`);
    const selected = [];
    for (const row of rows) {
      if (!await canStart(tx, row, now)) continue;
      const state = (row.issue.executionState?.monitor as { github: WatchState }).github;
      const names = (row.issue.executionPolicy?.monitor as { wakeWhen: string[] }).wakeWhen;
      const waits = watches(row.issue, names);
      if (waits.length) selected.push({ issue: row.issue, state, waits });
    }
    if (selected.length) await tx.update(issues).set({
      executionState: sql`jsonb_set(${issues.executionState}, '{monitor,github,nextPollAt}', to_jsonb(${nextSlot(now.getTime())}::bigint))`,
    }).where(inArray(issues.id, selected.map(row => row.issue.id)));
    return selected;
  });
}

export async function pollGitHubWatches(db: Db, now = new Date(), signal = AbortSignal.timeout(90_000)) {
  const rows = await claim(db, now);
  if (!rows.length || signal.aborted) return;
  const answers = await lookAtGitHub(db, rows.flatMap(row => row.waits), now.getTime(), signal);
  for (const { issue, state, waits } of rows) {
    if (signal.aborted) break;
    let event: { name: string; message: string } | undefined;
    const seen = new Set(state.seen);
    let next = nextSlot(now.getTime());
    for (const wait of waits) {
      const result = answers.get(wait);
      if (!result) continue;
      if (result.kind === "retry") next = Math.max(next, result.after ?? 0);
      if (result.kind === "running") seen.add(wait.watch.name);
      const message = eventLine(wait.watch, result, !seen.has(wait.watch.name) && now.getTime() - state.bookedAt >= 30 * 60_000);
      if (message) { event = { name: wait.watch.name, message }; break; }
    }
    if (!event && seen.size === state.seen.length && next === nextSlot(now.getTime())) continue;
    await db.transaction(async tx => {
      // Neither a canceled/replaced timer nor an older server's delayed
      // response can consume the new booking. Recheck holds after the HTTP call.
      const [current] = await candidates(tx, now, sql`${issues.id} = ${issue.id}
        and ${watchState}->>'booking' = ${state.booking}
        and ${watchState}->'nextPollAt' = to_jsonb(${nextSlot(now.getTime())}::bigint)
        and ${issues.executionPolicy}->'monitor' = ${JSON.stringify(issue.executionPolicy?.monitor)}::jsonb`);
      if (!current || !await canStart(tx, current, now)) return;
      if (!event) {
        await tx.update(issues).set({
          executionState: sql`jsonb_set(${issues.executionState}, '{monitor,github}',
            ${JSON.stringify({ ...state, nextPollAt: next, seen: [...seen] })}::jsonb)`,
        }).where(eq(issues.id, issue.id));
        return;
      }
      // The same short name may belong to different logins or even owners.
      // Only this locked, authorized booking may consume this answer.
      await advanceIssueMonitors(tx, {
        companyId: issue.companyId, waitingIssueId: issue.id, names: [event.name], message: event.message,
      });
    });
  }
}

export function registerGitHubWatches(
  db: Db, coordinator: Parameters<typeof registerDeadlineWork>[0], canRun: () => boolean, shutdown: AbortSignal,
) {
  return registerDeadlineWork(coordinator, DELIVERY_QUEUES.githubMonitors, {
    // Follow the agent timer leader. The transactional claim still fences overlapping elections.
    canRun: () => !shutdown.aborted && canRun() && timerLeadership() === "leader",
    retryMs: interval,
    run: signal => pollGitHubWatches(db, new Date(), AbortSignal.any([signal, shutdown, AbortSignal.timeout(90_000)])),
    next: async () => nextSlot(Date.now()),
  });
}
