import { randomUUID } from "node:crypto";
import {
  type Db, agents, agentWakeupRequests, companies, heartbeatRuns, issues, issueTreeHolds, projects,
} from "@paperclipai/db";
import { and, eq, gt, inArray, isNull, sql } from "drizzle-orm";
import { evaluateAgentInvokability } from "./agent-invokability.js";
import { readAgentReportingChain } from "../lib/agent-reporting-chain.js";
import { unprocessable } from "../errors.js";
import { logger } from "../middleware/logger.js";
import { registerDeadlineWork } from "./deadline-work.js";
import { timerLeadership } from "./scheduled-work.js";
import { DELIVERY_QUEUES, PULL_CLOSED } from "./delivery-work-notifications.js";
import { advanceIssueMonitors } from "./issue-monitor-wake-when.fork.js";
import { taskAndAbove } from "./task-ancestors.fork.js";
import type { IssueExecutionMonitorState } from "@paperclipai/shared";
import { eligibleDeferredMonitorCondition } from "./heartbeat/issue-monitor-deferral.js";
import { eventLine, lookAtGitHub, pruneGitHubChecks, type GitHubWait, type Observation } from "./github-wake-reader.fork.js";
import { parseGitHubWatch } from "./github-wake-name.fork.js";
import { eligibleIssueMonitorWait } from "./issue-monitors.js";
import { resolveCoreTrustPreset } from "./trust-preset-resolver.js";

const interval = 120_000;
const nextSlot = (now: number) => (Math.floor(now / interval) + 1) * interval;
type Issue = typeof issues.$inferSelect;
type WatchState = NonNullable<IssueExecutionMonitorState["github"]>;

function watches(issue: Issue, names: string[], booking: string): GitHubWait[] {
  return names.flatMap(name => {
    const watch = parseGitHubWatch(name);
    return watch ? [{ issue, watch, booking }] : [];
  });
}

// Reserve before acquiring a mutation connection. Each immediate look holds
// that connection and borrows from the pool for the login. On small pools
// leave room for unrelated work too. Never queue a booking behind a look.
const bookingLooks = new Map<string, AbortController>();
export function reserveBookingLook(db: Db, agentId: string, names?: string[]) {
  if (!names?.some(parseGitHubWatch)) return;
  // Mutations by the same agent also serialize on its row. Let a competing
  // booking through instead of holding that lock through a network delay.
  const earlier = bookingLooks.get(agentId);
  if (earlier) {
    earlier.abort();
    return;
  }
  const capacity = Math.min(10, Math.floor((db.$client.options.max - 1) / 2));
  if (bookingLooks.size >= capacity) return;
  const controller = new AbortController();
  bookingLooks.set(agentId, controller);
  return { signal: controller.signal, release: () => { bookingLooks.delete(agentId); } };
}

// Called after authorization and receipt replay, while the target is locked.
// Use the pool, not the mutation transaction, for credential work. A slow
// installation lookup may outlive the deadline but cannot use a released tx.
export async function bookGitHubWatches(db: Db, issue: Issue, names: string[], trusted: boolean, look?: AbortSignal) {
  const booking = randomUUID();
  const waits = watches(issue, names, booking);
  if (waits.length !== names.length) throw unprocessable("Use repo#number or repo@<40-hex commit>:check name, optionally prefixed by owner/.");
  const notices: string[] = [], pending: string[] = [], unreadable: string[] = [];
  const bookedAt = Date.now();
  const state: WatchState = { booking, agentId: issue.assigneeAgentId!, responsibleUserId: issue.responsibleUserId,
    bookedAt, nextPollAt: nextSlot(bookedAt), seen: [] };
  if (!waits.length) return { notices, names: [], state: null };
  const answers = new Map<GitHubWait, Observation>();
  if (trusted && look && !look.aborted) {
    const signal = AbortSignal.any([look, AbortSignal.timeout(4_500)]);
    await Promise.race([
      lookAtGitHub(db, waits, bookedAt, signal, async (wait, result) => {
        if (!signal.aborted) answers.set(wait, result);
      }),
      new Promise<void>(resolve => signal.addEventListener("abort", () => resolve(), { once: true })),
    ]);
  }
  for (const wait of waits) {
    const { name } = wait.watch;
    const observation = answers.get(wait);
    const line = observation && eventLine(wait, observation);
    if (line) { notices.push(line); continue; }
    if (!trusted || observation?.kind === "unreadable") {
      unreadable.push(name);
      continue;
    }
    if (observation?.kind === "running") state.seen.push(name);
    if (observation?.kind === "retry" && observation.after) (state.retryAt ??= {})[name] = observation.after;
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
async function claim(db: Db, now: Date, notified: boolean) {
  return db.transaction(async tx => {
    // A concurrent sweep may already have selected its rows before the
    // delivery committed. Queue behind its short claim, never its network I/O.
    if (notified) await tx.execute(sql`select pg_advisory_xact_lock(hashtext('github-monitor-look'))`);
    else {
      const [lock] = await tx.execute<{ held: boolean }>(sql`select pg_try_advisory_xact_lock(hashtext('github-monitor-look')) as held`);
      if (!lock?.held) return null;
    }
    const rows = await candidates(tx, now, sql`${watchState}->'nextPollAt' <= to_jsonb(${now.getTime()}::bigint)`);
    const selected = [];
    for (const row of rows) {
      if (!await canStart(tx, row, now)) continue;
      const state = (row.issue.executionState?.monitor as { github: WatchState }).github;
      const names = (row.issue.executionPolicy?.monitor as { wakeWhen: string[] }).wakeWhen;
      const waits = watches(row.issue, names, state.booking);
      for (const wait of waits) {
        wait.seen = state.seen.includes(wait.watch.name);
        wait.missingTooLong = !wait.seen && now.getTime() - state.bookedAt >= 30 * 60_000;
      }
      if (waits.length) selected.push({ issue: row.issue, state, waits });
    }
    if (!selected.length) return selected;
    // Keep the common path batched. If a row refuses even the claim,
    // roll back just that statement and isolate the rows under the same lock.
    const reserve = (ids: string[]) => tx.transaction(async savepoint => savepoint.update(issues).set({
      executionState: sql`jsonb_set(${issues.executionState}, '{monitor,github,nextPollAt}', to_jsonb(${nextSlot(now.getTime())}::bigint))`,
    }).where(inArray(issues.id, ids)));
    try {
      await reserve(selected.map(row => row.issue.id));
      return selected;
    } catch {
      const claimed = [];
      for (const row of selected) {
        try {
          await reserve([row.issue.id]);
          claimed.push(row);
        } catch {
          logger.warn({ issueId: row.issue.id }, "Could not claim a GitHub monitor; will retry next look");
        }
      }
      return claimed;
    }
  });
}

export async function pollGitHubWatches(db: Db, now = new Date(), signal = AbortSignal.timeout(90_000), notified = false) {
  const rows = await claim(db, now, notified);
  if (!rows) return;
  const active = new Set(rows.map(row => row.state.booking));
  // An early look is only a subset. Keep the other bookings' validators.
  if (!notified) pruneGitHubChecks(db, active);
  if (!rows.length || signal.aborted) return;

  const slot = nextSlot(now.getTime());
  const byIssue = new Map(rows.map(row => [row.issue.id, row]));
  const waits = rows.flatMap(({ waits, state }) => waits.filter(w => (state.retryAt?.[w.watch.name] ?? 0) <= now.getTime()));
  const priority = (w: GitHubWait) => byIssue.get(w.issue.id)!.state.deferredSince?.[w.watch.name] ?? Number.MAX_SAFE_INTEGER;
  waits.sort((a, b) => priority(a) - priority(b));

  type Row = (typeof rows)[number];
  async function save({ issue, state }: Row, event?: { name: string; message: string; checkEnded: boolean }) {
    return db.transaction(async tx => {
      // Neither a canceled/replaced timer nor an older server's delayed
      // response can consume the new booking. Recheck holds after the HTTP call.
      const [current] = await candidates(tx, now, sql`${issues.id} = ${issue.id}
        and ${watchState}->>'booking' = ${state.booking}
        and ${watchState}->'nextPollAt' = to_jsonb(${slot}::bigint)
        and ${issues.executionPolicy}->'monitor' = ${JSON.stringify(issue.executionPolicy?.monitor)}::jsonb`);
      if (!current || !await canStart(tx, current, now)) return false;
      if (!event) {
        await tx.update(issues).set({
          executionState: sql`jsonb_set(${issues.executionState}, '{monitor,github}',
            ${JSON.stringify({ ...state, nextPollAt: slot })}::jsonb)`,
        }).where(eq(issues.id, issue.id));
        return;
      }
      return (await advanceIssueMonitors(tx, {
        companyId: issue.companyId, waitingIssueId: issue.id, names: [event.name], message: event.message,
        checkEnded: event.checkEnded,
      })) > 0;
    }).catch(() => {
      // A rejected event, sighting or queue update belongs to this timer
      // alone. Keep the committed next slot; do not log SQL or response data.
      logger.warn({ issueId: issue.id }, "Could not save a GitHub monitor result; will retry next look");
      return false;
    });
  }

  await lookAtGitHub(db, waits, now.getTime(), signal, async (wait, answer) => {
    const row = byIssue.get(wait.issue.id)!;
    const { state } = row;
    if (!active.has(state.booking)) return;
    const { name } = wait.watch;
    const message = eventLine(wait, answer);
    if (message) {
      if (await save(row, { name, message, checkEnded: answer.kind === "done" })) active.delete(state.booking);
    } else if (answer.kind === "running" && !wait.seen) {
      state.seen.push(name);
      await save(row);
    } else if (answer.kind === "retry" && answer.after) {
      (state.retryAt ??= {})[name] = answer.after;
      await save(row);
    }
  });

  // Preserve queue order even if the next look is claimed by a peer.
  // Age only work that did not get a turn; a hanging request did get one.
  for (const row of rows) {
    const { state } = row;
    if (!active.has(state.booking)) continue;
    let changed = false;
    for (const wait of row.waits) {
      const name = wait.watch.name;
      if (wait.started && state.deferredSince?.[name]) {
        delete state.deferredSince[name];
        changed = true;
      } else if (!wait.started && signal.aborted && !state.deferredSince?.[name]) {
        (state.deferredSince ??= {})[name] = now.getTime();
        changed = true;
      }
    }
    if (changed) await save(row);
  }
  if (!notified) pruneGitHubChecks(db, active);
}

// The next look any booked watch still needs. Without one this worker rests,
// and a booking wakes it. This is wider than eligible() on purpose: a turn that
// ends, a pause or a hold that is lifted does not notify this queue.
export async function nextGitHubLookAt(db: Pick<Db, "select">, now = Date.now()) {
  const [booked] = await db.select({ at: sql<string | null>`min((${watchState}->>'nextPollAt')::bigint)` }).from(issues)
    .where(and(gt(issues.monitorNextCheckAt, new Date(now)), sql`${watchState}->>'nextPollAt' is not null`));
  if (booked?.at == null) return null;
  // Keep a future off-slot deadline (e.g. clock skew between servers). An
  // overdue but ineligible row must not cause a tight loop.
  return Number(booked.at) > now ? Number(booked.at) : nextSlot(now);
}

export function registerGitHubWatches(
  db: Db, coordinator: Parameters<typeof registerDeadlineWork>[0], canRun: () => boolean, shutdown: AbortSignal,
) {
  // A booking only sets the clock again: its own lookup has just happened, and
  // the first shared look belongs to the next slot. One read, not a claim.
  let due = 0, notified = false;
  return registerDeadlineWork(coordinator, DELIVERY_QUEUES.githubMonitors, {
    // Follow the agent timer leader. The transactional claim still fences overlapping elections.
    canRun: () => !shutdown.aborted && canRun() && timerLeadership() === "leader",
    retryMs: interval, immediateHint: PULL_CLOSED,
    // Latch independently of the deadline. A delivery during run() or next()
    // must survive the older look resetting its clock to the next slot.
    onSettled: hints => { if (hints?.has(PULL_CLOSED)) notified = true; },
    run: async signal => {
      if (!notified && Date.now() < due) return;
      const early = notified;
      notified = false;
      await pollGitHubWatches(db, new Date(), AbortSignal.any([signal, shutdown, AbortSignal.timeout(90_000)]), early);
    },
    next: async () => {
      const at = await nextGitHubLookAt(db);
      due = at ?? Infinity;
      return at;
    },
  });
}
