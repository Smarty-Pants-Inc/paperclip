import { activityLog, type Db } from "@paperclipai/db";
import { and, eq, gt, inArray, or, sql } from "drizzle-orm";
import { PROGRAM_LIMIT_MS, ProgramRefusal, type Program } from "./sandbox-program.fork.js";

const DAY = 24 * 3600000, LIMIT = DAY / 2;

/** Under the same company lock as the concurrent-computer limit, with a
 * single database timestamp. Union intervals per physical allocation before
 * summing: overlapping programs on one computer cost one computer-hour. */
export async function exceedsTrialHours(tx: Db, companyId: string, since: number, now: number, hours: number,
  candidate: Pick<Program, "provider" | "pluginId" | "providerLeaseId" | "deadline">) {
  // A running turn hasn't started billing but can finish now. Respect an
  // already finished turn even before its lease release filled held_from.
  // Neither a late sweep nor a lost server extends the provider's end hour.
  const [meter] = await tx.execute(sql`with bounds as (
      select ${new Date(since).toISOString()}::timestamptz as lo, ${new Date(now).toISOString()}::timestamptz as at
    ), intervals as (
      select p.provider, p.plugin_id, p.provider_lease_id,
        greatest(lo, coalesce(p.held_from, (select r.finished_at from heartbeat_runs r
          where r.company_id = p.company_id and r.id = p.run_id and r.finished_at >= p.created_at), at)) as start_at,
        least(p.released_at, p.deadline + interval '10 minutes') as end_at
      from sandbox_programs p cross join bounds
      where p.company_id = ${companyId} and (p.held_from is not null or p.released_at is null)
        and p.deadline + interval '10 minutes' > lo
      union all select ${candidate.provider}, ${candidate.pluginId}, ${candidate.providerLeaseId}, at,
        ${candidate.deadline.toISOString()}::timestamptz + interval '10 minutes' from bounds
    ), boxes as (
      select range_agg(tstzrange(start_at, end_at, '[)')) as spans
      from intervals where start_at < end_at group by provider, plugin_id, provider_lease_id
    ) select coalesce(sum(extract(epoch from upper(span) - lower(span))), 0) > ${hours * 3600}::numeric as spent
      from boxes cross join lateral unnest(spans) span`);
  return meter?.spent !== false;
}
type Interval = { start: number; end: number };

// Sum program time, not wall time: two concurrent hours cost two hours.
// The rolling total changes slope only at a start/end or a day after one.
function fits(intervals: Interval[], start: number, duration: number) {
  const events = new Map<number, number>();
  const change = (at: number, delta: number) => events.set(at, (events.get(at) ?? 0) + delta);
  for (const i of [...intervals, { start, end: start + duration }]) {
    change(i.start, 1); change(i.end, -1);
    change(i.start + DAY, -1); change(i.end + DAY, 1);
  }
  let previous = 0, hoursMs = 0, slope = 0;
  for (const [at, delta] of [...events].sort(([a], [b]) => a - b)) {
    hoursMs += slope * (at - previous);
    if (at >= start && hoursMs > LIMIT) return false;
    previous = at; slope += delta;
  }
  return true;
}

export function nextProgramStart(intervals: Interval[], now: number, duration: number) {
  if (fits(intervals, now, duration)) return now;
  // No existing interval starts later than now. Moving this request later
  // can only reduce its overlap with earlier work in the limiting window.
  let low = now, high = now + DAY + PROGRAM_LIMIT_MS;
  while (high - low > 1) {
    const middle = Math.floor((low + high) / 2);
    if (fits(intervals, middle, duration)) high = middle;
    else low = middle;
  }
  return high;
}

/** Under the tool's issue lock. Like agent-task-retry, count durable host
 * receipts, not live rows, so delivery, reassignment and restart cannot reset
 * the budget. Reserve the whole deadline; only a server observation returns
 * unused time. The caller writes the grant in the very same transaction. */
export async function programDeadline(tx: Db, scope: { companyId: string; issueId: string; runId: string },
  current: Program[], start: number, requested: number) {
  const records = await tx.select({ runId: activityLog.runId, action: activityLog.action, at: activityLog.createdAt,
    service: sql<string>`${activityLog.details}->>'serviceName'`, start: sql<string>`${activityLog.details}->>'programStartMs'`,
    end: sql<string>`${activityLog.details}->>'programDeadline'` }).from(activityLog).where(and(
    eq(activityLog.companyId, scope.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, scope.issueId),
    inArray(activityLog.action, ["issue.monitor_scheduled", "issue.sandbox_program_ended"]),
    or(gt(activityLog.createdAt, new Date(start - DAY - PROGRAM_LIMIT_MS)), eq(activityLog.runId, scope.runId)),
    sql`${activityLog.details}->>'serviceName' ~ '^still-running:[a-f0-9-]{36}$'`));
  const ended = new Map(records.filter(r => r.action === "issue.sandbox_program_ended").map(r => [r.service, r.at.getTime()]));
  const intervals = new Map<string, Interval>();
  let first = start;
  function add(key: string, runId: string | null, from: number, until: number) {
    if (runId === scope.runId) first = Math.min(first, from);
    const end = Math.min(until, ended.get(key) ?? Infinity);
    if (from < end && end > start - DAY) intervals.set(key, { start: from, end });
  }
  for (const row of records) if (row.action === "issue.monitor_scheduled" && row.start && row.end) {
    add(row.service, row.runId, Number(row.start), Date.parse(row.end));
  }
  for (const job of current) if (job.issueId === scope.issueId) {
    add(`still-running:${job.id}`, job.runId, job.createdAt.getTime(), job.deadline.getTime());
  }
  const deadline = Math.min(requested, first + PROGRAM_LIMIT_MS);
  if (deadline <= start) throw new ProgramRefusal("This computer has reached the three-hour limit for this turn");
  const next = nextProgramStart([...intervals.values()], start, deadline - start);
  if (next > start) throw new ProgramRefusal(
    `This task can run programs for 12 hours in any 24 hours, so try this duration again at ${new Date(next).toISOString()}`);
  return new Date(deadline);
}
