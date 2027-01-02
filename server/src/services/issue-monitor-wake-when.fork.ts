import { issues, type Db } from "@paperclipai/db";
import { and, eq, inArray, sql } from "drizzle-orm";
import type { z } from "zod";
import { unprocessable } from "../errors.js";
import { authorizationService, issueReadSqlCondition, monitorRecipientCanRead, type AuthorizationActor } from "./authorization.js";
import { DELIVERY_QUEUES, notifyDeliveryWork, PULL_CLOSED } from "./delivery-work-notifications.js";
import type { setTaskMonitorSchema } from "./issue-monitors.js";
import type { bookGitHubWatches } from "./github-wake.fork.js";
import { parseGitHubWatch } from "./github-wake-name.fork.js";
import { taskAndAbove } from "./task-ancestors.fork.js";

type Monitor = z.infer<typeof setTaskMonitorSchema>["monitor"];
const taskName = /^[A-Z][A-Z0-9]*-[1-9]\d*$/i;

export function parseWakeWhen(name: string) {
  if (taskName.test(name)) return { kind: "task" as const, name: name.toUpperCase() };
  const watch = parseGitHubWatch(name);
  if (watch?.hours !== undefined) return { kind: "version" as const, name };
  if (watch) return { kind: watch.number ? "pull" as const : "check" as const, name };
  throw unprocessable("Expected a task number, repository#number, repository@<40-hex commit>:check name or running:<pull or full commit>[+1h..+168h] in wakeWhen.");
}

function pullOffer(notes: string) {
  // Suggestions echo only the note. Never guess an owner or probe GitHub.
  const reference = /(?:^|[^\w./#-])((?:[\w.-]+(?:\/[\w.-]+)?)?#[1-9]\d{0,9})(?![\w-])/g;
  for (const [, name] of notes.matchAll(reference)) {
    if (!name) continue;
    const bare = name.startsWith("#");
    if (!parseGitHubWatch(bare ? "repo" + name : name)) continue;
    if (bare) return `You name ${name}. Name the repository to be woken when it merges or closes: wakeWhen: ["<repository>${name}"].`;
    return `You name ${name}. To be woken when it merges or closes, call again with wakeWhen: ["${name}"].`;
  }
  return null;
}

function outcome(name: string, status: string) {
  if (status === "done") return name + " is done.";
  if (status === "cancelled") return name + " was cancelled, so nothing more will come from it.";
  return null;
}

/** The caller already holds the waiting task. A share lock on each readable source
 * orders the booking before its terminal UPDATE or sees that UPDATE's new version. */
export async function bookWakeWhen(tx: Db, actor: AuthorizationActor, companyId: string, monitor: Monitor,
  bookRepositoryEvents: (names: string[]) => ReturnType<typeof bookGitHubWatches>) {
  const notices: string[] = [];
  if (!monitor) return { monitor, notices };
  const explicit = monitor.wakeWhen !== undefined;
  const names = monitor.wakeWhen ?? monitor.notes.match(/\b[A-Z][A-Z0-9]*-[1-9]\d*\b/g)?.slice(0, 10) ?? [];
  const parsed = names.map(parseWakeWhen);
  // Resolve each canonical identifier once, but quote the caller's own spelling on refusal.
  const tasks = new Map<string, string>();
  for (const [index, ref] of parsed.entries()) {
    if (ref.kind === "task" && !tasks.has(ref.name)) tasks.set(ref.name, names[index]!);
  }
  // Finish the bounded external read before locking any source task.
  const repositoryNames = [...new Set(parsed.filter(n => n.kind !== "task").map(n => n.name))];
  const repositories = repositoryNames.length ? await bookRepositoryEvents(repositoryNames) : null;
  const open: string[] = [];
  if (tasks.size) {
    const query = tx.select({ id: issues.id, name: issues.identifier, status: issues.status }).from(issues)
      .where(and(eq(issues.companyId, companyId), inArray(issues.identifier, [...tasks.keys()]),
        await issueReadSqlCondition(tx, actor))).orderBy(issues.id);
    const rows = await (explicit ? query.for("share") : query);
    const decisions = await authorizationService(tx).decideReads(actor,
      rows.map(row => ({ type: "issue", companyId, issueId: row.id })), { requireExistingIssues: true });
    const readable = new Map(rows.filter((_, i) => decisions[i]?.allowed).map(row => [row.name, row.status]));
    for (const [name, given] of tasks) {
      const status = readable.get(name);
      const message = status ? outcome(name, status) : `${given}: there's no such task, or you may not read it.`;
      if (!message) open.push(name);
      else if (explicit) notices.push(message);
    }
  }
  if (!explicit) {
    if (open.length) notices.push(`You name ${open[0]}. To be woken when it closes, call again with wakeWhen: ["${open[0]}"].`);
    const offer = pullOffer(monitor.notes);
    if (offer) notices.push(offer);
    return { monitor, notices };
  }
  if (repositories) notices.push(...repositories.notices);
  const wakeWhen = [...open, ...(repositories?.names ?? [])];
  if (!wakeWhen.length) return { monitor: null, notices: [...notices, "Nothing was booked."] };
  const userIds = [...new Set([actor.onBehalfOfUserId, actor.authorizingUserId].filter((id): id is string => !!id))];
  return { monitor: { ...monitor, wakeWhen, wakeBooking: { agentId: actor.agentId!, userIds } }, notices,
    github: repositories?.state };
}

/** Move only still-armed, matching timers. The row lock and event marker select
 * one winner even across servers. Keep the date on all ineligible bookings.
 * No run creation here: the normal monitor queue owns claims, limits and delivery. */
export async function advanceIssueMonitors(tx: Pick<Db, "execute">, input: {
  companyId: string; names: string[]; message: string;
} & ({ taskId: string; waitingIssueId?: never; checkEnded?: never } | { taskId?: never; waitingIssueId: string; checkEnded: boolean })) {
  if (!input.names.length) return 0;
  const now = new Date().toISOString();
  const booking = sql`w.execution_policy #> '{monitor,wakeBooking}'`;
  const visible = input.taskId ? sql`and exists (
    select 1 from issues, agents where issues.id = ${input.taskId} and issues.company_id = w.company_id
      and agents.id = w.assignee_agent_id and agents.company_id = w.company_id
      and ${monitorRecipientCanRead(sql`${booking}->'userIds'`)}
  )` : sql``;
  const moved = await tx.execute<{ id: string; agent: string; booking: string | null; original: string }>(sql`
    with matched as (
      select w.id, to_char(w.monitor_next_check_at at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') as original
      from issues w
      where w.company_id = ${input.companyId} and w.monitor_next_check_at is not null
        ${input.waitingIssueId ? sql`and w.id = ${input.waitingIssueId}` : sql``}
        and w.monitor_next_check_at > ${now}::timestamptz and w.monitor_wake_requested_at is null
        and w.status in ('in_progress','in_review') and w.assignee_user_id is null
        and w.assignee_agent_id::text = ${booking}->>'agentId'
        and ${booking}->>'event' is null
        and (w.execution_policy #> '{monitor,wakeWhen}') ?| array[${sql.join(input.names.map(n => sql`${n}`), sql`, `)}]::text[]
        and exists (select 1 from companies c join agents a on a.company_id = c.id
          where c.id = w.company_id and c.status = 'active' and a.id = w.assignee_agent_id
            and a.status not in ('paused','terminated','pending_approval'))
        and not exists (select 1 from projects p where p.id = w.project_id and p.paused_at is not null)
        and not exists (select 1 from issue_tree_holds h where h.company_id = w.company_id
          and h.mode = 'pause' and h.status = 'active' and h.root_issue_id in ${taskAndAbove(sql`w.id`)})
        and not exists (select 1 from issue_recovery_actions r where r.source_issue_id = w.id
          and r.status in ('active','escalated') and r.owner_type = 'board')
        ${visible}
      order by w.id for update of w
    )
    update issues w set monitor_next_check_at = ${now}::timestamptz,
      execution_policy = jsonb_set(jsonb_set(w.execution_policy, '{monitor,nextCheckAt}', to_jsonb(${now}::text)),
        '{monitor,wakeBooking}', ${booking} || jsonb_build_object('event', ${input.message}::text,
          'bookedFor', w.execution_policy #>> '{monitor,nextCheckAt}'
          ${input.checkEnded ? sql`, 'checkEnded', true` : sql.empty()})),
      execution_state = jsonb_set(w.execution_state - 'monitorDeferral', '{monitor,nextCheckAt}', to_jsonb(${now}::text))
    from matched where w.id = matched.id
    returning w.id, w.assignee_agent_id as agent, w.execution_state#>>'{monitor,bookingId}' as booking, matched.original`);
  if (moved.length) {
    // Check now may have saved this booking behind a file return, then lost
    // the schedule-clear write. Attach the news under the waiting task lock
    // before release can promote the request, even if it beats the next tick.
    // Keep the original requester, time and key for the controller's checks.
    await tx.execute(sql`
      with advanced as (
        select b.*, jsonb_build_object('monitorEvent', ${input.message}::text, 'monitorBookedFor', b.original) as event
        from jsonb_to_recordset(${JSON.stringify(moved)}::jsonb) b(id uuid, agent uuid, booking text, original text)
      ), saved as (
        update agent_wakeup_requests r
        set payload = jsonb_set(r.payload || a.event, '{_paperclipWakeContext}', (r.payload->'_paperclipWakeContext') || a.event)
        from advanced a
        where r.company_id = ${input.companyId}::uuid and r.agent_id = a.agent and r.payload->>'issueId' = a.id::text
          and r.idempotency_key = 'issue-monitor:' || a.id::text || ':' || a.original
          and r.reason = 'issue_monitor_due' and r.payload->>'nextCheckAt' = a.original
          and ((r.status = 'deferred_issue_execution' and r.run_id is null)
            or (r.status = 'queued' and exists (select 1 from heartbeat_runs queued
              where queued.id = r.run_id and queued.wakeup_request_id = r.id and queued.company_id = r.company_id
                and queued.agent_id = r.agent_id and queued.status = 'queued' and queued.started_at is null)))
          and r.payload#>>'{_paperclipWakeContext,source}' = 'issue.monitor'
          and r.payload#>>'{executionWait,reason}' = 'steered_task_wait'
          and r.payload#>>'{executionWait,monitorNextCheckAt}' = a.original
          and r.payload#>>'{executionWait,monitorBookingId}' is not distinct from a.booking
        returning r.id, r.company_id, r.agent_id, r.run_id, a.event
      )
      update heartbeat_runs h set context_snapshot = h.context_snapshot || s.event
      from saved s where h.id = s.run_id and h.wakeup_request_id = s.id
        and h.company_id = s.company_id and h.agent_id = s.agent_id
        and h.status = 'queued' and h.started_at is null`);
    const pull = input.waitingIssueId && parseGitHubWatch(input.names[0]!)?.number;
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors, pull ? PULL_CLOSED : undefined);
  }
  return moved.length;
}

export async function advanceTaskMonitors(tx: Pick<Db, "execute">, task: typeof issues.$inferSelect) {
  if (!task.identifier) return;
  const message = outcome(task.identifier, task.status);
  if (message) await advanceIssueMonitors(tx, {
    companyId: task.companyId, taskId: task.id, names: [task.identifier], message,
  });
}
