import { and, eq, inArray, isNotNull, isNull, or, sql, type SQL } from "drizzle-orm";
import { issues, type Db } from "@paperclipai/db";
import { currentControllerBootId } from "../controller-process-identity.js";
import { decodeIssueRecoveryHint, type IssueRecoveryScope } from "../issue-recovery-notifications.js";
import { readRunControllerReadiness } from "../run-start-handover.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { automaticFollowUpPacing } from "./automatic-follow-up-pacing.js";
import type { registerIssueRecoveryWork } from "./work.js";

type Coordinator = Parameters<typeof registerIssueRecoveryWork>[1];
type Owner = Parameters<typeof registerIssueRecoveryWork>[2];
type Sweep = NonNullable<Owner["assignedWork"]>;
type Task = { id: string; companyId: string; agentId: string; version: string; locked: boolean; open: boolean };
const BATCH = 25;

export function assignmentPartition(db: Db) {
  const value = process.env.PAPERCLIP_ASSIGNED_RECOVERY_AGENTS?.trim();
  if (!value) return;
  const ids = [...new Set(value.split(",").map(id => id.trim().toLowerCase()))];
  if (ids.some(id => !/^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(id))) {
    throw new Error("Expected comma-separated agent UUIDs in PAPERCLIP_ASSIGNED_RECOVERY_AGENTS");
  }
  const agents = sql`${`{${ids.join(",")}}`}::uuid[]`;
  const legacy = or(isNull(issues.assigneeAgentId), sql`${issues.assigneeAgentId} <> all(${agents})`)!;
  // Do this before constructing the large correlated suspect query, not
  // after materializing its results. Keep the predicate too: an assignment
  // can change between resolving a graph and reading its candidates.
  async function remaining(scope: { companyId?: string; issueId?: string; issueIds?: string[] } | undefined) {
    const targets = scope?.issueId ? [scope.issueId] : scope?.issueIds;
    if (!targets) return undefined;
    if (!targets.length) return [];
    const rows = await db.select({ id: issues.id }).from(issues).where(and(
      scope?.companyId ? eq(issues.companyId, scope.companyId) : undefined,
      inArray(issues.id, targets), legacy,
    ));
    return rows.map(row => row.id);
  }
  // Direct notices often arrive as one burst. Route a page in one index
  // read; never reuse a decision on a later pass, even for the same task.
  function router(kind: "locks" | "assigned") {
    let direct = new Map<string, boolean>();
    return {
      legacy,
      async prepare(hints: readonly string[]) {
        direct = new Map();
        for (const hint of hints.slice(0, 25)) {
          try {
            const id = decodeIssueRecoveryHint(hint)?.issueId;
            if (id) direct.set(id, false);
          } catch { /* The queue handles malformed hints independently. */ }
        }
        if (direct.size) {
          for (const id of await remaining({ issueIds: [...direct.keys()] }) ?? []) direct.set(id, true);
        }
      },
      remaining(scope?: IssueRecoveryScope) {
        if (scope?.issueId && direct.has(scope.issueId)) return direct.get(scope.issueId) ? [scope.issueId] : [];
        if (scope?.issueId) return remaining(scope);
        if (scope?.issueIds) return scope.issueIds; // already partitioned in the graph read
        // A full/company pass has no list of IDs to partition. Check its
        // cheap outer bounds first so an empty legacy side builds neither
        // a suspect search nor a stale-lock inventory.
        return db.select({ id: issues.id }).from(issues).where(and(
          scope?.companyId ? eq(issues.companyId, scope.companyId) : undefined, legacy,
          kind === "locks" ? or(isNotNull(issues.checkoutRunId), isNotNull(issues.executionRunId))
            : and(isNotNull(issues.assigneeAgentId), inArray(issues.status, ["todo", "in_progress", "blocked"])),
        )).limit(1).then(rows => rows.length ? undefined : [] as string[]);
      },
    };
  }
  return { agents, ids: ids.sort(), router };
}

type Grant = { name: string; generation: string; changes: boolean; due: boolean };

// One durable inventory for the selected agents. No process-local cursor:
// transactions can allocate inbox IDs and commit in the opposite order.
export function registerAssignmentOwner(db: Db, coordinator: Coordinator, owner: Owner, sweep: Sweep,
  partition: NonNullable<ReturnType<typeof assignmentPartition>>, canRun: () => boolean) {
  const { agents, ids } = partition;
  // Keep an agent on exactly one stable lane. Packing multiple agents into
  // a bounded set of grants avoids one renewal per agent. A single checker
  // for every agent would funnel all repairs through one process's limiter.
  const lanes = Array.from({ length: Math.min(ids.length, 12) }, (_, i) => i ? `tasks:${i}` : "tasks");
  const laneFor = new Map(ids.map((id, i) => [id, lanes[i % lanes.length]!]));
  const boot = currentControllerBootId();
  const pacing = automaticFollowUpPacing(db);
  const assignments = sql`${`{${ids.join(",")}}`}::uuid[], ${`{${ids.map(id => laneFor.get(id)).join(",")}}`}::text[]`;
  let previous: string | undefined;
  let next = Date.now();

  async function acquire() {
    // Readiness is only a placement hint. Expired lanes are claimable even
    // with a stale peer list. PostgreSQL alone decides ownership and epoch.
    const { peers } = readRunControllerReadiness();
    const boots = [...new Set([boot, ...peers.filter(p => p.expiresAt.getTime() > Date.now()).map(p => p.bootId)])].sort();
    const preferred = lanes.filter((_, i) => lanes.length === 1 || boots[i % boots.length] === boot);
    const preferredNames = sql`${`{${preferred.join(",")}}`}::text[]`;
    // A local minute limit belongs to the checker, not the task. A peer
    // with room may take the whole lane, never just run a second check.
    // This is only a placement hint: the repair still reserves a real slot.
    const spare = !pacing.heldUntil(new Date());
    return db.execute<Grant>(sql`with offers as materialized (
        select r.issue_id, r.xmin::text as version, o.name, o.generation
        from assignment_recovery r join unnest(${assignments}) m(agent, lane) on m.agent = r.agent_id
        join assignment_owner o on o.name = m.lane
        where ${spare} and r.state = 'paced' and o.holder <> ${boot}
          and r.due_at <= now() + interval '65 seconds'
      ), granted as (
        insert into assignment_owner as a (name, holder, generation, expires_at)
        select wanted.lane, ${boot}::uuid, 1, clock_timestamp() + interval '12 seconds'
          from unnest(${`{${lanes.join(",")}}`}::text[]) as wanted(lane)
          where wanted.lane = any(${preferredNames})
            or exists (select from offers where name = wanted.lane)
            or exists (select from assignment_owner old where old.name = wanted.lane
              and (old.holder = ${boot} or old.expires_at < clock_timestamp() - interval '4 seconds'))
          order by wanted.lane
        on conflict (name) do update set holder = excluded.holder,
          generation = case when a.holder = excluded.holder and a.expires_at > clock_timestamp()
            then a.generation else a.generation + 1 end,
          -- While placement changes, continue to serve until the preferred
          -- peer can take over. Do not abandon a live lease for twelve seconds.
          expires_at = case when a.holder = excluded.holder and a.expires_at > clock_timestamp()
            and not (a.name = any(${preferredNames})) then a.expires_at else excluded.expires_at end
        where (a.holder = excluded.holder and a.expires_at > clock_timestamp())
          or (a.expires_at <= clock_timestamp() and (a.name = any(${preferredNames})
            or a.expires_at < clock_timestamp() - interval '4 seconds'))
          or exists (select from offers p where p.name = a.name and p.generation = a.generation)
        returning name, generation
      ), moved as (
        update assignment_recovery r set state = 'ready', due_at = now()
        from offers p join granted g on g.name = p.name and g.generation = p.generation + 1
        where r.issue_id = p.issue_id and r.xmin::text = p.version returning r.issue_id
      )
      select name, generation::text, exists (select from assignment_changes) as changes,
        exists (select from moved) or exists (select from assignment_recovery where due_at <= now()) as due
      from granted`);
  }

  // Take a row lock only inside a single database statement. Never keep a
  // transaction open while a process is checking tasks or waiting on time.
  const grantRow = (generation: string, lane = "tasks") => sql`select 1 from assignment_owner
    where name = ${lane} and holder = ${boot} and generation = ${generation}::bigint
      and expires_at > clock_timestamp()`;
  const fence = (generation: string) => sql`${grantRow(generation)} for update`;

  async function rebuild(generation: string) {
    // A partial legacy scan must never count as a full one on handback.
    // Preserve pending deadlines on takeover; new committed facts below
    // move their own tasks forward. Re-read even after an unseen A-B-A.
    await db.execute(sql`with mine as materialized (${fence(generation)}), invalidate as (
      delete from issue_recovery_full_passes where queue in ('assigned-work-invariant', 'stale-issue-locks')
        and exists (select from mine)
    )
    insert into assignment_recovery as a (company_id, issue_id, agent_id, state, due_at)
      select i.company_id, i.id, i.assignee_agent_id, 'ready', now() from issues i cross join mine
      where i.assignee_agent_id = any(${agents}) and
        (i.status in ('todo','in_progress','blocked') or i.checkout_run_id is not null or i.execution_run_id is not null)
      on conflict (issue_id) do update set agent_id = excluded.agent_id, state = 'ready', due_at = now()
        where a.agent_id <> excluded.agent_id or a.state = 'held'`);
  }

  async function fold(generation: string) {
    // Consume only the visible page, atomically with publishing its work.
    // Resolve neighbours here (after commit), never in a writer's snapshot.
    await db.execute(sql`with mine as materialized (${fence(generation)}), changes as (
      delete from assignment_changes where id in (select id from assignment_changes order by id limit 512)
        and exists (select from mine) returning *
    ), seeds(company_id, id) as (
      select company_id, issue_id from changes where issue_id is not null
      union select i.company_id, i.id from changes c join issues i on i.company_id = c.company_id
        and c.run_id in (i.checkout_run_id, i.execution_run_id) where c.run_id is not null
      union select a.company_id, a.issue_id from changes c join issue_approvals a
        on a.company_id = c.company_id and a.approval_id = c.approval_id
      union select i.company_id, i.id from changes c join issues i on i.company_id = c.company_id
        and i.assignee_agent_id = any(${agents}) and (c.agent_id is null or i.assignee_agent_id = c.agent_id)
        and (i.status in ('todo','in_progress','blocked') or i.checkout_run_id is not null or i.execution_run_id is not null)
        where c.issue_id is null and c.run_id is null and c.approval_id is null
    ), affected(company_id, id) as (
      select * from seeds
      union select r.company_id, r.related_issue_id from seeds s join issue_relations r
        on r.company_id = s.company_id and r.issue_id = s.id and r.type = 'blocks'
      union select i.company_id, i.parent_id from seeds s join issues i on i.company_id = s.company_id and i.id = s.id
      union select i.company_id, i.id from seeds s join issues i on i.company_id = s.company_id and i.parent_id = s.id
    ), current_tasks as materialized (
      select i.company_id, i.id, i.assignee_agent_id from affected s
      join issues i on i.company_id = s.company_id and i.id = s.id
      where i.assignee_agent_id = any(${agents}) and
        (i.status in ('todo','in_progress','blocked') or i.checkout_run_id is not null or i.execution_run_id is not null)
    ), retired as (
      delete from assignment_recovery a using affected s
      where a.company_id = s.company_id and a.issue_id = s.id and not exists
        (select from current_tasks i where i.id = a.issue_id)
    )
    insert into assignment_recovery as a (company_id, issue_id, agent_id, state, due_at)
      select company_id, id, assignee_agent_id, 'ready', now() from current_tasks
      on conflict (issue_id) do update set agent_id = excluded.agent_id, state = 'ready',
        due_at = least(a.due_at, now())`);
  }

  async function serve(grants: Grant[], signal: AbortSignal) {
    const epochs = new Map(grants.map(g => [g.name, g.generation]));
    const owned = ids.filter(id => epochs.has(laneFor.get(id)!));
    const selected = sql`${`{${owned.join(",")}}`}::uuid[]`;
    const batch = await db.execute<Task>(sql`with page as materialized (
      select issue_id, company_id, agent_id, xmin::text as version from assignment_recovery
      where due_at <= now() and agent_id = any(${selected})
      order by due_at, issue_id limit ${BATCH}
    )
    select p.issue_id as id, p.company_id as "companyId", p.agent_id as "agentId", p.version,
      i.checkout_run_id is not null or i.execution_run_id is not null as locked,
      coalesce(i.status in ('todo','in_progress','blocked'), false) as open
    from page p left join issues i on i.id = p.issue_id and i.company_id = p.company_id
      and i.assignee_agent_id = p.agent_id`);
    type Answer = { id: string; state: string; due: string | null; version: string; lane: string; epoch: string };
    const results: Answer[] = [];
    const errors: unknown[] = [];
    const active = () => canRun() && !signal.aborted;
    const eligible = sql`${issues.assigneeAgentId} = any(${selected})`;
    const groups = new Map<string, Task[]>();
    for (const task of batch) {
      const group = groups.get(task.companyId);
      if (group) group.push(task);
      else groups.set(task.companyId, [task]);
    }
    for (const [companyId, tasks] of groups) {
      if (!active()) return;
      const issueIds = tasks.filter(t => t.open).map(t => t.id);
      // Preserve the existing hold predicate and its worktree cutoff, once
      // per company batch. The recovery actions still prove the live facts.
      const suspects = issueIds.length ? await sweep.listSuspects({ companyId, issueIds, changed: eligible }, null, BATCH) : [];
      const ids = new Set(suspects.map(s => s.id));
      const facts = ids.size > 1 ? await sweep.prefetchBatch?.(companyId, [...ids]) : undefined;
      for (const task of tasks) {
        if (!active()) return;
        const { id, locked, open, agentId, version } = task;
        const lane = laneFor.get(agentId)!;
        const epoch = epochs.get(lane)!;
        // Never hold the lease row across a multi-statement repair.
        const admission = and(eq(issues.assigneeAgentId, agentId), sql`exists (${grantRow(epoch, lane)})`);
        let due = Infinity, paced = false;
        const scope = { issueId: id, companyId, admission,
          onDeferredDeadline: (at: number, detail?: { processPaced?: true }) => {
            due = Math.min(due, at);
            paced ||= detail?.processPaced === true;
          } };
        try {
          if (locked) await owner.locks(scope);
          if (active() && ids.has(id)) await sweep.checkIssue({ ...scope, ...(facts ? { preloaded: facts.get(id) ?? null } : {}) });
        } catch (error) {
          errors.push(error);
          paced = false;
          due = Date.now() + 10_000;
        }
        results.push({ id, lane, epoch, version, state: !locked && !open ? 'remove' : paced ? 'paced' : isFinite(due) ? 'due' : 'held',
          due: isFinite(due) ? new Date(due).toISOString() : null });
      }
    }
    // A killed checker leaves its item due. A stale completion cannot erase
    // the successor's deadline. A concurrently folded change gives the row
    // a new xmin; never overwrite that new ready item with an old answer.
    if (results.length) await db.execute(sql`with answer as materialized (
        select r.* from jsonb_to_recordset(${JSON.stringify(results)}::jsonb)
          r(id uuid, state text, due timestamptz, version text, lane text, epoch bigint)
        join assignment_owner o on o.name = r.lane and o.generation = r.epoch
        where o.holder = ${boot} and o.expires_at > clock_timestamp() order by o.name for update of o
      ), discarded as (
        delete from assignment_recovery a using answer r
        where a.issue_id = r.id and a.xmin::text = r.version and r.state = 'remove'
      )
      update assignment_recovery a set state = r.state, due_at = coalesce(r.due, now() + interval '5 minutes')
        from answer r where a.issue_id = r.id and a.xmin::text = r.version and r.state <> 'remove'`);
    if (batch.length === BATCH) next = Date.now() + 50;
    if (errors.length) throw new AggregateError(errors, "Assignment recovery checks failed");
  }

  const worker = coordinator.register(DELIVERY_QUEUES.assignmentOwner, {
    retryMs: 2_000, pausePassiveMaintenance: true,
    nextRunAt: () => next, hasPending: async () => false,
    run: async signal => {
      next = Date.now() + 2_000;
      if (!canRun()) return;
      const grants = [...await acquire()];
      if (!grants.length) return;
      if (grants[0]!.changes || grants[0]!.due) next = Date.now() + 500;
      // Only the first lane drains the common inbox. Other lanes consume
      // their own durable deadlines, not a possibly missed notification.
      const primary = grants.find(g => g.name === "tasks");
      const takeover = primary && previous !== primary.generation;
      if (primary && takeover) {
        await rebuild(primary.generation);
        previous = primary.generation;
      }
      if (primary?.changes) await fold(primary.generation);
      if (!takeover && !primary?.changes && !grants[0]!.due) return;
      if (canRun() && !(await owner.schedulingSuppressed())) await serve(grants, signal);
    },
  });
  return { ...worker, invalidate: worker.wake };
}
