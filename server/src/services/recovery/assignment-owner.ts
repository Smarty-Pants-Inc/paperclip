import { and, eq, inArray, isNotNull, isNull, or, sql, type SQL } from "drizzle-orm";
import { assignmentRecoveryAgents, issues, type Db } from "@paperclipai/db";
import { currentControllerBootId } from "../controller-process-identity.js";
import { decodeIssueRecoveryHint, type IssueRecoveryScope } from "../issue-recovery-notifications.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { automaticFollowUpPacing } from "./automatic-follow-up-pacing.js";
import type { registerIssueRecoveryWork } from "./work.js";

type Coordinator = Parameters<typeof registerIssueRecoveryWork>[1];
type Owner = Parameters<typeof registerIssueRecoveryWork>[2];
type Sweep = NonNullable<Owner["assignedWork"]>;
type Task = { id: string; companyId: string; agentId: string; version: string; locked: boolean; open: boolean };
const BATCH = 25;

export function assignmentPartition(db: Db) {
  const ids = assignmentRecoveryAgents();
  if (!ids.length) return;
  const agents = sql`${`{${ids.join(",")}}`}::uuid[]`;
  const legacy = or(isNull(issues.assigneeAgentId), sql`${issues.assigneeAgentId} <> all(${agents})`)!;
  // Do this before constructing the large correlated suspect query, not
  // after materializing its results. Keep the predicate too: an assignment
  // can change between resolving a graph and reading its candidates.
  async function remaining(companyId: string, targets: string[]) {
    const rows = await db.select({ id: issues.id }).from(issues).where(and(
      eq(issues.companyId, companyId), inArray(issues.id, targets), legacy,
    ));
    return rows.map(row => row.id);
  }
  // Direct notices often arrive as one burst. Route a page in one index
  // read; never reuse a decision on a later pass, even for the same task.
  function router(kind: "locks" | "assigned") {
    const direct = new Map<string, Map<string, boolean>>();
    return {
      legacy,
      async prepare(hints: readonly string[]) {
        direct.clear();
        for (const hint of hints.slice(0, 25)) {
          try {
            const scope = decodeIssueRecoveryHint(hint);
            if (!scope?.companyId || !scope.issueId) continue;
            const ids = direct.get(scope.companyId) ?? new Map<string, boolean>();
            ids.set(scope.issueId, false);
            direct.set(scope.companyId, ids);
          } catch { /* The queue handles malformed hints independently. */ }
        }
        for (const [companyId, ids] of direct) {
          try {
            for (const id of await remaining(companyId, [...ids.keys()])) ids.set(id, true);
          } catch {
            // Retry individually inside the scoped worker's error boundary.
            direct.delete(companyId);
          }
        }
      },
      remaining(scope?: IssueRecoveryScope) {
        if (scope?.issueId) {
          const ids = direct.get(scope.companyId);
          if (!ids?.has(scope.issueId)) return remaining(scope.companyId, [scope.issueId]);
          return ids.get(scope.issueId) ? [scope.issueId] : [];
        }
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
  return { agents, ids, router };
}

type Grant = { name: string; generation: string; changes: string | null; due: boolean };
const RESCAN_MS = 5 * 60_000;
const ROUND_MS = 6_000;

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
  const companies = sql`select distinct company_id from agents where id = any(${agents})`;
  const marker = `worker:${boot}`;
  let previous: string | undefined;
  let rescanAt = 0;
  let lastFold: string | null = null;
  let lastServed: string | null = null;
  let next = Date.now();

  async function acquire() {
    // A local minute limit belongs to the checker, not the task. A peer
    // with room may take the whole lane, never just run a second check.
    // This is only a placement hint: the repair still reserves a real slot.
    const spare = !pacing.heldUntil(new Date());
    // Only a checker that actually runs this queue may take a lane. Keep
    // these short-lived boot markers independent of dispatch readiness.
    return db.execute<Grant>(sql`with heartbeat as (
        insert into assignment_owner (name, holder, generation, expires_at)
        values (${marker}, ${boot}, 1, clock_timestamp() + interval '12 seconds')
        on conflict (name) do update set expires_at = excluded.expires_at returning holder
      ), prune as (
        delete from assignment_owner where name like 'worker:%' and name <> ${marker}
          and expires_at < now() - interval '1 minute'
      ), members as materialized (
        select array_agg(holder order by holder) as boots from (
          select holder from heartbeat
          union select holder from assignment_owner where name like 'worker:%' and expires_at > now()
        ) live
      ), preferred as materialized (
        select lane from unnest(${`{${lanes.join(",")}}`}::text[]) with ordinality as item(lane, pos), members
        where cardinality(boots) = 1 or ${lanes.length}::int = 1
          or boots[1 + ((pos - 1) % cardinality(boots))::int] = ${boot}
      ), offers as materialized (
        select r.company_id, r.issue_id, r.xmin::text as version, o.name, o.generation
        from assignment_recovery r join unnest(${assignments}) m(agent, lane) on m.agent = r.agent_id
        join assignment_owner o on o.name = m.lane
        where ${spare} and r.company_id in (${companies}) and r.state = 'paced' and o.holder <> ${boot}
          and r.due_at <= now() + interval '65 seconds'
      ), granted as (
        insert into assignment_owner as a (name, holder, generation, expires_at)
        select wanted.lane, ${boot}::uuid, 1, clock_timestamp() + interval '12 seconds'
          from unnest(${`{${lanes.join(",")}}`}::text[]) as wanted(lane)
          where wanted.lane in (select lane from preferred)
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
            and not (a.name in (select lane from preferred)) then a.expires_at else excluded.expires_at end
        where (a.holder = excluded.holder and a.expires_at > clock_timestamp())
          or (a.expires_at <= clock_timestamp() and (a.name in (select lane from preferred)
            or a.expires_at < clock_timestamp() - interval '4 seconds'))
          or exists (select from offers p where p.name = a.name and p.generation = a.generation)
        returning name, generation
      ), moved as (
        update assignment_recovery r set state = 'ready', due_at = now()
        from offers p join granted g on g.name = p.name and g.generation = p.generation + 1
        where r.company_id = p.company_id and r.issue_id = p.issue_id and r.xmin::text = p.version returning r.issue_id
      )
      select name, generation::text,
        (select c.company_id from (${companies}) c where exists
          (select from assignment_changes b where b.company_id = c.company_id)
          order by (c.company_id > ${lastFold}::uuid) desc, c.company_id limit 1) as changes,
        exists (select from moved) or exists (select from assignment_recovery
          where company_id in (${companies}) and agent_id = any(${agents}) and due_at <= now()) as due
      from granted`);
  }

  // Take a row lock only inside a single database statement. Never keep a
  // transaction open while a process is checking tasks or waiting on time.
  const grantRow = (generation: string, lane = "tasks") => sql`select 1 from assignment_owner
    where name = ${lane} and holder = ${boot} and generation = ${generation}::bigint
      and expires_at > clock_timestamp()`;
  const fence = (generation: string) => sql`${grantRow(generation)} for update`;

  async function rebuild(generation: string, takeover: boolean) {
    // No change notice is guaranteed for a legacy or external writer. The
    // periodic repair inserts missing tasks only; never reset a live deadline.
    const invalidate = takeover ? sql`, invalidate as (
      delete from issue_recovery_full_passes where company_id in (${companies})
        and queue in ('assigned-work-invariant', 'stale-issue-locks') and exists (select from mine)
    )` : sql``;
    await db.execute(sql`with mine as materialized (${fence(generation)})${invalidate}
      insert into assignment_recovery as a (company_id, issue_id, agent_id, state, due_at)
      select i.company_id, i.id, i.assignee_agent_id, 'ready', now() from issues i
      join agents agent on agent.id = i.assignee_agent_id and agent.company_id = i.company_id cross join mine
      where agent.id = any(${agents}) and
        (i.status in ('todo','in_progress','blocked') or i.checkout_run_id is not null or i.execution_run_id is not null)
      on conflict (company_id, issue_id) do update set agent_id = excluded.agent_id, state = 'ready', due_at = now()
        where a.agent_id <> excluded.agent_id or (${takeover} and a.state = 'held')`);
  }

  async function fold(generation: string, companyId: string) {
    // Rotate companies. The version comparison prevents consuming a hint
    // committed after the snapshot used to resolve its graph.
    lastFold = companyId; // even a failed page must yield to the next company
    await db.execute(sql`with mine as materialized (${fence(generation)}), pending as materialized (
      select b.company_id, b.slot, b.xmin::text as version from assignment_changes b
      where b.company_id = ${companyId} and b.company_id in (${companies})
      order by b.queued_at, b.slot limit 128
    ), consumed as (
      delete from assignment_changes b using pending p, mine
      where b.company_id = p.company_id and b.slot = p.slot and b.xmin::text = p.version returning b.company_id, b.hints
    ), changes as (
      select distinct b.company_id, h.* from consumed b cross join lateral
        jsonb_to_recordset(b.hints) h(issue_id uuid, run_id uuid, agent_id uuid, approval_id uuid)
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
      where i.assignee_agent_id = any(${agents}) and exists (select from agents selected
        where selected.id = i.assignee_agent_id and selected.company_id = i.company_id) and
        (i.status in ('todo','in_progress','blocked') or i.checkout_run_id is not null or i.execution_run_id is not null)
    ), retired as (
      delete from assignment_recovery a using affected s
      where a.company_id = s.company_id and a.issue_id = s.id and not exists
        (select from current_tasks i where i.company_id = a.company_id and i.id = a.issue_id)
    )
    insert into assignment_recovery as a (company_id, issue_id, agent_id, state, due_at)
      select company_id, id, assignee_agent_id, 'ready', now() from current_tasks
      on conflict (company_id, issue_id) do update set agent_id = excluded.agent_id, state = 'ready',
        due_at = least(a.due_at, now())`);
  }

  async function serve(grants: Grant[], signal: AbortSignal, stopAt: number) {
    const epochs = new Map(grants.map(g => [g.name, g.generation]));
    const owned = ids.filter(id => epochs.has(laneFor.get(id)!));
    const selected = sql`${`{${owned.join(",")}}`}::uuid[]`;
    // Pick one due company per page. A tenant with a full or broken page
    // cannot monopolize other tenants' checks.
    const batch = await db.execute<Task>(sql`with target as materialized (
      select c.company_id from (select distinct company_id from agents where id = any(${selected})) c
      where exists (select from assignment_recovery r where r.company_id = c.company_id
        and r.agent_id = any(${selected}) and r.due_at <= now())
      order by (c.company_id > ${lastServed}::uuid) desc, c.company_id limit 1
    ), page as materialized (
      select r.issue_id, r.company_id, r.agent_id, r.xmin::text as version
      from assignment_recovery r join target using (company_id)
      where r.due_at <= now() and r.agent_id = any(${selected})
      order by r.due_at, r.issue_id limit ${BATCH}
    )
    select p.issue_id as id, p.company_id as "companyId", p.agent_id as "agentId", p.version,
      i.checkout_run_id is not null or i.execution_run_id is not null as locked,
      coalesce(i.status in ('todo','in_progress','blocked'), false) as open
    from page p left join issues i on i.id = p.issue_id and i.company_id = p.company_id
      and i.assignee_agent_id = p.agent_id`);
    if (!batch.length) return;
    const companyId = lastServed = batch[0]!.companyId;
    type Answer = { id: string; state: string; due: string | null; version: string; lane: string; epoch: string };
    const results: Answer[] = [];
    const active = () => canRun() && !signal.aborted && performance.now() < stopAt;
    const eligible = sql`${issues.assigneeAgentId} = any(${selected})`;
    const issueIds = batch.filter(t => t.open).map(t => t.id);
    // The batch read is an optimization, not a failure boundary. On error
    // retry as individual reads, preserving the worktree and hold filters.
    let suspects: Set<string> | undefined;
    let facts: Awaited<ReturnType<NonNullable<Sweep["prefetchBatch"]>>> | undefined;
    if (issueIds.length && active()) {
      try {
        const rows = await sweep.listSuspects({ companyId, issueIds, changed: eligible }, null, BATCH);
        suspects = new Set(rows.map(row => row.id));
        if (suspects.size > 1 && active()) facts = await sweep.prefetchBatch?.(companyId, [...suspects]);
      } catch { /* Fall back to the point path below. */ }
    }
    let failures = 0;
    for (const { id, locked, open, agentId, version } of batch) {
      if (!active()) break;
      const lane = laneFor.get(agentId)!;
      const epoch = epochs.get(lane)!;
      const admission = and(eq(issues.assigneeAgentId, agentId), sql`exists (${grantRow(epoch, lane)})`);
      let due = Infinity, paced = false, failed = false;
      const scope = { issueId: id, companyId, admission,
        onDeferredDeadline: (at: number, detail?: { processPaced?: true }) => {
          due = Math.min(due, at);
          paced ||= detail?.processPaced === true;
        } };
      if (locked) {
        try { await owner.locks(scope); }
        catch { failed = true; }
      }
      if (open) {
        if (!active()) break;
        try {
          const check = suspects ? suspects.has(id) :
            (await sweep.listSuspects({ companyId, issueId: id, pointAssignee: agentId, changed: eligible }, null, 1)).length > 0;
          if (check) {
            if (!active()) break;
            await sweep.checkIssue({ ...scope, ...(facts ? { preloaded: facts.get(id) ?? null } : {}) });
          }
        } catch { failed = true; }
      }
      if (failed) {
        failures++;
        paced = false;
        due = Date.now() + 10_000;
      }
      results.push({ id, lane, epoch, version, state: !locked && !open ? "remove" : paced ? "paced" : isFinite(due) ? "due" : "held",
        due: isFinite(due) ? new Date(due).toISOString() : null });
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
        where a.company_id = ${companyId} and a.issue_id = r.id and a.xmin::text = r.version and r.state = 'remove'
      )
      update assignment_recovery a set state = r.state, due_at = coalesce(r.due, now() + interval '5 minutes')
        from answer r where a.company_id = ${companyId} and a.issue_id = r.id and a.xmin::text = r.version and r.state <> 'remove'`);
    if (batch.length === BATCH || results.length < batch.length) next = Date.now() + 50;
    if (failures) throw new Error(`Assignment recovery deferred ${failures} failed checks`);
  }

  const worker = coordinator.register(DELIVERY_QUEUES.assignmentOwner, {
    retryMs: 2_000, coalesceMs: 200, pausePassiveMaintenance: true,
    nextRunAt: () => next, hasPending: async () => false,
    run: async signal => {
      next = Date.now() + 2_000;
      if (!canRun()) return;
      // Include discovery and prefetch in the half-lease allowance.
      const stopAt = performance.now() + ROUND_MS;
      const grants = [...await acquire()];
      if (!grants.length) return;
      if (grants[0]!.changes || grants[0]!.due) next = Date.now() + 500;
      // Only the first lane drains the common inbox. Other lanes consume
      // their own durable deadlines, not a possibly missed notification.
      const primary = grants.find(g => g.name === "tasks");
      const takeover = primary && previous !== primary.generation;
      const repair = primary && (takeover || Date.now() >= rescanAt);
      if (primary && repair) {
        await rebuild(primary.generation, !!takeover);
        previous = primary.generation;
        rescanAt = Date.now() + RESCAN_MS;
      }
      // A broken fold must not prevent checking already published tasks.
      let foldFailed = false;
      if (primary?.changes) {
        try { await fold(primary.generation, primary.changes); }
        catch { foldFailed = true; }
      }
      if ((repair || primary?.changes || grants[0]!.due) && canRun() && !(await owner.schedulingSuppressed())) {
        await serve(grants, signal, stopAt);
      }
      if (foldFailed) throw new Error("Assignment recovery inbox remains pending");
    },
  });
  return { ...worker, invalidate: worker.wake };
}
