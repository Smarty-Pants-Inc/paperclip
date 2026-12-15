-- paperclip:migration-compat online_compatible: Replaces a read-only function; no table, column or caller changes.

-- A second failed start on the same conversation restores the first failed start's marked save, so its own save is
-- marked with that failed run's manifest. The binding followed one hop and refused (the owner was a failed run). It now
-- follows the chain of marked saves back to the first unmarked backup (the succeeded run's); see the comment below.

create or replace function public.pi_history_restore_binding(
  p_company uuid, p_destination_run uuid, p_destination_provider_lease text)
returns table (agent_id uuid, predecessor_run_id uuid, finished_at timestamptz, session_id text, last_admission_at timestamptz)
language sql
stable
security definer
set search_path = pg_catalog, public
as $fn$
with recursive
-- Require a single active destination lease, its running Pi run, and an allowlist entry.
dst_lease as (
  select l.*
    from public.environment_leases l
   where l.company_id = p_company
     and l.heartbeat_run_id = p_destination_run
     and l.provider_lease_id = p_destination_provider_lease
     and l.provider = 'boat'
     and l.status = 'active'
     and l.released_at is null
     and (l.expires_at is null or l.expires_at > now())
),
dst_lease_1 as (select * from dst_lease where (select count(*) from dst_lease) = 1),

dst_run as (
  select r.*
    from public.heartbeat_runs r, dst_lease_1 d
   where r.id = p_destination_run
     and r.company_id = p_company
     and r.status = 'running'
     and r.runtime_mode = 'native'
     and r.driver_kind = 'pi_rpc'
     and r.native_issue_id = d.issue_id
),
dst_run_1 as (select * from dst_run where (select count(*) from dst_run) = 1),

allowed as (
  select 1
    from public.pi_history_restore_allowlist a, dst_lease_1 d, dst_run_1 r
   where a.company_id = p_company and a.environment_id = d.environment_id and a.agent_id = r.agent_id
),

-- Verify the destination stamp before looking for a current backup and its owner run.
dst_stamp as (
  select d.metadata -> 'nativeHarnessBackup' as s
    from dst_lease_1 d, dst_run_1 r
   where d.metadata -> 'nativeHarnessBackup' ->> 'schema' = 'paperclip.native-harness-backup-stamp.v2'
     and d.metadata -> 'nativeHarnessBackup' ->> 'authorizedProviderLeaseId' = d.provider_lease_id
     and d.metadata -> 'nativeHarnessBackup' ->> 'sourceProviderLeaseId' is not null
     and d.metadata -> 'nativeHarnessBackup' ->> 'sourceProviderLeaseId' <> d.provider_lease_id
     and d.metadata -> 'nativeHarnessBackup' ->> 'normalizedSessionId' = r.native_session_id::text
     and d.metadata -> 'nativeHarnessBackup' ->> 'manifestSha256' like 'sha256:%'
),

backup as (
  select b.*
    from public.native_harness_backups b, dst_run_1 r, dst_stamp st
   where b.company_id = p_company
     and b.issue_id = r.native_issue_id
     and b.scope_digest = st.s ->> 'sessionScopeSha256'
     and b.manifest_sha256 = st.s ->> 'manifestSha256'
     and b.status = 'current'
),
backup_1 as (select * from backup where (select count(*) from backup) = 1),

-- The run whose conversation the backup holds. Normally the backup's own run. A backup that a FAILED run saved of the
-- harness it restored, with no provider session opened and the same provider session identity and Pi settle claim,
-- carries the restored backup's manifest (restored_from_manifest_sha256, written by code at save time): its content is
-- that backup's. The restored backup may itself be such a save (a second failed start on the same conversation), so
-- the chain of marked saves is followed back to the first unmarked backup: the succeeded run's, which is the owner.
-- Every marked saver on the chain must be a failed run of this conversation that follows the owner and never submitted a turn.
chain as (
  select b.id, b.run_id, b.issue_id, b.scope_digest, b.restored_from_manifest_sha256 as restored_from, 0 as depth
    from backup_1 b
  union all
  select pb.id, pb.run_id, pb.issue_id, pb.scope_digest, pb.restored_from_manifest_sha256, c.depth + 1
    from chain c
    join public.native_harness_backups pb
      on pb.company_id = p_company
     and pb.issue_id = c.issue_id
     and pb.scope_digest = c.scope_digest
     and pb.manifest_sha256 = c.restored_from
     and pb.id <> c.id
     and pb.run_id <> c.run_id
     and pb.status in ('current', 'superseded')
   where c.restored_from is not null and c.depth < 32
),
inherited as (select run_id from chain where depth > 0 and restored_from is null),
inherited_1 as (select * from inherited where (select count(distinct run_id) from inherited) = 1),
owner as (
  select o.*
    from public.heartbeat_runs o, backup_1 b, dst_run_1 r, dst_stamp st
   where o.company_id = p_company
     and (
       (b.restored_from_manifest_sha256 is null and o.id = b.run_id)
       or (b.restored_from_manifest_sha256 is not null
           and o.id = (select run_id from inherited_1 limit 1)
           and (select count(*) from chain where restored_from is not null) = (
             select count(*)
               from chain c
               join public.heartbeat_runs s on s.id = c.run_id and s.company_id = p_company
              where c.restored_from is not null
                and s.status = 'failed'
                and s.runtime_mode = 'native' and s.driver_kind = 'pi_rpc'
                and s.agent_id = o.agent_id
                and s.native_issue_id = o.native_issue_id
                and s.native_session_id = o.native_session_id
                and s.runner_instance_id = o.runner_instance_id
                and s.started_at >= o.finished_at
                and s.started_at < r.started_at)
           -- No marked saver ever submitted or ran a turn: its provider never opened, in any attempt of the run.
           and not exists (
             select 1
               from chain c
               join public.heartbeat_run_events e on e.run_id = c.run_id and e.company_id = p_company
              where c.restored_from is not null
                and e.event_type in ('turn.submitted', 'turn.accepted', 'turn.started', 'tool.execution.started'))
           -- One backup per hop: a manifest that two backups of the scope share is ambiguous.
           and not exists (select 1 from chain group by depth having count(*) > 1))
     )
     and o.agent_id = r.agent_id
     and o.native_issue_id = r.native_issue_id
     and o.native_session_id = r.native_session_id
     and o.status = 'succeeded'
     and o.runtime_mode = 'native' and o.driver_kind = 'pi_rpc'
     and o.runner_instance_id::text = st.s ->> 'runnerInstanceId'
     and o.finished_at is not null
     and o.finished_at <= r.started_at
),
owner_1 as (select * from owner where (select count(*) from owner) = 1),

-- Only admitted turns count. A later run that never admitted a turn does not block restore.
later_runs as (
  select x.id
    from public.heartbeat_runs x, owner_1 o, dst_run_1 r
   where x.company_id = p_company
     and x.agent_id = o.agent_id
     and x.native_issue_id = o.native_issue_id
     and x.native_session_id = o.native_session_id
     and x.id <> o.id
     and x.id <> r.id
     and x.id not in (select run_id from chain)
     and x.started_at > o.finished_at
     and x.started_at < r.started_at
     and (exists (
       select 1 from public.heartbeat_run_events e
        where e.run_id = x.id
          and e.company_id = p_company
          and e.event_type in ('turn.accepted', 'turn.started')
     )
     -- A marked save never brings back an older conversation over a newer one: any later SUCCEEDED run of this
     -- conversation refuses it, admitted or not.
     or ((select restored_from_manifest_sha256 from backup_1) is not null and x.status = 'succeeded'))
),

-- Independently bind the owner run to its released source lease and matching stamp.
src_lease as (
  select l.*
    from public.environment_leases l, owner_1 o, backup_1 b, dst_stamp st
   where l.company_id = p_company
     and l.issue_id = o.native_issue_id
     and l.heartbeat_run_id = b.run_id
     and l.provider = 'boat'
     and l.provider_lease_id = st.s ->> 'sourceProviderLeaseId'
     and l.released_at is not null and l.released_at <= now()
     and (l.status = 'released'
          or (l.status = 'expired'
              and l.failure_reason = 'paperclip_runner_destroy_after_turn'
              and l.cleanup_status = 'success'))
     and l.metadata -> 'nativeHarnessBackup' ->> 'schema' = st.s ->> 'schema'
     and l.metadata -> 'nativeHarnessBackup' ->> 'normalizedSessionId' = st.s ->> 'normalizedSessionId'
     and l.metadata -> 'nativeHarnessBackup' ->> 'runnerInstanceId' = st.s ->> 'runnerInstanceId'
     and l.metadata -> 'nativeHarnessBackup' ->> 'sessionScopeSha256' = st.s ->> 'sessionScopeSha256'
     and l.metadata -> 'nativeHarnessBackup' ->> 'manifestSha256' = st.s ->> 'manifestSha256'
     and l.metadata -> 'nativeHarnessBackup' ->> 'completedAt' = st.s ->> 'completedAt'
     and l.metadata -> 'nativeHarnessBackup' ->> 'sourceProviderLeaseId' = l.provider_lease_id
     and l.metadata -> 'nativeHarnessBackup' ->> 'authorizedProviderLeaseId' = l.provider_lease_id
),
src_lease_1 as (select * from src_lease where (select count(*) from src_lease) = 1)
select o.agent_id,
       o.id as predecessor_run_id,
       o.finished_at,
       case
         when o.session_id_after is null then null
         when o.session_id_after = o.native_session_id::text then null
         else o.session_id_after
       end as session_id,
       admission.last_admission_at
  from owner_1 o
  cross join lateral (
    select max(e.created_at) as last_admission_at
      from public.heartbeat_run_events e
     where e.run_id = o.id
       and e.company_id = p_company
       and e.event_type in ('turn.accepted', 'turn.started')
     -- Aggregate only the owner's event range, not a walk of the company-wide time index.
     group by e.run_id
  ) admission
  cross join src_lease_1 s
  cross join dst_stamp st
  cross join allowed
 where admission.last_admission_at is not null
   and (select count(*) from dst_stamp) = 1
   and (select count(*) from allowed) = 1
   and (select count(*) from later_runs) = 0
   and (o.session_id_after is null
        or o.session_id_after = o.native_session_id::text
        or o.session_id_after ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')
union all
-- Only an absent stamp can return the sentinel. Any present stamp with a broken chain returns no rows.
select r.agent_id, null::uuid, null::timestamptz, null::text, null::timestamptz
  from dst_lease_1 d, dst_run_1 r
 where (select count(*) from allowed) = 1
   and d.metadata -> 'nativeHarnessBackup' is null
$fn$;
--> statement-breakpoint
revoke all on function public.pi_history_restore_binding(uuid, uuid, text) from public;
--> statement-breakpoint

do $grant$
begin
  if exists (select 1 from pg_roles where rolname = 'pi_history_checker') then
    execute 'grant execute on function public.pi_history_restore_binding(uuid, uuid, text) to pi_history_checker';
  end if;
end
$grant$;
