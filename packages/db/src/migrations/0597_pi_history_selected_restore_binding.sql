-- paperclip:migration-compat online_compatible: adds a read-only function, leaving the backup-based binding and existing callers unchanged.

-- A new Runner after loss of its harness has no archive manifest to nominate a run.
-- Only the server's replacement decision can do so. The reader independently proves
-- the latest immutable settlement, session, byte range and digest before delivery.
create function public.pi_history_selected_restore_binding(
  p_company uuid, p_destination_run uuid, p_destination_provider_lease text)
returns table (agent_id uuid, predecessor_run_id uuid, finished_at timestamptz, session_id text, last_admission_at timestamptz)
language sql stable security definer set search_path = pg_catalog, public
as $fn$
with destination as (
  select r.id, r.company_id, r.agent_id, r.native_issue_id, r.native_session_id, r.started_at,
         r.runner_profile_json -> 'piHistoryRestore' as intent, r.session_id_before as pi_id
    from public.heartbeat_runs r
    join public.environment_leases l on l.company_id = r.company_id and l.heartbeat_run_id = r.id
      and l.issue_id = r.native_issue_id and l.provider = 'boat' and l.provider_lease_id = p_destination_provider_lease
    join public.pi_history_restore_allowlist a on a.company_id = r.company_id and a.agent_id = r.agent_id
      and a.environment_id = l.environment_id
    join public.issues i on i.company_id = r.company_id and i.id = r.native_issue_id
      and i.execution_run_id = r.id and i.assignee_agent_id = r.agent_id
    join public.agent_task_sessions t on t.company_id = r.company_id and t.agent_id = r.agent_id
      and t.adapter_type = 'paperclip_runner' and t.task_key = r.native_issue_id::text
      and t.session_params_json ->> 'sessionId' = r.native_session_id::text
      and t.session_display_id = r.session_id_before
   where r.company_id = p_company and r.id = p_destination_run
     and r.runtime_mode = 'native' and r.driver_kind = 'pi_rpc' and r.status = 'running'
     and r.started_at is not null and r.finished_at is null
     and l.status = 'active' and l.released_at is null and (l.expires_at is null or l.expires_at > now())
     and (i.conversation_agent_id is null or (i.conversation_agent_id = r.agent_id and
          r.context_snapshot ->> 'conversationSessionGeneration' = i.conversation_session_generation::text))
     and r.runner_profile_json #>> '{sessionCheckpoint,identity,runId}' = r.id::text
     and r.runner_profile_json #>> '{sessionCheckpoint,identity,sessionId}' = r.native_session_id::text
     and r.runner_profile_json #>> '{sessionCheckpoint,sessionId}' = r.session_id_before
     and r.runner_profile_json #>> '{sessionCheckpoint,providerSessionId}' = r.session_id_before
     and r.runner_profile_json #>> '{nativeExecutionInput,provider,kind}' = 'pi_rpc'
     and r.result_json -> 'personStop' is null and r.result_json -> 'personStopHeld' is null
     and r.result_json -> 'executionCancellation' is null and r.result_json -> 'startupCancellation' is null
     and not exists (select 1 from public.heartbeat_run_events e where e.company_id = r.company_id and e.run_id = r.id
                      and e.event_type in ('turn.accepted', 'turn.started', 'native.pi_history_restored'))
), source as (
  select s.id, s.company_id, s.native_issue_id, s.native_session_id, s.agent_id, s.finished_at, d.pi_id,
         l.acquired_at, l.released_at
    from destination d
    join public.heartbeat_runs s on s.company_id = d.company_id and s.agent_id = d.agent_id
      and s.native_session_id = d.native_session_id and s.native_issue_id = d.native_issue_id
      and s.id::text = d.intent ->> 'sourceRunId'
    join public.environment_leases l on l.company_id = s.company_id and l.heartbeat_run_id = s.id
      and l.issue_id = s.native_issue_id and l.provider = 'boat'
   where (select count(*) from destination) = 1 and d.id <> s.id
     and d.intent = jsonb_build_object('v', 1, 'runId', d.id, 'sourceRunId', s.id,
          'normalizedSessionId', d.native_session_id, 'sessionId', d.pi_id)
     and s.status in ('succeeded', 'failed') and s.finished_at <= d.started_at
     and s.runtime_mode = 'native' and s.driver_kind = 'pi_rpc'
     and s.session_id_after = d.pi_id and d.pi_id <> s.native_session_id::text
     and s.runner_profile_json #>> '{sessionCheckpoint,identity,runId}' = s.id::text
     and s.runner_profile_json #>> '{sessionCheckpoint,identity,sessionId}' = s.native_session_id::text
     and s.runner_profile_json #>> '{sessionCheckpoint,sessionId}' = d.pi_id
     and s.runner_profile_json #>> '{sessionCheckpoint,providerSessionId}' = d.pi_id
     and s.runner_profile_json #>> '{sessionCheckpoint,activeTurnId}' is null
     and coalesce(s.runner_profile_json #> '{sessionCheckpoint,pendingRuntimeRequests}', '[]') = '[]'::jsonb
     -- A durable Runner identity can outlive its allocation. Do not discard a retained
     -- second box in the eligibility filters and use the first box as proof of release.
     and not exists (select 1 from public.environment_leases other
          where other.company_id = s.company_id and other.heartbeat_run_id = s.id and other.id <> l.id)
     and l.provider_lease_id <> p_destination_provider_lease and l.released_at <= now()
     and l.status in ('released', 'expired') and l.cleanup_status = 'success'
     -- The old allocation can have been handed off. Every holder must have released it.
     and not exists (select 1 from public.environment_leases holder
          where holder.company_id = s.company_id and holder.provider = l.provider and holder.provider_lease_id = l.provider_lease_id
            and (holder.released_at is null or holder.released_at > now() or holder.status not in ('expired', 'released')
                 or holder.cleanup_status is distinct from 'success'))
     and not exists (select 1 from public.heartbeat_runs x where x.company_id = s.company_id
          and x.native_session_id = s.native_session_id and x.id not in (s.id, d.id)
          and (x.status in ('queued', 'running', 'scheduled_retry') or exists (
            select 1 from public.heartbeat_run_events e where e.company_id = s.company_id and e.run_id = x.id
              and e.event_type in ('turn.accepted','turn.started') and e.created_at >= s.finished_at)))
)
select s.agent_id, s.id, s.finished_at, s.pi_id, admission.last_admission_at
  from source s
  cross join lateral (
    select max(e.created_at) as last_admission_at from public.heartbeat_run_events e
    where e.company_id = s.company_id and e.run_id = s.id and e.agent_id = s.agent_id
      and e.event_type in ('turn.started','turn.accepted') group by e.run_id
  ) admission
 where (select count(*) from source) = 1 and admission.last_admission_at <= s.finished_at
   and admission.last_admission_at between s.acquired_at and s.released_at
$fn$;
--> statement-breakpoint
revoke all on function public.pi_history_selected_restore_binding(uuid, uuid, text) from public;
--> statement-breakpoint
do $grant$
begin
  if exists (select 1 from pg_roles where rolname = 'pi_history_checker') then
    execute 'grant execute on function public.pi_history_selected_restore_binding(uuid, uuid, text) to pi_history_checker';
  end if;
end
$grant$;
