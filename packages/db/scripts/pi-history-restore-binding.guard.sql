-- Run as the migration owner against a disposable database migrated through 0531.
-- The fixture is rolled back. A present stamp must never fall back to the no-stamp sentinel.
begin;

do $guard$
declare
  company uuid := gen_random_uuid();
  environment uuid := gen_random_uuid();
  agent uuid := gen_random_uuid();
  issue uuid := gen_random_uuid();
  destination_run uuid := gen_random_uuid();
  source_run uuid := gen_random_uuid();
  later_run uuid := gen_random_uuid();
  native_session uuid := gen_random_uuid();
  pi_session uuid := gen_random_uuid();
  runner uuid := gen_random_uuid();
  source_finished timestamptz := now() - interval '2 minutes';
  last_admission timestamptz := source_finished - interval '30 seconds';
  scope_digest text := 'sha256:' || repeat('a', 64);
  manifest text := 'sha256:' || repeat('b', 64);
  stamp jsonb := jsonb_build_object(
    'schema', 'paperclip.native-harness-backup-stamp.v2',
    'authorizedProviderLeaseId', 'guard-destination',
    'sourceProviderLeaseId', 'guard-source',
    'normalizedSessionId', native_session,
    'runnerInstanceId', runner,
    'sessionScopeSha256', scope_digest,
    'manifestSha256', manifest,
    'completedAt', source_finished
  );
begin
  insert into public.companies (id, name, issue_prefix)
    values (company, 'Restore binding guard', 'GUARD-' || company);
  insert into public.environments (id, name, driver) values (environment, 'Restore binding guard', 'sandbox');
  insert into public.agents (id, company_id, name) values (agent, company, 'Restore binding guard');
  insert into public.issues (id, company_id, title) values (issue, company, 'Restore binding guard');
  insert into public.heartbeat_runs
    (id, company_id, agent_id, status, runtime_mode, driver_kind, native_issue_id, native_session_id, started_at)
    values (destination_run, company, agent, 'running', 'native', 'pi_rpc', issue, native_session, now());
  insert into public.environment_leases
    (company_id, environment_id, issue_id, heartbeat_run_id, provider, provider_lease_id, metadata)
    values (company, environment, issue, destination_run, 'boat', 'guard-destination', '{}'::jsonb);
  insert into public.pi_history_restore_allowlist (company_id, environment_id, agent_id, note)
    values (company, environment, agent, 'Disposable guard fixture');

  if (select count(*) = 1 and bool_and(
        agent_id = agent and predecessor_run_id is null and finished_at is null
        and session_id is null and last_admission_at is null)
      from public.pi_history_restore_binding(company, destination_run, 'guard-destination')) is not true then
    raise exception 'An eligible destination without a stamp must return one sentinel';
  end if;

  update public.environment_leases set metadata = jsonb_build_object('nativeHarnessBackup', stamp)
    where heartbeat_run_id = destination_run;
  if exists (select 1 from public.pi_history_restore_binding(company, destination_run, 'guard-destination')) then
    raise exception 'A stamped destination without a current backup must return zero rows';
  end if;

  insert into public.native_harness_backups
    (company_id, issue_id, run_id, scope_digest, manifest_sha256, status, reference)
    values (company, issue, source_run, scope_digest, manifest, 'current', '{}'::jsonb);
  if exists (select 1 from public.pi_history_restore_binding(company, destination_run, 'guard-destination')) then
    raise exception 'A stamped destination without a backup owner must return zero rows';
  end if;

  insert into public.heartbeat_runs
    (id, company_id, agent_id, status, runtime_mode, driver_kind, native_issue_id, native_session_id,
     started_at, finished_at, runner_instance_id, session_id_after)
    values (source_run, company, agent, 'succeeded', 'native', 'pi_rpc', issue, native_session,
            source_finished - interval '1 minute', source_finished, runner, pi_session::text);
  if exists (select 1 from public.pi_history_restore_binding(company, destination_run, 'guard-destination')) then
    raise exception 'A stamped destination without a source lease must return zero rows';
  end if;

  insert into public.environment_leases
    (company_id, environment_id, issue_id, heartbeat_run_id, provider, provider_lease_id, status,
     released_at, failure_reason, cleanup_status, metadata)
    values (company, environment, issue, source_run, 'boat', 'guard-source', 'expired',
            source_finished, 'paperclip_runner_destroy_after_turn', 'failed',
            jsonb_build_object('nativeHarnessBackup', stamp || '{"authorizedProviderLeaseId":"guard-source"}'));
  if exists (select 1 from public.pi_history_restore_binding(company, destination_run, 'guard-destination')) then
    raise exception 'A stamped destination with failed source cleanup must return zero rows';
  end if;

  update public.environment_leases set cleanup_status = 'success' where heartbeat_run_id = source_run;
  insert into public.heartbeat_runs
    (id, company_id, agent_id, status, runtime_mode, driver_kind, native_issue_id, native_session_id, started_at)
    values (later_run, company, agent, 'failed', 'native', 'pi_rpc', issue, native_session, now() - interval '1 minute');
  insert into public.heartbeat_run_events (company_id, run_id, agent_id, seq, event_type, created_at)
    values (company, source_run, agent, 1, 'turn.completed', source_finished),
           (company, later_run, agent, 1, 'turn.completed', now() - interval '30 seconds');
  if exists (select 1 from public.pi_history_restore_binding(company, destination_run, 'guard-destination')) then
    raise exception 'A stamped destination with no owner admission must return zero rows';
  end if;

  insert into public.heartbeat_run_events (company_id, run_id, agent_id, seq, event_type, created_at)
    values (company, source_run, agent, 2, 'turn.accepted', last_admission - interval '1 second'),
           (company, source_run, agent, 3, 'turn.started', last_admission);
  if (select count(*) = 1 and bool_and(
        agent_id = agent and predecessor_run_id = source_run and finished_at = source_finished
        and session_id = pi_session::text and last_admission_at = last_admission)
      from public.pi_history_restore_binding(company, destination_run, 'guard-destination')) is not true then
    raise exception 'A complete binding must return exactly one predecessor, Pi session, and latest admission timestamp';
  end if;

  insert into public.heartbeat_run_events (company_id, run_id, agent_id, seq, event_type, created_at)
    values (company, later_run, agent, 2, 'turn.accepted', now() - interval '59 seconds');
  if exists (select 1 from public.pi_history_restore_binding(company, destination_run, 'guard-destination')) then
    raise exception 'An admitted later run must block a stamped binding without returning a sentinel';
  end if;
end
$guard$;

rollback;
