-- Pre-upgrade gate for removing Pi continuous sessions (run on fix-line).
-- Use a read-only connection to the primary. Keep new work/writes quiesced across
-- the final zero-row check and cutover; an empty snapshot alone is not a lock.
-- IDs only. Do not clear or rewrite a row to pass this gate. See pi-continuity-upgrade.md.
WITH run_inputs AS (
  SELECT r.id, r.company_id, r.agent_id, r.native_session_id, r.driver_kind, r.status, r.context_snapshot, r.result_json,
         COALESCE(r.native_issue_id::text, r.issue_id::text, r.context_snapshot->>'issueId') AS task_id,
         r.runner_profile_json #> '{nativeExecutionInput,provider}' AS saved_provider,
         COALESCE(a.adapter_config, '{}'::jsonb) || COALESCE(i.assignee_adapter_overrides->'adapterConfig', '{}'::jsonb) AS config
  FROM heartbeat_runs r
  JOIN agents a ON (a.company_id, a.id) = (r.company_id, r.agent_id)
  LEFT JOIN issues i ON i.company_id = r.company_id
    AND i.id::text = COALESCE(r.native_issue_id::text, r.issue_id::text, r.context_snapshot->>'issueId')
  -- Queue rows can still carry the legacy default until runtime selection.
  WHERE r.runtime_mode <> 'legacy' OR r.status IN ('queued', 'scheduled_retry')
), legacy_runs AS (
  SELECT r.* FROM run_inputs r
  WHERE COALESCE(r.saved_provider->>'kind', CASE WHEN r.driver_kind = 'pi_rpc' THEN 'pi_rpc' END,
                 r.config->>'provider') = 'pi_rpc'
    -- Once admitted the saved input wins over mutable adapter/issue settings.
    -- Without an admission, conservatively treat a Pi run as unstamped.
    AND (r.saved_provider->>'sessionContinuity' IS NULL OR r.saved_provider->>'sessionContinuity' = 'continuous')
), input_receipts AS (
  SELECT r.company_id, r.agent_id, r.task_id, r.id AS run_id, r.status,
         input.kind, input.id AS input_id
  FROM legacy_runs r
  CROSS JOIN LATERAL (
    SELECT CASE WHEN j.key = 'interactionIds' AND counts.comments = '[]'::jsonb
                THEN 'sealed_card_only' ELSE 'sealed_first_turn' END AS kind, ids.value #>> '{}' AS id
    FROM (VALUES ('commentIds'), ('interactionIds')) AS j(key)
    CROSS JOIN LATERAL (VALUES (
      CASE WHEN jsonb_typeof(r.context_snapshot #> '{firstTurnQueuedInput,commentIds}') = 'array'
        THEN r.context_snapshot #> '{firstTurnQueuedInput,commentIds}' ELSE '[]'::jsonb END
    )) AS counts(comments)
    CROSS JOIN LATERAL jsonb_array_elements(CASE
      WHEN jsonb_typeof(r.context_snapshot->'firstTurnQueuedInput'->j.key) = 'array'
        THEN r.context_snapshot->'firstTurnQueuedInput'->j.key ELSE '[]'::jsonb END) AS ids
    WHERE r.context_snapshot #>> '{firstTurnQueuedInput,schema}' = 'paperclip.first-turn-queued-input.v1'
      AND r.context_snapshot #>> '{firstTurnQueuedInput,runId}' = r.id::text
      AND NULLIF(btrim(r.context_snapshot #>> '{firstTurnQueuedInput,claimedAt}'), '') IS NOT NULL
    UNION
    SELECT CASE WHEN w.id IS NULL THEN 'steering_ack' ELSE 'cancelled_wake_steering_ack' END, j.key
    FROM jsonb_each(CASE WHEN jsonb_typeof(r.result_json->'queuedSteeringAcknowledgements') = 'object'
      THEN r.result_json->'queuedSteeringAcknowledgements' ELSE '{}'::jsonb END) AS j
    LEFT JOIN agent_wakeup_requests w ON (w.company_id, w.agent_id) = (r.company_id, r.agent_id)
      AND w.id::text = j.value->>'queueId' AND w.status = 'cancelled'
    WHERE j.value->>'status' = 'acknowledged'
    UNION
    SELECT 'held_session_input', j.value #>> '{}'
    FROM jsonb_array_elements(CASE WHEN jsonb_typeof(r.result_json #> '{continuedSessionInput,commentIds}') = 'array'
      THEN r.result_json #> '{continuedSessionInput,commentIds}' ELSE '[]'::jsonb END) AS j
    WHERE r.result_json #>> '{continuedSessionInput,runId}' = r.id::text
      AND r.result_json #>> '{continuedSessionInput,sessionId}' = r.native_session_id::text
  ) AS input
  WHERE input.id ~* '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
), pending_inputs AS (
  -- An ACK, ended run, or spent wake is not proof of an answer. Account for
  -- an attributed reply, Stop return, or durable user-visible failed delivery.
  SELECT x.* FROM input_receipts x
  WHERE NOT EXISTS (
    SELECT 1 FROM heartbeat_runs s
    WHERE (s.company_id, s.agent_id) = (x.company_id, x.agent_id)
      AND COALESCE(s.native_issue_id::text, s.issue_id::text, s.context_snapshot->>'issueId') = x.task_id
      AND ((s.result_json #> '{personStop,returned}') @> jsonb_build_array(x.input_id)
        OR jsonb_path_exists(s.result_json, '$.continuousReplies.*.questionCommentIds[*] ? (@ == $id)',
                            jsonb_build_object('id', x.input_id)))
  ) AND NOT EXISTS (
    SELECT 1 FROM issue_comments n
    WHERE n.company_id = x.company_id AND n.issue_id::text = x.task_id
      AND n.author_type = 'system' AND n.deleted_at IS NULL
      AND n.client_request_id = 'native-unanswered:' || x.run_id || ':' || x.input_id
  )
), pending_wakes AS (
  SELECT w.company_id, w.agent_id, q.task_id, COALESCE(handback.id, w.run_id, i.execution_run_id) AS run_id,
         w.status, w.id::text AS input_id
  FROM agent_wakeup_requests w
  CROSS JOIN LATERAL (VALUES (COALESCE(w.payload->>'issueId', w.payload #>> '{_paperclipWakeContext,issueId}'))) AS q(task_id)
  JOIN agents a ON (a.company_id, a.id) = (w.company_id, w.agent_id)
  LEFT JOIN issues i ON i.company_id = w.company_id AND i.id::text = q.task_id
  LEFT JOIN run_inputs bound ON (bound.company_id, bound.agent_id, bound.id) =
    (w.company_id, w.agent_id, COALESCE(w.run_id, i.execution_run_id))
  LEFT JOIN legacy_runs handback ON (handback.company_id, handback.agent_id, handback.task_id) = (w.company_id, w.agent_id, q.task_id)
    AND w.idempotency_key = 'continuous-unanswered:' || handback.id
  WHERE w.status IN ('queued', 'deferred_issue_execution', 'claimed', 'coalesced')
    AND (w.finished_at IS NULL OR w.status IN ('queued', 'deferred_issue_execution'))
    AND (handback.id IS NOT NULL OR (
      COALESCE(bound.saved_provider->>'kind', CASE WHEN bound.driver_kind = 'pi_rpc' THEN 'pi_rpc' END,
        (COALESCE(a.adapter_config, '{}'::jsonb) || COALESCE(i.assignee_adapter_overrides->'adapterConfig', '{}'::jsonb))->>'provider') = 'pi_rpc'
      AND (bound.saved_provider->>'sessionContinuity' IS NULL OR bound.saved_provider->>'sessionContinuity' = 'continuous')
      AND q.task_id IS NOT NULL))
)
SELECT CASE WHEN r.status = 'failed' AND f.phase = 'retryable_failure' AND f.result_id IS NULL
                   AND f.lease_owner IS NULL AND f.next_attempt_at > now()
            THEN 'failed_run_future_retry' ELSE 'run' END AS kind,
       r.company_id, r.agent_id, r.task_id, r.id AS run_id, r.status, NULL::text AS input_id
FROM legacy_runs r
LEFT JOIN native_run_finalizations f ON (f.company_id, f.run_id) = (r.company_id, r.id)
WHERE r.status IN ('queued', 'running', 'scheduled_retry')
   OR f.phase NOT IN ('committed', 'applied', 'terminal_failure')
UNION ALL
SELECT kind, company_id, agent_id, task_id, run_id, status, input_id FROM pending_inputs
UNION ALL
SELECT 'wake', company_id, agent_id, task_id, run_id, status, input_id FROM pending_wakes
UNION ALL
SELECT 'question_delivery', d.company_id, r.agent_id, d.issue_id::text, r.id, d.status, d.interaction_id::text
FROM issue_question_response_deliveries d
JOIN legacy_runs r ON (r.company_id, r.task_id) = (d.company_id, d.issue_id::text)
  AND r.id IN (d.source_run_id, d.target_run_id)
-- Once fallback is queued, the wake (above) owns delivery.
WHERE d.status IN ('pending', 'delivering')
UNION ALL
SELECT 'recovery_delivery', a.company_id, COALESCE(a.return_owner_agent_id, r.agent_id),
       r.task_id, r.id, a.status, a.id::text
FROM issue_recovery_actions a
JOIN legacy_runs r ON (r.company_id, r.task_id, r.id::text) =
  (a.company_id, a.source_issue_id::text, a.evidence #>> '{executionReconciliation,runId}')
WHERE a.status = 'resolved' AND a.evidence->>'continuationDelivery' = 'pending'
ORDER BY company_id, agent_id, task_id, kind, run_id, input_id;
