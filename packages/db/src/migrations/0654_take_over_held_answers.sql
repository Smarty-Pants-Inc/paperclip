-- paperclip:migration-compat online_compatible: Data only, in one statement. It touches only answers that the previous release kept after a person's Stop: their wake is cancelled and names the stopped run. A server of the previous release reads such a wake as an ordinary waiting one.
-- The next release keeps such an answer in its delivery row. Without this step nobody would bring it along with the person's next message.
WITH kept AS (
  UPDATE agent_wakeup_requests w
  SET status = 'deferred_issue_execution', run_id = NULL, finished_at = NULL, error = NULL,
    payload = (w.payload - 'heldByPersonStop' - 'queuedCommentInterrupt') || '{"mutation": "interaction", "interactionKind": "ask_user_questions", "interactionStatus": "answered", "queuedSteeringReservations": {}, "executionWait": {"reason": "person_stop_answer", "trigger": null, "message": "Your answer is saved. The agent gets it when you send a message or continue the task."}}'::jsonb
  FROM issue_question_response_deliveries d JOIN issue_thread_interactions i
    ON i.company_id = d.company_id AND i.issue_id = d.issue_id AND i.id = d.interaction_id
  WHERE w.company_id = i.company_id AND w.idempotency_key = 'question-response:' || i.id::text
    AND w.status = 'cancelled' AND w.payload ? 'heldByPersonStop'
    AND w.requested_by_actor_type = 'user' AND w.requested_by_actor_id = i.resolved_by_user_id
    AND i.kind = 'ask_user_questions' AND i.status = 'answered' AND d.held_at IS NULL
  RETURNING d.id AS delivery_id, i.resolved_by_user_id, w.updated_at
)
UPDATE issue_question_response_deliveries d
SET status = 'held', answering_user_id = kept.resolved_by_user_id, held_at = kept.updated_at, authorizing_receipt_id = NULL,
  acknowledged_at = NULL, target_run_id = NULL, target_turn_id = NULL, attempt_count = d.attempt_count + 1, updated_at = now()
FROM kept WHERE d.id = kept.delivery_id;
