-- paperclip:migration-compat online_compatible: Nullable columns and a wider NOT VALID check retain every existing write. Import only outstanding Stop receipts by unique interaction identity.
ALTER TABLE "issue_question_response_deliveries" DROP CONSTRAINT IF EXISTS "issue_question_response_deliveries_status_check";--> statement-breakpoint
ALTER TABLE "issue_question_response_deliveries" ADD COLUMN "answering_user_id" text;--> statement-breakpoint
ALTER TABLE "issue_question_response_deliveries" ADD COLUMN "authorizing_receipt_id" uuid;--> statement-breakpoint
ALTER TABLE "issue_question_response_deliveries" ADD COLUMN "held_at" timestamp with time zone;--> statement-breakpoint
ALTER TABLE "issue_question_response_deliveries" ADD CONSTRAINT "issue_question_response_deliveries_status_check" CHECK ("issue_question_response_deliveries"."status" IN ('pending', 'delivering', 'delivered', 'fallback_queued', 'failed', 'held', 'reserved')) NOT VALID;--> statement-breakpoint
-- Earlier versions recorded an unread steer as delivered. Never infer a
-- reservation from a copied run context, or replay an ambiguous old dispatch.
UPDATE issue_question_response_deliveries d
SET status = 'held', answering_user_id = i.resolved_by_user_id, held_at = w.updated_at,
    acknowledged_at = NULL, target_run_id = NULL, target_turn_id = NULL, attempt_count = d.attempt_count + 1
FROM agent_wakeup_requests w JOIN issue_thread_interactions i
  ON w.company_id = i.company_id AND w.payload->>'interactionId' = i.id::text
WHERE w.status = 'deferred_issue_execution' AND w.run_id IS NULL
  AND w.payload#>>'{executionWait,reason}' = 'person_stop_answer'
  AND w.idempotency_key = 'question-response:' || i.id::text
  AND w.requested_by_actor_id = i.resolved_by_user_id AND w.requested_by_actor_type = 'user'
  AND i.status = 'answered' AND i.kind = 'ask_user_questions'
  AND d.company_id = i.company_id AND d.issue_id = i.issue_id AND d.interaction_id = i.id;