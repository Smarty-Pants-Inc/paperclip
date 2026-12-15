-- paperclip:migration-compat online_compatible: a one-time UPDATE of GitHub review checks that ran out of retries before the outage fix shipped; it touches only failed, non-retryable github_review_check rows with code check_publication_failed whose newest review of that head is still queued or running without an assessment, and the previous release reads a retryable failed check the same way it reads any check due for a retry. The same release stops a refused credential or temporary GitHub fault from exhausting a check within minutes, so this backfill is needed once.
UPDATE "chat_actions" AS "action"
SET "status" = 'failed',
  "result" = "action"."result" || jsonb_build_object('attempts', 0, 'retryable', true,
    'retryAt', '1970-01-01T00:00:00.000Z', 'code', 'recovered_after_exhausted_retries'),
  "updated_at" = now()
WHERE "action"."kind" = 'github_review_check'
  AND "action"."status" = 'failed'
  AND coalesce("action"."result"->>'retryable', 'false') <> 'true'
  AND "action"."result"->>'code' = 'check_publication_failed'
  AND (
    SELECT "review"."state" IN ('queued', 'running') AND "review"."assessment" IS NULL
    FROM "chat_github_reviews" AS "review"
    WHERE "review"."endpoint_id" = "action"."endpoint_id"
      AND "review"."repository_id" = "action"."payload"->'event'->>'repositoryId'
      AND "review"."pull_number"::text = "action"."payload"->'event'->>'pullNumber'
      AND "review"."head_sha" = "action"."payload"->'event'->>'headSha'
    ORDER BY "review"."created_at" DESC
    LIMIT 1
  );
