CREATE INDEX CONCURRENTLY IF NOT EXISTS "chat_actions_github_response_open_idx" ON "chat_actions" USING btree ("id") WHERE "chat_actions"."kind" = 'github_response_comment'
      and "chat_actions"."status" = 'processed' and "chat_actions"."delivery_id" is not null
      and (coalesce("chat_actions"."result"->>'final', 'false') <> 'true'
        or (coalesce("chat_actions"."result"->>'statusNotice', 'true') <> 'false' and "chat_actions"."result"->>'versionAt' is not null));--> statement-breakpoint
CREATE INDEX CONCURRENTLY IF NOT EXISTS "chat_actions_github_response_conversation_idx" ON "chat_actions" USING btree ("conversation_id") WHERE "chat_actions"."kind" = 'github_response_comment';--> statement-breakpoint
CREATE INDEX CONCURRENTLY IF NOT EXISTS "chat_conversations_github_number_idx" ON "chat_conversations" USING btree ((substring("external_thread_id" from '^github:[^:]+:(?:issue:)?([1-9][0-9]*)(?::rc:[1-9][0-9]*)?$')),"endpoint_id");