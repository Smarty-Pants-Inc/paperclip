-- paperclip:migration-compat online_compatible: the previous release ignores the new column, its constant default avoids a table rewrite, and lock_timeout bounds the wait for the table lock.
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
ALTER TABLE "user_workspace_preferences" ADD COLUMN "reasoning_display" jsonb DEFAULT '{}'::jsonb NOT NULL;