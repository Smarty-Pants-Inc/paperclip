-- paperclip:migration-compat online_compatible: contract migration. It applies only once the release that removed the GitHub review release step is the one serving, because that release never reads or writes these tables. They hold rows only where a repository set a release setting. Each drop holds its table and the chat_endpoints foreign-key lock only briefly, and lock_timeout (5s) bounds the wait. Every statement is idempotent and none uses CASCADE, so a dependent object that is not listed here makes the drop fail instead of being removed.
-- Removes the seven tables migration 0536 created for the GitHub review
-- release step, whose code is gone. Tables that reference chat_github_releases come first.
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
DROP TABLE IF EXISTS "chat_github_release_alarms";--> statement-breakpoint
DROP TABLE IF EXISTS "chat_github_release_edges";--> statement-breakpoint
DROP TABLE IF EXISTS "chat_github_release_head_claims";--> statement-breakpoint
DROP TABLE IF EXISTS "chat_github_release_intents";--> statement-breakpoint
DROP TABLE IF EXISTS "chat_github_release_policy_applications";--> statement-breakpoint
DROP TABLE IF EXISTS "chat_github_release_transfers";--> statement-breakpoint
DROP TABLE IF EXISTS "chat_github_releases";
