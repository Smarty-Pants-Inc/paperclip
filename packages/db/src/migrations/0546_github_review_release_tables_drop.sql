-- paperclip:migration-compat online_compatible: contract migration. It applies only once the release that removed the GitHub review release step is the one serving, because that release never reads or writes these tables. It drops the seven tables only when all of them are empty, and fails without changing anything when any holds a row: their rows are tenant data that can carry an owner's own words, so they are never dropped silently. Each drop holds its table and the chat_endpoints foreign-key lock only briefly, and lock_timeout (5s) bounds the wait. Every statement is idempotent and none uses CASCADE, so a dependent object that is not listed here makes the drop fail instead of being removed.
-- Removes the seven tables migration 0536 created for the GitHub review
-- release step, whose code is gone. Tables that reference chat_github_releases come first.
-- If this fails because a table holds rows, export them with the owner's yes (the product owner for principal rows,
-- the client's own authority for client rows) and drop the tables in a separate, explicit step.
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
DO $$
DECLARE
	release_table text;
	has_rows boolean;
BEGIN
	FOREACH release_table IN ARRAY ARRAY[
		'chat_github_release_alarms',
		'chat_github_release_edges',
		'chat_github_release_head_claims',
		'chat_github_release_intents',
		'chat_github_release_policy_applications',
		'chat_github_release_transfers',
		'chat_github_releases'
	] LOOP
		IF to_regclass(format('public.%I', release_table)) IS NOT NULL THEN
			EXECUTE format('SELECT EXISTS (SELECT 1 FROM public.%I LIMIT 1)', release_table) INTO has_rows;
			IF has_rows THEN
				RAISE EXCEPTION 'chat_github_release_* tables hold rows (%): export them with the owner''s yes before dropping', release_table;
			END IF;
		END IF;
	END LOOP;
END
$$;--> statement-breakpoint
DROP TABLE IF EXISTS "chat_github_release_alarms";--> statement-breakpoint
DROP TABLE IF EXISTS "chat_github_release_edges";--> statement-breakpoint
DROP TABLE IF EXISTS "chat_github_release_head_claims";--> statement-breakpoint
DROP TABLE IF EXISTS "chat_github_release_intents";--> statement-breakpoint
DROP TABLE IF EXISTS "chat_github_release_policy_applications";--> statement-breakpoint
DROP TABLE IF EXISTS "chat_github_release_transfers";--> statement-breakpoint
DROP TABLE IF EXISTS "chat_github_releases";
