-- paperclip:migration-compat online_compatible: one new table no earlier release reads, and an AFTER ROW trigger on heartbeat_runs that only writes this run's row of it when a statement sets context_snapshot or company_id; every other write of a run (events, output, status) does not fire it, and the previous release's writes pass through unchanged and keep the copy right. No row of heartbeat_runs is read or rewritten here. lock_timeout bounds the wait for the foreign key's and the CREATE TRIGGER table locks. Every statement is idempotent on replay.
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
CREATE TABLE IF NOT EXISTS "heartbeat_run_secret_registries" (
	"run_id" uuid PRIMARY KEY NOT NULL,
	"company_id" uuid NOT NULL,
	"registries" jsonb NOT NULL,
	CONSTRAINT "heartbeat_run_secret_registries_run_id_heartbeat_runs_id_fk" FOREIGN KEY ("run_id") REFERENCES "public"."heartbeat_runs"("id") ON DELETE cascade ON UPDATE no action,
	CONSTRAINT "heartbeat_run_secret_registries_object_check" CHECK (jsonb_typeof("heartbeat_run_secret_registries"."registries") = 'object')
);
--> statement-breakpoint
-- The two secret registries of a saved context, each only when the context has its key, and exactly as it stands there: a
-- malformed one stays malformed, so its readers refuse the copy as they refuse the context. The context is unpacked once:
-- joining an empty object returns the unpacked value itself, and OFFSET 0 keeps the planner from repeating that.
CREATE OR REPLACE FUNCTION paperclip_run_secret_registries(context jsonb) RETURNS jsonb
LANGUAGE sql STABLE SET search_path = public, pg_temp AS $$
	SELECT CASE WHEN jsonb_exists(unpacked.context, 'paperclipSecretRedactions')
			THEN jsonb_build_object('paperclipSecretRedactions', unpacked.context -> 'paperclipSecretRedactions') ELSE '{}'::jsonb END
		|| CASE WHEN jsonb_exists(unpacked.context, 'paperclipOutputSecretRedactions')
			THEN jsonb_build_object('paperclipOutputSecretRedactions', unpacked.context -> 'paperclipOutputSecretRedactions') ELSE '{}'::jsonb END
	FROM (SELECT $1 || '{}'::jsonb AS context OFFSET 0) unpacked;
$$;--> statement-breakpoint
-- Keeps the copy in step with the context, in the transaction that writes the context. A row that is right already is left
-- as it is. It writes last, after the run's own row, as every writer of a run does: nothing takes the two the other way round.
CREATE OR REPLACE FUNCTION paperclip_keep_run_secret_registries() RETURNS trigger
LANGUAGE plpgsql SET search_path = public, pg_temp AS $$
BEGIN
	INSERT INTO heartbeat_run_secret_registries AS kept (run_id, company_id, registries)
	VALUES (NEW.id, NEW.company_id, paperclip_run_secret_registries(NEW.context_snapshot))
	ON CONFLICT (run_id) DO UPDATE SET company_id = EXCLUDED.company_id, registries = EXCLUDED.registries
		WHERE (kept.company_id, kept.registries) IS DISTINCT FROM (EXCLUDED.company_id, EXCLUDED.registries);
	RETURN NULL;
END;
$$;--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_keep_run_secret_registries ON heartbeat_runs;--> statement-breakpoint
CREATE TRIGGER paperclip_keep_run_secret_registries AFTER INSERT OR UPDATE OF context_snapshot, company_id ON heartbeat_runs
	FOR EACH ROW EXECUTE FUNCTION paperclip_keep_run_secret_registries();
