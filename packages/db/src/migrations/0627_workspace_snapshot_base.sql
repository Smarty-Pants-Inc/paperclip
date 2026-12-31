-- paperclip:migration-compat online_compatible: the new column is nullable with no default, so no row is rewritten and the previous release ignores it. Both triggers act only on a save that names a base or is named as one. The previous release writes neither, so its writes pass through unchanged. If it tries to delete a named base, that one deletion is refused and its cleanup records a failure and retries. The lookups use the existing (company_id, execution_workspace_id) index. lock_timeout bounds the wait for the table lock. Every statement is idempotent on replay.
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
ALTER TABLE "execution_workspace_snapshots" ADD COLUMN IF NOT EXISTS "base_snapshot_id" uuid;--> statement-breakpoint
-- A save may name one base: a whole, committed save of the same workspace. The share lock waits for a cleanup that is
-- claiming that base, and then the claimed base is refused. The base is chosen while the save is reserved and never
-- changes. It can only be dropped by a save that starts over as a whole one.
CREATE OR REPLACE FUNCTION paperclip_pin_workspace_snapshot_base() RETURNS trigger
LANGUAGE plpgsql SET search_path = public, pg_temp AS $$
BEGIN
	IF TG_OP = 'UPDATE' THEN
		IF NEW.base_snapshot_id IS NOT DISTINCT FROM OLD.base_snapshot_id THEN RETURN NEW; END IF;
		IF OLD.base_snapshot_id IS NOT NULL AND (NEW.base_snapshot_id IS NOT NULL
			OR OLD.status NOT IN ('pending', 'uploaded') OR NEW.status <> 'pending' OR NEW.object_key IS NOT NULL) THEN
			RAISE EXCEPTION 'remote_workspace_snapshot_base_fixed' USING ERRCODE = 'check_violation';
		END IF;
	END IF;
	IF NEW.base_snapshot_id IS NULL THEN RETURN NEW; END IF;
	IF NEW.status <> 'pending' OR NEW.object_key IS NOT NULL THEN
		RAISE EXCEPTION 'remote_workspace_snapshot_base_fixed' USING ERRCODE = 'check_violation';
	END IF;
	PERFORM 1 FROM execution_workspace_snapshots base
		WHERE base.id = NEW.base_snapshot_id AND base.company_id = NEW.company_id
			AND base.execution_workspace_id = NEW.execution_workspace_id AND base.generation < NEW.generation
			AND base.status IN ('committed', 'superseded') AND base.base_snapshot_id IS NULL
		FOR SHARE;
	IF NOT FOUND THEN
		RAISE EXCEPTION 'remote_workspace_snapshot_base_unavailable' USING ERRCODE = 'check_violation';
	END IF;
	RETURN NEW;
END;
$$;--> statement-breakpoint
-- Cleanup never deletes a row, it changes the status and removes the stored object, so a foreign key would protect
-- nothing. The check runs after this row is locked and reads what is committed then, so it sees a save that named this
-- base while the cleanup waited.
CREATE OR REPLACE FUNCTION paperclip_keep_workspace_snapshot_base() RETURNS trigger
LANGUAGE plpgsql SET search_path = public, pg_temp AS $$
BEGIN
	IF EXISTS (SELECT 1 FROM execution_workspace_snapshots dependent
		WHERE dependent.company_id = OLD.company_id AND dependent.execution_workspace_id = OLD.execution_workspace_id
			AND dependent.base_snapshot_id = OLD.id AND dependent.status <> 'deleted') THEN
		RAISE EXCEPTION 'remote_workspace_snapshot_base_in_use' USING ERRCODE = 'restrict_violation';
	END IF;
	RETURN NEW;
END;
$$;--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_pin_workspace_snapshot_base ON execution_workspace_snapshots;--> statement-breakpoint
CREATE TRIGGER paperclip_pin_workspace_snapshot_base BEFORE INSERT OR UPDATE OF base_snapshot_id ON execution_workspace_snapshots
	FOR EACH ROW EXECUTE FUNCTION paperclip_pin_workspace_snapshot_base();--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_keep_workspace_snapshot_base ON execution_workspace_snapshots;--> statement-breakpoint
CREATE TRIGGER paperclip_keep_workspace_snapshot_base BEFORE UPDATE OF status ON execution_workspace_snapshots
	FOR EACH ROW WHEN (NEW.status IN ('delete_requested', 'deleted') AND NEW.status IS DISTINCT FROM OLD.status)
	EXECUTE FUNCTION paperclip_keep_workspace_snapshot_base();
