-- paperclip:migration-compat online_compatible: Nullable columns and new tables only. Deferred triggers maintain derived charges even for old writers (unknown sizes add no bytes). CREATE TRIGGER scans no rows and needs a weaker lock than ADD COLUMN on the same tables.
CREATE TABLE "kept_storage_ready" (
	"ready" boolean PRIMARY KEY DEFAULT true NOT NULL,
	CONSTRAINT "kept_storage_ready_true" CHECK ("kept_storage_ready"."ready")
);
--> statement-breakpoint
CREATE TABLE "kept_storage_usage" (
	"company_id" uuid PRIMARY KEY NOT NULL,
	"kept_bytes" bigint DEFAULT 0 NOT NULL,
	"reserved_bytes" bigint
);
--> statement-breakpoint
ALTER TABLE "companies" ADD COLUMN "deletion_reservations" jsonb;--> statement-breakpoint
ALTER TABLE "stored_object_deletions" ADD COLUMN "byte_size" bigint;--> statement-breakpoint
CREATE FUNCTION "stored_object_deletion_kept"("kind" text, "object_key" text) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
	SELECT NOT ("kind" = 'file' AND NOT (split_part("object_key", '/', 2) = 'runner-api'
		OR (split_part("object_key", '/', 2) = 'assets' AND split_part("object_key", '/', 3) = 'runner-api')))
$$;--> statement-breakpoint
CREATE FUNCTION "kept_storage_reserved"("reservations" jsonb) RETURNS bigint LANGUAGE sql IMMUTABLE STRICT AS $$
	SELECT coalesce((SELECT max("entry"."value"::bigint) FROM jsonb_each_text("reservations") "entry"), 0)
$$;--> statement-breakpoint
-- A partial sum is not usable, even if a later write recreates a lost row with just its delta.
CREATE FUNCTION "invalidate_kept_storage_usage"() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	DELETE FROM kept_storage_ready WHERE ready;
	RETURN NULL;
END
$$;--> statement-breakpoint
CREATE TRIGGER "kept_storage_usage_delete" AFTER DELETE ON kept_storage_usage
	FOR EACH ROW EXECUTE FUNCTION invalidate_kept_storage_usage();--> statement-breakpoint
CREATE TRIGGER "kept_storage_usage_truncate" AFTER TRUNCATE ON kept_storage_usage
	FOR EACH STATEMENT EXECUTE FUNCTION invalidate_kept_storage_usage();--> statement-breakpoint
CREATE FUNCTION "kept_storage_usage_queue_change"() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
	old_bytes bigint := 0;
	new_bytes bigint := 0;
BEGIN
	IF TG_OP <> 'INSERT' AND stored_object_deletion_kept(OLD.kind, OLD.object_key) THEN
		old_bytes := coalesce(OLD.byte_size, 0);
	END IF;
	IF TG_OP <> 'INSERT' AND (TG_OP = 'DELETE' OR OLD.company_id <> NEW.company_id) THEN
		UPDATE kept_storage_usage SET kept_bytes = kept_bytes - old_bytes
			WHERE company_id = OLD.company_id AND old_bytes <> 0;
		IF TG_OP = 'DELETE' THEN RETURN NULL; END IF;
		old_bytes := 0;
	END IF;
	IF stored_object_deletion_kept(NEW.kind, NEW.object_key) THEN
		new_bytes := coalesce(NEW.byte_size, 0);
	END IF;
	-- The report needs an owner even for a file or an old row with no size.
	IF new_bytes = old_bytes THEN
		INSERT INTO kept_storage_usage (company_id) VALUES (NEW.company_id) ON CONFLICT DO NOTHING;
	ELSE
		INSERT INTO kept_storage_usage (company_id, kept_bytes) VALUES (NEW.company_id, new_bytes - old_bytes)
			ON CONFLICT (company_id) DO UPDATE SET kept_bytes = kept_storage_usage.kept_bytes + excluded.kept_bytes;
	END IF;
	RETURN NULL;
END
$$;--> statement-breakpoint
CREATE FUNCTION "kept_storage_usage_reservation_change"() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	IF TG_OP = 'DELETE' OR (TG_OP = 'UPDATE' AND OLD.id <> NEW.id) THEN
		UPDATE kept_storage_usage SET reserved_bytes = NULL WHERE company_id = OLD.id;
		IF TG_OP = 'DELETE' THEN RETURN NULL; END IF;
	END IF;
	INSERT INTO kept_storage_usage (company_id, reserved_bytes)
		VALUES (NEW.id, kept_storage_reserved(NEW.deletion_reservations))
		ON CONFLICT (company_id) DO UPDATE SET reserved_bytes = excluded.reserved_bytes
		WHERE kept_storage_usage.reserved_bytes IS DISTINCT FROM excluded.reserved_bytes;
	RETURN NULL;
END
$$;--> statement-breakpoint
CREATE CONSTRAINT TRIGGER "kept_storage_usage_queue_insert" AFTER INSERT ON "stored_object_deletions" DEFERRABLE INITIALLY DEFERRED
	FOR EACH ROW EXECUTE FUNCTION "kept_storage_usage_queue_change"();--> statement-breakpoint
CREATE CONSTRAINT TRIGGER "kept_storage_usage_queue_update" AFTER UPDATE ON "stored_object_deletions" DEFERRABLE INITIALLY DEFERRED
	FOR EACH ROW WHEN (OLD."company_id" IS DISTINCT FROM NEW."company_id" OR OLD."byte_size" IS DISTINCT FROM NEW."byte_size" OR OLD."kind" IS DISTINCT FROM NEW."kind" OR OLD."object_key" IS DISTINCT FROM NEW."object_key")
	EXECUTE FUNCTION "kept_storage_usage_queue_change"();--> statement-breakpoint
CREATE CONSTRAINT TRIGGER "kept_storage_usage_queue_delete" AFTER DELETE ON "stored_object_deletions" DEFERRABLE INITIALLY DEFERRED
	FOR EACH ROW WHEN (OLD."byte_size" IS NOT NULL) EXECUTE FUNCTION "kept_storage_usage_queue_change"();--> statement-breakpoint
CREATE CONSTRAINT TRIGGER "kept_storage_usage_reservation_insert" AFTER INSERT ON "companies" DEFERRABLE INITIALLY DEFERRED
	FOR EACH ROW WHEN (NEW."deletion_reservations" IS NOT NULL) EXECUTE FUNCTION "kept_storage_usage_reservation_change"();--> statement-breakpoint
CREATE CONSTRAINT TRIGGER "kept_storage_usage_reservation_update" AFTER UPDATE ON "companies" DEFERRABLE INITIALLY DEFERRED
	FOR EACH ROW WHEN (OLD."id" IS DISTINCT FROM NEW."id" OR OLD."deletion_reservations" IS DISTINCT FROM NEW."deletion_reservations")
	EXECUTE FUNCTION "kept_storage_usage_reservation_change"();--> statement-breakpoint
CREATE CONSTRAINT TRIGGER "kept_storage_usage_reservation_delete" AFTER DELETE ON "companies" DEFERRABLE INITIALLY DEFERRED
	FOR EACH ROW WHEN (OLD."deletion_reservations" IS NOT NULL) EXECUTE FUNCTION "kept_storage_usage_reservation_change"();
