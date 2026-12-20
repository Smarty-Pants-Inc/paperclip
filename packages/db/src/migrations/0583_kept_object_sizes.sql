-- paperclip:migration-compat online_compatible: The two columns are nullable and the usage table is new. The triggers change nothing in what the previous release's statements do: on rows it writes, with byte_size and deletion_reservations unset, they do nothing; when it deletes a row the new release wrote, they only update the usage row. CREATE TRIGGER changes the catalog and scans no rows; its SHARE ROW EXCLUSIVE lock is weaker than the ACCESS EXCLUSIVE lock this migration's ADD COLUMN already takes on both tables.
ALTER TABLE "companies" ADD COLUMN "deletion_reservations" jsonb;--> statement-breakpoint
ALTER TABLE "stored_object_deletions" ADD COLUMN "byte_size" bigint;--> statement-breakpoint
CREATE TABLE "kept_storage_usage" (
	"id" boolean PRIMARY KEY DEFAULT true NOT NULL,
	"kept_bytes" bigint DEFAULT 0 NOT NULL,
	"reserved_bytes" bigint DEFAULT 0 NOT NULL,
	CONSTRAINT "kept_storage_usage_one_row" CHECK ("kept_storage_usage"."id")
);--> statement-breakpoint
INSERT INTO "kept_storage_usage" ("id", "kept_bytes", "reserved_bytes") VALUES (true, 0, 0);--> statement-breakpoint
CREATE FUNCTION "stored_object_deletion_kept"("kind" text, "object_key" text) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
	SELECT NOT ("kind" = 'file' AND NOT (split_part("object_key", '/', 2) = 'runner-api'
		OR (split_part("object_key", '/', 2) = 'assets' AND split_part("object_key", '/', 3) = 'runner-api')))
$$;--> statement-breakpoint
CREATE FUNCTION "kept_storage_reserved"("reservations" jsonb) RETURNS bigint LANGUAGE sql IMMUTABLE AS $$
	SELECT coalesce((SELECT max("entry"."value"::bigint) FROM jsonb_each_text("reservations") "entry"), 0)
$$;--> statement-breakpoint
CREATE FUNCTION "kept_storage_usage_queue_change"() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE "delta" bigint := 0;
BEGIN
	IF TG_OP IN ('UPDATE', 'DELETE') THEN
		IF stored_object_deletion_kept(OLD."kind", OLD."object_key") THEN "delta" := "delta" - coalesce(OLD."byte_size", 0); END IF;
	END IF;
	IF TG_OP IN ('INSERT', 'UPDATE') THEN
		IF stored_object_deletion_kept(NEW."kind", NEW."object_key") THEN "delta" := "delta" + coalesce(NEW."byte_size", 0); END IF;
	END IF;
	IF "delta" <> 0 THEN
		UPDATE "kept_storage_usage" SET "kept_bytes" = "kept_bytes" + "delta" WHERE "id";
	END IF;
	RETURN NULL;
END
$$;--> statement-breakpoint
CREATE FUNCTION "kept_storage_usage_reservation_change"() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE "delta" bigint := 0;
BEGIN
	IF TG_OP IN ('UPDATE', 'DELETE') THEN "delta" := "delta" - kept_storage_reserved(OLD."deletion_reservations"); END IF;
	IF TG_OP IN ('INSERT', 'UPDATE') THEN "delta" := "delta" + kept_storage_reserved(NEW."deletion_reservations"); END IF;
	IF "delta" <> 0 THEN
		UPDATE "kept_storage_usage" SET "reserved_bytes" = "reserved_bytes" + "delta" WHERE "id";
	END IF;
	RETURN NULL;
END
$$;--> statement-breakpoint
CREATE CONSTRAINT TRIGGER "kept_storage_usage_queue_insert" AFTER INSERT ON "stored_object_deletions" DEFERRABLE INITIALLY DEFERRED
	FOR EACH ROW WHEN (NEW."byte_size" IS NOT NULL) EXECUTE FUNCTION "kept_storage_usage_queue_change"();--> statement-breakpoint
CREATE CONSTRAINT TRIGGER "kept_storage_usage_queue_update" AFTER UPDATE ON "stored_object_deletions" DEFERRABLE INITIALLY DEFERRED
	FOR EACH ROW WHEN (OLD."byte_size" IS DISTINCT FROM NEW."byte_size" OR OLD."kind" IS DISTINCT FROM NEW."kind" OR OLD."object_key" IS DISTINCT FROM NEW."object_key")
	EXECUTE FUNCTION "kept_storage_usage_queue_change"();--> statement-breakpoint
CREATE CONSTRAINT TRIGGER "kept_storage_usage_queue_delete" AFTER DELETE ON "stored_object_deletions" DEFERRABLE INITIALLY DEFERRED
	FOR EACH ROW WHEN (OLD."byte_size" IS NOT NULL) EXECUTE FUNCTION "kept_storage_usage_queue_change"();--> statement-breakpoint
CREATE CONSTRAINT TRIGGER "kept_storage_usage_reservation_insert" AFTER INSERT ON "companies" DEFERRABLE INITIALLY DEFERRED
	FOR EACH ROW WHEN (NEW."deletion_reservations" IS NOT NULL) EXECUTE FUNCTION "kept_storage_usage_reservation_change"();--> statement-breakpoint
CREATE CONSTRAINT TRIGGER "kept_storage_usage_reservation_update" AFTER UPDATE ON "companies" DEFERRABLE INITIALLY DEFERRED
	FOR EACH ROW WHEN (OLD."deletion_reservations" IS DISTINCT FROM NEW."deletion_reservations")
	EXECUTE FUNCTION "kept_storage_usage_reservation_change"();--> statement-breakpoint
CREATE CONSTRAINT TRIGGER "kept_storage_usage_reservation_delete" AFTER DELETE ON "companies" DEFERRABLE INITIALLY DEFERRED
	FOR EACH ROW WHEN (OLD."deletion_reservations" IS NOT NULL) EXECUTE FUNCTION "kept_storage_usage_reservation_change"();
