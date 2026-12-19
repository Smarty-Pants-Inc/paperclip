ALTER TABLE "companies" ADD COLUMN "deletion_kept_bytes" bigint;--> statement-breakpoint
ALTER TABLE "stored_object_deletions" ADD COLUMN "byte_size" bigint;