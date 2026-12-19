ALTER TABLE "companies" ADD COLUMN "deletion_reservations" jsonb;--> statement-breakpoint
ALTER TABLE "stored_object_deletions" ADD COLUMN "byte_size" bigint;