ALTER TABLE "secrets_master_key_servers" ADD COLUMN "recovery_disk" text;--> statement-breakpoint
ALTER TABLE "secrets_master_key_servers" ADD COLUMN "files_checked_at" timestamp with time zone;--> statement-breakpoint
ALTER TABLE "secrets_master_key_servers" ADD COLUMN "older_files" integer;--> statement-breakpoint
ALTER TABLE "secrets_master_key_servers" ADD COLUMN "unreadable_files" integer;--> statement-breakpoint
ALTER TABLE "secrets_master_keys" ADD COLUMN "retired_at" timestamp with time zone;--> statement-breakpoint
ALTER TABLE "secrets_master_keys" ADD COLUMN "derivation_root" jsonb;--> statement-breakpoint
ALTER TABLE "secrets_master_keys" ADD COLUMN "progress" jsonb;--> statement-breakpoint
ALTER TABLE "secrets_master_keys" ADD COLUMN "last_replaced_at" timestamp with time zone;