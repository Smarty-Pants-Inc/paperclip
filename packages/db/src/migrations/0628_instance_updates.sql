ALTER TABLE "instance_settings" ADD COLUMN "automatic_updates" boolean DEFAULT true NOT NULL;--> statement-breakpoint
ALTER TABLE "instance_settings" ADD COLUMN "update_channel" text DEFAULT 'nightly' NOT NULL;--> statement-breakpoint
ALTER TABLE "instance_settings" ADD CONSTRAINT "instance_settings_update_channel_check" CHECK ("instance_settings"."update_channel" in ('nightly', 'beta', 'stable')) NOT VALID;
