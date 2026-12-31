-- paperclip:migration-compat online_compatible: every new column is nullable or has a constant default, and the previous release neither reads nor writes one. The foreign key stands on a column that this file adds, so each saved row is null there, and the scan of this small table holds its lock only briefly.
ALTER TABLE "muse_agent_bindings" ADD COLUMN "kind" text DEFAULT 'muse' NOT NULL;--> statement-breakpoint
ALTER TABLE "muse_agent_bindings" ADD COLUMN "api_key_id" uuid;--> statement-breakpoint
ALTER TABLE "muse_agent_bindings" ADD COLUMN "paid_usage_allowed_by_user_id" text;--> statement-breakpoint
ALTER TABLE "muse_agent_bindings" ADD COLUMN "paid_usage_allowed_at" timestamp with time zone;--> statement-breakpoint
ALTER TABLE "muse_agent_bindings" ADD CONSTRAINT "muse_agent_bindings_api_key_id_agent_api_keys_id_fk" FOREIGN KEY ("api_key_id") REFERENCES "public"."agent_api_keys"("id") ON DELETE set null ON UPDATE no action;