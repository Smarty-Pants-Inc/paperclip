ALTER TABLE "muse_agent_bindings" ADD COLUMN "kind" text DEFAULT 'muse' NOT NULL;--> statement-breakpoint
ALTER TABLE "muse_agent_bindings" ADD COLUMN "api_key_id" uuid;--> statement-breakpoint
ALTER TABLE "muse_agent_bindings" ADD COLUMN "paid_usage_allowed_by_user_id" text;--> statement-breakpoint
ALTER TABLE "muse_agent_bindings" ADD COLUMN "paid_usage_allowed_at" timestamp with time zone;--> statement-breakpoint
ALTER TABLE "muse_agent_bindings" ADD CONSTRAINT "muse_agent_bindings_api_key_id_agent_api_keys_id_fk" FOREIGN KEY ("api_key_id") REFERENCES "public"."agent_api_keys"("id") ON DELETE set null ON UPDATE no action;