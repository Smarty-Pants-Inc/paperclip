ALTER TABLE "invites" ADD COLUMN "primary_agent_id" uuid;--> statement-breakpoint
ALTER TABLE "invites" ADD COLUMN "primary_agent_named_by_user_id" text;--> statement-breakpoint
ALTER TABLE "invites" ADD CONSTRAINT "invites_primary_agent_id_agents_id_fk" FOREIGN KEY ("primary_agent_id") REFERENCES "public"."agents"("id") ON DELETE set null ON UPDATE no action NOT VALID;