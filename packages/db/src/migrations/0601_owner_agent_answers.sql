ALTER TABLE "approvals" ADD COLUMN "decided_by_agent_id" uuid;--> statement-breakpoint
ALTER TABLE "approvals" ADD COLUMN "decided_by_run_id" uuid;--> statement-breakpoint
ALTER TABLE "approvals" ADD COLUMN "decided_for_user_id" text;--> statement-breakpoint
ALTER TABLE "approvals" ADD COLUMN "own_click_required" boolean DEFAULT false NOT NULL;--> statement-breakpoint
ALTER TABLE "issue_comments" ADD COLUMN IF NOT EXISTS "sender_credential" text;--> statement-breakpoint
ALTER TABLE "issue_thread_interactions" ADD COLUMN "resolved_for_user_id" text;--> statement-breakpoint
ALTER TABLE "issue_thread_interactions" ADD COLUMN "resolution_source" text;--> statement-breakpoint
ALTER TABLE "issue_thread_interactions" ADD COLUMN "own_click_required" boolean DEFAULT false NOT NULL;--> statement-breakpoint
ALTER TABLE "user_company_preferences" ADD COLUMN "primary_agent_answers_enabled" boolean DEFAULT false NOT NULL;--> statement-breakpoint
ALTER TABLE "approvals" ADD CONSTRAINT "approvals_decided_by_agent_id_agents_id_fk" FOREIGN KEY ("decided_by_agent_id") REFERENCES "public"."agents"("id") ON DELETE no action ON UPDATE no action NOT VALID;--> statement-breakpoint
ALTER TABLE "approvals" ADD CONSTRAINT "approvals_decided_by_run_id_heartbeat_runs_id_fk" FOREIGN KEY ("decided_by_run_id") REFERENCES "public"."heartbeat_runs"("id") ON DELETE set null ON UPDATE no action NOT VALID;
