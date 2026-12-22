ALTER TABLE "issues" ADD COLUMN "handed_over_by_agent_id" uuid;--> statement-breakpoint
ALTER TABLE "issues" ADD COLUMN "handed_over_by_user_id" text;--> statement-breakpoint
ALTER TABLE "issues" ADD COLUMN "handed_over_at" timestamp with time zone;--> statement-breakpoint
ALTER TABLE "user_company_preferences" ADD COLUMN "primary_agent_handover" text DEFAULT 'start' NOT NULL;