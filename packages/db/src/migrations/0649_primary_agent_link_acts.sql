CREATE TABLE "primary_agent_link_acts" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"link_id" uuid NOT NULL,
	"direction" text NOT NULL,
	"act_id" uuid NOT NULL,
	"request_sha256" text NOT NULL,
	"operation" text NOT NULL,
	"state" text NOT NULL,
	"http_status" integer,
	"projection" jsonb,
	"answer_bytes" integer,
	"target_agent_id" uuid,
	"agent_id" uuid,
	"source_run_id" uuid,
	"source_task_id" uuid,
	"local_generation" integer NOT NULL,
	"peer_generation" integer,
	"attempts" integer DEFAULT 0 NOT NULL,
	"status_queries" integer DEFAULT 0 NOT NULL,
	"next_status_at" timestamp with time zone,
	"last_attempt_at" timestamp with time zone,
	"settled_at" timestamp with time zone,
	"expires_at" timestamp with time zone NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "primary_agent_link_acts_direction_check" CHECK ("primary_agent_link_acts"."direction" in ('outbound', 'inbound')),
	CONSTRAINT "primary_agent_link_acts_state_check" CHECK ("primary_agent_link_acts"."state" in ('in_progress', 'settled', 'outcome_unknown', 'not_executed'))
);
--> statement-breakpoint
ALTER TABLE "primary_agent_link_audit_events" ADD COLUMN "act_id" uuid;--> statement-breakpoint
ALTER TABLE "primary_agent_link_audit_events" ADD COLUMN "operation" text;--> statement-breakpoint
ALTER TABLE "primary_agent_link_audit_events" ADD COLUMN "http_status" integer;--> statement-breakpoint
ALTER TABLE "primary_agent_link_audit_events" ADD COLUMN "size_bytes" integer;--> statement-breakpoint
ALTER TABLE "primary_agent_link_audit_events" ADD COLUMN "run_id" uuid;--> statement-breakpoint
ALTER TABLE "primary_agent_link_audit_events" ADD COLUMN "task_id" uuid;--> statement-breakpoint
ALTER TABLE "primary_agent_link_audit_events" ADD COLUMN "origin_label" text;--> statement-breakpoint
ALTER TABLE "primary_agent_link_audit_events" ADD COLUMN "request_sha256" text;--> statement-breakpoint
ALTER TABLE "primary_agent_link_audit_events" ADD COLUMN "attempt" text;--> statement-breakpoint
ALTER TABLE "primary_agent_link_audit_events" ADD COLUMN "settled_at" timestamp with time zone;--> statement-breakpoint
ALTER TABLE "primary_agent_link_audit_events" ADD COLUMN "origin_comment_id" uuid;--> statement-breakpoint
ALTER TABLE "primary_agent_link_seen_statements" ADD COLUMN "kind" text;--> statement-breakpoint
ALTER TABLE "primary_agent_links" ADD COLUMN "trusted_keys" jsonb;--> statement-breakpoint
ALTER TABLE "primary_agent_links" ADD COLUMN "trust_recorded_at" timestamp with time zone;--> statement-breakpoint
ALTER TABLE "primary_agent_links" ADD COLUMN "acts_reissue_needed_at" timestamp with time zone;--> statement-breakpoint
ALTER TABLE "primary_agent_links" ADD COLUMN "peer_kinds" jsonb;--> statement-breakpoint
ALTER TABLE "primary_agent_link_acts" ADD CONSTRAINT "primary_agent_link_acts_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "primary_agent_link_acts" ADD CONSTRAINT "primary_agent_link_acts_link_id_primary_agent_links_id_fk" FOREIGN KEY ("link_id") REFERENCES "public"."primary_agent_links"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE UNIQUE INDEX "primary_agent_link_acts_identity_uq" ON "primary_agent_link_acts" USING btree ("link_id","direction","act_id");--> statement-breakpoint
CREATE INDEX "primary_agent_link_acts_company_link_created_idx" ON "primary_agent_link_acts" USING btree ("company_id","link_id","created_at");--> statement-breakpoint
CREATE INDEX "primary_agent_link_acts_expires_idx" ON "primary_agent_link_acts" USING btree ("expires_at");--> statement-breakpoint
CREATE TABLE "activity_plugin_callers" (
	"activity_id" uuid PRIMARY KEY NOT NULL,
	"company_id" uuid NOT NULL,
	"agent_id" uuid NOT NULL,
	"run_id" uuid
);--> statement-breakpoint
ALTER TABLE "activity_plugin_callers" ADD CONSTRAINT "activity_plugin_callers_activity_id_activity_log_id_fk" FOREIGN KEY ("activity_id") REFERENCES "public"."activity_log"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "activity_plugin_callers" ADD CONSTRAINT "activity_plugin_callers_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "activity_plugin_callers" ADD CONSTRAINT "activity_plugin_callers_agent_id_agents_id_fk" FOREIGN KEY ("agent_id") REFERENCES "public"."agents"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "activity_plugin_callers" ADD CONSTRAINT "activity_plugin_callers_run_id_heartbeat_runs_id_fk" FOREIGN KEY ("run_id") REFERENCES "public"."heartbeat_runs"("id") ON DELETE set null ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "activity_plugin_callers_company_agent_idx" ON "activity_plugin_callers" USING btree ("company_id","agent_id");