CREATE TABLE "primary_agent_link_messages" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"link_id" uuid NOT NULL,
	"direction" text NOT NULL,
	"message_id" uuid NOT NULL,
	"in_reply_to_message_id" uuid,
	"body_sha256" text NOT NULL,
	"comment_id" uuid,
	"state" text NOT NULL,
	"reason" text,
	"local_generation" integer,
	"peer_generation" integer,
	"source_task_id" uuid,
	"source_run_id" uuid,
	"sender_agent_id" uuid,
	"attempts" integer DEFAULT 0 NOT NULL,
	"next_attempt_at" timestamp with time zone,
	"last_attempt_at" timestamp with time zone,
	"in_flight_at" timestamp with time zone,
	"deadline_at" timestamp with time zone,
	"wake_state" text,
	"wake_request_id" uuid,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	"settled_at" timestamp with time zone,
	CONSTRAINT "primary_agent_link_messages_direction_check" CHECK ("primary_agent_link_messages"."direction" in ('outbound', 'inbound')),
	CONSTRAINT "primary_agent_link_messages_state_check" CHECK ("primary_agent_link_messages"."state" in ('not_confirmed', 'delivered', 'refused', 'cancelled', 'undelivered')),
	CONSTRAINT "primary_agent_link_messages_wake_state_check" CHECK ("primary_agent_link_messages"."wake_state" is null or "primary_agent_link_messages"."wake_state" in ('pending', 'requested', 'skipped'))
);
--> statement-breakpoint
ALTER TABLE "primary_agent_link_messages" ADD CONSTRAINT "primary_agent_link_messages_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "primary_agent_link_messages" ADD CONSTRAINT "primary_agent_link_messages_link_id_primary_agent_links_id_fk" FOREIGN KEY ("link_id") REFERENCES "public"."primary_agent_links"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "primary_agent_link_messages" ADD CONSTRAINT "primary_agent_link_messages_comment_id_issue_comments_id_fk" FOREIGN KEY ("comment_id") REFERENCES "public"."issue_comments"("id") ON DELETE set null ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "primary_agent_link_messages" ADD CONSTRAINT "primary_agent_link_messages_sender_agent_id_agents_id_fk" FOREIGN KEY ("sender_agent_id") REFERENCES "public"."agents"("id") ON DELETE set null ON UPDATE no action;--> statement-breakpoint
CREATE UNIQUE INDEX "primary_agent_link_messages_message_uq" ON "primary_agent_link_messages" USING btree ("link_id","direction","message_id");--> statement-breakpoint
CREATE INDEX "primary_agent_link_messages_company_link_created_idx" ON "primary_agent_link_messages" USING btree ("company_id","link_id","created_at");--> statement-breakpoint
CREATE INDEX "primary_agent_link_messages_outbox_idx" ON "primary_agent_link_messages" USING btree ("company_id","next_attempt_at") WHERE "primary_agent_link_messages"."state" = 'not_confirmed';--> statement-breakpoint
CREATE INDEX "primary_agent_link_messages_pending_wake_idx" ON "primary_agent_link_messages" USING btree ("company_id","created_at") WHERE "primary_agent_link_messages"."wake_state" = 'pending';