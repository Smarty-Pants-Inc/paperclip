CREATE TABLE "primary_agent_link_audit_events" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"link_id" uuid,
	"event" text NOT NULL,
	"direction" text,
	"user_id" text,
	"primary_agent_id" uuid,
	"message_id" uuid,
	"in_reply_to_message_id" uuid,
	"result" text,
	"reason" text,
	"claimed_message_id" uuid,
	"wake_request_id" uuid,
	"stop_kind" text,
	"local_generation" integer,
	"peer_generation" integer,
	"actor_type" text NOT NULL,
	"actor_id" text NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "primary_agent_link_audit_events_direction_check" CHECK ("primary_agent_link_audit_events"."direction" is null or "primary_agent_link_audit_events"."direction" in ('outbound', 'inbound'))
);
--> statement-breakpoint
CREATE TABLE "primary_agent_link_seen_statements" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"link_id" uuid NOT NULL,
	"jti" text NOT NULL,
	"expires_at" timestamp with time zone NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
CREATE TABLE "primary_agent_link_signing_keys" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"key_id" text NOT NULL,
	"algorithm" text NOT NULL,
	"public_jwk" jsonb NOT NULL,
	"private_key_material" jsonb NOT NULL,
	"status" text NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"status_changed_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "primary_agent_link_signing_keys_algorithm_check" CHECK ("primary_agent_link_signing_keys"."algorithm" = 'ES256'),
	CONSTRAINT "primary_agent_link_signing_keys_status_check" CHECK ("primary_agent_link_signing_keys"."status" in ('next', 'active', 'retiring', 'retired'))
);
--> statement-breakpoint
CREATE TABLE "primary_agent_links" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"user_id" text NOT NULL,
	"primary_agent_id" uuid,
	"peer_server" text NOT NULL,
	"peer_company_id" uuid NOT NULL,
	"peer_user_id" text NOT NULL,
	"peer_company_label" text,
	"checked_at" timestamp with time zone NOT NULL,
	"local_issuer" text NOT NULL,
	"made_by_user_id" text,
	"made_at" timestamp with time zone DEFAULT now() NOT NULL,
	"person_stopped_at" timestamp with time zone,
	"admin_stopped_at" timestamp with time zone,
	"admin_stopped_by_user_id" text,
	"ended_at" timestamp with time zone,
	"ended_reason" text,
	"peer_confirmed_at" timestamp with time zone,
	"peer_refusal" text,
	"peer_refusal_at" timestamp with time zone,
	"reissue_needed_at" timestamp with time zone,
	"reissue_reason" text,
	"stop_generation" integer DEFAULT 0 NOT NULL,
	"peer_generation" integer,
	"confirmed_generation" integer,
	"confirm_count" integer DEFAULT 0 NOT NULL,
	"last_confirmed_at" timestamp with time zone,
	"peer_refusal_count" integer DEFAULT 0 NOT NULL,
	"peer_refusal_generation" integer,
	"inbound_refusal_count" integer DEFAULT 0 NOT NULL,
	"last_inbound_refusal_at" timestamp with time zone,
	"last_inbound_refusal_reason" text,
	"last_inbound_refusal_generation" integer,
	"last_inbound_refusal_peer_generation" integer,
	"reissue_needed_count" integer DEFAULT 0 NOT NULL,
	"assertion_refusal_count" integer DEFAULT 0 NOT NULL,
	"thread_issue_id" uuid,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "primary_agent_links_ended_reason_check" CHECK ("primary_agent_links"."ended_reason" is null or "primary_agent_links"."ended_reason" in ('membership_ended', 'primary_agent_replaced')),
	CONSTRAINT "primary_agent_links_peer_refusal_check" CHECK ("primary_agent_links"."peer_refusal" is null or "primary_agent_links"."peer_refusal" in ('stopped', 'paused'))
);
--> statement-breakpoint
ALTER TABLE "primary_agent_link_audit_events" ADD CONSTRAINT "primary_agent_link_audit_events_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "primary_agent_link_audit_events" ADD CONSTRAINT "primary_agent_link_audit_events_link_id_primary_agent_links_id_fk" FOREIGN KEY ("link_id") REFERENCES "public"."primary_agent_links"("id") ON DELETE set null ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "primary_agent_link_seen_statements" ADD CONSTRAINT "primary_agent_link_seen_statements_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "primary_agent_link_seen_statements" ADD CONSTRAINT "primary_agent_link_seen_statements_link_id_primary_agent_links_id_fk" FOREIGN KEY ("link_id") REFERENCES "public"."primary_agent_links"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "primary_agent_link_signing_keys" ADD CONSTRAINT "primary_agent_link_signing_keys_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "primary_agent_links" ADD CONSTRAINT "primary_agent_links_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "primary_agent_links" ADD CONSTRAINT "primary_agent_links_primary_agent_id_agents_id_fk" FOREIGN KEY ("primary_agent_id") REFERENCES "public"."agents"("id") ON DELETE set null ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "primary_agent_links" ADD CONSTRAINT "primary_agent_links_thread_issue_id_issues_id_fk" FOREIGN KEY ("thread_issue_id") REFERENCES "public"."issues"("id") ON DELETE set null ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "primary_agent_link_audit_events_company_link_created_idx" ON "primary_agent_link_audit_events" USING btree ("company_id","link_id","created_at");--> statement-breakpoint
CREATE UNIQUE INDEX "primary_agent_link_audit_events_settlement_uq" ON "primary_agent_link_audit_events" USING btree ("link_id","direction","message_id") WHERE "primary_agent_link_audit_events"."message_id" is not null and "primary_agent_link_audit_events"."event" in ('message_sent', 'message_received');--> statement-breakpoint
CREATE UNIQUE INDEX "primary_agent_link_seen_statements_link_jti_uq" ON "primary_agent_link_seen_statements" USING btree ("link_id","jti");--> statement-breakpoint
CREATE INDEX "primary_agent_link_seen_statements_expires_idx" ON "primary_agent_link_seen_statements" USING btree ("expires_at");--> statement-breakpoint
CREATE UNIQUE INDEX "primary_agent_link_signing_keys_company_key_uq" ON "primary_agent_link_signing_keys" USING btree ("company_id","key_id");--> statement-breakpoint
CREATE UNIQUE INDEX "primary_agent_link_signing_keys_one_active_uq" ON "primary_agent_link_signing_keys" USING btree ("company_id") WHERE "primary_agent_link_signing_keys"."status" = 'active';--> statement-breakpoint
CREATE UNIQUE INDEX "primary_agent_link_signing_keys_one_next_uq" ON "primary_agent_link_signing_keys" USING btree ("company_id") WHERE "primary_agent_link_signing_keys"."status" = 'next';--> statement-breakpoint
CREATE UNIQUE INDEX "primary_agent_links_person_peer_company_uq" ON "primary_agent_links" USING btree ("company_id","user_id","peer_server","peer_company_id");--> statement-breakpoint
CREATE UNIQUE INDEX "primary_agent_links_peer_login_uq" ON "primary_agent_links" USING btree ("company_id","peer_server","peer_company_id","peer_user_id");--> statement-breakpoint
CREATE UNIQUE INDEX "primary_agent_links_thread_uq" ON "primary_agent_links" USING btree ("thread_issue_id");--> statement-breakpoint
CREATE INDEX "primary_agent_links_company_person_idx" ON "primary_agent_links" USING btree ("company_id","user_id");