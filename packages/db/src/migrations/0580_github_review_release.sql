CREATE TABLE "chat_github_release_alarms" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"endpoint_id" uuid NOT NULL,
	"repository_id" text NOT NULL,
	"pull_number" integer,
	"release_id" uuid,
	"intent_id" uuid,
	"owner" text NOT NULL,
	"code" text NOT NULL,
	"alarm_key" text NOT NULL,
	"detail" jsonb DEFAULT '{}'::jsonb NOT NULL,
	"resolved_at" timestamp with time zone,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
CREATE TABLE "chat_github_release_edges" (
	"position" bigserial PRIMARY KEY NOT NULL,
	"company_id" uuid NOT NULL,
	"endpoint_id" uuid NOT NULL,
	"repository_id" text NOT NULL,
	"pull_number" integer NOT NULL,
	"head_sha" text,
	"source" text NOT NULL,
	"kind" text NOT NULL,
	"source_key" text NOT NULL,
	"actor_id" text,
	"detail" jsonb DEFAULT '{}'::jsonb NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
CREATE TABLE "chat_github_release_head_claims" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"endpoint_id" uuid NOT NULL,
	"repository_id" text NOT NULL,
	"head_sha" text NOT NULL,
	"pull_number" integer NOT NULL,
	"ended_at" timestamp with time zone,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
CREATE TABLE "chat_github_release_intents" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"endpoint_id" uuid NOT NULL,
	"repository_id" text NOT NULL,
	"pull_number" integer NOT NULL,
	"head_sha" text NOT NULL,
	"release_id" uuid,
	"kind" text NOT NULL,
	"target" text NOT NULL,
	"authority_revision" text NOT NULL,
	"read_before" jsonb DEFAULT '{}'::jsonb NOT NULL,
	"state" text DEFAULT 'sending' NOT NULL,
	"outcome" jsonb,
	"investigations" integer DEFAULT 0 NOT NULL,
	"next_read_at" timestamp with time zone,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "chat_github_release_intents_state_check" CHECK ("chat_github_release_intents"."state" in ('sending', 'landed', 'rejected', 'not_sent', 'unknown', 'resolved'))
);
--> statement-breakpoint
CREATE TABLE "chat_github_release_policy_applications" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"endpoint_id" uuid NOT NULL,
	"repository_id" text NOT NULL,
	"commit_sha" text NOT NULL,
	"epoch" integer NOT NULL,
	"state" text DEFAULT 'pending' NOT NULL,
	"applied_revision" text,
	"applied_tip_sha" text,
	"acknowledged_at" timestamp with time zone,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "chat_github_release_policy_state_check" CHECK ("chat_github_release_policy_applications"."state" in ('baseline', 'pending', 'applied', 'acknowledged'))
);
--> statement-breakpoint
CREATE TABLE "chat_github_release_transfers" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"endpoint_id" uuid NOT NULL,
	"repository_id" text NOT NULL,
	"pull_number" integer NOT NULL,
	"epoch" integer NOT NULL,
	"from_releaser" text NOT NULL,
	"to_releaser" text NOT NULL,
	"state" text DEFAULT 'open' NOT NULL,
	"drained_at" timestamp with time zone,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
CREATE TABLE "chat_github_releases" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"endpoint_id" uuid NOT NULL,
	"repository_id" text NOT NULL,
	"repository" text NOT NULL,
	"pull_number" integer NOT NULL,
	"head_sha" text NOT NULL,
	"base_ref" text NOT NULL,
	"path" text NOT NULL,
	"release_key" text NOT NULL,
	"sequence" integer NOT NULL,
	"policy_revision" text NOT NULL,
	"policy_epoch" integer NOT NULL,
	"transfer_epoch" integer NOT NULL,
	"required" jsonb NOT NULL,
	"app_id" text NOT NULL,
	"releaser_user_id" text NOT NULL,
	"edge_position" bigint NOT NULL,
	"state" text DEFAULT 'issuing' NOT NULL,
	"step" text DEFAULT 'release_run' NOT NULL,
	"reason" text,
	"blocking" integer DEFAULT 0 NOT NULL,
	"version" integer DEFAULT 0 NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "chat_github_releases_state_check" CHECK ("chat_github_releases"."state" in ('issuing', 'announced', 'standing', 'suspended', 'withdrawing', 'withdrawn'))
);
--> statement-breakpoint
ALTER TABLE "chat_github_release_alarms" ADD CONSTRAINT "chat_github_release_alarms_company_id_endpoint_id_chat_endpoints_company_id_id_fk" FOREIGN KEY ("company_id","endpoint_id") REFERENCES "public"."chat_endpoints"("company_id","id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "chat_github_release_edges" ADD CONSTRAINT "chat_github_release_edges_company_id_endpoint_id_chat_endpoints_company_id_id_fk" FOREIGN KEY ("company_id","endpoint_id") REFERENCES "public"."chat_endpoints"("company_id","id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "chat_github_release_head_claims" ADD CONSTRAINT "chat_github_release_head_claims_company_id_endpoint_id_chat_endpoints_company_id_id_fk" FOREIGN KEY ("company_id","endpoint_id") REFERENCES "public"."chat_endpoints"("company_id","id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "chat_github_release_intents" ADD CONSTRAINT "chat_github_release_intents_company_id_endpoint_id_chat_endpoints_company_id_id_fk" FOREIGN KEY ("company_id","endpoint_id") REFERENCES "public"."chat_endpoints"("company_id","id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "chat_github_release_policy_applications" ADD CONSTRAINT "chat_github_release_policy_applications_company_id_endpoint_id_chat_endpoints_company_id_id_fk" FOREIGN KEY ("company_id","endpoint_id") REFERENCES "public"."chat_endpoints"("company_id","id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "chat_github_release_transfers" ADD CONSTRAINT "chat_github_release_transfers_company_id_endpoint_id_chat_endpoints_company_id_id_fk" FOREIGN KEY ("company_id","endpoint_id") REFERENCES "public"."chat_endpoints"("company_id","id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "chat_github_releases" ADD CONSTRAINT "chat_github_releases_company_id_endpoint_id_chat_endpoints_company_id_id_fk" FOREIGN KEY ("company_id","endpoint_id") REFERENCES "public"."chat_endpoints"("company_id","id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE UNIQUE INDEX "chat_github_release_alarms_key_uq" ON "chat_github_release_alarms" USING btree ("endpoint_id","alarm_key");--> statement-breakpoint
CREATE UNIQUE INDEX "chat_github_release_edges_source_uq" ON "chat_github_release_edges" USING btree ("endpoint_id","repository_id","pull_number","source","source_key");--> statement-breakpoint
CREATE INDEX "chat_github_release_edges_pull_idx" ON "chat_github_release_edges" USING btree ("endpoint_id","repository_id","pull_number","position");--> statement-breakpoint
CREATE INDEX "chat_github_release_edges_head_idx" ON "chat_github_release_edges" USING btree ("endpoint_id","repository_id","head_sha","position");--> statement-breakpoint
CREATE UNIQUE INDEX "chat_github_release_head_claims_live_uq" ON "chat_github_release_head_claims" USING btree ("endpoint_id","repository_id","head_sha") WHERE "chat_github_release_head_claims"."ended_at" is null;--> statement-breakpoint
CREATE INDEX "chat_github_release_intents_pull_idx" ON "chat_github_release_intents" USING btree ("endpoint_id","repository_id","pull_number","state");--> statement-breakpoint
CREATE INDEX "chat_github_release_intents_release_idx" ON "chat_github_release_intents" USING btree ("release_id","kind");--> statement-breakpoint
CREATE UNIQUE INDEX "chat_github_release_policy_epoch_uq" ON "chat_github_release_policy_applications" USING btree ("endpoint_id","repository_id","epoch");--> statement-breakpoint
CREATE UNIQUE INDEX "chat_github_release_policy_commit_uq" ON "chat_github_release_policy_applications" USING btree ("endpoint_id","repository_id","commit_sha");--> statement-breakpoint
CREATE UNIQUE INDEX "chat_github_release_transfers_epoch_uq" ON "chat_github_release_transfers" USING btree ("endpoint_id","repository_id","pull_number","epoch");--> statement-breakpoint
CREATE UNIQUE INDEX "chat_github_releases_key_uq" ON "chat_github_releases" USING btree ("endpoint_id","repository_id","release_key");--> statement-breakpoint
CREATE UNIQUE INDEX "chat_github_releases_live_pull_uq" ON "chat_github_releases" USING btree ("endpoint_id","repository_id","pull_number") WHERE "chat_github_releases"."state" in ('issuing', 'announced', 'standing', 'suspended', 'withdrawing');--> statement-breakpoint
CREATE UNIQUE INDEX "chat_github_releases_live_head_uq" ON "chat_github_releases" USING btree ("endpoint_id","repository_id","head_sha") WHERE "chat_github_releases"."state" in ('issuing', 'announced', 'standing', 'suspended', 'withdrawing');--> statement-breakpoint
CREATE INDEX "chat_github_releases_pull_idx" ON "chat_github_releases" USING btree ("endpoint_id","repository_id","pull_number","created_at");