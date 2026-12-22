CREATE TABLE "primary_agent_account_links" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"user_id" text NOT NULL,
	"peer_server" text NOT NULL,
	"peer_company_id" uuid NOT NULL,
	"peer_user_id" text NOT NULL,
	"claim_token_hash" text NOT NULL,
	"claim_expires_at" timestamp with time zone NOT NULL,
	"accepted_at" timestamp with time zone,
	"ended_at" timestamp with time zone,
	"ended_reason" text,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
ALTER TABLE "primary_agent_links" ADD COLUMN "made_by_kind" text DEFAULT 'admin' NOT NULL;--> statement-breakpoint
ALTER TABLE "primary_agent_links" ADD COLUMN "account_link_id" uuid;--> statement-breakpoint
ALTER TABLE "primary_agent_account_links" ADD CONSTRAINT "primary_agent_account_links_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE UNIQUE INDEX "primary_agent_account_links_person_peer_company_uq" ON "primary_agent_account_links" USING btree ("company_id","user_id","peer_server","peer_company_id");--> statement-breakpoint
CREATE INDEX "primary_agent_account_links_claim_token_hash_idx" ON "primary_agent_account_links" USING btree ("claim_token_hash");--> statement-breakpoint
ALTER TABLE "primary_agent_links" ADD CONSTRAINT "primary_agent_links_account_link_id_primary_agent_account_links_id_fk" FOREIGN KEY ("account_link_id") REFERENCES "public"."primary_agent_account_links"("id") ON DELETE set null ON UPDATE no action NOT VALID;--> statement-breakpoint
ALTER TABLE "primary_agent_links" ADD CONSTRAINT "primary_agent_links_made_by_kind_check" CHECK ("primary_agent_links"."made_by_kind" in ('admin', 'person')) NOT VALID;--> statement-breakpoint
ALTER TABLE "instance_settings" ADD COLUMN "primary_agent_links_enabled" boolean DEFAULT false NOT NULL;--> statement-breakpoint
ALTER TABLE "instance_settings" ADD COLUMN "primary_agent_links_stopped" boolean DEFAULT false NOT NULL;
