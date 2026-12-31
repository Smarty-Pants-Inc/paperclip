-- paperclip:migration-compat online_compatible: The check only widens and both unique routing keys still cover every state the prior release writes. Its upsert targets the separate code table; messages reference the unchanged primary key. Build new tables first, then acquire the lock with a 5s wait limit and replace the two indexes atomically on link metadata only (at most 1,024 halves per company), without scanning message history or validating old rows.
CREATE TABLE "person_link_audit" (
	"event" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"step" uuid,
	"id" uuid,
	"user_id" text,
	"peer_hash" text,
	"session_hash" text,
	"key_id" text,
	"actor" text NOT NULL,
	"state" text NOT NULL,
	"at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
CREATE TABLE "person_link_pins" (
	"peer" text PRIMARY KEY NOT NULL,
	"public_jwk" jsonb NOT NULL,
	"successor" jsonb,
	"changed_at" timestamp with time zone,
	"key_id" text NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
CREATE TABLE "person_link_receipts" (
	"nonce" uuid PRIMARY KEY NOT NULL,
	"expires_at" timestamp with time zone NOT NULL
);
--> statement-breakpoint
CREATE TABLE "person_link_signing_keys" (
	"slot" text PRIMARY KEY NOT NULL,
	"key_id" text NOT NULL,
	"public_jwk" jsonb NOT NULL,
	"private_key_material" jsonb NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "person_link_signing_keys_key_id_unique" UNIQUE("key_id")
);
--> statement-breakpoint
CREATE TABLE "person_links" (
	"step" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"round" uuid,
	"id" uuid,
	"deciding" boolean NOT NULL,
	"user_id" text NOT NULL,
	"session_id" text,
	"peer" text NOT NULL,
	"other_id" text,
	"other_name" text,
	"other_email" text,
	"state" text NOT NULL,
	"reason" text,
	"cookie_hash" text,
	"challenge" text,
	"code_hash" text,
	"companies" jsonb DEFAULT '[]'::jsonb NOT NULL,
	"selection" jsonb DEFAULT '[]'::jsonb NOT NULL,
	"pending" text,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"deadline" timestamp with time zone NOT NULL,
	"due_at" timestamp with time zone,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "person_links_id_unique" UNIQUE("id")
);
--> statement-breakpoint
CREATE INDEX "person_link_audit_owner" ON "person_link_audit" USING btree ("user_id","at");--> statement-breakpoint
CREATE INDEX "person_link_receipts_expiry" ON "person_link_receipts" USING btree ("expires_at");--> statement-breakpoint
CREATE UNIQUE INDEX "person_links_round_peer" ON "person_links" USING btree ("round","peer");--> statement-breakpoint
CREATE UNIQUE INDEX "person_links_local" ON "person_links" USING btree ("user_id","peer") WHERE "person_links"."state" in ('waiting','decided','confirmed','linked');--> statement-breakpoint
CREATE UNIQUE INDEX "person_links_remote" ON "person_links" USING btree ("peer","other_id") WHERE "person_links"."state" in ('waiting','decided','confirmed','linked');--> statement-breakpoint
CREATE INDEX "person_links_recovery" ON "person_links" USING btree ("due_at");--> statement-breakpoint
CREATE INDEX "person_links_owner" ON "person_links" USING btree ("user_id","created_at");--> statement-breakpoint
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
ALTER TABLE "primary_agent_links" DROP CONSTRAINT "primary_agent_links_ended_reason_check";--> statement-breakpoint
DROP INDEX "primary_agent_links_person_peer_company_uq";--> statement-breakpoint
DROP INDEX "primary_agent_links_peer_login_uq";--> statement-breakpoint
CREATE UNIQUE INDEX "primary_agent_links_person_peer_company_uq" ON "primary_agent_links" USING btree ("company_id","user_id","peer_server","peer_company_id") WHERE "primary_agent_links"."ended_reason" is distinct from 'account_unlinked';--> statement-breakpoint
CREATE UNIQUE INDEX "primary_agent_links_peer_login_uq" ON "primary_agent_links" USING btree ("company_id","peer_server","peer_company_id","peer_user_id") WHERE "primary_agent_links"."ended_reason" is distinct from 'account_unlinked';--> statement-breakpoint
ALTER TABLE "primary_agent_links" ADD CONSTRAINT "primary_agent_links_ended_reason_check" CHECK ("primary_agent_links"."ended_reason" is null or "primary_agent_links"."ended_reason" in ('membership_ended', 'primary_agent_replaced', 'account_unlinked')) NOT VALID;