-- paperclip:migration-compat online_compatible: one new table no earlier release reads or writes; the previous release runs unchanged.
CREATE TABLE IF NOT EXISTS "ai_gateway_sign_in_attempts" (
	"id" text PRIMARY KEY NOT NULL,
	"company_id" uuid NOT NULL,
	"started_by_user_id" text NOT NULL,
	"provider" text NOT NULL,
	"account" text NOT NULL,
	"expect_email" text NOT NULL,
	"status" text DEFAULT 'waiting' NOT NULL,
	"email" text,
	"email_matches" boolean,
	"inference_ok" boolean,
	"error_code" text,
	"expires_at" timestamp with time zone NOT NULL,
	"finished_at" timestamp with time zone,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "ai_gateway_sign_in_attempts_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action
);
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS "ai_gateway_sign_in_attempts_company_user_idx" ON "ai_gateway_sign_in_attempts" USING btree ("company_id","started_by_user_id");
