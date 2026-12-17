-- paperclip:migration-compat online_compatible: a new table, one constant-default column and three nullable columns on existing tables, a changed column default, and CHECK constraints added NOT VALID, so no existing table is rewritten or scanned. The policy column is added with the default 'automatic', which every existing company takes, and its default then becomes 'approval' for rows written later without it; Paperclip's company creation writes 'automatic'. The previous release never writes the new columns, so its rows take the default or NULL, which the new checks accept, and it reads both tables as before. The classifier recognizes each of those statements; it does not recognize SET LOCAL, which only bounds the brief ALTER TABLE locks to 5s, so a wait behind a long transaction fails instead of queueing reads of companies.
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
CREATE TABLE "company_secret_binding_approval_requirements" (
	"secret_id" uuid PRIMARY KEY NOT NULL,
	"company_id" uuid NOT NULL,
	"created_by_user_id" text,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
ALTER TABLE "companies" ADD COLUMN "agent_secret_binding_policy" text DEFAULT 'automatic' NOT NULL;--> statement-breakpoint
ALTER TABLE "companies" ALTER COLUMN "agent_secret_binding_policy" SET DEFAULT 'approval';--> statement-breakpoint
ALTER TABLE "company_secret_proposals" ADD COLUMN "resolved_by_policy" text;--> statement-breakpoint
ALTER TABLE "company_secret_proposals" ADD COLUMN "waits_for" text;--> statement-breakpoint
ALTER TABLE "company_secret_proposals" ADD COLUMN "source_binding_id" uuid;--> statement-breakpoint
ALTER TABLE "company_secret_binding_approval_requirements" ADD CONSTRAINT "company_secret_binding_approval_requirements_secret_id_company_secrets_id_fk" FOREIGN KEY ("secret_id") REFERENCES "public"."company_secrets"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "company_secret_binding_approval_requirements" ADD CONSTRAINT "company_secret_binding_approval_requirements_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "company_secret_binding_approval_requirements_company_idx" ON "company_secret_binding_approval_requirements" USING btree ("company_id");--> statement-breakpoint
ALTER TABLE "companies" ADD CONSTRAINT "companies_agent_secret_binding_policy_check" CHECK ("companies"."agent_secret_binding_policy" in ('automatic', 'approval')) NOT VALID;--> statement-breakpoint
ALTER TABLE "company_secret_proposals" ADD CONSTRAINT "company_secret_proposals_resolved_by_policy_check" CHECK ("company_secret_proposals"."resolved_by_policy" is null or "company_secret_proposals"."resolved_by_policy" = 'automatic') NOT VALID;--> statement-breakpoint
ALTER TABLE "company_secret_proposals" ADD CONSTRAINT "company_secret_proposals_waits_for_check" CHECK ("company_secret_proposals"."waits_for" is null or "company_secret_proposals"."waits_for" = 'target_conversations') NOT VALID;
