-- paperclip:migration-compat online_compatible: two new tables, one constant-default column and five nullable columns on existing tables, a changed column default, and CHECK constraints added NOT VALID, so no existing table is rewritten or scanned. The policy column is added with the default 'automatic', which every existing company takes, and its default then becomes 'approval' for rows written later without it; Paperclip's company creation writes 'automatic'. One INSERT ... SELECT fills the new table company_secret_binding_unsorted_secrets once with every live company-scope secret, the secrets an admin sorts once before the policy applies a binding of them: it only reads company_secrets, takes no lock that blocks the previous release, runs before any lock on an existing table is taken, and its rows are bounded by the number of company secrets. A secret the previous release creates after that statement has no row, so it counts as made after the install, like every secret made later. The previous release never reads or writes the new tables and columns, so its rows take the default or NULL, which the new checks accept, and it reads the existing tables as before. The classifier recognizes each of those statements except two: SET LOCAL, which only bounds the brief ALTER TABLE locks to 5s, so a wait behind a long transaction fails instead of queueing reads of companies; and the INSERT ... SELECT into the new table (a copy into a new table), whose duration grows only with the number of company secrets.
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
CREATE TABLE "company_secret_binding_approval_requirements" (
	"secret_id" uuid PRIMARY KEY NOT NULL,
	"company_id" uuid NOT NULL,
	"created_by_user_id" text,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
CREATE TABLE "company_secret_binding_unsorted_secrets" (
	"secret_id" uuid PRIMARY KEY NOT NULL,
	"company_id" uuid NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
INSERT INTO "company_secret_binding_unsorted_secrets" ("secret_id", "company_id")
SELECT "id", "company_id" FROM "company_secrets" WHERE "scope" = 'company' AND "status" <> 'deleted';--> statement-breakpoint
ALTER TABLE "companies" ADD COLUMN "agent_secret_binding_policy" text DEFAULT 'automatic' NOT NULL;--> statement-breakpoint
ALTER TABLE "companies" ALTER COLUMN "agent_secret_binding_policy" SET DEFAULT 'approval';--> statement-breakpoint
ALTER TABLE "company_secret_proposals" ADD COLUMN "resolved_by_policy" text;--> statement-breakpoint
ALTER TABLE "company_secret_proposals" ADD COLUMN "waits_for" text;--> statement-breakpoint
ALTER TABLE "company_secret_proposals" ADD COLUMN "approval_waits_for" text;--> statement-breakpoint
ALTER TABLE "company_secret_proposals" ADD COLUMN "source_config_path" text;--> statement-breakpoint
ALTER TABLE "company_secret_proposals" ADD COLUMN "source_version_selector" text;--> statement-breakpoint
ALTER TABLE "company_secret_binding_approval_requirements" ADD CONSTRAINT "company_secret_binding_approval_requirements_secret_id_company_secrets_id_fk" FOREIGN KEY ("secret_id") REFERENCES "public"."company_secrets"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "company_secret_binding_approval_requirements" ADD CONSTRAINT "company_secret_binding_approval_requirements_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "company_secret_binding_unsorted_secrets" ADD CONSTRAINT "company_secret_binding_unsorted_secrets_secret_id_company_secrets_id_fk" FOREIGN KEY ("secret_id") REFERENCES "public"."company_secrets"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "company_secret_binding_unsorted_secrets" ADD CONSTRAINT "company_secret_binding_unsorted_secrets_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "company_secret_binding_approval_requirements_company_idx" ON "company_secret_binding_approval_requirements" USING btree ("company_id");--> statement-breakpoint
CREATE INDEX "company_secret_binding_unsorted_secrets_company_idx" ON "company_secret_binding_unsorted_secrets" USING btree ("company_id");--> statement-breakpoint
ALTER TABLE "companies" ADD CONSTRAINT "companies_agent_secret_binding_policy_check" CHECK ("companies"."agent_secret_binding_policy" in ('automatic', 'approval')) NOT VALID;--> statement-breakpoint
ALTER TABLE "company_secret_proposals" ADD CONSTRAINT "company_secret_proposals_resolved_by_policy_check" CHECK ("company_secret_proposals"."resolved_by_policy" is null or "company_secret_proposals"."resolved_by_policy" = 'automatic') NOT VALID;--> statement-breakpoint
ALTER TABLE "company_secret_proposals" ADD CONSTRAINT "company_secret_proposals_waits_for_check" CHECK ("company_secret_proposals"."waits_for" is null or "company_secret_proposals"."waits_for" = 'target_conversations') NOT VALID;--> statement-breakpoint
ALTER TABLE "company_secret_proposals" ADD CONSTRAINT "company_secret_proposals_approval_waits_for_check" CHECK ("company_secret_proposals"."approval_waits_for" is null or "company_secret_proposals"."approval_waits_for" = 'target_conversations') NOT VALID;
