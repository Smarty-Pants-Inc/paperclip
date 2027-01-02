-- paperclip:migration-compat online_compatible: two new tables, one constant-default column and seven nullable columns on existing tables, a changed column default, an AFTER ROW trigger on company_secrets, and CHECK constraints added NOT VALID, so no existing table is rewritten or scanned. The policy column is added with the default 'automatic', which every existing company takes, and its default then becomes 'approval' for rows written later without it; Paperclip's company creation writes 'automatic'. Every company-scope secret starts unsorted, the secrets an admin sorts once before the policy applies a binding of them: the trigger adds a row to the new table company_secret_binding_unsorted_secrets for each company-scope secret written from now on, by either release and by any path, and one INSERT ... SELECT then adds every live company-scope secret that already exists. The trigger is created first, in the same transaction, so no secret falls between the two; its lock on company_secrets, taken within the 5s lock_timeout, is held until the migration commits, which the INSERT ... SELECT bounds by the number of company secrets. The trigger only inserts into the new table and returns at once for any other row, so the previous release's writes pass through unchanged, and its new secrets start unsorted like every other. The previous release never reads or writes the new tables and columns, so its rows take the default or NULL, which the new checks accept, and it reads the existing tables as before. The classifier recognizes each of those statements except three: SET LOCAL, which only bounds the brief locks to 5s, so a wait behind a long transaction fails instead of queueing reads of companies; the trigger and its function; and the INSERT ... SELECT into the new table (a copy into a new table), whose duration grows only with the number of company secrets.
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
-- Every company-scope secret starts unsorted, whichever release or path writes it: a row here in the writing
-- transaction. A company admin sorts it once, in the request that makes it or later, which removes the row (and, for
-- client data, marks the secret). A secret moved into company scope starts unsorted too.
CREATE OR REPLACE FUNCTION paperclip_unsorted_company_secret() RETURNS trigger
LANGUAGE plpgsql SET search_path = public, pg_temp AS $$
BEGIN
	IF NEW.scope = 'company' AND (TG_OP = 'INSERT' OR OLD.scope IS DISTINCT FROM 'company') THEN
		INSERT INTO company_secret_binding_unsorted_secrets (secret_id, company_id)
		VALUES (NEW.id, NEW.company_id)
		ON CONFLICT (secret_id) DO NOTHING;
	END IF;
	RETURN NEW;
END;
$$;--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_unsorted_company_secret ON company_secrets;--> statement-breakpoint
CREATE TRIGGER paperclip_unsorted_company_secret AFTER INSERT OR UPDATE OF scope ON company_secrets
	FOR EACH ROW EXECUTE FUNCTION paperclip_unsorted_company_secret();--> statement-breakpoint
INSERT INTO "company_secret_binding_unsorted_secrets" ("secret_id", "company_id")
SELECT "id", "company_id" FROM "company_secrets" WHERE "scope" = 'company' AND "status" <> 'deleted'
ON CONFLICT ("secret_id") DO NOTHING;--> statement-breakpoint
ALTER TABLE "companies" ADD COLUMN "agent_secret_binding_policy" text DEFAULT 'automatic' NOT NULL;--> statement-breakpoint
ALTER TABLE "companies" ALTER COLUMN "agent_secret_binding_policy" SET DEFAULT 'approval';--> statement-breakpoint
ALTER TABLE "company_secret_proposals" ADD COLUMN "resolved_by_policy" text;--> statement-breakpoint
ALTER TABLE "company_secret_proposals" ADD COLUMN "requested_on_issue_id" uuid;--> statement-breakpoint
ALTER TABLE "company_secret_proposals" ADD COLUMN "requested_for_user_id" text;--> statement-breakpoint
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
