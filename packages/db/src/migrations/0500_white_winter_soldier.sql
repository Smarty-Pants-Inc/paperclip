-- paperclip:migration-compat requires_staging: Stop old task writers before switching allocation tables; old and new allocators must not run concurrently. The legacy column remains for rollback.
CREATE TABLE "company_issue_counters" (
	"company_id" uuid PRIMARY KEY NOT NULL,
	"next_number" integer NOT NULL
);
--> statement-breakpoint
ALTER TABLE "company_issue_counters" ADD CONSTRAINT "company_issue_counters_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;
--> statement-breakpoint
-- Initialize at the company INSERT itself, including cloud provisioning and direct SQL.
-- This is a one-time seed from the creation input, not a legacy-counter mirror.
CREATE FUNCTION paperclip_initialize_company_issue_counter() RETURNS trigger
LANGUAGE plpgsql SET search_path = public, pg_temp AS $$
BEGIN
  INSERT INTO company_issue_counters (company_id, next_number)
    VALUES (NEW.id, NEW.issue_counter);
  RETURN NEW;
END;
$$;
--> statement-breakpoint
CREATE TRIGGER company_issue_counter_created AFTER INSERT ON companies
  FOR EACH ROW EXECUTE FUNCTION paperclip_initialize_company_issue_counter();
--> statement-breakpoint
-- Installing the trigger first fences new company INSERTs during this backfill.
INSERT INTO "company_issue_counters" ("company_id", "next_number")
  SELECT "id", "issue_counter" FROM "companies";