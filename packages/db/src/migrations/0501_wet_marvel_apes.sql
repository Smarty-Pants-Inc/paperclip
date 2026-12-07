CREATE TABLE "company_issue_counters" (
	"company_id" uuid PRIMARY KEY NOT NULL,
	"counter" integer NOT NULL
);
--> statement-breakpoint
ALTER TABLE "company_issue_counters" ADD CONSTRAINT "company_issue_counters_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;