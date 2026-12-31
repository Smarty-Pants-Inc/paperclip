CREATE TABLE "sandbox_programs" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"issue_id" uuid NOT NULL,
	"agent_id" uuid NOT NULL,
	"run_id" uuid NOT NULL,
	"environment_id" uuid NOT NULL,
	"workspace_id" uuid NOT NULL,
	"provider" text NOT NULL,
	"provider_lease_id" text NOT NULL,
	"plugin_id" text NOT NULL,
	"name" text NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"deadline" timestamp with time zone NOT NULL,
	"check_at" timestamp with time zone NOT NULL,
	"claim" uuid,
	"outcome" text
);
--> statement-breakpoint
ALTER TABLE "sandbox_programs" ADD CONSTRAINT "sandbox_programs_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "sandbox_programs" ADD CONSTRAINT "sandbox_programs_issue_id_issues_id_fk" FOREIGN KEY ("issue_id") REFERENCES "public"."issues"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "sandbox_programs_due_idx" ON "sandbox_programs" USING btree ("check_at");--> statement-breakpoint
CREATE INDEX "sandbox_programs_owner_idx" ON "sandbox_programs" USING btree ("company_id","agent_id");--> statement-breakpoint
CREATE UNIQUE INDEX "sandbox_programs_task_name_idx" ON "sandbox_programs" USING btree ("company_id","issue_id","name");