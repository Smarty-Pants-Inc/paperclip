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
	"held_from" timestamp with time zone,
	"released_at" timestamp with time zone,
	"check_at" timestamp with time zone,
	"claim" uuid,
	"outcome" text
);
--> statement-breakpoint
ALTER TABLE "sandbox_programs" ADD CONSTRAINT "sandbox_programs_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "sandbox_programs_due_idx" ON "sandbox_programs" USING btree ("check_at") WHERE "sandbox_programs"."check_at" is not null;--> statement-breakpoint
CREATE INDEX "sandbox_programs_owner_idx" ON "sandbox_programs" USING btree ("company_id","agent_id") WHERE "sandbox_programs"."check_at" is not null;--> statement-breakpoint
CREATE UNIQUE INDEX "sandbox_programs_task_name_idx" ON "sandbox_programs" USING btree ("company_id","issue_id","name") WHERE "sandbox_programs"."check_at" is not null;--> statement-breakpoint
CREATE INDEX "sandbox_programs_meter_idx" ON "sandbox_programs" USING btree ("company_id","held_from") WHERE "sandbox_programs"."held_from" is not null;