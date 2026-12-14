CREATE TABLE "change_attempts" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"epoch_id" uuid NOT NULL,
	"change_id" uuid NOT NULL,
	"attempt_no" integer NOT NULL,
	"writer_agent_id" uuid NOT NULL,
	"writer_issue_ref" uuid NOT NULL,
	"first_generation" integer NOT NULL,
	"last_generation" integer NOT NULL,
	"state" text DEFAULT 'open' NOT NULL,
	"outcome" text,
	"failed_hand_in_id" uuid,
	"failed_action_id" uuid,
	"failed_review_id" uuid,
	"failed_head" text,
	"failed_pair" jsonb,
	"rung_at_close" integer,
	"choice" jsonb,
	"choice_inputs" jsonb,
	"version" integer DEFAULT 0 NOT NULL,
	"opened_at" timestamp with time zone DEFAULT now() NOT NULL,
	"closed_at" timestamp with time zone,
	CONSTRAINT "change_attempts_state_check" CHECK ("change_attempts"."state" in ('open', 'ending', 'closed')),
	CONSTRAINT "change_attempts_outcome_check" CHECK (("change_attempts"."state" = 'closed') = ("change_attempts"."outcome" is not null) and ("change_attempts"."outcome" is null or "change_attempts"."outcome" = 'failed'))
);
--> statement-breakpoint
CREATE TABLE "change_hand_ins" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"epoch_id" uuid NOT NULL,
	"change_id" uuid,
	"generation" integer,
	"disposition" text NOT NULL,
	"work_product_id" uuid NOT NULL,
	"writer_issue_id" uuid,
	"writer_issue_ref" uuid NOT NULL,
	"writer_parent_issue_id" uuid,
	"change_issue_ref" uuid,
	"agent_id" uuid NOT NULL,
	"agent_role" text,
	"run_id" uuid NOT NULL,
	"requested_pair" jsonb,
	"policy_sha256" text,
	"policy_row" text,
	"issue_status_version" integer,
	"issue_status" text,
	"repository" text NOT NULL,
	"repository_id" text NOT NULL,
	"pull_number" integer NOT NULL,
	"branch" text NOT NULL,
	"head_sha" text NOT NULL,
	"tree_sha" text,
	"repairs_head_sha" text,
	"repairs_hand_in_id" uuid,
	"repairs_action_id" uuid,
	"delegation" jsonb,
	"authorship" text DEFAULT 'registration_only' NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "change_hand_ins_generation_check" CHECK (("change_hand_ins"."disposition" = 'bound') = ("change_hand_ins"."generation" is not null and "change_hand_ins"."change_id" is not null))
);
--> statement-breakpoint
CREATE TABLE "change_records" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"epoch_id" uuid NOT NULL,
	"repository" text NOT NULL,
	"repository_id" text NOT NULL,
	"pull_number" integer NOT NULL,
	"change_issue_id" uuid,
	"change_issue_ref" uuid NOT NULL,
	"writer_issue_ref" uuid NOT NULL,
	"branch" text NOT NULL,
	"next_generation" integer DEFAULT 1 NOT NULL,
	"applied_generation" integer DEFAULT 0 NOT NULL,
	"flags" jsonb DEFAULT '{}'::jsonb NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "change_records_company_id_uq" UNIQUE("company_id","id"),
	CONSTRAINT "change_records_pull_number_check" CHECK ("change_records"."pull_number" > 0)
);
--> statement-breakpoint
CREATE TABLE "change_watch_epochs" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"mode" text NOT NULL,
	"config_digest" text NOT NULL,
	"config" jsonb NOT NULL,
	"started_at" timestamp with time zone DEFAULT now() NOT NULL,
	"ended_at" timestamp with time zone,
	"end_reason" text,
	CONSTRAINT "change_watch_epochs_company_id_uq" UNIQUE("company_id","id"),
	CONSTRAINT "change_watch_epochs_mode_check" CHECK ("change_watch_epochs"."mode" = 'watch')
);
--> statement-breakpoint
ALTER TABLE "change_attempts" ADD CONSTRAINT "change_attempts_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "change_attempts" ADD CONSTRAINT "change_attempts_epoch_fk" FOREIGN KEY ("company_id","epoch_id") REFERENCES "public"."change_watch_epochs"("company_id","id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "change_attempts" ADD CONSTRAINT "change_attempts_change_fk" FOREIGN KEY ("company_id","change_id") REFERENCES "public"."change_records"("company_id","id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "change_hand_ins" ADD CONSTRAINT "change_hand_ins_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "change_hand_ins" ADD CONSTRAINT "change_hand_ins_writer_issue_id_issues_id_fk" FOREIGN KEY ("writer_issue_id") REFERENCES "public"."issues"("id") ON DELETE set null ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "change_hand_ins" ADD CONSTRAINT "change_hand_ins_epoch_fk" FOREIGN KEY ("company_id","epoch_id") REFERENCES "public"."change_watch_epochs"("company_id","id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "change_hand_ins" ADD CONSTRAINT "change_hand_ins_change_fk" FOREIGN KEY ("company_id","change_id") REFERENCES "public"."change_records"("company_id","id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "change_hand_ins" ADD CONSTRAINT "change_hand_ins_company_issue_fk" FOREIGN KEY ("company_id","writer_issue_id") REFERENCES "public"."issues"("company_id","id") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "change_records" ADD CONSTRAINT "change_records_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "change_records" ADD CONSTRAINT "change_records_change_issue_id_issues_id_fk" FOREIGN KEY ("change_issue_id") REFERENCES "public"."issues"("id") ON DELETE set null ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "change_records" ADD CONSTRAINT "change_records_epoch_fk" FOREIGN KEY ("company_id","epoch_id") REFERENCES "public"."change_watch_epochs"("company_id","id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "change_records" ADD CONSTRAINT "change_records_company_issue_fk" FOREIGN KEY ("company_id","change_issue_id") REFERENCES "public"."issues"("company_id","id") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "change_watch_epochs" ADD CONSTRAINT "change_watch_epochs_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE UNIQUE INDEX "change_attempts_number_uq" ON "change_attempts" USING btree ("change_id","attempt_no");--> statement-breakpoint
CREATE UNIQUE INDEX "change_attempts_open_uq" ON "change_attempts" USING btree ("change_id") WHERE "change_attempts"."state" = 'open';--> statement-breakpoint
CREATE UNIQUE INDEX "change_attempts_failed_action_uq" ON "change_attempts" USING btree ("company_id","failed_action_id") WHERE "change_attempts"."failed_action_id" is not null;--> statement-breakpoint
CREATE UNIQUE INDEX "change_hand_ins_generation_uq" ON "change_hand_ins" USING btree ("change_id","generation");--> statement-breakpoint
CREATE UNIQUE INDEX "change_hand_ins_bound_head_uq" ON "change_hand_ins" USING btree ("epoch_id","repository_id","head_sha") WHERE "change_hand_ins"."disposition" = 'bound';--> statement-breakpoint
CREATE INDEX "change_hand_ins_change_idx" ON "change_hand_ins" USING btree ("change_id","generation");--> statement-breakpoint
CREATE UNIQUE INDEX "change_records_pull_uq" ON "change_records" USING btree ("epoch_id","repository_id","pull_number");--> statement-breakpoint
CREATE UNIQUE INDEX "change_records_task_repository_uq" ON "change_records" USING btree ("epoch_id","change_issue_ref","repository_id");--> statement-breakpoint
CREATE UNIQUE INDEX "change_watch_epochs_open_uq" ON "change_watch_epochs" USING btree ("company_id") WHERE "change_watch_epochs"."ended_at" is null;