CREATE TABLE IF NOT EXISTS "process_work_claims" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"transfer_run_id" uuid,
	"plugin_job_run_id" uuid,
	"boot_id" uuid NOT NULL,
	"process_space" text NOT NULL,
	"pid" integer NOT NULL,
	"process_started_at" text,
	CONSTRAINT "process_work_claims_transfer_run_id_unique" UNIQUE("transfer_run_id"),
	CONSTRAINT "process_work_claims_plugin_job_run_id_unique" UNIQUE("plugin_job_run_id"),
	CONSTRAINT "process_work_claims_one_run" CHECK (num_nonnulls("process_work_claims"."transfer_run_id", "process_work_claims"."plugin_job_run_id") = 1),
	CONSTRAINT "process_work_claims_transfer_run_id_company_transfer_runs_id_fk" FOREIGN KEY ("transfer_run_id") REFERENCES "public"."company_transfer_runs"("id") ON DELETE cascade ON UPDATE no action,
	CONSTRAINT "process_work_claims_plugin_job_run_id_plugin_job_runs_id_fk" FOREIGN KEY ("plugin_job_run_id") REFERENCES "public"."plugin_job_runs"("id") ON DELETE cascade ON UPDATE no action
);