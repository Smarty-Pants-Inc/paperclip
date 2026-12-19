CREATE TABLE "native_tool_output_admissions" (
	"company_id" uuid NOT NULL,
	"run_id" uuid NOT NULL,
	"normalized_session_id" uuid NOT NULL,
	"runner_instance_id" text NOT NULL,
	"source_event_id" text NOT NULL,
	"call_id" text NOT NULL,
	"operation_id" text NOT NULL,
	"turn_id" text NOT NULL,
	"item_id" text NOT NULL,
	"input_digest" text NOT NULL,
	"input_event_sha256" text NOT NULL,
	"committed_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "native_tool_output_admissions_pk" PRIMARY KEY("company_id","run_id","source_event_id"),
	CONSTRAINT "native_tool_output_admissions_digests" CHECK ("native_tool_output_admissions"."input_digest" ~ '^[0-9a-f]{64}$' and "native_tool_output_admissions"."input_event_sha256" ~ '^[0-9a-f]{64}$')
);
--> statement-breakpoint
ALTER TABLE "native_tool_output_admissions" ADD CONSTRAINT "native_tool_output_admissions_run_id_heartbeat_runs_id_fk" FOREIGN KEY ("run_id") REFERENCES "public"."heartbeat_runs"("id") ON DELETE no action ON UPDATE no action;