CREATE TABLE "tool_output_refusals" (
	"company_id" uuid NOT NULL,
	"run_id" uuid NOT NULL,
	"code" text NOT NULL,
	"ref" text NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "tool_output_refusals_pk" PRIMARY KEY("run_id","ref"),
	CONSTRAINT "tool_output_refusals_typed" CHECK ("tool_output_refusals"."code" = 'tool_output_custody_disposition_unmatched' and "tool_output_refusals"."ref" ~ '^[0-9a-f]{64}$')
);
--> statement-breakpoint
ALTER TABLE "tool_output_refusals" ADD CONSTRAINT "tool_output_refusals_run_id_heartbeat_runs_id_fk" FOREIGN KEY ("run_id") REFERENCES "public"."heartbeat_runs"("id") ON DELETE no action ON UPDATE no action;