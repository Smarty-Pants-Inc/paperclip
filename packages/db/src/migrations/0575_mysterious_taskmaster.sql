CREATE TABLE IF NOT EXISTS "person_stop_receipts" (
	"run_id" uuid PRIMARY KEY NOT NULL,
	CONSTRAINT "person_stop_receipts_run_id_heartbeat_runs_id_fk" FOREIGN KEY ("run_id") REFERENCES "public"."heartbeat_runs"("id") ON DELETE cascade ON UPDATE no action
);