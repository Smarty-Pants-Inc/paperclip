CREATE TABLE "heartbeat_run_event_copies" (
	"run_id" uuid PRIMARY KEY NOT NULL,
	"company_id" uuid NOT NULL,
	"kind" text DEFAULT 'event_copy' NOT NULL,
	"state" text NOT NULL,
	"reason" text,
	"store_id" text NOT NULL,
	"started_at" timestamp with time zone NOT NULL,
	"run_finished_at" timestamp with time zone NOT NULL,
	"next_event_seq" bigint,
	"object_key" text,
	"object_version" text,
	"byte_size" bigint,
	"content_bytes" bigint,
	"wrapped_key" jsonb,
	"content_sha256" text,
	"event_count" bigint,
	"verified_at" timestamp with time zone
);
--> statement-breakpoint
CREATE TABLE "heartbeat_run_event_shortenings" (
	"run_id" uuid PRIMARY KEY NOT NULL,
	"company_id" uuid NOT NULL,
	"store_id" text NOT NULL,
	"object_key" text NOT NULL,
	"wrapped_key" jsonb NOT NULL,
	"content_sha256" text NOT NULL,
	"kept_sha256" text NOT NULL,
	"next_event_seq" bigint NOT NULL,
	"run_finished_at" timestamp with time zone NOT NULL,
	"shortened_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
CREATE INDEX "heartbeat_run_event_copies_started_idx" ON "heartbeat_run_event_copies" USING btree ("started_at","run_id");--> statement-breakpoint
CREATE INDEX "heartbeat_run_event_copies_company_idx" ON "heartbeat_run_event_copies" USING btree ("company_id");--> statement-breakpoint
CREATE INDEX "heartbeat_run_event_shortenings_company_idx" ON "heartbeat_run_event_shortenings" USING btree ("company_id");