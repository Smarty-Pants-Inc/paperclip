CREATE TABLE "secrets_master_key_servers" (
	"boot_id" text PRIMARY KEY NOT NULL,
	"key_id" text NOT NULL,
	"started_at" timestamp with time zone DEFAULT now() NOT NULL,
	"seen_at" timestamp with time zone DEFAULT now() NOT NULL,
	"stopped_at" timestamp with time zone
);
--> statement-breakpoint
CREATE TABLE "secrets_master_keys" (
	"key_id" text PRIMARY KEY NOT NULL,
	"writing_since" timestamp with time zone DEFAULT now() NOT NULL
);
