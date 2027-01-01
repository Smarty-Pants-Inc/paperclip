CREATE TABLE "secrets_master_key_servers" (
	"boot_id" text PRIMARY KEY NOT NULL,
	"key_id" text NOT NULL,
	"started_at" timestamp with time zone DEFAULT now() NOT NULL,
	"seen_at" timestamp with time zone DEFAULT now() NOT NULL,
	"stopped_at" timestamp with time zone,
	"older_files" integer DEFAULT 0 NOT NULL
);
--> statement-breakpoint
CREATE TABLE "secrets_master_keys" (
	"key_id" text PRIMARY KEY NOT NULL,
	"writing_since" timestamp with time zone DEFAULT now() NOT NULL,
	"retired_at" timestamp with time zone,
	"derivation_root" jsonb,
	"progress" jsonb,
	"last_replaced_at" timestamp with time zone
);
