CREATE TABLE IF NOT EXISTS "pi_custody_debts" (
	"epoch" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"provider" text NOT NULL,
	"provider_lease_id" text NOT NULL,
	"lease_id" uuid NOT NULL,
	"status" text DEFAULT 'open' NOT NULL,
	"due_at" timestamp with time zone DEFAULT now(),
	"evidence" jsonb DEFAULT '{}'::jsonb NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
CREATE UNIQUE INDEX IF NOT EXISTS "pi_custody_box_epoch_idx" ON "pi_custody_debts" USING btree ("company_id","provider","provider_lease_id","epoch");--> statement-breakpoint
CREATE INDEX IF NOT EXISTS "pi_custody_due_idx" ON "pi_custody_debts" USING btree ("due_at","epoch") WHERE "pi_custody_debts"."status" = 'open';