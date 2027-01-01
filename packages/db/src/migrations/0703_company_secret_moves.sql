CREATE TABLE "company_secret_moves" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"secret_id" uuid NOT NULL,
	"from_provider_config_id" uuid,
	"to_provider_config_id" uuid,
	"to_external_ref" text NOT NULL,
	"local_version" integer NOT NULL,
	"pointer_version" integer NOT NULL,
	"rollback_version" integer,
	"consumers" jsonb NOT NULL,
	"started_by_user_id" text NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"rolled_back_at" timestamp with time zone,
	"rolled_back_by_user_id" text,
	"rollback_reason" text
);
--> statement-breakpoint
ALTER TABLE "company_secret_moves" ADD CONSTRAINT "company_secret_moves_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "company_secret_moves" ADD CONSTRAINT "company_secret_moves_secret_id_company_secrets_id_fk" FOREIGN KEY ("secret_id") REFERENCES "public"."company_secrets"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "company_secret_moves" ADD CONSTRAINT "company_secret_moves_from_provider_config_id_company_secret_provider_configs_id_fk" FOREIGN KEY ("from_provider_config_id") REFERENCES "public"."company_secret_provider_configs"("id") ON DELETE set null ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "company_secret_moves" ADD CONSTRAINT "company_secret_moves_to_provider_config_id_company_secret_provider_configs_id_fk" FOREIGN KEY ("to_provider_config_id") REFERENCES "public"."company_secret_provider_configs"("id") ON DELETE set null ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "company_secret_moves_company_secret_idx" ON "company_secret_moves" USING btree ("company_id","secret_id","created_at");--> statement-breakpoint
CREATE UNIQUE INDEX "company_secret_moves_open_uq" ON "company_secret_moves" USING btree ("secret_id") WHERE "company_secret_moves"."rolled_back_at" is null;