CREATE TABLE "provider_pack_seals" (
	"company_id" uuid NOT NULL,
	"target_key" text NOT NULL,
	"boot_id" text NOT NULL,
	"pack_root" text NOT NULL,
	"expected_digest" text NOT NULL,
	"accept_provenance" boolean DEFAULT false NOT NULL,
	"required_assets" text NOT NULL,
	"identity" text NOT NULL,
	"manifest" jsonb NOT NULL,
	"verified_at" timestamp with time zone DEFAULT now() NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "provider_pack_seals_company_id_target_key_boot_id_pack_root_expected_digest_accept_provenance_required_assets_pk" PRIMARY KEY("company_id","target_key","boot_id","pack_root","expected_digest","accept_provenance","required_assets")
);
--> statement-breakpoint
ALTER TABLE "provider_pack_seals" ADD CONSTRAINT "provider_pack_seals_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "provider_pack_seals_scope_idx" ON "provider_pack_seals" USING btree ("company_id","target_key","pack_root","expected_digest","accept_provenance","required_assets");