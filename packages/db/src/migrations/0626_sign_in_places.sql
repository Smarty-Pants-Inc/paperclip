-- paperclip:migration-compat online_compatible: Only new tables; older servers can still read and write users and sessions.
CREATE TABLE "sign_in_history" (
	"user_id" text PRIMARY KEY NOT NULL,
	"legacy_before" timestamp with time zone
);
--> statement-breakpoint
CREATE TABLE "sign_in_notices" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"user_id" text NOT NULL,
	"account_name" text NOT NULL,
	"address" text,
	"browser" text NOT NULL,
	"count" integer DEFAULT 1 NOT NULL,
	"last_sign_in_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "sign_in_notices_group_uq" UNIQUE NULLS NOT DISTINCT("company_id","user_id","address","browser")
);
--> statement-breakpoint
CREATE TABLE "sign_in_places" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"user_id" text NOT NULL,
	"kind" text NOT NULL,
	"value" text NOT NULL,
	"last_used_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
ALTER TABLE "sign_in_history" ADD CONSTRAINT "sign_in_history_user_id_user_id_fk" FOREIGN KEY ("user_id") REFERENCES "public"."user"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "sign_in_notices" ADD CONSTRAINT "sign_in_notices_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "sign_in_notices" ADD CONSTRAINT "sign_in_notices_user_id_user_id_fk" FOREIGN KEY ("user_id") REFERENCES "public"."user"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "sign_in_places" ADD CONSTRAINT "sign_in_places_user_id_user_id_fk" FOREIGN KEY ("user_id") REFERENCES "public"."user"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "sign_in_notices_user_time_idx" ON "sign_in_notices" USING btree ("user_id","last_sign_in_at");--> statement-breakpoint
CREATE INDEX "sign_in_notices_company_time_idx" ON "sign_in_notices" USING btree ("company_id","last_sign_in_at");--> statement-breakpoint
CREATE UNIQUE INDEX "sign_in_places_user_kind_value_uq" ON "sign_in_places" USING btree ("user_id","kind","value");--> statement-breakpoint
-- Existing accounts may have no sessions left. Only sessions predating this step can teach a browser on page load.
INSERT INTO "sign_in_history" ("user_id", "legacy_before")
SELECT "id", now() FROM "user" WHERE octet_length("id") <= 1024
ON CONFLICT DO NOTHING;
--> statement-breakpoint
-- Keep index keys small even if old sessions have unusually long IDs or arbitrary address text.
INSERT INTO "sign_in_places" ("user_id", "kind", "value", "last_used_at")
SELECT user_id, 'address', address, last_used FROM (
  SELECT user_id, left(ip_address, 64) AS address, max(updated_at) AS last_used,
    row_number() OVER (PARTITION BY user_id ORDER BY max(updated_at) DESC, left(ip_address, 64)) AS rank
  FROM "session"
  WHERE ip_address <> '' AND octet_length(user_id) <= 1024 AND updated_at > now() - interval '400 days'
  GROUP BY user_id, left(ip_address, 64)
) AS places WHERE rank <= 200
ON CONFLICT DO NOTHING;
