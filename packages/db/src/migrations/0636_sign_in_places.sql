-- paperclip:migration-compat online_compatible: Two new tables that the previous release never reads. The copy only reads "session", which has one short row per signed-in browser, and blocks no write to it.
CREATE TABLE "sign_in_notices" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"user_id" text NOT NULL,
	"address" text,
	"browser" text NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
CREATE TABLE "sign_in_places" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"user_id" text NOT NULL,
	"kind" text NOT NULL,
	"value" text NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
ALTER TABLE "sign_in_notices" ADD CONSTRAINT "sign_in_notices_user_id_user_id_fk" FOREIGN KEY ("user_id") REFERENCES "public"."user"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "sign_in_places" ADD CONSTRAINT "sign_in_places_user_id_user_id_fk" FOREIGN KEY ("user_id") REFERENCES "public"."user"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "sign_in_notices_user_created_idx" ON "sign_in_notices" USING btree ("user_id","created_at");--> statement-breakpoint
CREATE UNIQUE INDEX "sign_in_places_user_kind_value_uq" ON "sign_in_places" USING btree ("user_id","kind","value");--> statement-breakpoint
-- The addresses and browsers of the sessions that already exist count as known, so nobody gets a notice for a place they used before.
-- An index entry holds 2704 bytes at most. An account whose id alone comes near that starts with no known place instead.
INSERT INTO "sign_in_places" ("user_id", "kind", "value")
SELECT DISTINCT "user_id", 'address', left("ip_address", 64) FROM "session" WHERE "ip_address" <> '' AND octet_length("user_id") <= 1024
UNION ALL
SELECT DISTINCT "user_id", 'user_agent', md5("user_agent") FROM "session" WHERE "user_agent" <> '' AND octet_length("user_id") <= 1024
ON CONFLICT DO NOTHING;
