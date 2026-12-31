-- paperclip:migration-compat online_compatible: a new table that the previous release never reads or writes, filled from the binding requests the company policy already approved (one row per agent and path at most, read from company_secret_proposals and company_secret_bindings without locking them), then its indexes and foreign keys. The copy is small: it holds only bindings the policy applied since the policy existed. Adding the foreign keys briefly locks the referenced tables against writes; SET LOCAL bounds each wait to 5s, so a wait behind a long transaction fails instead of queueing writes. The classifier does not recognize SET LOCAL and counts any copy into a new table as a lock hazard.
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
CREATE TABLE "company_secret_policy_bindings" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"agent_id" uuid NOT NULL,
	"config_path" text NOT NULL,
	"secret_id" uuid NOT NULL,
	"proposal_id" uuid,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
INSERT INTO "company_secret_policy_bindings" ("company_id", "agent_id", "config_path", "secret_id", "proposal_id", "created_at")
SELECT "latest"."company_id", "latest"."target_id", "latest"."applied_binding_config_path", "latest"."secret_id", "latest"."id", coalesce("latest"."resolved_at", "latest"."updated_at")
FROM (
	SELECT DISTINCT ON ("request"."company_id", "request"."target_id", "request"."applied_binding_config_path")
		"request"."company_id", "request"."target_id", "request"."applied_binding_config_path", "request"."secret_id",
		"request"."id", "request"."resolved_at", "request"."updated_at", "request"."resolved_by_policy"
	FROM "company_secret_proposals" AS "request"
	WHERE "request"."kind" = 'binding'
		AND "request"."status" = 'approved'
		AND "request"."target_type" = 'agent'
		AND "request"."target_id" IS NOT NULL
		AND "request"."secret_id" IS NOT NULL
		AND "request"."applied_binding_config_path" IS NOT NULL
	ORDER BY "request"."company_id", "request"."target_id", "request"."applied_binding_config_path",
		"request"."resolved_at" DESC NULLS LAST, "request"."created_at" DESC, "request"."id" DESC
) AS "latest"
WHERE "latest"."resolved_by_policy" = 'automatic'
	AND EXISTS (
		SELECT 1 FROM "company_secret_bindings" AS "binding"
		WHERE "binding"."company_id" = "latest"."company_id"
			AND "binding"."target_type" = 'agent'
			AND "binding"."target_id" = "latest"."target_id"::text
			AND "binding"."config_path" = "latest"."applied_binding_config_path"
			AND "binding"."secret_id" = "latest"."secret_id"
	)
ON CONFLICT DO NOTHING;
--> statement-breakpoint
CREATE UNIQUE INDEX "company_secret_policy_bindings_agent_path_uq" ON "company_secret_policy_bindings" USING btree ("company_id","agent_id","config_path");--> statement-breakpoint
CREATE INDEX "company_secret_policy_bindings_secret_idx" ON "company_secret_policy_bindings" USING btree ("company_id","secret_id");--> statement-breakpoint
ALTER TABLE "company_secret_policy_bindings" ADD CONSTRAINT "company_secret_policy_bindings_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "company_secret_policy_bindings" ADD CONSTRAINT "company_secret_policy_bindings_agent_id_agents_id_fk" FOREIGN KEY ("agent_id") REFERENCES "public"."agents"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "company_secret_policy_bindings" ADD CONSTRAINT "company_secret_policy_bindings_secret_id_company_secrets_id_fk" FOREIGN KEY ("secret_id") REFERENCES "public"."company_secrets"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "company_secret_policy_bindings" ADD CONSTRAINT "company_secret_policy_bindings_proposal_id_company_secret_proposals_id_fk" FOREIGN KEY ("proposal_id") REFERENCES "public"."company_secret_proposals"("id") ON DELETE set null ON UPDATE no action;
