CREATE TABLE "smart_versions" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"document_id" uuid NOT NULL,
	"upto_seq" bigint NOT NULL,
	"title" text NOT NULL,
	"body" text,
	"state" "bytea" NOT NULL,
	"by_user_id" text,
	"by_agent_id" uuid,
	"by_run_id" uuid,
	"call_id" text,
	"revision_id" uuid,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "smart_versions_not_both" CHECK (num_nonnulls("smart_versions"."by_user_id", "smart_versions"."by_agent_id") <= 1)
);
--> statement-breakpoint
ALTER TABLE "smart_updates" ALTER COLUMN "actor_user_id" DROP NOT NULL;--> statement-breakpoint
ALTER TABLE "smart_documents" ADD COLUMN "finished_seq" bigint DEFAULT 0 NOT NULL;--> statement-breakpoint
ALTER TABLE "smart_updates" ADD COLUMN "actor_agent_id" uuid;--> statement-breakpoint
ALTER TABLE "smart_versions" ADD CONSTRAINT "smart_versions_document_id_smart_documents_document_id_fk" FOREIGN KEY ("document_id") REFERENCES "public"."smart_documents"("document_id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "smart_versions" ADD CONSTRAINT "smart_versions_revision_id_document_revisions_id_fk" FOREIGN KEY ("revision_id") REFERENCES "public"."document_revisions"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE UNIQUE INDEX "smart_versions_once_uq" ON "smart_versions" USING btree ("document_id","upto_seq") WHERE "smart_versions"."by_agent_id" is null;--> statement-breakpoint
CREATE UNIQUE INDEX "smart_versions_call_uq" ON "smart_versions" USING btree ("document_id","call_id");--> statement-breakpoint
CREATE INDEX "smart_versions_revision_idx" ON "smart_versions" USING btree ("revision_id");--> statement-breakpoint
CREATE INDEX "smart_versions_waiting_idx" ON "smart_versions" USING btree ("created_at") WHERE "smart_versions"."revision_id" is null;--> statement-breakpoint
ALTER TABLE "smart_updates" ADD CONSTRAINT "smart_updates_not_both" CHECK (num_nonnulls("smart_updates"."actor_user_id", "smart_updates"."actor_agent_id") <= 1) NOT VALID;