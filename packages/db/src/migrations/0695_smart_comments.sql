CREATE TABLE "smart_comments" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"document_id" uuid NOT NULL,
	"thread_id" uuid NOT NULL,
	"quote" text,
	"after_seq" bigint,
	"body" text NOT NULL,
	"author_user_id" text,
	"author_agent_id" uuid,
	"created_by_run_id" uuid,
	"asked_by_user_id" text,
	"resolved_by_user_id" text,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "smart_comments_one_author" CHECK (num_nonnulls("smart_comments"."author_user_id", "smart_comments"."author_agent_id") = 1)
);
--> statement-breakpoint
ALTER TABLE "smart_versions" ADD COLUMN "marks" jsonb;--> statement-breakpoint
ALTER TABLE "smart_comments" ADD CONSTRAINT "smart_comments_document_id_smart_documents_document_id_fk" FOREIGN KEY ("document_id") REFERENCES "public"."smart_documents"("document_id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "smart_comments_document_idx" ON "smart_comments" USING btree ("document_id","created_at");--> statement-breakpoint
CREATE UNIQUE INDEX "smart_comments_beginning_uq" ON "smart_comments" USING btree ("thread_id") WHERE "smart_comments"."quote" is not null;