ALTER TABLE "chat_endpoint_resources" ADD COLUMN "authority_revision" bigint DEFAULT 0 NOT NULL;--> statement-breakpoint
ALTER TABLE "chat_github_reviews" ADD COLUMN "publication_sequence" bigint;--> statement-breakpoint
ALTER TABLE "issue_work_products" ADD COLUMN "registration_provenance" jsonb;