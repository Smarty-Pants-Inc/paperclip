ALTER TABLE "document_revisions" ADD COLUMN "body_format" text;--> statement-breakpoint
ALTER TABLE "documents" ADD COLUMN "body_format" text;--> statement-breakpoint
ALTER TABLE "issue_comments" ADD COLUMN "body_format" text;