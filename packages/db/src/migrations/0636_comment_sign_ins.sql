-- paperclip:migration-compat online_compatible: it only adds a table the previous release never reads or writes; its foreign keys start on an empty table, and lock_timeout bounds the wait for the referenced tables' locks.
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
CREATE TABLE "issue_comment_sign_ins" (
	"comment_id" uuid PRIMARY KEY NOT NULL,
	"issue_id" uuid NOT NULL,
	"company_id" uuid NOT NULL,
	"user_id" text NOT NULL,
	"kind" text NOT NULL,
	"device" text,
	"text_at" timestamp with time zone NOT NULL,
	"signed_in_at" timestamp with time zone NOT NULL
);
--> statement-breakpoint
ALTER TABLE "issue_comment_sign_ins" ADD CONSTRAINT "issue_comment_sign_ins_issue_id_issues_id_fk" FOREIGN KEY ("issue_id") REFERENCES "public"."issues"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "issue_comment_sign_ins" ADD CONSTRAINT "issue_comment_sign_ins_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "issue_comment_sign_ins_company_idx" ON "issue_comment_sign_ins" USING btree ("company_id");--> statement-breakpoint
CREATE INDEX "issue_comment_sign_ins_issue_idx" ON "issue_comment_sign_ins" USING btree ("issue_id");
