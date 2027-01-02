-- paperclip:migration-compat online_compatible: two nullable columns with no default and one new table that no earlier release reads; the previous release's writes pass through unchanged. It takes its table locks all together, in short tries, before anything else, and lock_timeout bounds the wait for them after that. Nothing is backfilled: a card or an approval from before this migration has no mark, so a person's primary agent needs that person's own words for it.
-- Takes every table at once or none. A try waits at most 200 ms for a table and then gives all of them back, so the
-- running release's requests neither fail in a deadlock with this file nor queue behind it. After 60 seconds the file
-- goes on without this and waits for each table as usual.
DO $$
DECLARE give_up timestamptz := clock_timestamp() + interval '60 seconds';
BEGIN
  LOOP
    BEGIN
      SET LOCAL lock_timeout = '200ms';
      LOCK TABLE "issue_thread_interactions", "approvals" IN ACCESS EXCLUSIVE MODE;
      LOCK TABLE "issue_comments", "companies", "agents", "heartbeat_runs" IN SHARE ROW EXCLUSIVE MODE;
      EXIT;
    EXCEPTION WHEN lock_not_available THEN
      EXIT WHEN clock_timestamp() >= give_up;
      PERFORM pg_sleep(0.05 + random() * 0.1);
    END;
  END LOOP;
END $$;
--> statement-breakpoint
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
CREATE TABLE "owner_answer_statements" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"interaction_id" uuid,
	"approval_id" uuid,
	"agent_id" uuid NOT NULL,
	"run_id" uuid,
	"for_user_id" text NOT NULL,
	"asker_touches" jsonb,
	"touches" jsonb NOT NULL,
	"reason" text NOT NULL,
	"cited_comment_id" uuid,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "owner_answer_statements_one_item_check" CHECK (num_nonnulls("owner_answer_statements"."interaction_id", "owner_answer_statements"."approval_id") = 1),
	CONSTRAINT "owner_answer_statements_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE no action ON UPDATE no action,
	CONSTRAINT "owner_answer_statements_interaction_id_issue_thread_interactions_id_fk" FOREIGN KEY ("interaction_id") REFERENCES "public"."issue_thread_interactions"("id") ON DELETE cascade ON UPDATE no action,
	CONSTRAINT "owner_answer_statements_approval_id_approvals_id_fk" FOREIGN KEY ("approval_id") REFERENCES "public"."approvals"("id") ON DELETE cascade ON UPDATE no action,
	CONSTRAINT "owner_answer_statements_agent_id_agents_id_fk" FOREIGN KEY ("agent_id") REFERENCES "public"."agents"("id") ON DELETE no action ON UPDATE no action,
	CONSTRAINT "owner_answer_statements_run_id_heartbeat_runs_id_fk" FOREIGN KEY ("run_id") REFERENCES "public"."heartbeat_runs"("id") ON DELETE set null ON UPDATE no action,
	CONSTRAINT "owner_answer_statements_cited_comment_id_issue_comments_id_fk" FOREIGN KEY ("cited_comment_id") REFERENCES "public"."issue_comments"("id") ON DELETE set null ON UPDATE no action
);
--> statement-breakpoint
ALTER TABLE "approvals" ADD COLUMN "touches" jsonb;--> statement-breakpoint
ALTER TABLE "issue_thread_interactions" ADD COLUMN "touches" jsonb;--> statement-breakpoint
CREATE INDEX "owner_answer_statements_interaction_idx" ON "owner_answer_statements" USING btree ("interaction_id");--> statement-breakpoint
CREATE INDEX "owner_answer_statements_approval_idx" ON "owner_answer_statements" USING btree ("approval_id");
