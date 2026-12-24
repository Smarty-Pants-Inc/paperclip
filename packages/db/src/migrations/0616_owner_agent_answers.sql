-- paperclip:migration-compat online_compatible: nullable columns, columns with a constant default, foreign keys added NOT VALID, two new tables that no earlier release reads, and one AFTER UPDATE trigger on issues that only counts in one of them when the user assignee, project, parent, channel or responsible person really changes; the previous release's writes pass through unchanged. It takes its table locks all together, in short tries, before anything else, and lock_timeout bounds the wait for them after that. Nothing is backfilled: a card, an approval or a message from before this migration has no record and stays the person's own.
-- Takes every table at once or none. A try waits at most 200 ms for a table and then gives all of them back, so the
-- running release's requests neither fail in a deadlock with this file nor queue behind it. After 60 seconds the file
-- goes on without this and waits for each table as usual.
DO $$
DECLARE give_up timestamptz := clock_timestamp() + interval '60 seconds';
BEGIN
  LOOP
    BEGIN
      SET LOCAL lock_timeout = '200ms';
      LOCK TABLE "issue_comments", "issue_thread_interactions", "approvals", "user_company_preferences" IN ACCESS EXCLUSIVE MODE;
      LOCK TABLE "issues", "companies", "agents", "heartbeat_runs" IN SHARE ROW EXCLUSIVE MODE;
      EXIT;
    EXCEPTION WHEN lock_not_available THEN
      EXIT WHEN clock_timestamp() >= give_up;
      PERFORM pg_sleep(0.05 + random() * 0.1);
    END;
  END LOOP;
END $$;
--> statement-breakpoint
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
CREATE TABLE "issue_owner_changes" (
	"issue_id" uuid PRIMARY KEY NOT NULL,
	"company_id" uuid NOT NULL,
	"change_count" integer NOT NULL,
	CONSTRAINT "issue_owner_changes_issue_id_issues_id_fk" FOREIGN KEY ("issue_id") REFERENCES "public"."issues"("id") ON DELETE cascade ON UPDATE no action,
	CONSTRAINT "issue_owner_changes_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE no action ON UPDATE no action
);
--> statement-breakpoint
CREATE TABLE "owner_answer_records" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"interaction_id" uuid,
	"approval_id" uuid,
	"recorded_for_user_id" text NOT NULL,
	"recorded_task_state" text NOT NULL,
	CONSTRAINT "owner_answer_records_interaction_uq" UNIQUE("interaction_id"),
	CONSTRAINT "owner_answer_records_approval_uq" UNIQUE("approval_id"),
	CONSTRAINT "owner_answer_records_one_item_check" CHECK (num_nonnulls("owner_answer_records"."interaction_id", "owner_answer_records"."approval_id") = 1),
	CONSTRAINT "owner_answer_records_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE no action ON UPDATE no action,
	CONSTRAINT "owner_answer_records_interaction_id_issue_thread_interactions_id_fk" FOREIGN KEY ("interaction_id") REFERENCES "public"."issue_thread_interactions"("id") ON DELETE cascade ON UPDATE no action,
	CONSTRAINT "owner_answer_records_approval_id_approvals_id_fk" FOREIGN KEY ("approval_id") REFERENCES "public"."approvals"("id") ON DELETE cascade ON UPDATE no action
);
--> statement-breakpoint
ALTER TABLE "approvals" ADD COLUMN "decided_by_agent_id" uuid;--> statement-breakpoint
ALTER TABLE "approvals" ADD COLUMN "decided_by_run_id" uuid;--> statement-breakpoint
ALTER TABLE "approvals" ADD COLUMN "decided_for_user_id" text;--> statement-breakpoint
ALTER TABLE "approvals" ADD COLUMN "own_click_required" boolean DEFAULT false NOT NULL;--> statement-breakpoint
ALTER TABLE "issue_comments" ADD COLUMN IF NOT EXISTS "sender_credential" text;--> statement-breakpoint
ALTER TABLE "issue_thread_interactions" ADD COLUMN "resolved_for_user_id" text;--> statement-breakpoint
ALTER TABLE "issue_thread_interactions" ADD COLUMN "resolution_source" text;--> statement-breakpoint
ALTER TABLE "issue_thread_interactions" ADD COLUMN "own_click_required" boolean DEFAULT false NOT NULL;--> statement-breakpoint
ALTER TABLE "user_company_preferences" ADD COLUMN "primary_agent_answers_enabled" boolean DEFAULT false NOT NULL;--> statement-breakpoint
ALTER TABLE "approvals" ADD CONSTRAINT "approvals_decided_by_agent_id_agents_id_fk" FOREIGN KEY ("decided_by_agent_id") REFERENCES "public"."agents"("id") ON DELETE no action ON UPDATE no action NOT VALID;--> statement-breakpoint
ALTER TABLE "approvals" ADD CONSTRAINT "approvals_decided_by_run_id_heartbeat_runs_id_fk" FOREIGN KEY ("decided_by_run_id") REFERENCES "public"."heartbeat_runs"("id") ON DELETE set null ON UPDATE no action NOT VALID;--> statement-breakpoint
-- Counts the real changes of whose task it is: its user assignee, project, parent, channel or responsible person (a channel
-- decides who may read the task, and the responsible person counts only while they may). Written in the transaction of the
-- change, so a change that is rolled back counts nothing, and a task that moves away and back counts twice. No row means 0.
-- A row goes only together with its task: never delete one or set one back, or a record from before the change holds again.
CREATE OR REPLACE FUNCTION paperclip_issue_owner_change() RETURNS trigger
LANGUAGE plpgsql SET search_path = public, pg_temp AS $$
BEGIN
	INSERT INTO issue_owner_changes AS changes (issue_id, company_id, change_count) VALUES (NEW.id, NEW.company_id, 1)
	ON CONFLICT (issue_id) DO UPDATE SET change_count = changes.change_count + 1 WHERE changes.company_id = EXCLUDED.company_id;
	RETURN NULL;
END;
$$;--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_issue_owner_change ON issues;--> statement-breakpoint
CREATE TRIGGER paperclip_issue_owner_change AFTER UPDATE ON issues FOR EACH ROW
	WHEN (NEW.assignee_user_id IS DISTINCT FROM OLD.assignee_user_id
		OR NEW.project_id IS DISTINCT FROM OLD.project_id
		OR NEW.parent_id IS DISTINCT FROM OLD.parent_id
		OR NEW.channel_id IS DISTINCT FROM OLD.channel_id
		OR NEW.responsible_user_id IS DISTINCT FROM OLD.responsible_user_id)
	EXECUTE FUNCTION paperclip_issue_owner_change();
