-- paperclip:migration-compat online_compatible: nullable columns, columns with a constant default, foreign keys added NOT VALID, and one BEFORE UPDATE trigger on issues that only sets a new counter column when the user assignee, project, parent, channel or responsible person really changes; the previous release's writes pass through unchanged. lock_timeout bounds the wait for the table locks. Nothing is backfilled: a card, an approval or a message from before this migration has no record and stays the person's own.
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
ALTER TABLE "approvals" ADD COLUMN "decided_by_agent_id" uuid;--> statement-breakpoint
ALTER TABLE "approvals" ADD COLUMN "decided_by_run_id" uuid;--> statement-breakpoint
ALTER TABLE "approvals" ADD COLUMN "decided_for_user_id" text;--> statement-breakpoint
ALTER TABLE "approvals" ADD COLUMN "own_click_required" boolean DEFAULT false NOT NULL;--> statement-breakpoint
ALTER TABLE "approvals" ADD COLUMN "recorded_for_user_id" text;--> statement-breakpoint
ALTER TABLE "approvals" ADD COLUMN "recorded_task_state" text;--> statement-breakpoint
ALTER TABLE "issue_comments" ADD COLUMN IF NOT EXISTS "sender_credential" text;--> statement-breakpoint
ALTER TABLE "issue_thread_interactions" ADD COLUMN "resolved_for_user_id" text;--> statement-breakpoint
ALTER TABLE "issue_thread_interactions" ADD COLUMN "resolution_source" text;--> statement-breakpoint
ALTER TABLE "issue_thread_interactions" ADD COLUMN "own_click_required" boolean DEFAULT false NOT NULL;--> statement-breakpoint
ALTER TABLE "issue_thread_interactions" ADD COLUMN "recorded_for_user_id" text;--> statement-breakpoint
ALTER TABLE "issue_thread_interactions" ADD COLUMN "recorded_task_state" text;--> statement-breakpoint
ALTER TABLE "issues" ADD COLUMN "owner_change_count" integer DEFAULT 0 NOT NULL;--> statement-breakpoint
ALTER TABLE "user_company_preferences" ADD COLUMN "primary_agent_answers_enabled" boolean DEFAULT false NOT NULL;--> statement-breakpoint
ALTER TABLE "approvals" ADD CONSTRAINT "approvals_decided_by_agent_id_agents_id_fk" FOREIGN KEY ("decided_by_agent_id") REFERENCES "public"."agents"("id") ON DELETE no action ON UPDATE no action NOT VALID;--> statement-breakpoint
ALTER TABLE "approvals" ADD CONSTRAINT "approvals_decided_by_run_id_heartbeat_runs_id_fk" FOREIGN KEY ("decided_by_run_id") REFERENCES "public"."heartbeat_runs"("id") ON DELETE set null ON UPDATE no action NOT VALID;--> statement-breakpoint
-- Counts the real changes of whose task it is: its user assignee, project, parent, channel or responsible person (a channel
-- decides who may read the task, and the responsible person counts only while they may). Raised in the row update itself, so
-- a task change locks and writes no card or approval. Nothing else can set the count: a write that names it keeps the old one.
CREATE OR REPLACE FUNCTION paperclip_issue_owner_change() RETURNS trigger
LANGUAGE plpgsql SET search_path = public, pg_temp AS $$
BEGIN
	NEW.owner_change_count := OLD.owner_change_count;
	IF NEW.assignee_user_id IS DISTINCT FROM OLD.assignee_user_id
		OR NEW.project_id IS DISTINCT FROM OLD.project_id
		OR NEW.parent_id IS DISTINCT FROM OLD.parent_id
		OR NEW.channel_id IS DISTINCT FROM OLD.channel_id
		OR NEW.responsible_user_id IS DISTINCT FROM OLD.responsible_user_id THEN
		NEW.owner_change_count := OLD.owner_change_count + 1;
	END IF;
	RETURN NEW;
END;
$$;--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_issue_owner_change ON issues;--> statement-breakpoint
CREATE TRIGGER paperclip_issue_owner_change BEFORE UPDATE OF assignee_user_id, project_id, parent_id, channel_id, responsible_user_id, owner_change_count
	ON issues FOR EACH ROW EXECUTE FUNCTION paperclip_issue_owner_change();
