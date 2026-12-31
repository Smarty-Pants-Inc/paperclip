-- paperclip:migration-compat online_compatible: additive tables and metadata-only triggers; no backfill, existing connections do not opt in.
SET LOCAL lock_timeout = '5s';
--> statement-breakpoint
CREATE TABLE "assignment_changes" (
	"id" bigint PRIMARY KEY GENERATED ALWAYS AS IDENTITY (sequence name "assignment_changes_id_seq" INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 CACHE 1),
	"company_id" uuid NOT NULL,
	"issue_id" uuid,
	"run_id" uuid,
	"agent_id" uuid,
	"approval_id" uuid
);
--> statement-breakpoint
CREATE TABLE "assignment_owner" (
	"name" text PRIMARY KEY NOT NULL,
	"holder" uuid NOT NULL,
	"generation" bigint NOT NULL,
	"expires_at" timestamp with time zone NOT NULL
);
--> statement-breakpoint
CREATE TABLE "assignment_recovery" (
	"issue_id" uuid PRIMARY KEY NOT NULL,
	"company_id" uuid NOT NULL,
	"agent_id" uuid NOT NULL,
	"state" text NOT NULL,
	"due_at" timestamp with time zone NOT NULL
);
--> statement-breakpoint
CREATE INDEX "assignment_recovery_due_idx" ON "assignment_recovery" USING btree ("due_at","issue_id");
--> statement-breakpoint
-- Keep the commit path append-only. In particular, a dependency writer must
-- never lock the issue at its other end or wait for a controller's lease.
CREATE FUNCTION paperclip_assignment_changed() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  r record;
  task uuid;
  ref text;
  prior uuid;
BEGIN
  IF TG_OP = 'DELETE' THEN r := OLD; ELSE r := NEW; END IF;
  CASE TG_TABLE_NAME
    WHEN 'companies' THEN
      INSERT INTO assignment_changes (company_id) VALUES (r.id);
    WHEN 'projects' THEN
      INSERT INTO assignment_changes (company_id) VALUES (r.company_id);
    WHEN 'agents' THEN
      INSERT INTO assignment_changes (company_id, agent_id) VALUES (r.company_id, r.id);
    WHEN 'approvals' THEN
      INSERT INTO assignment_changes (company_id, approval_id) VALUES (r.company_id, r.id);
    WHEN 'issues' THEN
      INSERT INTO assignment_changes (company_id, issue_id) VALUES (r.company_id, r.id);
      IF TG_OP <> 'INSERT' AND (TG_OP = 'DELETE' OR OLD.parent_id IS DISTINCT FROM NEW.parent_id)
        AND OLD.parent_id IS NOT NULL THEN
        INSERT INTO assignment_changes (company_id, issue_id) VALUES (OLD.company_id, OLD.parent_id);
      END IF;
    WHEN 'issue_relations' THEN
      IF r.type = 'blocks' THEN
        INSERT INTO assignment_changes (company_id, issue_id) VALUES (r.company_id, r.related_issue_id);
      END IF;
      IF TG_OP = 'UPDATE' AND OLD.type = 'blocks' THEN
        INSERT INTO assignment_changes (company_id, issue_id) VALUES (OLD.company_id, OLD.related_issue_id);
      END IF;
    WHEN 'heartbeat_runs', 'agent_wakeup_requests' THEN
      IF TG_TABLE_NAME = 'heartbeat_runs' THEN
        task := coalesce(r.issue_id, r.native_issue_id);
        ref := coalesce(r.context_snapshot->>'issueId', r.context_snapshot->>'taskId');
        prior := r.id;
      ELSE
        ref := r.payload->>'issueId';
        prior := r.run_id;
      END IF;
      IF task IS NULL AND ref ~* '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' THEN task := ref::uuid; END IF;
      IF task IS NOT NULL OR prior IS NOT NULL THEN
        INSERT INTO assignment_changes (company_id, issue_id, run_id) VALUES (r.company_id, task, prior);
      END IF;
    WHEN 'issue_recovery_actions' THEN
      INSERT INTO assignment_changes (company_id, issue_id) VALUES (r.company_id, r.source_issue_id);
    ELSE
      INSERT INTO assignment_changes (company_id, issue_id) VALUES (r.company_id, r.issue_id);
  END CASE;
  RETURN NULL;
END $$;
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER INSERT OR DELETE OR UPDATE ON issues
FOR EACH ROW WHEN (current_setting('paperclip.assignment_recovery', true) = 'on')
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER INSERT OR DELETE OR UPDATE ON issue_relations
FOR EACH ROW WHEN (current_setting('paperclip.assignment_recovery', true) = 'on')
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER INSERT OR DELETE OR UPDATE OF status, issue_id, native_issue_id, finished_at ON heartbeat_runs
FOR EACH ROW WHEN (current_setting('paperclip.assignment_recovery', true) = 'on')
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER INSERT OR DELETE OR UPDATE OF status, run_id, payload ON agent_wakeup_requests
FOR EACH ROW WHEN (current_setting('paperclip.assignment_recovery', true) = 'on')
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER INSERT OR DELETE OR UPDATE OF status ON issue_thread_interactions
FOR EACH ROW WHEN (current_setting('paperclip.assignment_recovery', true) = 'on')
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER INSERT OR DELETE OR UPDATE ON issue_approvals
FOR EACH ROW WHEN (current_setting('paperclip.assignment_recovery', true) = 'on')
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER INSERT OR DELETE OR UPDATE ON issue_recovery_actions
FOR EACH ROW WHEN (current_setting('paperclip.assignment_recovery', true) = 'on')
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER INSERT OR DELETE OR UPDATE ON issue_comments
FOR EACH ROW WHEN (current_setting('paperclip.assignment_recovery', true) = 'on')
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER UPDATE OF status, lifecycle_state, lifecycle_holds ON agents
FOR EACH ROW WHEN (current_setting('paperclip.assignment_recovery', true) = 'on')
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER UPDATE OF status ON approvals
FOR EACH ROW WHEN (current_setting('paperclip.assignment_recovery', true) = 'on')
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER UPDATE OF paused_at, status ON companies
FOR EACH ROW WHEN (current_setting('paperclip.assignment_recovery', true) = 'on')
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER UPDATE OF paused_at, status ON projects
FOR EACH ROW WHEN (current_setting('paperclip.assignment_recovery', true) = 'on')
EXECUTE FUNCTION paperclip_assignment_changed();