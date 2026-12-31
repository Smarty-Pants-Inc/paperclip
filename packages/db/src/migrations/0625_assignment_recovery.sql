-- paperclip:migration-compat online_compatible: additive tables, no backfill; metadata-only triggers inert on old connections. Bound lock waits on busy writers.
SET LOCAL lock_timeout = '1s';
--> statement-breakpoint
CREATE TABLE "assignment_changes" (
	"company_id" uuid NOT NULL,
	"slot" integer NOT NULL,
	"hints" jsonb NOT NULL,
	"queued_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "assignment_changes_company_id_slot_pk" PRIMARY KEY("company_id","slot")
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
	"company_id" uuid NOT NULL,
	"issue_id" uuid NOT NULL,
	"agent_id" uuid NOT NULL,
	"state" text NOT NULL,
	"due_at" timestamp with time zone NOT NULL,
	CONSTRAINT "assignment_recovery_company_id_issue_id_pk" PRIMARY KEY("company_id","issue_id")
);
--> statement-breakpoint
CREATE INDEX "assignment_changes_oldest_idx" ON "assignment_changes" USING btree ("company_id","queued_at","slot");--> statement-breakpoint
CREATE INDEX "assignment_recovery_due_idx" ON "assignment_recovery" USING btree ("company_id","due_at","issue_id");
--> statement-breakpoint
-- A single transaction takes one slot per affected company. It never
-- locks the other end of a dependency. Retain at most 32 identifier hints
-- per slot. Overflow becomes a full refresh of this company's selection.
CREATE FUNCTION paperclip_assignment_changed() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  r record;
  tenant uuid;
  task uuid;
  prior uuid;
  agent uuid;
  approval uuid;
  run_ref uuid;
  ref text;
  batch jsonb;
BEGIN
  IF TG_OP = 'DELETE' THEN r := OLD; ELSE r := NEW; END IF;
  IF TG_TABLE_NAME = 'companies' THEN tenant := r.id; ELSE tenant := r.company_id; END IF;
  IF NOT EXISTS (SELECT FROM agents a WHERE a.company_id = tenant
    AND a.id = ANY(string_to_array(current_setting('paperclip.assignment_recovery'), ',')::uuid[])) THEN
    RETURN NULL;
  END IF;
  CASE TG_TABLE_NAME
    WHEN 'companies', 'projects' THEN NULL;
    WHEN 'agents' THEN agent := r.id;
    WHEN 'approvals' THEN approval := r.id;
    WHEN 'issues' THEN
      task := r.id;
      IF TG_OP = 'DELETE' OR (TG_OP = 'UPDATE' AND OLD.parent_id IS DISTINCT FROM NEW.parent_id) THEN
        prior := OLD.parent_id;
      END IF;
    WHEN 'issue_relations' THEN
      IF r.type = 'blocks' THEN task := r.related_issue_id; END IF;
      IF TG_OP = 'UPDATE' AND OLD.type = 'blocks' THEN prior := OLD.related_issue_id; END IF;
      IF task IS NULL AND prior IS NULL THEN RETURN NULL; END IF;
    WHEN 'heartbeat_runs', 'agent_wakeup_requests' THEN
      IF TG_TABLE_NAME = 'heartbeat_runs' THEN
        task := coalesce(r.issue_id, r.native_issue_id);
        ref := coalesce(r.context_snapshot->>'issueId', r.context_snapshot->>'taskId');
        run_ref := r.id;
      ELSE
        ref := r.payload->>'issueId';
        run_ref := r.run_id;
      END IF;
      IF task IS NULL AND ref ~* '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' THEN task := ref::uuid; END IF;
      IF task IS NULL AND run_ref IS NULL THEN RETURN NULL; END IF;
    WHEN 'issue_recovery_actions' THEN task := r.source_issue_id;
    ELSE task := r.issue_id;
  END CASE;
  task := coalesce(task, prior);
  batch := jsonb_build_array(jsonb_strip_nulls(jsonb_build_object(
    'issue_id', task, 'run_id', run_ref, 'agent_id', agent, 'approval_id', approval)));
  IF prior IS NOT NULL AND prior <> task THEN
    batch := batch || jsonb_build_object('issue_id', prior);
  END IF;
  INSERT INTO assignment_changes AS b (company_id, slot, hints)
    VALUES (tenant, (pg_current_xact_id()::text::bigint % 4096)::int, batch)
    ON CONFLICT (company_id, slot) DO UPDATE SET hints = CASE
      WHEN b.hints = '[{}]'::jsonb OR excluded.hints = '[{}]'::jsonb
        OR jsonb_array_length(b.hints) + jsonb_array_length(excluded.hints) > 32 THEN '[{}]'::jsonb
      ELSE b.hints || excluded.hints END;
  -- One payload, coalesced by PostgreSQL at commit. It is not authority.
  PERFORM pg_notify('paperclip_work_v1', '{"version":1,"origin":"assignment-change","topic":"assignment-owner"}');
  RETURN NULL;
END $$;
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER INSERT OR DELETE OR UPDATE ON issues
FOR EACH ROW WHEN (nullif(current_setting('paperclip.assignment_recovery', true), '') IS NOT NULL)
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER INSERT OR DELETE OR UPDATE ON issue_relations
FOR EACH ROW WHEN (nullif(current_setting('paperclip.assignment_recovery', true), '') IS NOT NULL)
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER INSERT OR DELETE OR UPDATE OF status, issue_id, native_issue_id, finished_at ON heartbeat_runs
FOR EACH ROW WHEN (nullif(current_setting('paperclip.assignment_recovery', true), '') IS NOT NULL)
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER INSERT OR DELETE OR UPDATE OF status, run_id, payload ON agent_wakeup_requests
FOR EACH ROW WHEN (nullif(current_setting('paperclip.assignment_recovery', true), '') IS NOT NULL)
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER INSERT OR DELETE OR UPDATE OF status ON issue_thread_interactions
FOR EACH ROW WHEN (nullif(current_setting('paperclip.assignment_recovery', true), '') IS NOT NULL)
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER INSERT OR DELETE OR UPDATE ON issue_approvals
FOR EACH ROW WHEN (nullif(current_setting('paperclip.assignment_recovery', true), '') IS NOT NULL)
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER INSERT OR DELETE OR UPDATE ON issue_recovery_actions
FOR EACH ROW WHEN (nullif(current_setting('paperclip.assignment_recovery', true), '') IS NOT NULL)
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER INSERT OR DELETE OR UPDATE ON issue_comments
FOR EACH ROW WHEN (nullif(current_setting('paperclip.assignment_recovery', true), '') IS NOT NULL)
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER UPDATE OF status, lifecycle_state, lifecycle_holds ON agents
FOR EACH ROW WHEN (nullif(current_setting('paperclip.assignment_recovery', true), '') IS NOT NULL)
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER UPDATE OF status ON approvals
FOR EACH ROW WHEN (nullif(current_setting('paperclip.assignment_recovery', true), '') IS NOT NULL)
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER UPDATE OF paused_at, status ON companies
FOR EACH ROW WHEN (nullif(current_setting('paperclip.assignment_recovery', true), '') IS NOT NULL)
EXECUTE FUNCTION paperclip_assignment_changed();
--> statement-breakpoint
CREATE TRIGGER assignment_change AFTER UPDATE OF paused_at, status ON projects
FOR EACH ROW WHEN (nullif(current_setting('paperclip.assignment_recovery', true), '') IS NOT NULL)
EXECUTE FUNCTION paperclip_assignment_changed();
