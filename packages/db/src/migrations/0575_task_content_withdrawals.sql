-- paperclip:migration-compat online_compatible: one new table no earlier release reads, and AFTER ROW triggers on issue_comments, issue_attachments, issues, issue_documents, documents and document_revisions that only upsert one row of it for a withdrawal (a deleted comment, a person's edited comment, a removed file, a changed description, a document removed from a task, a document's text changed without a new revision, a revision deleted or its text changed) and return at once for every other row; the previous release's writes pass through unchanged. lock_timeout bounds the wait for the CREATE TRIGGER table locks. Every statement is idempotent on replay.
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
CREATE TABLE IF NOT EXISTS "task_content_withdrawals" (
	"company_id" uuid NOT NULL,
	"issue_id" uuid NOT NULL,
	"last_withdrawn_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "task_content_withdrawals_pk" PRIMARY KEY("company_id","issue_id"),
	CONSTRAINT "task_content_withdrawals_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action
);
--> statement-breakpoint
-- When a task's content was last withdrawn, written in the withdrawing transaction, cascades included, at the time the
-- row changed (clock_timestamp, not the transaction's start). A conversation that began before it may hold what was
-- withdrawn, so it never continues for another person. An edit of an agent's or the system's comment is not a
-- withdrawal; its deletion is. A document edit that adds a revision keeps the earlier text, so only a text change
-- without one counts, and any change to a kept revision's text (a data deletion blanks earlier revisions in place).
-- A task being deleted is skipped: nothing continues on a deleted task.
CREATE OR REPLACE FUNCTION paperclip_task_content_withdrawn() RETURNS trigger
LANGUAGE plpgsql SET search_path = public, pg_temp AS $$
DECLARE
	company uuid;
	task uuid;
	document uuid;
BEGIN
	IF TG_TABLE_NAME = 'issue_comments' THEN
		IF TG_OP = 'DELETE' OR (OLD.deleted_at IS NULL AND NEW.deleted_at IS NOT NULL)
			OR (OLD.body IS DISTINCT FROM NEW.body AND OLD.author_user_id IS NOT NULL) THEN
			company := OLD.company_id; task := OLD.issue_id;
		END IF;
	ELSIF TG_TABLE_NAME = 'issue_attachments' THEN
		IF TG_OP = 'DELETE' OR OLD.asset_id IS DISTINCT FROM NEW.asset_id THEN company := OLD.company_id; task := OLD.issue_id; END IF;
	ELSIF TG_TABLE_NAME = 'issues' THEN
		IF OLD.description IS DISTINCT FROM NEW.description THEN company := OLD.company_id; task := OLD.id; END IF;
	ELSIF TG_TABLE_NAME = 'issue_documents' THEN
		IF TG_OP = 'DELETE' OR OLD.document_id IS DISTINCT FROM NEW.document_id OR OLD.issue_id IS DISTINCT FROM NEW.issue_id THEN
			company := OLD.company_id; task := OLD.issue_id;
		END IF;
	ELSIF TG_TABLE_NAME = 'documents' THEN
		IF OLD.latest_body IS DISTINCT FROM NEW.latest_body AND OLD.latest_revision_id IS NOT DISTINCT FROM NEW.latest_revision_id THEN
			company := OLD.company_id; document := OLD.id;
		END IF;
	ELSIF TG_TABLE_NAME = 'document_revisions' THEN
		IF TG_OP = 'DELETE' OR OLD.body IS DISTINCT FROM NEW.body THEN company := OLD.company_id; document := OLD.document_id; END IF;
	END IF;
	IF task IS NOT NULL THEN
		INSERT INTO task_content_withdrawals AS withdrawn (company_id, issue_id, last_withdrawn_at)
		SELECT company, task, clock_timestamp() WHERE EXISTS (SELECT 1 FROM issues WHERE id = task AND company_id = company)
		ON CONFLICT (company_id, issue_id) DO UPDATE SET last_withdrawn_at = GREATEST(withdrawn.last_withdrawn_at, EXCLUDED.last_withdrawn_at);
	ELSIF document IS NOT NULL THEN
		INSERT INTO task_content_withdrawals AS withdrawn (company_id, issue_id, last_withdrawn_at)
		SELECT DISTINCT link.company_id, link.issue_id, clock_timestamp() FROM issue_documents link
			JOIN issues ON issues.id = link.issue_id AND issues.company_id = link.company_id
			WHERE link.document_id = document AND link.company_id = company
		ON CONFLICT (company_id, issue_id) DO UPDATE SET last_withdrawn_at = GREATEST(withdrawn.last_withdrawn_at, EXCLUDED.last_withdrawn_at);
	END IF;
	IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
	RETURN NEW;
END;
$$;--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_task_content_withdrawn ON issue_comments;--> statement-breakpoint
CREATE TRIGGER paperclip_task_content_withdrawn AFTER DELETE OR UPDATE OF body, deleted_at ON issue_comments
	FOR EACH ROW EXECUTE FUNCTION paperclip_task_content_withdrawn();--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_task_content_withdrawn ON issue_attachments;--> statement-breakpoint
CREATE TRIGGER paperclip_task_content_withdrawn AFTER DELETE OR UPDATE OF asset_id ON issue_attachments
	FOR EACH ROW EXECUTE FUNCTION paperclip_task_content_withdrawn();--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_task_content_withdrawn ON issues;--> statement-breakpoint
CREATE TRIGGER paperclip_task_content_withdrawn AFTER UPDATE OF description ON issues
	FOR EACH ROW EXECUTE FUNCTION paperclip_task_content_withdrawn();--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_task_content_withdrawn ON issue_documents;--> statement-breakpoint
CREATE TRIGGER paperclip_task_content_withdrawn AFTER DELETE OR UPDATE OF document_id, issue_id ON issue_documents
	FOR EACH ROW EXECUTE FUNCTION paperclip_task_content_withdrawn();--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_task_content_withdrawn ON documents;--> statement-breakpoint
CREATE TRIGGER paperclip_task_content_withdrawn AFTER UPDATE OF latest_body ON documents
	FOR EACH ROW EXECUTE FUNCTION paperclip_task_content_withdrawn();--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_task_content_withdrawn ON document_revisions;--> statement-breakpoint
CREATE TRIGGER paperclip_task_content_withdrawn AFTER DELETE OR UPDATE OF body ON document_revisions
	FOR EACH ROW EXECUTE FUNCTION paperclip_task_content_withdrawn();
