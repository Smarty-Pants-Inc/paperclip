-- paperclip:migration-compat online_compatible: one new sequence no earlier release reads, and AFTER ROW triggers on 14 existing tables that only send a notification with the sequence's next number; they change no row, and a WHEN clause keeps them from running for updates of other columns, so the previous release's writes pass through unchanged. lock_timeout bounds the wait for the CREATE TRIGGER table locks. Every statement is idempotent on replay.
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
CREATE SEQUENCE IF NOT EXISTS "public"."smart_rights_changes" INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 CACHE 1;--> statement-breakpoint
-- Whether somebody may still read or change an open Smart is asked again when one of the rows that the answer is read
-- from has changed. These triggers say so, whichever server or program made the change: PostgreSQL passes the message on
-- when the change is committed, and only to connections that listen. It names nobody and nothing. The number shows a
-- listener that one is missing. What can only let somebody in (a new grant, a new task, a longer sign-in) sends nothing.
CREATE OR REPLACE FUNCTION smart_rights_changed() RETURNS trigger
LANGUAGE plpgsql SET search_path = public, pg_temp AS $$
BEGIN
	PERFORM pg_notify('smart_rights', nextval('smart_rights_changes')::text);
	RETURN NULL;
END;
$$;--> statement-breakpoint
-- The person: their sign-in, whether they run the server, their part in a company.
CREATE OR REPLACE TRIGGER smart_rights_rows AFTER DELETE ON "session"
	FOR EACH ROW EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
CREATE OR REPLACE TRIGGER smart_rights_changed AFTER UPDATE ON "session"
	FOR EACH ROW WHEN (NEW.expires_at < OLD.expires_at OR (NEW.id, NEW.token, NEW.user_id) IS DISTINCT FROM (OLD.id, OLD.token, OLD.user_id))
	EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
CREATE OR REPLACE TRIGGER smart_rights_changed AFTER INSERT OR UPDATE OR DELETE ON "instance_user_roles"
	FOR EACH ROW EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
CREATE OR REPLACE TRIGGER smart_rights_rows AFTER INSERT OR DELETE ON "company_memberships"
	FOR EACH ROW EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
CREATE OR REPLACE TRIGGER smart_rights_changed AFTER UPDATE ON "company_memberships"
	FOR EACH ROW WHEN ((NEW.company_id, NEW.principal_type, NEW.principal_id, NEW.status, NEW.membership_role)
		IS DISTINCT FROM (OLD.company_id, OLD.principal_type, OLD.principal_id, OLD.status, OLD.membership_role))
	EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
-- Who has which primary agent: only they write in their conversation with it.
CREATE OR REPLACE TRIGGER smart_rights_rows AFTER INSERT OR DELETE ON "user_company_preferences"
	FOR EACH ROW EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
CREATE OR REPLACE TRIGGER smart_rights_changed AFTER UPDATE ON "user_company_preferences"
	FOR EACH ROW WHEN ((NEW.company_id, NEW.user_id, NEW.primary_agent_id) IS DISTINCT FROM (OLD.company_id, OLD.user_id, OLD.primary_agent_id))
	EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
-- The task, and what it inherits from the tasks above it, its project and its channel.
CREATE OR REPLACE TRIGGER smart_rights_rows AFTER DELETE ON "issues"
	FOR EACH ROW EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
CREATE OR REPLACE TRIGGER smart_rights_changed AFTER UPDATE ON "issues"
	FOR EACH ROW WHEN ((NEW.company_id, NEW.visibility, NEW.privacy_parent_issue_id, NEW.project_id, NEW.channel_id, NEW.responsible_user_id,
			NEW.created_by_user_id, NEW.assignee_user_id, NEW.origin_kind, NEW.origin_id, NEW.conversation_agent_id, NEW.conversation_user_id)
		IS DISTINCT FROM (OLD.company_id, OLD.visibility, OLD.privacy_parent_issue_id, OLD.project_id, OLD.channel_id, OLD.responsible_user_id,
			OLD.created_by_user_id, OLD.assignee_user_id, OLD.origin_kind, OLD.origin_id, OLD.conversation_agent_id, OLD.conversation_user_id))
	EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
CREATE OR REPLACE TRIGGER smart_rights_changed AFTER UPDATE OR DELETE ON "issue_access_grants"
	FOR EACH ROW EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
CREATE OR REPLACE TRIGGER smart_rights_rows AFTER DELETE ON "projects"
	FOR EACH ROW EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
CREATE OR REPLACE TRIGGER smart_rights_changed AFTER UPDATE ON "projects"
	FOR EACH ROW WHEN ((NEW.company_id, NEW.visibility) IS DISTINCT FROM (OLD.company_id, OLD.visibility))
	EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
CREATE OR REPLACE TRIGGER smart_rights_changed AFTER UPDATE OR DELETE ON "project_access_members"
	FOR EACH ROW EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
CREATE OR REPLACE TRIGGER smart_rights_rows AFTER DELETE ON "channels"
	FOR EACH ROW EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
CREATE OR REPLACE TRIGGER smart_rights_changed AFTER UPDATE ON "channels"
	FOR EACH ROW WHEN ((NEW.company_id, NEW.visibility, NEW.created_by_user_id) IS DISTINCT FROM (OLD.company_id, OLD.visibility, OLD.created_by_user_id))
	EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
CREATE OR REPLACE TRIGGER smart_rights_changed AFTER UPDATE OR DELETE ON "channel_access_members"
	FOR EACH ROW EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
-- The document: its lock, its place on a task, and that it is a Smart. Deleting it takes "smart_documents" along.
CREATE OR REPLACE TRIGGER smart_rights_changed AFTER UPDATE ON "documents"
	FOR EACH ROW WHEN (NEW.locked_at IS DISTINCT FROM OLD.locked_at)
	EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
CREATE OR REPLACE TRIGGER smart_rights_rows AFTER DELETE ON "issue_documents"
	FOR EACH ROW EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
CREATE OR REPLACE TRIGGER smart_rights_changed AFTER UPDATE ON "issue_documents"
	FOR EACH ROW WHEN ((NEW.issue_id, NEW.document_id) IS DISTINCT FROM (OLD.issue_id, OLD.document_id))
	EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
CREATE OR REPLACE TRIGGER smart_rights_rows AFTER DELETE ON "smart_documents"
	FOR EACH ROW EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
-- The switch.
CREATE OR REPLACE TRIGGER smart_rights_rows AFTER INSERT OR DELETE ON "instance_settings"
	FOR EACH ROW EXECUTE FUNCTION smart_rights_changed();--> statement-breakpoint
CREATE OR REPLACE TRIGGER smart_rights_changed AFTER UPDATE ON "instance_settings"
	FOR EACH ROW WHEN (NEW.experimental IS DISTINCT FROM OLD.experimental)
	EXECUTE FUNCTION smart_rights_changed();
