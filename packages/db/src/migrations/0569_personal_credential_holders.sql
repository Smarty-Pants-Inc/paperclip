-- paperclip:migration-compat online_compatible: one new table no earlier release reads, and AFTER ROW triggers on company_secrets, connection_grants and connection_grant_members that only insert into it for a user-scope secret, a user-kind grant or a person in a grant's audience and return at once for every other row; the previous release's writes pass through unchanged. lock_timeout bounds the wait for the CREATE TRIGGER table locks, which are then held through the backfill. Two more new tables, person_scoped_reads and person_read_tracked_runs, are written only by this release (the Runner's reads, its run preparation and its first claim of a run). Every statement is idempotent on replay.
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
CREATE TABLE IF NOT EXISTS "personal_credential_holders" (
	"company_id" uuid NOT NULL,
	"user_id" text NOT NULL,
	"first_seen_at" timestamp with time zone DEFAULT now() NOT NULL,
	"last_removed_at" timestamp with time zone,
	CONSTRAINT "personal_credential_holders_pk" PRIMARY KEY("company_id","user_id"),
	CONSTRAINT "personal_credential_holders_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action
);
--> statement-breakpoint
-- Everyone who ever held a person-owned credential in a company: a user-scope secret, a user-kind connection grant, or
-- a place in the audience of an organization grant limited to named people (as private as a personal grant). Written
-- in the writing transaction for every insert, ownership change and delete, cascades included, so a
-- credential removed later still names its holder; a removal sets last_removed_at. A row whose company is being deleted
-- is skipped: the company and this table's rows for it go together (ON DELETE cascade).
CREATE OR REPLACE FUNCTION paperclip_personal_credential_holder() RETURNS trigger
LANGUAGE plpgsql SET search_path = public, pg_temp AS $$
DECLARE
	company uuid;
	holder text;
	personal boolean;
	removed boolean := TG_OP = 'DELETE';
BEGIN
	IF TG_TABLE_NAME = 'company_secrets' THEN
		IF removed THEN company := OLD.company_id; holder := OLD.owner_user_id; personal := OLD.scope = 'user';
		ELSE company := NEW.company_id; holder := NEW.owner_user_id; personal := NEW.scope = 'user'; END IF;
	ELSIF TG_TABLE_NAME = 'connection_grant_members' THEN
		IF removed THEN company := OLD.company_id; holder := OLD.subject_id; personal := OLD.subject_type = 'user';
		ELSE company := NEW.company_id; holder := NEW.subject_id; personal := NEW.subject_type = 'user'; END IF;
	ELSE
		IF removed THEN company := OLD.company_id; holder := OLD.subject_user_id; personal := OLD.kind = 'user';
		ELSE company := NEW.company_id; holder := NEW.subject_user_id; personal := NEW.kind = 'user'; END IF;
	END IF;
	IF personal AND holder IS NOT NULL AND holder <> '' THEN
		INSERT INTO personal_credential_holders (company_id, user_id, last_removed_at)
		SELECT company, holder, CASE WHEN removed THEN now() END
		WHERE EXISTS (SELECT 1 FROM companies WHERE id = company)
		ON CONFLICT (company_id, user_id) DO UPDATE
			SET last_removed_at = COALESCE(EXCLUDED.last_removed_at, personal_credential_holders.last_removed_at);
	END IF;
	IF removed THEN RETURN OLD; END IF;
	RETURN NEW;
END;
$$;--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_personal_credential_holder ON company_secrets;--> statement-breakpoint
CREATE TRIGGER paperclip_personal_credential_holder AFTER INSERT OR DELETE OR UPDATE OF scope, owner_user_id ON company_secrets
	FOR EACH ROW EXECUTE FUNCTION paperclip_personal_credential_holder();--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_personal_credential_holder ON connection_grants;--> statement-breakpoint
CREATE TRIGGER paperclip_personal_credential_holder AFTER INSERT OR DELETE OR UPDATE OF kind, subject_user_id ON connection_grants
	FOR EACH ROW EXECUTE FUNCTION paperclip_personal_credential_holder();--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_personal_credential_holder ON connection_grant_members;--> statement-breakpoint
CREATE TRIGGER paperclip_personal_credential_holder AFTER INSERT OR DELETE OR UPDATE OF subject_type, subject_id ON connection_grant_members
	FOR EACH ROW EXECUTE FUNCTION paperclip_personal_credential_holder();--> statement-breakpoint
-- Everyone who holds one now (a soft-deleted secret and a revoked grant keep their rows), and everyone an audience
-- replacement ever named (its audit event lists the new audience; the old rows were deleted). A credential already
-- physically deleted before this migration with no such event has no record; such history is never shared, because a
-- conversation is shared only on a record this release wrote.
INSERT INTO personal_credential_holders (company_id, user_id)
SELECT company_id, owner_user_id FROM company_secrets WHERE scope = 'user' AND owner_user_id IS NOT NULL AND owner_user_id <> ''
UNION
SELECT company_id, subject_user_id FROM connection_grants WHERE kind = 'user' AND subject_user_id IS NOT NULL AND subject_user_id <> ''
UNION
SELECT company_id, subject_id FROM connection_grant_members WHERE subject_type = 'user' AND subject_id <> ''
UNION
SELECT event.company_id, member.user_id FROM tool_access_audit_events event
	CROSS JOIN LATERAL jsonb_array_elements_text(CASE WHEN jsonb_typeof(event.details->'memberUserIds') = 'array'
		THEN event.details->'memberUserIds' ELSE '[]'::jsonb END) AS member(user_id)
	WHERE event.action = 'connection_grant.audience_replaced' AND member.user_id <> ''
ON CONFLICT (company_id, user_id) DO NOTHING;
--> statement-breakpoint
-- The runs that read through their responsible person's own permissions (a task search, a task or document read, an
-- API read, a skill or a connected tool, or context prepared as that person): their conversation may hold what only
-- that person may see, so it never continues for another person. One row per run, written once, before the read; it
-- goes only with its company.
CREATE TABLE IF NOT EXISTS "person_scoped_reads" (
	"company_id" uuid NOT NULL,
	"run_id" uuid NOT NULL,
	"first_source" text NOT NULL,
	"first_read_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "person_scoped_reads_pk" PRIMARY KEY("company_id","run_id"),
	CONSTRAINT "person_scoped_reads_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action
);
--> statement-breakpoint
-- The runs whose reads were counted from their first claim: written by this release when it claims a run that never
-- started before. A run claimed by an earlier build, or started before the upgrade, has no row, so a conversation it
-- wrote never continues for another person. It goes only with its company.
CREATE TABLE IF NOT EXISTS "person_read_tracked_runs" (
	"company_id" uuid NOT NULL,
	"run_id" uuid NOT NULL,
	"tracking_version" integer NOT NULL,
	"claimed_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "person_read_tracked_runs_pk" PRIMARY KEY("company_id","run_id"),
	CONSTRAINT "person_read_tracked_runs_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action
);
