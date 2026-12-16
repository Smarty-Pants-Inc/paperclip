-- paperclip:migration-compat online_compatible: one new table no earlier release reads, and AFTER ROW triggers on company_secrets and connection_grants that only insert into it for a user-scope secret or a user-kind grant and return at once for every other row; the previous release's writes pass through unchanged. lock_timeout bounds the brief CREATE TRIGGER table locks.
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
CREATE TABLE "personal_credential_holders" (
	"company_id" uuid NOT NULL,
	"user_id" text NOT NULL,
	"first_seen_at" timestamp with time zone DEFAULT now() NOT NULL,
	"last_removed_at" timestamp with time zone,
	CONSTRAINT "personal_credential_holders_pk" PRIMARY KEY("company_id","user_id")
);
--> statement-breakpoint
ALTER TABLE "personal_credential_holders" ADD CONSTRAINT "personal_credential_holders_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
-- Everyone who ever held a person-owned credential in a company: a user-scope secret or a user-kind connection grant.
-- Written in the writing transaction for every insert, ownership change and delete, cascades included, so a
-- credential removed later still names its holder. A row whose company is being deleted is skipped: the company and
-- this table's rows for it go together.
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
-- Everyone who holds one now (a soft-deleted secret and a revoked grant keep their rows). A credential already
-- physically deleted before this migration has no record; such history is never shared, because a conversation is
-- shared only on a record this release wrote.
INSERT INTO personal_credential_holders (company_id, user_id)
SELECT company_id, owner_user_id FROM company_secrets WHERE scope = 'user' AND owner_user_id IS NOT NULL AND owner_user_id <> ''
UNION
SELECT company_id, subject_user_id FROM connection_grants WHERE kind = 'user' AND subject_user_id IS NOT NULL AND subject_user_id <> ''
ON CONFLICT (company_id, user_id) DO NOTHING;
