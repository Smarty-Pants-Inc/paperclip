-- paperclip:migration-compat online_compatible: two BEFORE ROW triggers on existing tables that write only columns no earlier release reads (issue_work_products.registration_provenance, chat_endpoint_resources.authority_revision), take only transaction-scoped shared advisory locks, and return at once for unrelated rows and updates; the previous release's writes pass through unchanged. lock_timeout bounds the brief CREATE TRIGGER table lock.
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
-- The predicate key of one pull-request registration. Shared by
-- the trigger (shared lock) and the owner lookup (exclusive try-lock).
CREATE OR REPLACE FUNCTION paperclip_work_product_registration_key(company uuid, url text)
RETURNS bigint
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT hashtextextended('wp-pr:' || company::text || ':' || url, 0) $$;--> statement-breakpoint
-- Every write that creates, moves or deletes a pull_request
-- registration, or changes its status or source trust (which decide whether it
-- is live), takes a SHARED lock on the old and new keys, in ascending key
-- order; shared locks never conflict, so opposing moves cannot deadlock.
-- Provenance is kept only on an insert whose fields match the row and an
-- issue-scope run of the same company, issue and agent. The server writes it
-- only for a signed run token; a direct database writer is trusted to the same
-- check. Any change to the row's identity clears it, and no update can set it.
CREATE OR REPLACE FUNCTION paperclip_fence_work_product_registration()
RETURNS trigger AS $$
DECLARE
	old_key bigint;
	new_key bigint;
	p jsonb;
BEGIN
	IF TG_OP = 'UPDATE' THEN
		IF NEW."type" IS NOT DISTINCT FROM OLD."type"
			AND NEW."company_id" IS NOT DISTINCT FROM OLD."company_id"
			AND NEW."url" IS NOT DISTINCT FROM OLD."url"
			AND NEW."issue_id" IS NOT DISTINCT FROM OLD."issue_id"
			AND NEW."created_by_run_id" IS NOT DISTINCT FROM OLD."created_by_run_id"
			AND NEW."provider" IS NOT DISTINCT FROM OLD."provider" THEN
			NEW."registration_provenance" := OLD."registration_provenance";
			IF NEW."status" IS NOT DISTINCT FROM OLD."status"
				AND NEW."source_trust" IS NOT DISTINCT FROM OLD."source_trust" THEN
				RETURN NEW;
			END IF;
		ELSE
			NEW."registration_provenance" := NULL;
		END IF;
	END IF;

	IF TG_OP = 'INSERT' AND NEW."registration_provenance" IS NOT NULL THEN
		p := NEW."registration_provenance";
		IF jsonb_typeof(p) = 'object'
			AND NEW."type" = 'pull_request'
			AND NEW."url" IS NOT NULL
			AND NEW."created_by_run_id" IS NOT NULL
			AND p->>'source' = 'agent_jwt'
			AND p->>'runId' = NEW."created_by_run_id"::text
			AND p->>'issueId' = NEW."issue_id"::text
			AND p->>'canonicalUrl' = NEW."url"
			AND EXISTS (
				SELECT 1 FROM "heartbeat_runs" r
				WHERE r."id" = NEW."created_by_run_id"
					AND r."company_id" = NEW."company_id"
					AND r."scope_kind" = 'issue'
					AND r."issue_id" = NEW."issue_id"
					AND r."agent_id"::text = p->>'agentId'
			) THEN
			NEW."registration_provenance" := jsonb_build_object(
				'source', 'agent_jwt',
				'runId', p->>'runId',
				'agentId', p->>'agentId',
				'issueId', p->>'issueId',
				'canonicalUrl', p->>'canonicalUrl');
		ELSE
			NEW."registration_provenance" := NULL;
		END IF;
	END IF;

	IF TG_OP <> 'INSERT' AND OLD."type" = 'pull_request' AND OLD."url" IS NOT NULL THEN
		old_key := paperclip_work_product_registration_key(OLD."company_id", OLD."url");
	END IF;
	IF TG_OP <> 'DELETE' AND NEW."type" = 'pull_request' AND NEW."url" IS NOT NULL THEN
		new_key := paperclip_work_product_registration_key(NEW."company_id", NEW."url");
	END IF;
	IF old_key IS NOT NULL AND new_key IS NOT NULL AND old_key <> new_key THEN
		PERFORM pg_advisory_xact_lock_shared(LEAST(old_key, new_key));
		PERFORM pg_advisory_xact_lock_shared(GREATEST(old_key, new_key));
	ELSIF COALESCE(old_key, new_key) IS NOT NULL THEN
		PERFORM pg_advisory_xact_lock_shared(COALESCE(old_key, new_key));
	END IF;

	IF TG_OP = 'DELETE' THEN
		RETURN OLD;
	END IF;
	RETURN NEW;
END;
$$ LANGUAGE plpgsql;--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_work_product_registration_trigger ON "issue_work_products";--> statement-breakpoint
CREATE TRIGGER paperclip_work_product_registration_trigger
BEFORE INSERT OR UPDATE OR DELETE ON "issue_work_products"
FOR EACH ROW EXECUTE FUNCTION paperclip_fence_work_product_registration();--> statement-breakpoint
-- A monotonic, server-only authority revision per resource. A no-op
-- write does not bump (bulk toggles rewrite unchanged rows); disable then
-- re-enable bumps twice. Any value a caller supplies is ignored, and every
-- resource starts at 0.
CREATE OR REPLACE FUNCTION paperclip_bump_chat_resource_authority_revision()
RETURNS trigger AS $$
BEGIN
	IF TG_OP = 'INSERT' THEN
		NEW."authority_revision" := 0;
		RETURN NEW;
	END IF;
	IF NEW."enabled" IS DISTINCT FROM OLD."enabled"
		OR NEW."availability" IS DISTINCT FROM OLD."availability"
		OR NEW."endpoint_id" IS DISTINCT FROM OLD."endpoint_id"
		OR NEW."company_id" IS DISTINCT FROM OLD."company_id"
		OR NEW."type" IS DISTINCT FROM OLD."type"
		OR NEW."provider_resource_id" IS DISTINCT FROM OLD."provider_resource_id"
		OR NEW."parent_provider_resource_id" IS DISTINCT FROM OLD."parent_provider_resource_id"
		OR (NEW."metadata"->>'providerRepositoryId') IS DISTINCT FROM (OLD."metadata"->>'providerRepositoryId') THEN
		NEW."authority_revision" := OLD."authority_revision" + 1;
	ELSE
		NEW."authority_revision" := OLD."authority_revision";
	END IF;
	RETURN NEW;
END;
$$ LANGUAGE plpgsql;--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_chat_resource_authority_revision_trigger ON "chat_endpoint_resources";--> statement-breakpoint
CREATE TRIGGER paperclip_chat_resource_authority_revision_trigger
BEFORE INSERT OR UPDATE OF "enabled", "availability", "endpoint_id", "company_id", "type", "provider_resource_id",
	"parent_provider_resource_id", "metadata", "authority_revision" ON "chat_endpoint_resources"
FOR EACH ROW EXECUTE FUNCTION paperclip_bump_chat_resource_authority_revision();
