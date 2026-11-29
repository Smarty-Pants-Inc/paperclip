-- paperclip:migration-compat online_compatible: immutable identity projection and concurrent indexes only; no row rewrite or long write lock, existing releases remain compatible.
-- Compact server-owned identities only. Mirrors addSessionLineage, including
-- identity.sessionId, nested arrays, and ignoring scalar array members.
CREATE OR REPLACE FUNCTION public.heartbeat_run_session_lineage(profile jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE STRICT AS $$
  WITH RECURSIVE nodes(value, parent, grandparent, object_field) AS (
    SELECT profile, ''::text, ''::text, false
    UNION ALL
    SELECT child.value, child.parent, child.grandparent, child.object_field
    FROM nodes
    CROSS JOIN LATERAL (
      SELECT entry.value, entry.key AS parent, nodes.parent AS grandparent, true AS object_field
      FROM jsonb_each(CASE WHEN jsonb_typeof(nodes.value) = 'object' THEN nodes.value ELSE '{}'::jsonb END) entry
      UNION ALL
      SELECT item.value, nodes.parent, nodes.grandparent, false
      FROM jsonb_array_elements(CASE WHEN jsonb_typeof(nodes.value) = 'array' THEN nodes.value ELSE '[]'::jsonb END) item
    ) child
  )
  SELECT jsonb_build_object(
    'normalized', coalesce(jsonb_agg(DISTINCT value) FILTER (WHERE parent = 'normalizedSessionId' OR (parent = 'sessionId' AND grandparent = 'identity')), '[]'::jsonb),
    'provider', coalesce(jsonb_agg(DISTINCT value) FILTER (WHERE parent IN ('providerSessionId', 'providerBackendSessionId', 'backendSessionId') OR (parent = 'sessionId' AND grandparent <> 'identity')), '[]'::jsonb),
    'runs', coalesce(jsonb_agg(DISTINCT value) FILTER (WHERE parent = 'runId'), '[]'::jsonb)
  )
  FROM nodes WHERE object_field AND jsonb_typeof(value) = 'string' AND value <> '""'::jsonb
$$;
--> statement-breakpoint
CREATE INDEX CONCURRENTLY IF NOT EXISTS "heartbeat_runs_session_lineage_idx" ON "heartbeat_runs" USING gin (public.heartbeat_run_session_lineage("runner_profile_json") jsonb_path_ops);--> statement-breakpoint
CREATE INDEX CONCURRENTLY IF NOT EXISTS "heartbeat_runs_company_session_before_idx" ON "heartbeat_runs" USING btree ("company_id","session_id_before");--> statement-breakpoint
CREATE INDEX CONCURRENTLY IF NOT EXISTS "heartbeat_runs_company_session_after_idx" ON "heartbeat_runs" USING btree ("company_id","session_id_after");--> statement-breakpoint
CREATE INDEX CONCURRENTLY IF NOT EXISTS "native_harness_backups_company_run_idx" ON "native_harness_backups" USING btree ("company_id","run_id");