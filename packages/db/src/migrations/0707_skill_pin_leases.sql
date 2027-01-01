CREATE INDEX CONCURRENTLY IF NOT EXISTS "environment_leases_skill_pins_idx" ON "environment_leases" USING btree ("company_id","heartbeat_run_id") WHERE "environment_leases"."status" = 'pending_cleanup' or "environment_leases"."cleanup_status" = 'failed'
        or "environment_leases"."metadata" ? 'nativeWorkspaceExportResume'
        or ("environment_leases"."released_at" is null and not coalesce("environment_leases"."status" = 'retained'
          and "environment_leases"."lease_policy" = 'reuse_by_environment' and "environment_leases"."cleanup_status" = 'success', false));