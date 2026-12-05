export const CLEANUP_VERIFICATION_KEY = "paperclipCleanupVerification";
export const CLEANUP_VERIFICATION_SCHEMA = "paperclip.cleanup-verification.v1";
export const CLEANUP_ROW_STAMP_FORMAT = 'YYYY-MM-DD"T"HH24:MI:SS.US';

/** Provider-supplied metadata cannot create host verification evidence. */
export function withoutCleanupVerification(metadata: Record<string, unknown> | null | undefined) {
  if (!metadata || typeof metadata !== "object" || Array.isArray(metadata)) return null;
  const { [CLEANUP_VERIFICATION_KEY]: _ignored, ...rest } = metadata;
  return rest;
}

/**
 * Cleanup bookkeeping the host writes on ONE lease row: the stop-only intent,
 * the workspace export resume, and the in-flight cleanup claim with its owner.
 * Each names the row and run it was written for.
 */
export const LEASE_CLEANUP_CLAIM_KEYS = [
  "sandboxStopAndRetain", "nativeWorkspaceExportResume", "pendingCleanupInFlight", "pendingCleanupAttemptId",
  "pendingCleanupController", "pendingCleanupLeaseExpiresAtMs", "pendingCleanupRetryAfterMs",
  "pendingCleanupRetryAttempts", "pendingCleanupRetryCapWarned",
] as const;

/**
 * A stop is dispatched with the claimed row as lease metadata, and a provider
 * may hand that metadata back when the sandbox is resumed. A lease that becomes
 * active starts with no cleanup claim: an inherited one belongs to the earlier
 * row, and no release of the new row can ever take or settle it.
 */
export function withoutCleanupClaim<T extends Record<string, unknown> | null>(metadata: T): T {
  if (!metadata || !LEASE_CLEANUP_CLAIM_KEYS.some(key => Object.hasOwn(metadata, key))) return metadata;
  const rest: Record<string, unknown> = { ...metadata };
  for (const key of LEASE_CLEANUP_CLAIM_KEYS) delete rest[key];
  return rest as T;
}

export function cleanupRowStamp(alias: string): string {
  return `to_char(${alias}.updated_at AT TIME ZONE 'UTC', '${CLEANUP_ROW_STAMP_FORMAT}')`;
}

/** Fixed aliases only; never interpolate request input into these predicates. */
export function verifiedResourceCleanup(alias: string, kind: "lease" | "image_setup"): string {
  const proof = `${alias}.metadata->'${CLEANUP_VERIFICATION_KEY}'`;
  const company = kind === "lease" ? `${alias}.company_id::text`
    : `COALESCE(NULLIF(btrim(${alias}.metadata->>'setupRpcCompanyId'), ''), 'instance')`;
  return `jsonb_typeof(${proof}) = 'object'
    AND ${proof}->>'schema' = '${CLEANUP_VERIFICATION_SCHEMA}' AND ${proof}->>'kind' = '${kind}'
    AND ${proof}->>'resourceId' = ${alias}.id::text AND ${proof}->>'companyId' = ${company}
    AND ${proof}->>'environmentId' = ${alias}.environment_id::text
    AND ${proof}->>'provider' = ${alias}.provider
    AND ${proof}->>'providerLeaseId' = ${alias}.provider_lease_id
    AND ${alias}.provider_lease_id IS NOT NULL AND ${alias}.provider_lease_id <> ''
    AND ${proof}->>'state' = 'destroyed'
    AND ${proof}->>'rowUpdatedAt' = ${cleanupRowStamp(alias)}
    ${kind === "lease" ? `AND ${proof} ? 'heartbeatRunId'
      AND ${proof}->'heartbeatRunId' = COALESCE(to_jsonb(${alias}.heartbeat_run_id::text), 'null'::jsonb)` : ""}`;
}
