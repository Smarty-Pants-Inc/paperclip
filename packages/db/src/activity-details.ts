import { customType } from "drizzle-orm/pg-core";

// The plain SHA-256 of a secret that an agent proposed. The history held it until new entries left it out; a short secret
// can be guessed from it. Saved entries stay as they are, so it is left out here, on the way out of the database.
const PROPOSED_SECRET_HASH = "valueFingerprintSha256";

/** Entry details without that hash, for a read with SQL of its own: the driver has parsed those already. */
export function withoutProposedSecretHash(details: unknown): Record<string, unknown> {
  if (details === null || typeof details !== "object" || !Object.hasOwn(details, PROPOSED_SECRET_HASH)) return details as Record<string, unknown>;
  const { [PROPOSED_SECRET_HASH]: _hash, ...shown } = details as Record<string, unknown>;
  return shown;
}

function readActivityDetails(value: unknown): Record<string, unknown> {
  let details = value;
  if (typeof value === "string") {
    // As Drizzle's own JSONB column: text that is not JSON is returned as it is, so one odd entry never fails a whole read.
    try { details = JSON.parse(value); } catch { /* as it is */ }
  }
  return withoutProposedSecretHash(details);
}

// The SQL type stays JSONB; existing rows and SQL queries are unchanged. Raw SQL that selects details goes past this: if it
// can hand out an entry about a proposal, it reads them with activityLog.details.mapFromDriverValue, or withoutProposedSecretHash.
export const activityDetails = customType<{
  data: Record<string, unknown>;
  driverData: unknown;
}>({
  dataType: () => "jsonb",
  toDriver: (details) => JSON.stringify(details),
  fromDriver: readActivityDetails,
});
