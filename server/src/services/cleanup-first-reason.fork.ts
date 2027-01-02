import { sql } from "drizzle-orm";
import { environmentLeases } from "@paperclipai/db";

// Fork: a later try of the cleanup writes a reason of its own over the one for which the sandbox was given up. That first one is kept beside it.
const RETRY = "pending_cleanup_retry", FIRST = "pendingCleanupFirstReason";
/** SANDBOX_DESTROY_PENDING: a destroy in the place of an owed stop. It says what is being tried, not why. */
const INSTEAD_OF_STOP = "sandbox_destroy_pending";

/** For a claim that can't write its reason on the lease, because the lease has to say that the destroy takes a stop's place. */
export const firstCleanupReason = (reason: string) => ({ [FIRST]: reason });

/** What a try that begins now adds to the lease's metadata: the reason on the lease, or the one that an earlier try has kept already. */
export const firstCleanupReasonSql = () => sql`jsonb_build_object(${FIRST}::text, case when ${environmentLeases.failureReason} in (${RETRY}, ${INSTEAD_OF_STOP})
  then ${environmentLeases.metadata} -> ${FIRST}::text else to_jsonb(${environmentLeases.failureReason}) end)`;

/** Why the sandbox of this lease was given up, however many tries it took to put it away. */
export function givenUpReason(lease: { failureReason: string | null; metadata: Record<string, unknown> | null }): string | null {
  const first = lease.metadata?.[FIRST];
  return lease.failureReason !== RETRY ? lease.failureReason : typeof first === "string" ? first : null;
}
