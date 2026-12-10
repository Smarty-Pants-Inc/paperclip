/**
 * The lease state a whole-metadata copy was read in. A writer that replaces a lease's metadata from
 * its own copy attaches it with `withLeaseReadState`; `updateLeaseMetadata` then writes only while
 * the lease still has that status, cleanup attempt and lease controller, and strips the key before
 * it stores the metadata. It is an ordinary key, so every copy of the object (a spread,
 * `Object.assign`, `structuredClone`, a JSON round trip) keeps it; a copy can never silently turn the
 * guarded write into an unguarded one. A key that is present but malformed refuses the write.
 */
export const LEASE_READ_STATE_KEY = "paperclipLeaseReadState";

export type LeaseReadState = { pendingCleanupAttemptId: string | null; status?: string; leaseController?: unknown };

export function withLeaseReadState<T extends Record<string, unknown>>(metadata: T, state: LeaseReadState): T {
  return { ...metadata, [LEASE_READ_STATE_KEY]: { pendingCleanupAttemptId: state.pendingCleanupAttemptId,
    status: state.status, leaseController: state.leaseController ?? null } };
}

/**
 * The read state a copy carries, the metadata to store without it, and whether the copy must be
 * refused: it carries the key, but not a well-formed read state.
 */
export function takeLeaseReadState(copy: Record<string, unknown> | null): {
  state: LeaseReadState | undefined; metadata: Record<string, unknown> | null; refuse: boolean;
} {
  if (!copy || !Object.prototype.hasOwnProperty.call(copy, LEASE_READ_STATE_KEY)) return { state: undefined, metadata: copy, refuse: false };
  const { [LEASE_READ_STATE_KEY]: raw, ...metadata } = copy;
  const state = raw as Record<string, unknown> | null | undefined;
  const wellFormed = !!state && typeof state === "object" && !Array.isArray(state)
    && (state.pendingCleanupAttemptId === null || typeof state.pendingCleanupAttemptId === "string")
    && typeof state.status === "string" && "leaseController" in state;
  return wellFormed
    ? { state: { pendingCleanupAttemptId: state.pendingCleanupAttemptId as string | null, status: state.status as string,
      leaseController: state.leaseController }, metadata, refuse: false }
    : { state: undefined, metadata, refuse: true };
}
