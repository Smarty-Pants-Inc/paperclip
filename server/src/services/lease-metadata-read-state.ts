/**
 * The lease state a whole-metadata copy was read in. A writer that replaces a lease's metadata from
 * its own copy attaches it with `withLeaseReadState`; `updateLeaseMetadata` then writes only while
 * the lease still has that status, cleanup attempt and lease controller. The marker is a symbol, so
 * it is never stored with the metadata.
 */
export const LEASE_METADATA_READ_STATE: unique symbol = Symbol("leaseMetadataReadState");

export type LeaseReadState = { pendingCleanupAttemptId: string | null; status?: string; leaseController?: unknown };

export function withLeaseReadState<T extends Record<string, unknown>>(metadata: T, state: LeaseReadState): T {
  // Not enumerable: copies, comparisons and serialization of the metadata never see it.
  return Object.defineProperty({ ...metadata }, LEASE_METADATA_READ_STATE, { value: state, enumerable: false });
}

/** The read state attached to `metadata`, if any, and the metadata to store without it. */
export function takeLeaseReadState(metadata: Record<string, unknown> | null): {
  state: LeaseReadState | undefined; metadata: Record<string, unknown> | null;
} {
  if (!metadata || !(LEASE_METADATA_READ_STATE in metadata)) return { state: undefined, metadata };
  const state = (metadata as { [LEASE_METADATA_READ_STATE]?: LeaseReadState })[LEASE_METADATA_READ_STATE];
  return { state, metadata: { ...metadata } };
}
