import type { QueryClient } from "@tanstack/react-query";

const unverifiedSessions = new WeakSet<QueryClient>();
// Unverified sessions whose restored content was released during a declared outage.
// The release holds until the session is verified, or marked again by a new restore,
// so recovering from the outage does not hide content that was already shown.
const outageReleasedSessions = new WeakSet<QueryClient>();
const listeners = new WeakMap<QueryClient, Set<() => void>>();

function notify(client: QueryClient) {
  for (const listener of listeners.get(client) ?? []) listener();
}

export function markCachedSession(client: QueryClient) {
  if (unverifiedSessions.has(client)) return;
  unverifiedSessions.add(client);
  outageReleasedSessions.delete(client);
  notify(client);
}

export function verifyCachedSession(client: QueryClient) {
  outageReleasedSessions.delete(client);
  if (!unverifiedSessions.delete(client)) return;
  notify(client);
}

/** Record that the unverified session's restored content was shown during a declared outage. */
export function releaseCachedSessionForOutage(client: QueryClient) {
  if (!unverifiedSessions.has(client) || outageReleasedSessions.has(client)) return;
  outageReleasedSessions.add(client);
  notify(client);
}

export function hasOutageReleasedSession(client: QueryClient): boolean {
  return outageReleasedSessions.has(client);
}

export function hasUnverifiedSession(client: QueryClient): boolean {
  return unverifiedSessions.has(client);
}

export function subscribeCachedSession(client: QueryClient, listener: () => void): () => void {
  let set = listeners.get(client);
  if (!set) {
    set = new Set();
    listeners.set(client, set);
  }
  set.add(listener);
  return () => {
    set.delete(listener);
    if (set.size === 0) listeners.delete(client);
  };
}
