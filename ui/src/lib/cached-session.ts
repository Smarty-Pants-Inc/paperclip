import type { QueryClient } from "@tanstack/react-query";

const unverifiedSessions = new WeakSet<QueryClient>();
const listeners = new WeakMap<QueryClient, Set<() => void>>();

function notify(client: QueryClient) {
  for (const listener of listeners.get(client) ?? []) listener();
}

export function markCachedSession(client: QueryClient) {
  if (unverifiedSessions.has(client)) return;
  unverifiedSessions.add(client);
  notify(client);
}

export function verifyCachedSession(client: QueryClient) {
  if (!unverifiedSessions.delete(client)) return;
  notify(client);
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
