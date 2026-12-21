/** In-process notice that a run's steering identity was accepted, so an active GitHub access can re-evaluate its grant. */
export type RunIdentityAcceptedEvent = { runId: string; responsibleUserId: string | null };
type Listener = (event: RunIdentityAcceptedEvent) => void;

const listeners = new Map<string, Set<Listener>>();

export function subscribeRunIdentityAccepted(runId: string, listener: Listener): () => void {
  let set = listeners.get(runId);
  if (!set) listeners.set(runId, set = new Set());
  set.add(listener);
  return () => {
    const current = listeners.get(runId);
    if (!current) return;
    current.delete(listener);
    if (current.size === 0) listeners.delete(runId);
  };
}

export function notifyRunIdentityAccepted(event: RunIdentityAcceptedEvent): void {
  const current = listeners.get(event.runId);
  if (!current) return;
  for (const listener of [...current]) {
    try { listener(event); } catch { /* a listener cannot fail identity acceptance */ }
  }
}
