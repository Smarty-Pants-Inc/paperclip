import { AsyncLocalStorage } from "node:async_hooks";

/**
 * Fork: a server prepares a run that another server left, and a steered message of that run is not confirmed yet. Only
 * the run's own Runner can say whether it has the message, and nobody hears the Runner before the run is prepared. So
 * the preparation goes by the identity that was settled last, as it already does for the run's settings. It ends when
 * the run's session is attached. A call of the agent is never part of it: that call waits until the message is settled.
 */
const scope = new AsyncLocalStorage<{ runId: string; attached: boolean } | null>();

export function prepareTakenOverRun<T>(runId: string, work: () => Promise<T>): Promise<T> {
  return scope.run({ runId, attached: false }, work);
}

export function preparesTakenOverRun(runId: string): boolean {
  const current = scope.getStore();
  return current?.runId === runId && !current.attached;
}

/** The session is attached: from here on the Runner answers. */
export function takenOverRunAttached(runId: string): void {
  const current = scope.getStore();
  if (current?.runId === runId) current.attached = true;
}

/** For what the agent itself asks, wherever it is served from. */
export function asAgentCall<T>(work: () => T): T {
  return scope.run(null, work);
}
