const runsHandedOffForShutdown = new Map<string, symbol>();

export function markRunHandedOffForShutdown(runId: string) {
  runsHandedOffForShutdown.set(runId, Symbol("shutdown handoff"));
}

export function watchShutdownHandoff(runId: string): () => boolean {
  const atStart = runsHandedOffForShutdown.get(runId);
  return () => {
    const current = runsHandedOffForShutdown.get(runId);
    return current !== undefined && current !== atStart;
  };
}

/** This process handed the run to the next server (graceful drain or hot restart). */
export function isRunHandedOffForShutdown(runId: string): boolean {
  return runsHandedOffForShutdown.has(runId);
}

/**
 * A live run's server calls admitted during the drain and still being answered. Handing the run over waits for them
 * (bounded) before it releases the run's lease, so the next controller never takes the run while this one is still
 * serving one of its calls.
 */
const admittedRunCalls = new Map<string, number>();
const admittedRunCallWaiters = new Set<() => void>();
export const ADMITTED_RUN_CALL_HANDOFF_BOUND_MS = 30_000;

/** Count an admitted call of the run; the returned function ends it (once). */
export function beginAdmittedRunCall(runId: string): () => void {
  admittedRunCalls.set(runId, (admittedRunCalls.get(runId) ?? 0) + 1);
  let ended = false;
  return () => {
    if (ended) return;
    ended = true;
    const left = (admittedRunCalls.get(runId) ?? 1) - 1;
    if (left > 0) admittedRunCalls.set(runId, left);
    else admittedRunCalls.delete(runId);
    for (const waiter of [...admittedRunCallWaiters]) waiter();
  };
}

/** Resolves true once none of these runs has an admitted call left, or false at the bound. */
export function admittedRunCallsSettled(runIds: readonly string[], boundMs = ADMITTED_RUN_CALL_HANDOFF_BOUND_MS): Promise<boolean> {
  const settled = () => runIds.every(runId => !admittedRunCalls.has(runId));
  if (settled()) return Promise.resolve(true);
  return new Promise(resolve => {
    const done = (value: boolean) => { clearTimeout(timer); admittedRunCallWaiters.delete(check); resolve(value); };
    const check = () => { if (settled()) done(true); };
    const timer = setTimeout(() => done(false), boundMs);
    timer.unref?.();
    admittedRunCallWaiters.add(check);
  });
}
