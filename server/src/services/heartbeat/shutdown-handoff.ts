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
 * Include calls already in flight at the signal. A disconnected caller may leave work behind in the handler;
 * if the hand-over cannot wait for that work, revoke its database authority before releasing the run.
 */
const admittedRunCalls = new Map<string, Set<AbortController>>();
const admittedRunCallWaiters = new Set<() => void>();
export const ADMITTED_RUN_CALL_HANDOFF_BOUND_MS = 30_000;

export function beginAdmittedRunCall(runId: string) {
  const calls = admittedRunCalls.get(runId) ?? new Set<AbortController>();
  const controller = new AbortController();
  calls.add(controller);
  admittedRunCalls.set(runId, calls);
  let pending = 1; // response close; ingress and handler promises take their own references
  const start = () => {
    if (pending++ !== 0 || controller.signal.aborted) return;
    // A callback (e.g. a body parser) can dispatch the next layer after the socket has gone away.
    if (isRunHandedOffForShutdown(runId)) controller.abort(new Error("native_run_handed_off"));
    else {
      const active = admittedRunCalls.get(runId) ?? calls;
      active.add(controller);
      admittedRunCalls.set(runId, active);
    }
  };
  const finish = () => {
    if (--pending !== 0) return;
    const active = admittedRunCalls.get(runId);
    active?.delete(controller);
    if (active?.size === 0) admittedRunCalls.delete(runId);
    for (const waiter of [...admittedRunCallWaiters]) waiter();
  };
  return { signal: controller.signal, start, finish, active: () => pending > 0 || controller.signal.aborted };
}

/** Resolves true once none of these runs has an admitted call left, or false at the bound. */
export function admittedRunCallsSettled(runIds: readonly string[], boundMs = ADMITTED_RUN_CALL_HANDOFF_BOUND_MS): Promise<boolean> {
  const settled = () => runIds.every(runId => !admittedRunCalls.has(runId));
  if (settled()) return Promise.resolve(true);
  return new Promise(resolve => {
    const done = (value: boolean) => { clearTimeout(timer); admittedRunCallWaiters.delete(check); resolve(value); };
    const check = () => { if (settled()) done(true); };
    const timer = setTimeout(() => {
      for (const runId of runIds) {
        if (!isRunHandedOffForShutdown(runId)) continue;
        const calls = admittedRunCalls.get(runId);
        admittedRunCalls.delete(runId);
        for (const call of calls ?? []) call.abort(new Error("native_run_handed_off"));
      }
      done(false);
      for (const waiter of [...admittedRunCallWaiters]) waiter();
    }, boundMs);
    timer.unref?.();
    admittedRunCallWaiters.add(check);
  });
}
