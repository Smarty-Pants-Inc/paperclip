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

export type RunCallIdentity = { companyId: string; runId: string };
export function runCallKey({ companyId, runId }: RunCallIdentity) {
  return JSON.stringify([companyId, runId]);
}

/** Include calls already in flight at the signal. A disconnected caller may leave work behind in the handler. */
const admittedRunCalls = new Map<string, Set<AbortController>>();
const admittedRunCallWaiters = new Set<() => void>();
export const ADMITTED_RUN_CALL_HANDOFF_BOUND_MS = 30_000;

function notifyWaiters() {
  for (const waiter of [...admittedRunCallWaiters]) waiter();
}

export function revokeAdmittedRunCalls(run: RunCallIdentity) {
  const key = runCallKey(run);
  const calls = admittedRunCalls.get(key);
  if (!calls) return;
  admittedRunCalls.delete(key);
  for (const call of calls) call.abort(new Error("native_run_call_lease_lost"));
  notifyWaiters();
}

export function beginAdmittedRunCall(run: RunCallIdentity) {
  const key = runCallKey(run);
  const controller = new AbortController();
  let pending = 0;
  const start = () => {
    if (pending++ !== 0 || controller.signal.aborted) return;
    // A callback (e.g. a body parser) can dispatch the next layer after the socket has gone away.
    if (isRunHandedOffForShutdown(run.runId)) controller.abort(new Error("native_run_handed_off"));
    else {
      const active = admittedRunCalls.get(key) ?? new Set<AbortController>();
      active.add(controller);
      admittedRunCalls.set(key, active);
    }
  };
  const finish = () => {
    if (--pending !== 0) return;
    const active = admittedRunCalls.get(key);
    active?.delete(controller);
    if (active?.size === 0) admittedRunCalls.delete(key);
    notifyWaiters();
  };
  start(); // response close; ingress and handler promises take their own references
  return { signal: controller.signal, start, finish, active: () => pending > 0 || controller.signal.aborted };
}

/** Resolves true once none of these runs has an admitted call left, or false at the bound. */
export function admittedRunCallsSettled(runs: readonly RunCallIdentity[], boundMs = ADMITTED_RUN_CALL_HANDOFF_BOUND_MS): Promise<boolean> {
  const keys = runs.map(runCallKey);
  const settled = () => keys.every(key => !admittedRunCalls.has(key));
  if (settled()) return Promise.resolve(true);
  return new Promise(resolve => {
    const done = (value: boolean) => { clearTimeout(timer); admittedRunCallWaiters.delete(check); resolve(value); };
    const check = () => { if (settled()) done(true); };
    const timer = setTimeout(() => {
      done(false);
      for (const run of runs) if (isRunHandedOffForShutdown(run.runId)) revokeAdmittedRunCalls(run);
    }, boundMs);
    timer.unref?.();
    admittedRunCallWaiters.add(check);
  });
}
