import type { IncomingMessage, ServerResponse } from "node:http";
import { verifyLocalAgentJwt } from "../agent-auth-jwt.js";
import { adapterExecutionControls } from "../services/adapter-execution-control.js";
import { nativeExecutionOwnedHere } from "../services/native-runtime/native-active-runs.js";

/**
 * Between a controller's shutdown signal and the end of its run drain, its listener serves only the server calls of
 * the runs this process still owns. Those runs reach it through the local runtime API (the URL their tool authority
 * and their Runner's tunnel took when they started), and every call carries its run's own bearer: the run-bound
 * agent token its tool authority mints. Admission verifies that token, takes the run from it, and requires a run-id
 * header, when sent, to name the same run. Every other request, a call of a run that is not owned here included, is
 * new work: it is refused, so it goes to the next server. Authentication still checks each admitted call in full.
 */
const draining = new WeakSet<object>();
const LIVE_RUN_CALL = Symbol.for("paperclip.liveRunCallDuringDrain");
// Admitted live-run calls still being answered, per listener: the final close lets them finish.
const admittedCalls = new WeakMap<object, Set<ServerResponse>>();
const settledWaiters = new WeakMap<object, Set<() => void>>();

/** From now on this listener admits only live runs' calls. */
export function admitOnlyLiveRunCalls(server: object): void {
  draining.add(server);
}

/** Whether this listener is draining: it admits only live runs' calls. */
export function isDrainingListener(server: object): boolean {
  return draining.has(server);
}

/** A run's own server call admitted during the drain: the request drain at the signal does not wait for it. */
export function isLiveRunCallDuringDrain(request: object): boolean {
  return (request as Record<symbol, unknown>)[LIVE_RUN_CALL] === true;
}

/**
 * Resolves once every live-run call admitted on this listener has been answered (or its connection ended), or at the
 * bound, whichever is first. The final close waits for this before it forces the remaining connections shut.
 */
export function liveRunCallsSettled(server: object, boundMs: number): Promise<void> {
  if (!admittedCalls.get(server)?.size) return Promise.resolve();
  return new Promise(resolve => {
    const waiters = settledWaiters.get(server) ?? new Set<() => void>();
    settledWaiters.set(server, waiters);
    const done = () => { clearTimeout(timer); waiters.delete(done); resolve(); };
    const timer = setTimeout(done, boundMs);
    timer.unref?.();
    waiters.add(done);
  });
}

/** The run a request's verified run token belongs to, when a run-id header, if sent, names that same run. */
function verifiedRunId(request: IncomingMessage): string | null {
  const authorization = request.headers.authorization;
  const token = typeof authorization === "string" ? /^Bearer\s+(\S+)$/i.exec(authorization)?.[1] : undefined;
  const claims = token ? verifyLocalAgentJwt(token) : null;
  if (!claims?.run_id) return null;
  const header = request.headers["x-paperclip-run-id"];
  if (header !== undefined && header !== claims.run_id) return null;
  return claims.run_id;
}

/** A run whose execution this process still owns. */
function ownedInThisProcess(runId: string): boolean {
  return nativeExecutionOwnedHere(runId) || adapterExecutionControls.has(runId);
}

function trackAdmitted(server: object, response: ServerResponse): void {
  const calls = admittedCalls.get(server) ?? new Set<ServerResponse>();
  admittedCalls.set(server, calls);
  calls.add(response);
  response.once("close", () => {
    calls.delete(response);
    if (calls.size) return;
    for (const waiter of [...(settledWaiters.get(server) ?? [])]) waiter();
  });
}

/** Wraps a listener's request handler with the drain admission above. */
export function withLiveRunCallAdmission(server: object, listener: (request: IncomingMessage, response: ServerResponse) => void) {
  return (request: IncomingMessage, response: ServerResponse) => {
    if (!draining.has(server)) return listener(request, response);
    const runId = verifiedRunId(request);
    if (runId && ownedInThisProcess(runId)) {
      (request as unknown as Record<symbol, unknown>)[LIVE_RUN_CALL] = true;
      trackAdmitted(server, response);
      return listener(request, response);
    }
    response.shouldKeepAlive = false;
    response.writeHead(503, { "content-type": "application/json", connection: "close", "retry-after": "1" });
    response.end(JSON.stringify({ error: "server_draining" }));
  };
}
