import type { IncomingMessage, ServerResponse } from "node:http";
import { withDatabaseRequestFence, type DatabaseRequestFence } from "@paperclipai/db";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { verifyLocalAgentJwt } from "../agent-auth-jwt.js";
import { adapterExecutionControls } from "../services/adapter-execution-control.js";
import { nativeExecutionOwnedHere, type NativeExecutionBinding } from "../services/native-runtime/native-active-runs.js";
import { beginAdmittedRunCall, isRunHandedOffForShutdown, type RunCallIdentity } from "../services/heartbeat/shutdown-handoff.js";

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
function verifiedRun(request: IncomingMessage): RunCallIdentity | null {
  const authorization = request.headers.authorization;
  const token = typeof authorization === "string" ? /^Bearer\s+(\S+)$/i.exec(authorization)?.[1] : undefined;
  const claims = token ? verifyLocalAgentJwt(token) : null;
  if (!claims?.run_id || !claims.company_id) return null;
  const header = request.headers["x-paperclip-run-id"];
  if (header !== undefined && header !== claims.run_id) return null;
  return { companyId: claims.company_id, runId: claims.run_id };
}

/**
 * The durable half of ownership: whether this controller still holds the run's execution lease (its own boot, a live
 * lease). Every release, loss, detachment and shutdown hand-over of a native run changes that lease, so a call is
 * admitted only while it holds. Registered by the server with its database; without it, only the in-process proof
 * below decides.
 */
type LeaseCheck = (run: RunCallIdentity, lease?: NativeExecutionBinding) => Promise<boolean>;
let durableOwnership: LeaseCheck | null = null;
export function setLiveRunDurableOwnership(check: LeaseCheck | null): void {
  durableOwnership = check;
}

type DrainOwnership = RunCallIdentity & { native?: NativeExecutionBinding; control: ReturnType<typeof adapterExecutionControls.get> };
const ADMITTED_OWNERSHIP = Symbol.for("paperclip.liveRunCallOwnership");

/** The in-process half of ownership, read synchronously: not handed over, and the same execution still live here. */
function stillOwned(ownership: DrainOwnership): boolean {
  if (isRunHandedOffForShutdown(ownership.runId)) return false;
  return ownership.native ? nativeExecutionOwnedHere(ownership) === ownership.native
    : adapterExecutionControls.get(ownership.runId) === ownership.control && !ownership.control!.controller.signal.aborted;
}

/**
 * A run whose execution this process still owns: not handed to the next server, executing here (a native execution,
 * or a live, unaborted adapter execution), and still holding its lease under this controller's boot (the native
 * execution lease, or the legacy controller lease). The hand-over fence and the in-process execution are read again
 * after the lease proof, with nothing awaited between that read and the caller's dispatch. A failed proof refuses.
 */
async function proveRunOwnedForDrain(run: RunCallIdentity): Promise<DrainOwnership | null> {
  if (isRunHandedOffForShutdown(run.runId)) return null;
  const native = nativeExecutionOwnedHere(run);
  const control = native ? undefined : adapterExecutionControls.get(run.runId);
  if (!native && (!control || control.controller.signal.aborted || !durableOwnership)) return null;
  if (durableOwnership && !await durableOwnership(run, native).catch(() => false)) return null;
  const ownership = { ...run, native, control };
  return stillOwned(ownership) ? ownership : null;
}

export async function runOwnedForDrain(run: RunCallIdentity): Promise<boolean> {
  return (await proveRunOwnedForDrain(run)) !== null;
}

/**
 * The last boundary before a route handler: a live run's call admitted during the drain is served only if its run is
 * still owned here as admitted (not handed over since, the same execution live). Synchronous, so nothing runs between
 * this check and the handler that follows it. A call that is not a drain-admitted call passes.
 */
export function liveRunCallLastBoundary(request: IncomingMessage, response: ServerResponse, next: () => void): void {
  const ownership = (request as unknown as Record<symbol, DrainOwnership | undefined>)[ADMITTED_OWNERSHIP];
  if (!ownership || stillOwned(ownership)) return next();
  response.shouldKeepAlive = false;
  response.writeHead(503, { "content-type": "application/json", connection: "close", "retry-after": "1" });
  response.end(JSON.stringify({ error: "server_draining" }));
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

type Call = ReturnType<typeof beginAdmittedRunCall>;
const requestCalls = new WeakMap<IncomingMessage, { call: Call; fence?: DatabaseRequestFence }>();

function trackRunCall(request: IncomingMessage, response: ServerResponse, run: RunCallIdentity, native?: NativeExecutionBinding) {
  const call = beginAdmittedRunCall(run);
  const fence: DatabaseRequestFence | undefined = native ? {
    signal: call.signal,
    active: call.active,
    async checkOwner(tx, hold) {
      // Match the exact execution (not a later finalizer on the same boot). Like Stop, lock the coordinator
      // before the handler can lock the run. Release and takeover cannot change it until this commit.
      // Fork: a statement that only reads doesn't hold it. The renewal of this lease needs the same row, so a slow
      // read of the run's own call would cost the run its lease.
      const [owner] = await tx`select 1 from native_run_finalizations
        where company_id = ${run.companyId} and run_id = ${run.runId} and controller_boot_id = ${currentControllerBootId()}
          and controller_generation = ${native.controllerGeneration} and lease_owner = ${native.leaseOwner}
          and lease_expires_at > clock_timestamp() ${hold ? tx`for share` : tx``}`;
      if (!owner) throw new Error("native_run_call_lease_lost");
    },
  } : undefined;
  requestCalls.set(request, { call, fence });
  response.once("close", call.finish);
  return call;
}

/** Express may resume a request outside the listener's async context (for instance after a body parser).
 * Bind each invocation, counting its returned promise independently of the lifetime of the socket. */
export function invokeRunCallHandler(request: IncomingMessage, invoke: () => unknown) {
  const tracked = requestCalls.get(request);
  if (!tracked) return invoke();
  const { call, fence } = tracked;
  call.start();
  try {
    const result = fence ? withDatabaseRequestFence(fence, invoke) : invoke();
    if (result && typeof (result as PromiseLike<unknown>).then === "function") {
      return Promise.resolve(result).finally(call.finish);
    }
    call.finish();
    return result;
  } catch (error) { call.finish(); throw error; }
}

/** Wraps a listener's request handler with the drain admission above. */
export function withLiveRunCallAdmission(server: object, listener: (request: IncomingMessage, response: ServerResponse) => void) {
  return (request: IncomingMessage, response: ServerResponse) => {
    const run = verifiedRun(request);
    const lease = run ? nativeExecutionOwnedHere(run) : undefined;
    if (!draining.has(server)) {
      // Early hand-over starts concurrently with the ordinary request drain, not after it.
      if (run && lease) trackRunCall(request, response, run, lease);
      return listener(request, response);
    }
    const refuse = () => {
      response.shouldKeepAlive = false;
      response.writeHead(503, { "content-type": "application/json", connection: "close", "retry-after": "1" });
      response.end(JSON.stringify({ error: "server_draining" }));
    };
    if (!run) return refuse();
    // Track before the ownership read, so the final close, and a hand-over of the run, wait for a call whose proof is
    // still being read.
    trackAdmitted(server, response);
    const call = trackRunCall(request, response, run, lease);
    call.start();
    void proveRunOwnedForDrain(run).then(ownership => {
      if (response.destroyed) return;
      if (!ownership || !stillOwned(ownership)) return refuse();
      (request as unknown as Record<symbol, unknown>)[LIVE_RUN_CALL] = true;
      (request as unknown as Record<symbol, unknown>)[ADMITTED_OWNERSHIP] = ownership;
      listener(request, response);
    }, refuse).finally(call.finish);
  };
}
