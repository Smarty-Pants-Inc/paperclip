import type { IncomingMessage, ServerResponse } from "node:http";
import { adapterExecutionControls } from "../services/adapter-execution-control.js";
import { activeNativeExecutionRunIds } from "../services/native-runtime/native-active-runs.js";

/**
 * Between a controller's shutdown signal and the end of its run drain, its listener serves only the server calls of
 * the runs that are live in this process. Those runs reach it through the local runtime API (the URL their tool
 * authority and their Runner's tunnel took when they started), and every call names its run: the run-id header the
 * tool authority sends, or the run claim of the run's bearer token. Every other request, a call of a run that is not
 * live here included, is new work: it is refused, so it goes to the next server. Authentication still checks each
 * admitted call, so a claimed run id only decides which calls may reach it.
 */
const draining = new WeakSet<object>();
const LIVE_RUN_CALL = Symbol.for("paperclip.liveRunCallDuringDrain");

/** From now on this listener admits only live runs' calls. */
export function admitOnlyLiveRunCalls(server: object): void {
  draining.add(server);
}

/** A run's own server call admitted during the drain: the request drain at the signal does not wait for it. */
export function isLiveRunCallDuringDrain(request: object): boolean {
  return (request as Record<symbol, unknown>)[LIVE_RUN_CALL] === true;
}

/** The run a request names: the run-id header, else the run claim of its bearer token (read, not verified, here). */
function claimedRunId(request: IncomingMessage): string | null {
  const header = request.headers["x-paperclip-run-id"];
  if (typeof header === "string" && header) return header;
  const authorization = request.headers.authorization;
  const token = typeof authorization === "string" ? /^Bearer\s+(\S+)$/i.exec(authorization)?.[1] : undefined;
  const payload = token?.split(".")[1];
  if (!payload) return null;
  try {
    const claims = JSON.parse(Buffer.from(payload, "base64url").toString("utf8")) as { run_id?: unknown };
    return typeof claims.run_id === "string" && claims.run_id ? claims.run_id : null;
  } catch { return null; }
}

/** A run whose execution this process still owns. */
function liveInThisProcess(runId: string): boolean {
  return activeNativeExecutionRunIds.has(runId) || adapterExecutionControls.has(runId);
}

/** Wraps a listener's request handler with the drain admission above. */
export function withLiveRunCallAdmission(server: object, listener: (request: IncomingMessage, response: ServerResponse) => void) {
  return (request: IncomingMessage, response: ServerResponse) => {
    if (!draining.has(server)) return listener(request, response);
    const runId = claimedRunId(request);
    if (runId && liveInThisProcess(runId) && typeof request.headers.authorization === "string") {
      (request as unknown as Record<symbol, unknown>)[LIVE_RUN_CALL] = true;
      return listener(request, response);
    }
    response.shouldKeepAlive = false;
    response.writeHead(503, { "content-type": "application/json", connection: "close", "retry-after": "1" });
    response.end(JSON.stringify({ error: "server_draining" }));
  };
}
