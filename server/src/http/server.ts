import { createServer, type IncomingMessage, type RequestListener, type ServerOptions } from "node:http";
import type { Duplex } from "node:stream";
import { isDrainingListener, withLiveRunCallAdmission } from "./live-run-call-admission.js";
import { setupPluginApiWebSocketServer } from "../realtime/plugin-api-ws.js";
import { RUNNER_PRP_CONNECT_PATH_PREFIX, setupRunnerPrpWebSocketServer } from "../realtime/runner-prp-ws.js";
import { registerLocalRuntimeApiServer } from "../runtime-api.js";

/** Create the HTTP listener used by both production and custom launchers. */
export function createPaperclipHttpServer(
  listener: RequestListener,
  options: { apiUrl: string; httpOptions?: ServerOptions },
) {
  const server = createServer(options.httpOptions ?? {});
  // After the shutdown signal, only the live runs' own calls are served until the run drain ends.
  const admit = withLiveRunCallAdmission(server, listener);
  // Intercept dispatch, not the listener's properties. Launchers inspect the registered Express app's locals.
  server.on("request", new Proxy(listener, {
    apply: (_listener, _receiver, [request, response]) => admit(request, response),
  }));
  // A WebSocket upgrade is new work too. After the signal only a Runner's own tunnel reconnect goes on, to its handler,
  // which admits only a run registered in this process after its own authentication. Registered here, before every
  // other upgrade handler of this listener, so it runs first.
  server.on("upgrade", (request: IncomingMessage & { paperclipWebSocketHandled?: boolean }, socket: Duplex) => {
    if (!isDrainingListener(server) || request.paperclipWebSocketHandled) return;
    if (new URL(request.url ?? "/", "http://paperclip.invalid").pathname.startsWith(RUNNER_PRP_CONNECT_PATH_PREFIX)) return;
    request.paperclipWebSocketHandled = true;
    socket.on("error", () => socket.destroy());
    socket.end("HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nRetry-After: 1\r\nContent-Length: 0\r\n\r\n");
  });
  registerLocalRuntimeApiServer(server);
  // Native execution uses the listener even when a launcher has no browser
  // realtime connection. Register it before any run can be admitted.
  setupRunnerPrpWebSocketServer(server);
  setupPluginApiWebSocketServer(server, listener);
  return server;
}
