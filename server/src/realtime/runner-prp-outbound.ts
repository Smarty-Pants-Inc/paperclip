import WebSocket from "ws";
import { REMOTE_RUNNER_RECONNECT_GRACE_MS } from "../services/native-runtime/native-runner-recovery-contract.js";
import type { RunnerIngressEndpoint } from "@paperclipai/adapter-utils/runner-connectivity";
import type {
  DurablePrpControlPlane,
  PrpAuthStage,
  PrpWireConnection,
  TransportCloseReason,
} from "../vendor/paperclip-runner/index.js";

// Fork: a sandbox provider's edge can shut out every new connection from this server for about 65 s at a time (HTTP
// 429, or a refused or held dial). A start waits past one whole shut-out instead of giving up inside it; the Runner's
// one-use bootstrap ticket lives longer than this wait (RUNNER_LAUNCH_TICKET_TTL_MS).
const DEFAULT_STARTUP_DEADLINE_MS = 120_000;
const DEFAULT_RECOVERY_GRACE_MS = REMOTE_RUNNER_RECONNECT_GRACE_MS;
const MAX_FRAME_BYTES = 4 * 1024 * 1024;
const INITIAL_STARTUP_CONNECT_DELAYS_MS = [40, 80, 150, 250, 500, 1_000] as const;
const RECONNECT_DELAYS_MS = [250, 500, 1_000, 2_000, 5_000] as const;
// Before the first authentication runnerd is usually still starting, and it
// listens within tens of ms of its start: redial on a short fixed step for a
// bounded number of dials, then fall back to the recovery backoff.
// Fork: each dial that meets a port not open yet counts toward the shut-out above, and most dials of an ordinary start
// did. Measured on 396 production starts, a Runner listens about 0.3 s after the first dial, so that dial waits 300 ms
// and the next ones come every 250 ms (they were 100 ms) for the same 3 s.
const STARTUP_FIRST_DIAL_MS = 300, STARTUP_REDIAL_MS = 250, STARTUP_FAST_REDIALS = 12;
// Fork: a dial the provider's edge turned away is not a Runner still starting, and dialling faster can prolong the
// shut-out. A 429 waits for its Retry-After as sent, or these steps; a refused or held dial starts as low as a starting Runner's
// redial, since the first dials of an ordinary start can meet a port that is not open yet, and doubles from there.
// Every wait is jittered so runs do not return together.
const RATE_LIMITED_REDIAL_MS = [2_000, 4_000, 8_000] as const;
const REFUSED_REDIAL_MS = [100, 150, 250, 500, 1_000, 2_000, 4_000, 8_000] as const;
// The last dial of a wait starts no later than this before the deadline, so its 15 s handshake and the sign-in still fit.
// A refusal of that dial ends the wait. (A shorter wait keeps a quarter of itself.) A Retry-After is obeyed as sent while
// it leaves 5 s to sign in. One that ends later ends the wait at once: no dial comes before the time the edge asked for.
const FINAL_REDIAL_RESERVE_MS = 20_000, RETRY_AFTER_RESERVE_MS = 5_000;
// Fork: a Node timer can wake a millisecond or two before the time it was set for, so the last dial counts as the last within this slack.
const TIMER_EARLY_MS = 10;
// A runner can legitimately stay silent for many minutes while its provider
// waits on a long foreground tool call. Protocol pings distinguish that quiet
// but live runner from a half-open connection (for example a preview proxy that
// drops the route without a FIN), which otherwise never emits `close` and leaves
// the run "running" forever. runnerd answers every ping with a pong.
const DEFAULT_LIVENESS_INTERVAL_MS = 20_000;
const DEFAULT_LIVENESS_TIMEOUT_MS = 90_000;

export type RunnerIngressFailureCode =
  | "runner_ingress_unavailable"
  | "runner_ingress_auth_failed"
  | "runner_connection_lease_expired";

export type RunnerIngressSignInStage = "endpoint_dialed" | PrpAuthStage;

export interface RunnerIngressSignInProgress {
  readonly stage: RunnerIngressSignInStage | null;
  readonly outcome: "deadline" | "rejected" | "unavailable" | "closed";
  readonly httpStatus?: number;
  readonly closeCode?: number;
  readonly attempts?: number;
}

export class RunnerIngressConnectionError extends Error {
  readonly signInProgress?: RunnerIngressSignInProgress;

  constructor(
    readonly code: RunnerIngressFailureCode,
    message: string,
    options?: ErrorOptions & { signInProgress?: RunnerIngressSignInProgress },
  ) {
    super(`${code}: ${message}`, options?.cause !== undefined ? { cause: options.cause } : undefined);
    this.name = "RunnerIngressConnectionError";
    this.signInProgress = options?.signInProgress;
  }
}

// Fork: distinguish an initial sign-in failure from losing an established
// connection. Keep the authority local to the process; never serialize it.
const failedSignIns = new WeakMap<RunnerIngressConnectionError, DurablePrpControlPlane>();
export function failedRunnerSignIn(error: unknown) {
  return error instanceof RunnerIngressConnectionError ? failedSignIns.get(error) : undefined;
}

export class WsJsonWireConnection implements PrpWireConnection {
  #onJson: ((value: unknown) => void) | null = null;
  #onClose = new Set<(reason: TransportCloseReason) => void>();
  #onClosing = new Set<() => void>();
  #closing = false;
  #pendingJson: unknown[] = [];
  #closeReason: TransportCloseReason | null = null;
  #lastInboundAt = Date.now();

  constructor(readonly socket: WebSocket) {
    socket.on("pong", () => {
      this.#lastInboundAt = Date.now();
    });
    socket.on("message", (data, isBinary) => {
      this.#lastInboundAt = Date.now();
      if (isBinary) {
        this.close(1003);
        return;
      }
      try {
        const value = JSON.parse(data.toString()) as unknown;
        if (this.#onJson === null) {
          this.#pendingJson.push(value);
        } else {
          this.#onJson(value);
        }
      } catch {
        this.close(1007);
      }
    });
    socket.on("close", (code, reason) => {
      this.#notifyClose({ code, message: reason.toString() });
    });
    socket.on("error", (error) => {
      this.#notifyClose({ message: "websocket_error", error });
    });
  }

  sendJson(value: unknown): boolean {
    if (this.socket.readyState !== WebSocket.OPEN) return false;
    this.socket.send(JSON.stringify(value));
    return true;
  }

  close(code = 1000): void {
    this.#notifyClosing();
    if (
      this.socket.readyState === WebSocket.OPEN ||
      this.socket.readyState === WebSocket.CONNECTING
    ) {
      this.socket.close(code);
    }
  }

  /**
   * Ping the runner and terminate the socket when nothing at all (frame or
   * pong) arrives within the timeout. Termination emits `close`, so the PRP
   * authority and the reconnect loop observe an ordinary transport loss and
   * the fixed recovery grace applies. Returns a stop function.
   */
  monitorLiveness(input: { intervalMs: number; timeoutMs: number }): () => void {
    this.#lastInboundAt = Date.now();
    // At least two pings fit inside the timeout, so a healthy peer always has
    // a chance to answer before the deadline, whatever the caller passes.
    const intervalMs = Math.max(1, Math.min(input.intervalMs, Math.floor(input.timeoutMs / 2)));
    let lastTickAt = Date.now();
    const ping = () => {
      try {
        this.socket.ping();
      } catch {
        // A failing ping is itself a transport loss; ws reports it via close.
      }
    };
    if (this.socket.readyState === WebSocket.OPEN) ping();
    const timer = setInterval(() => {
      if (this.#closeReason || this.socket.readyState !== WebSocket.OPEN) return;
      const now = Date.now();
      // A blocked server event loop delays our own timers and the runner's
      // queued pongs alike. That silence is not runner evidence; restart the
      // window instead of terminating a live runner.
      if (now - lastTickAt > intervalMs * 2) this.#lastInboundAt = now;
      lastTickAt = now;
      if (now - this.#lastInboundAt >= input.timeoutMs) {
        clearInterval(timer);
        this.socket.terminate();
        return;
      }
      ping();
    }, intervalMs);
    timer.unref?.();
    const stop = () => clearInterval(timer);
    this.onClose(stop);
    return stop;
  }

  onJson(listener: (value: unknown) => void): void {
    this.#onJson = listener;
    for (const value of this.#pendingJson.splice(0)) listener(value);
  }

  onClose(listener: (reason: TransportCloseReason) => void): void {
    if (this.#closeReason) listener(this.#closeReason);
    else this.#onClose.add(listener);
  }

  onClosing(listener: () => void): () => void {
    if (this.#closing || this.#closeReason || this.socket.readyState !== WebSocket.OPEN) {
      listener();
      return () => undefined;
    }
    this.#onClosing.add(listener);
    return () => {
      this.#onClosing.delete(listener);
    };
  }

  #notifyClosing(): void {
    if (this.#closing) return;
    this.#closing = true;
    for (const listener of this.#onClosing) listener();
    this.#onClosing.clear();
  }

  #notifyClose(reason: TransportCloseReason): void {
    this.#notifyClosing();
    if (this.#closeReason) return;
    this.#closeReason = reason;
    for (const listener of this.#onClose) listener(reason);
    this.#onClose.clear();
  }
}

function isSshTunnelConnectionLoss(error: unknown): boolean {
  const code =
    typeof error === "object" && error !== null && "code" in error
      ? String((error as { code?: unknown }).code)
      : "";
  if (code === "ECONNREFUSED" || code === "ETIMEDOUT" || code === "EPIPE") {
    return true;
  }
  const message = error instanceof Error ? error.message : String(error ?? "");
  return /Opening handshake has timed out/i.test(message);
}

function validateEndpoint(endpoint: RunnerIngressEndpoint): void {
  const url = new URL(endpoint.websocketUrl);
  const validAuthenticated =
    endpoint.kind === "authenticated_websocket" && url.protocol === "wss:";
  const validSshLoopback =
    endpoint.kind === "ssh_loopback_websocket" &&
    url.protocol === "ws:" &&
    url.hostname === "127.0.0.1" &&
    endpoint.secretHeaders.length === 0;
  if (
    (!validAuthenticated && !validSshLoopback) ||
    url.username ||
    url.password ||
    url.search ||
    url.hash
  ) {
    throw new RunnerIngressConnectionError(
      "runner_ingress_unavailable",
      "The provider returned an invalid runner ingress endpoint.",
    );
  }
}

function endpointHeaders(endpoint: RunnerIngressEndpoint): Record<string, string> {
  const headers: Record<string, string> = {};
  for (const header of endpoint.secretHeaders) {
    if (!/^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/.test(header.name) || !header.value) {
      throw new RunnerIngressConnectionError(
        "runner_ingress_unavailable",
        "The provider returned an invalid runner ingress credential.",
      );
    }
    headers[header.name] = header.value;
  }
  return headers;
}

async function delay(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return;
  await new Promise<void>((resolve) => {
    const timer = setTimeout(resolve, ms);
    signal.addEventListener(
      "abort",
      () => {
        clearTimeout(timer);
        resolve();
      },
      { once: true },
    );
  });
}

async function awaitWithinDeadline<T>(input: {
  operation: () => Promise<T>;
  deadline: number;
  signal: AbortSignal;
}): Promise<T> {
  if (input.signal.aborted) {
    throw new Error("runner ingress operation was cancelled");
  }
  const remaining = input.deadline - Date.now();
  if (remaining <= 0) {
    throw new Error("runner ingress operation deadline elapsed");
  }
  let timer: ReturnType<typeof setTimeout> | undefined;
  let onAbort: (() => void) | undefined;
  const gate = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(
      () => reject(new Error("runner ingress operation deadline elapsed")),
      remaining,
    );
    onAbort = () => reject(new Error("runner ingress operation was cancelled"));
    input.signal.addEventListener("abort", onAbort, { once: true });
  });
  const operation = Promise.resolve().then(input.operation);
  try {
    return await Promise.race([operation, gate]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
    if (onAbort) input.signal.removeEventListener("abort", onAbort);
  }
}

async function closeOwnedWire(wire: WsJsonWireConnection): Promise<void> {
  const closed = wire.socket.readyState === WebSocket.CLOSED
    ? Promise.resolve()
    : new Promise<void>((resolve) => wire.socket.once("close", () => resolve()));
  wire.close(1001);
  wire.socket.terminate();
  await closed;
}

async function openEndpoint(input: {
  endpoint: RunnerIngressEndpoint;
  signal: AbortSignal;
  /** Fork: no handshake outlives the wait it belongs to. */
  deadline: number;
  onWire: (wire: WsJsonWireConnection) => void;
}): Promise<{ wire: WsJsonWireConnection; statusCode: number | null }> {
  validateEndpoint(input.endpoint);
  return await new Promise((resolve, reject) => {
    let statusCode: number | null = null;
    const handshakeMs = Math.max(1, Math.min(15_000, input.deadline - Date.now()));
    const socket = new WebSocket(input.endpoint.websocketUrl, {
      headers: endpointHeaders(input.endpoint),
      followRedirects: false,
      perMessageDeflate: false,
      maxPayload: MAX_FRAME_BYTES,
      handshakeTimeout: handshakeMs,
    });
    const wire = new WsJsonWireConnection(socket);
    // Fork: the client's own handshake timer starts again with every byte that arrives; this one doesn't.
    const cut = setTimeout(() => {
      input.signal.removeEventListener("abort", onAbort);
      reject(Object.assign(new Error("Opening handshake has timed out"), { statusCode }));
      socket.terminate();
    }, handshakeMs);
    const onAbort = () => {
      clearTimeout(cut);
      wire.close(1001);
      reject(
        new RunnerIngressConnectionError(
          "runner_ingress_unavailable",
          "Runner ingress connection was cancelled.",
        ),
      );
    };
    input.signal.addEventListener("abort", onAbort, { once: true });
    socket.once("unexpected-response", (_request, response) => {
      clearTimeout(cut);
      statusCode = response.statusCode ?? null;
      response.resume();
      input.signal.removeEventListener("abort", onAbort);
      socket.terminate();
      reject(
        Object.assign(new Error("runner_ingress_upgrade_rejected"), {
          statusCode,
          retryAfterMs: retryAfterMs(response.headers["retry-after"]),
        }),
      );
    });
    socket.once("open", () => {
      clearTimeout(cut);
      input.signal.removeEventListener("abort", onAbort);
      resolve({ wire, statusCode });
    });
    socket.once("error", (error) => {
      clearTimeout(cut);
      input.signal.removeEventListener("abort", onAbort);
      reject(Object.assign(error, { statusCode }));
    });
    input.onWire(wire);
  });
}

function socketClosed(wire: WsJsonWireConnection): Promise<void> {
  return new Promise((resolve) => wire.onClose(() => resolve()));
}

async function waitForPrpReady(input: {
  isAuthenticated: () => boolean;
  whenAuthenticated?: Promise<void>;
  wire: WsJsonWireConnection;
  deadline: number;
  signal: AbortSignal;
}): Promise<boolean> {
  if (input.whenAuthenticated) {
    if (input.signal.aborted || input.wire.socket.readyState !== WebSocket.OPEN) return false;
    if (input.isAuthenticated()) return true;
    const remaining = input.deadline - Date.now();
    if (remaining <= 0) return false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let onAbort: (() => void) | undefined;
    return await new Promise<boolean>((resolve) => {
      let settled = false;
      let stopClosing: (() => void) | undefined;
      const done = (value: boolean) => {
        if (settled) return;
        settled = true;
        if (timer !== undefined) clearTimeout(timer);
        if (onAbort) input.signal.removeEventListener("abort", onAbort);
        stopClosing?.();
        resolve(value);
      };
      timer = setTimeout(() => done(false), remaining);
      onAbort = () => done(false);
      input.signal.addEventListener("abort", onAbort, { once: true });
      stopClosing = input.wire.onClosing(() => done(false));
      void input.whenAuthenticated!.then(() =>
        done(!input.signal.aborted && input.wire.socket.readyState === WebSocket.OPEN && input.isAuthenticated()),
      );
      void socketClosed(input.wire).then(() => done(false));
    });
  }
  while (
    !input.signal.aborted &&
    input.wire.socket.readyState === WebSocket.OPEN &&
    Date.now() < input.deadline
  ) {
    if (input.isAuthenticated()) return true;
    await delay(5, input.signal);
  }
  return false;
}

/** Fork: how the provider's edge turned a dial away, or null when the failure says nothing about it. */
function edgeRefusal(endpoint: RunnerIngressEndpoint, error: unknown, statusCode: number | null): "rate_limited" | "refused" | null {
  if (endpoint.kind !== "authenticated_websocket") return null;
  if (statusCode !== null) return statusCode === 429 ? "rate_limited" : null;
  const code = typeof error === "object" && error !== null && "code" in error ? String((error as { code?: unknown }).code) : "";
  return ["ECONNREFUSED", "ECONNRESET", "ETIMEDOUT", "EHOSTUNREACH", "ENETUNREACH", "EPIPE"].includes(code)
    || (error instanceof Error && /Opening handshake has timed out/i.test(error.message)) ? "refused" : null;
}

/** Fork: a Retry-After in whole seconds (a day at most) or as an HTTP date; anything else is ignored. */
function retryAfterMs(value: unknown): number | null {
  if (typeof value !== "string") return null;
  const text = value.trim();
  if (/^\d+$/.test(text)) return Math.min(Number(text), 86_400) * 1_000;
  const at = /^[A-Z][a-z]{2}, \d{2} [A-Z][a-z]{2} \d{4} \d{2}:\d{2}:\d{2} GMT$/.test(text) ? Date.parse(text) : NaN;
  return Number.isNaN(at) ? null : Math.max(0, at - Date.now());
}

export interface RunnerPrpOutboundHandle {
  readonly ready: Promise<void>;
  /** Rejects only when active-run recovery has exhausted its fixed budget. */
  readonly failure: Promise<never>;
  /** Stop liveness and reconnect work, preserving an established receive/ACK path. */
  quiesce(): void;
  close(): Promise<void>;
}

/**
 * Keep a Paperclip-originated provider-ingress WebSocket attached to one PRP
 * authority. Authentication is the readiness signal; HTTP success alone is not.
 */
export function connectRunnerPrpIngress(input: {
  authority: DurablePrpControlPlane;
  endpoint: RunnerIngressEndpoint;
  startupDeadlineMs?: number;
  /** Fork: the Runner was launched a moment ago and may not listen yet; one held from before already does. */
  runnerJustLaunched?: boolean;
  recoveryGraceMs?: number;
  /** How often to ping an authenticated runner connection. */
  livenessIntervalMs?: number;
  /** Silence after which an authenticated connection is treated as lost. */
  livenessTimeoutMs?: number;
  random?: () => number;
  onStateChange?: (
    state: "connecting" | "authenticated" | "reconnecting" | "failed" | "closed",
    failureCode?: RunnerIngressFailureCode,
  ) => void;
  /** An authenticated connection was lost (not closed by us): called once per loss, before any redial, with the lease
   * cause when the runner's lease lapsed. */
  onConnectionLost?: (failureCode?: RunnerIngressFailureCode) => void;
  /** Fork: the provider's edge turned a dial away and the next one waits. Carries no address and no provider text. */
  /** Fork: `redialInMs` is null for the refusal that ends the wait. */
  onDialRefused?: (refusal: { httpStatus: number | null; refusals: number; redialInMs: number | null }) => void;
}): RunnerPrpOutboundHandle {
  const abort = new AbortController();
  const ownedWires = new Set<WsJsonWireConnection>();
  let endpoint = input.endpoint;
  const startupDeadline =
    Date.now() + (input.startupDeadlineMs ?? DEFAULT_STARTUP_DEADLINE_MS);
  const recoveryGraceMs = input.recoveryGraceMs ?? DEFAULT_RECOVERY_GRACE_MS;
  const random = input.random ?? Math.random;
  let readyResolve!: () => void;
  let readyReject!: (error: unknown) => void;
  let readySettled = false;
  let stopLiveness = () => {};
  const ready = new Promise<void>((resolve, reject) => {
    readyResolve = resolve;
    readyReject = reject;
  });
  let failureReject!: (error: unknown) => void;
  const failure = new Promise<never>((_resolve, reject) => {
    failureReject = reject;
  });
  // The owning native session normally races this promise against the provider
  // turn. A turn can finish first, though, and a later preview outage must not
  // become an unhandled process-level rejection. Keep the original promise
  // rejected for explicit observers while registering an internal handler.
  void failure.catch(() => undefined);
  void ready.catch(() => undefined);

  const signInStageRank: Record<RunnerIngressSignInStage, number> = {
    endpoint_dialed: 0,
    auth_hello_received: 1,
    challenge_sent: 2,
    auth_response_received: 3,
    welcome_sent: 4,
  };
  let reachedSignInStage: RunnerIngressSignInStage | null = null;
  let lastHttpStatus: number | null = null;
  let lastCloseCode: number | null = null;
  let signInAttempts = 0;
  let currentAttachment: ReturnType<DurablePrpControlPlane["attachWireConnection"]> | null = null;
  const recordSignInStage = (stage: unknown) => {
    if (typeof stage !== "string" || !(stage in signInStageRank)) return;
    const next = stage as RunnerIngressSignInStage;
    if (reachedSignInStage === null || signInStageRank[next] > signInStageRank[reachedSignInStage]) {
      reachedSignInStage = next;
    }
  };
  const recordAttachmentStage = () => {
    try {
      recordSignInStage(currentAttachment?.authProgress?.().stage);
    } catch {
      // Diagnostics never change admission or reconnect behavior.
    }
  };
  const currentSignInProgress = (
    outcome: RunnerIngressSignInProgress["outcome"],
  ): RunnerIngressSignInProgress => ({
    stage: reachedSignInStage,
    outcome,
    ...(lastHttpStatus !== null ? { httpStatus: lastHttpStatus } : {}),
    ...(lastCloseCode !== null ? { closeCode: lastCloseCode } : {}),
    ...(signInAttempts > 0 ? { attempts: signInAttempts } : {}),
  });

  const loop = (async () => {
    let attempt = 0;
    let consecutiveRefreshes = 0;
    // Fork: whether this wait has already renewed an address that answered 404.
    let renewedAfterNotFound = false;
    let refusals = 0;
    let recoveryDeadline = startupDeadline;
    let waitMs = input.startupDeadlineMs ?? DEFAULT_STARTUP_DEADLINE_MS;
    if (input.runnerJustLaunched) await delay(STARTUP_FIRST_DIAL_MS, abort.signal);
    // A runner whose connection lease lapsed exits without another
    // authenticated frame. Keep the authority's reason so the run log and the
    // terminal error name it instead of a generic transport loss.
    let leaseFailureCode: RunnerIngressFailureCode | null = null;
    while (!abort.signal.aborted) {
      const dialledAt = Date.now();
      try {
        input.onStateChange?.(attempt + refusals === 0 ? "connecting" : "reconnecting");
        if (abort.signal.aborted) return;
        signInAttempts += 1;
        // A frame dispatched after the readiness wait (for example the welcome
        // leaving its checkpoint queue just before the peer drops) must enter
        // the high-water mark before the attachment reference is cleared.
        recordAttachmentStage();
        currentAttachment = null;
        const opened = await openEndpoint({
          endpoint,
          signal: abort.signal,
          deadline: recoveryDeadline,
          onWire: (wire) => {
            ownedWires.add(wire);
            wire.socket.once("close", () => ownedWires.delete(wire));
          },
        });
        if (abort.signal.aborted) return;
        lastHttpStatus = opened.statusCode;
        lastCloseCode = null;
        recordSignInStage("endpoint_dialed");
        opened.wire.socket.once("close", (code) => {
          lastCloseCode = typeof code === "number" ? code : null;
        });
        const attachment = input.authority.attachWireConnection(opened.wire);
        currentAttachment = attachment;
        recordAttachmentStage();
        const authenticated = await waitForPrpReady({
          isAuthenticated: attachment.isAuthenticated,
          whenAuthenticated: attachment.whenAuthenticated,
          wire: opened.wire,
          deadline: recoveryDeadline,
          signal: abort.signal,
        });
        recordAttachmentStage();
        if (!authenticated) {
          opened.wire.close(1008);
          throw new RunnerIngressConnectionError(
            "runner_ingress_auth_failed",
            "Runner ingress did not complete PRP authentication before the deadline.",
          );
        }
        if (abort.signal.aborted) return;
        if (!readySettled) {
          readySettled = true;
          readyResolve();
        }
        input.onStateChange?.("authenticated");
        if (abort.signal.aborted) return;
        attempt = 0;
        refusals = 0;
        consecutiveRefreshes = 0;
        renewedAfterNotFound = false;
        leaseFailureCode = null;
        stopLiveness = opened.wire.monitorLiveness({
          intervalMs: input.livenessIntervalMs ?? DEFAULT_LIVENESS_INTERVAL_MS,
          timeoutMs: input.livenessTimeoutMs ?? DEFAULT_LIVENESS_TIMEOUT_MS,
        });
        if (abort.signal.aborted) { stopLiveness(); return; }
        try {
          await socketClosed(opened.wire);
        } finally {
          stopLiveness();
        }
        if (abort.signal.aborted) return;
        recoveryDeadline = Date.now() + recoveryGraceMs;
        waitMs = recoveryGraceMs;
        const leaseFailure = input.authority.connectionLeaseFailure ?? null;
        if (leaseFailure) {
          leaseFailureCode = "runner_connection_lease_expired";
          input.onStateChange?.("reconnecting", leaseFailureCode);
        }
        input.onConnectionLost?.(leaseFailureCode ?? undefined);
      } catch (error) {
        // close() owns intentional shutdown. openEndpoint rejects its pending
        // handshake when the abort signal fires, but that cancellation is not
        // an active-run transport failure and must not reject the long-lived
        // failure promise (an unobserved rejection here can terminate Node).
        if (abort.signal.aborted) return;
        let failure: unknown = error;
        recordAttachmentStage();
        const rawStatusCode =
          typeof error === "object" && error !== null && "statusCode" in error
            ? (error as { statusCode?: unknown }).statusCode
            : null;
        const statusCode = typeof rawStatusCode === "number"
          && Number.isInteger(rawStatusCode) && rawStatusCode > 0 ? rawStatusCode : null;
        if (statusCode !== null) lastHttpStatus = statusCode;
        const authRejected = statusCode === 401 || statusCode === 403;
        // Fork: a provider's edge can answer 404 for a credential that was replaced, and the same for a port that is
        // closed. One renewal tells them apart; after it, a 404 waits for the next dial like any other failure.
        const credentialMayBeReplaced = statusCode === 404 && endpoint.kind === "authenticated_websocket" && !renewedAfterNotFound;
        const shouldRefresh =
          authRejected ||
          credentialMayBeReplaced ||
          (endpoint.kind === "ssh_loopback_websocket" &&
            (endpoint.needsRefresh?.() === true || isSshTunnelConnectionLoss(error)));
        if (shouldRefresh && Date.now() < recoveryDeadline) {
          try {
            const refreshedEndpoint = await awaitWithinDeadline({
              operation: () => endpoint.refresh(),
              deadline: recoveryDeadline,
              signal: abort.signal,
            });
            // Preview credentials can rotate without changing the sandbox
            // generation. Refresh every rejected credential, but never let a
            // successful refresh reset or step past the fixed recovery budget.
            if (Date.now() < recoveryDeadline) {
              endpoint = refreshedEndpoint;
              consecutiveRefreshes += 1;
              if (credentialMayBeReplaced) renewedAfterNotFound = true;
              if (authRejected || credentialMayBeReplaced || consecutiveRefreshes === 1) {
                continue;
              }
            }
          } catch (refreshError) {
            if (abort.signal.aborted) return;
            failure = refreshError;
          }
        }
        const refusal = edgeRefusal(endpoint, error, statusCode);
        const asked = refusal !== null && Number((error as { retryAfterMs?: number | null }).retryAfterMs) || 0;
        const now = Date.now(), lastDialAt = recoveryDeadline - Math.min(FINAL_REDIAL_RESERVE_MS, waitMs / 4),
          latestAskedAt = recoveryDeadline - Math.min(RETRY_AFTER_RESERVE_MS, waitMs / 16);
        if (now >= recoveryDeadline - TIMER_EARLY_MS
          || (refusal !== null && (asked > 0 ? now + asked > latestAskedAt : dialledAt >= lastDialAt - TIMER_EARLY_MS))) {
          if (refusal !== null) input.onDialRefused?.({ httpStatus: statusCode, refusals: refusals + 1, redialInMs: null });
          // A lapsed lease is the root cause even when a later reconnect
          // fails authentication; keep that failure as the cause.
          const signInProgress = currentSignInProgress(
            leaseFailureCode !== null ? "deadline" : authRejected ? "rejected" : "deadline",
          );
          const terminal =
            leaseFailureCode !== null
              ? new RunnerIngressConnectionError(
                  leaseFailureCode,
                  "The runner's connection lease expired before it was renewed.",
                  { cause: failure, signInProgress },
                )
              : failure instanceof RunnerIngressConnectionError
              ? new RunnerIngressConnectionError(
                  failure.code,
                  failure.message.startsWith(`${failure.code}: `)
                    ? failure.message.slice(failure.code.length + 2)
                    : failure.message,
                  { cause: failure, signInProgress },
                )
              : new RunnerIngressConnectionError(
                  statusCode === 401 || statusCode === 403
                    ? "runner_ingress_auth_failed"
                    : "runner_ingress_unavailable",
                  "Runner ingress connection failed.",
                  { cause: failure, signInProgress },
                );
          if (!readySettled) {
            // Fork: the caller still checks the closed journal and the Runner's exit.
            failedSignIns.set(terminal, input.authority);
            readySettled = true;
            readyReject(terminal);
          }
          input.onStateChange?.("failed", terminal.code);
          failureReject(terminal);
          return;
        }
        if (refusal !== null) {
          const steps = refusal === "rate_limited" ? RATE_LIMITED_REDIAL_MS : REFUSED_REDIAL_MS;
          const redialInMs = Math.max(1, Math.round(asked > 0
            ? Math.min(asked * (1 + random() * 0.25), latestAskedAt - now)
            : Math.min(steps[Math.min(refusals, steps.length - 1)]! * (0.75 + random() * 0.5), lastDialAt - now)));
          refusals += 1;
          input.onDialRefused?.({ httpStatus: statusCode, refusals, redialInMs });
          await delay(redialInMs, abort.signal);
          continue;
        }
        // Fork: only where the launch can't say when its Runner listens; anywhere else the backoff is enough.
        const fast = input.runnerJustLaunched === true && !readySettled && attempt < STARTUP_FAST_REDIALS;
        const delays = readySettled || input.runnerJustLaunched
          ? RECONNECT_DELAYS_MS
          : INITIAL_STARTUP_CONNECT_DELAYS_MS;
        const step = !readySettled && input.runnerJustLaunched ? attempt - STARTUP_FAST_REDIALS : attempt;
        const base = fast ? STARTUP_REDIAL_MS : delays[Math.min(step, delays.length - 1)]!;
        attempt += 1;
        await delay(Math.max(1, Math.round(base * (0.75 + random() * 0.5))), abort.signal);
      }
    }
  })();

  return {
    ready,
    failure,
    quiesce() {
      stopLiveness();
      // Established wires removed their handshake abort listener. Keep their ACK path.
      abort.abort();
    },
    async close() {
      abort.abort();
      await Promise.all([...ownedWires].map(closeOwnedWire));
      await loop;
      await endpoint.close();
      input.onStateChange?.("closed");
      if (!readySettled) {
        readySettled = true;
        readyReject(
          new RunnerIngressConnectionError(
            "runner_ingress_unavailable",
            "Runner ingress was closed before it became ready.",
            { signInProgress: currentSignInProgress("closed") },
          ),
        );
      }
    },
  };
}

export const __runnerPrpOutboundTesting = { awaitWithinDeadline };
