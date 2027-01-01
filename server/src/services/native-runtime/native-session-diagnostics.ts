import { AsyncLocalStorage } from "node:async_hooks";
import { createHash } from "node:crypto";
import { logger } from "../../middleware/logger.js";
import { isNativeSandboxDiskFullReport } from "./native-sandbox-disk-full.js";
import { nativeProviderFailureLineFromText } from "./native-provider-failure-line.js";

export interface NativeDiagnosticOwner {
  companyId: string;
  sessionScope: string;
  runId: string;
}

export interface NativeDiagnosticLease {
  retire(): void;
  sandboxDiskFullObserved(): boolean;
  providerFailureLineObserved(): string | null;
  /** Told each time the Runner is replaced while this lease's run owns the session, also in a retained session. */
  onRunnerReplaced(observe: (exit: RunnerReplacedDiagnostic) => void): void;
}

export type NativeIdleDiagnosticKind = "transport_close_requested" | "session_diagnostic" | "runner_replaced";

/** How a runnerd replaced in-run ended: bounded fields only, never Runner text. */
export type RunnerReplacedDiagnostic = { exitCode: number | null; signal: string | null };

export type WarmNativeCloseOrigin = "failed_turn" | "turn_release" | "plugin_finish_release"
  | "idle_timer" | "warm_expiry" | "warm_sweep" | "predecessor_retirement" | "instruction_preparation";

type TransportCloseDiagnostic = {
  closeOrigin: WarmNativeCloseOrigin | "runner_execution_cleanup" | "runner_recovery" | "runner_reuse" | "unclassified";
  closeReason: string;
  closeRetry?: number;
};

const closePrefix = "[paperclip-runner] runnerd diagnostic: runner transport close requested:";
const closeContext = new AsyncLocalStorage<{ channel: NativeSessionDiagnostics; origin: WarmNativeCloseOrigin; reason: string }>();

// Never copy arbitrary transport text to a server log, even if it looks like a close request.
const runnerCloseOrigins = new Map<string, TransportCloseDiagnostic["closeOrigin"]>([
  ["native session execution complete", "runner_execution_cleanup"],
  ["native session quarantined cleanup recovery", "runner_recovery"],
  ["native session scheduled quarantined cleanup recovery", "runner_recovery"],
  ["recovered warm session requires current process configuration", "runner_recovery"],
  ["retained Runner was unavailable for reuse", "runner_reuse"],
]);
const warmCloseReasons = new Set([
  "warm native session idle timeout", "warm native session failed", "warm native session cancelled", "warm native session final cleanup failed",
  "warm window ended", "controller restart", "tenant idle sleep", "environment deleted", "reusable_lease_destroyed",
  "sandbox stopped and kept after its run", "terminal heartbeat run destroyed its environment lease",
  "warm Runner release reconciliation expired", "released Runner source could not be verified", "released Runner local detach is unconfirmed",
  "warm Runner held the sandbox Runner port for another session", "warm native session identity changed",
  "warm native ingress requires another session", "warm native session configuration changed",
  "warm instruction materialization cannot be handed off", "warm instruction materialization changed before preparation",
  "warm instruction preparation abandoned", "warm instruction preparation failed", "warm instruction copy changed during preparation",
  "managed agent files changed or environment replaced", "managed warm turn preparation ended without attachment",
  "registered instruction edits require stopped-provider collection",
]);

type Sink = (stream: "stdout" | "stderr", chunk: string) => Promise<void>;
type Epoch = { owner: NativeDiagnosticOwner; sink?: Sink; sandboxDiskFull?: boolean; providerFailureLine?: string; runnerReplaced?: (exit: RunnerReplacedDiagnostic) => void };
const sessions = new WeakMap<object, NativeSessionDiagnostics>();

export class NativeSessionDiagnostics {
  private active: Epoch | undefined;
  private lastOwner: NativeDiagnosticOwner;
  private selfClosed = false;

  constructor(
    private readonly scope: Pick<NativeDiagnosticOwner, "companyId" | "sessionScope">,
    initialOwner: NativeDiagnosticOwner,
    private readonly reportDiagnostic: (owner: NativeDiagnosticOwner, kind: NativeIdleDiagnosticKind,
      detail?: TransportCloseDiagnostic | RunnerReplacedDiagnostic) => void,
    private readonly failed: (owner: NativeDiagnosticOwner) => void,
  ) {
    if (!initialOwner.runId || initialOwner.companyId !== scope.companyId || initialOwner.sessionScope !== scope.sessionScope)
      throw new Error("native_diagnostic_owner_scope_mismatch");
    this.lastOwner = { ...initialOwner };
  }

  /**
   * Diagnostics whose reports are logged. They are made here, not inside the executor: a session keeps its diagnostics for as long as it is
   * alive, and a closure made inside the executor keeps that function's whole context (the run's control plane among it).
   */
  static logging(owner: NativeDiagnosticOwner, normalizedSessionId: string): NativeSessionDiagnostics {
    return new NativeSessionDiagnostics(owner, owner,
      (reported, diagnosticKind, detail) => {
        const attributes = { companyId: reported.companyId, runId: reported.runId, diagnosticKind };
        if (diagnosticKind === "runner_replaced") logger.warn({ ...attributes, ...detail }, "Native session Runner was replaced in-run");
        else if (detail) {
          logger.info({ ...attributes, ...detail, normalizedSessionId,
            sessionScopeDigest: createHash("sha256").update(reported.sessionScope).digest("hex") }, "Native session transport close requested");
        } else logger.info(attributes, "Native session diagnostic without an active run recorder");
      },
      failed => logger.warn({ companyId: failed.companyId, runId: failed.runId }, "Native session diagnostic recording failed"));
  }

  activate(owner: NativeDiagnosticOwner, sink?: Sink): NativeDiagnosticLease {
    if (!owner.runId || owner.companyId !== this.scope.companyId || owner.sessionScope !== this.scope.sessionScope)
      throw new Error("native_diagnostic_owner_scope_mismatch");
    if (this.active && (this.active.owner.runId !== owner.runId || this.active.sink !== sink))
      throw new Error("native_diagnostic_owner_busy");
    const epoch: Epoch = this.active ?? { owner: { ...owner }, sink };
    this.active = epoch;
    this.lastOwner = epoch.owner;
    return {
      retire: () => { if (this.active === epoch) this.active = undefined; },
      sandboxDiskFullObserved: () => epoch.sandboxDiskFull === true,
      providerFailureLineObserved: () => epoch.providerFailureLine ?? null,
      onRunnerReplaced: observe => { epoch.runnerReplaced = observe; },
    };
  }

  bind(session: object): void {
    const existing = sessions.get(session);
    if (existing && existing !== this) throw new Error("native_diagnostic_session_already_bound");
    sessions.set(session, this);
  }

  observeClose<T>(origin: WarmNativeCloseOrigin, reason: string, close: () => T): T {
    return closeContext.run({ channel: this, origin, reason }, close);
  }

  private closeTimingsSeen: Readonly<Record<string, number>> | undefined;

  /** The Runner's own step durations for a close that settled: names and whole milliseconds only, bounded, never transport text. */
  closeTimings(timings: Readonly<Record<string, number>>): void {
    const kept: Record<string, number> = {};
    for (const [name, value] of Object.entries(timings).slice(0, 32)) {
      if (/^[A-Za-z]{1,40}$/.test(name) && Number.isFinite(value) && value >= 0) kept[name] = Math.round(value);
    }
    this.closeTimingsSeen = kept;
  }

  /** The timings of the last settled close, once. */
  takeCloseTimings(): Readonly<Record<string, number>> | undefined {
    const seen = this.closeTimingsSeen;
    this.closeTimingsSeen = undefined;
    return seen;
  }

  private closeSettledSeen = false;

  /** Fork: the transport's own receipt that a close ended in good order and its settled checkpoint is saved (onCloseSettled). */
  closeSettled(): void {
    this.closeSettledSeen = true;
    this.sessionOver();
  }

  private retiredWriterFailure?: Error;
  failedCloseWriterRetired(failure: Error): void { this.retiredWriterFailure = failure; }
  writerRetiredFor(failure: unknown): boolean {
    return this.retiredWriterFailure !== undefined && this.retiredWriterFailure === failure;
  }

  private over: true | (() => void) | undefined;

  /** Fork: this session has ended. Its transport gave the receipt above, or found the Runner's process gone (onRunnerGone). */
  sessionOver(): void {
    const tell = this.over;
    this.over = true;
    if (typeof tell === "function") tell();
  }

  /** Fork: a session is open here. What was told of a transport given up while it opened speaks for no session. */
  sessionOpened(): void {
    this.over = undefined;
    this.retiredWriterFailure = undefined;
  }

  /** Fork: calls `tell` once, now or later, when the session that is open here has ended. */
  whenSessionOver(tell: () => void): void {
    if (this.over === true) tell();
    else this.over = tell;
  }

  /** Fork: whether such a receipt arrived since it was last taken, once. */
  takeCloseSettled(): boolean {
    const seen = this.closeSettledSeen;
    this.closeSettledSeen = false;
    return seen;
  }

  /** The transport closed for a reason no owner gave (it lost its Runner), so its session is no longer live. */
  transportClosedItself(): boolean {
    return this.selfClosed;
  }

  private takenOverRunner: (() => Promise<boolean>) | undefined;

  /** Fork: this server took the session's Runner over from another one. `provenEnded` looks whether that process is gone. */
  runnerTakenOver(provenEnded: () => Promise<boolean>): void {
    this.takenOverRunner = provenEnded;
  }

  /** Fork: looks now whether a Runner that was taken over is gone. If that is proven, its transport counts as closed by itself. */
  async lookForTakenOverRunner(): Promise<void> {
    if (!this.selfClosed && await this.takenOverRunner?.() === true) this.selfClosed = true;
  }

  private transportClose(reason: string): TransportCloseDiagnostic {
    const context = closeContext.getStore();
    const closeOrigin = context?.channel === this && context.reason === reason ? context.origin : runnerCloseOrigins.get(reason);
    const retry = /^native session cleanup recovery after close failure \(([1-3])\)$/.exec(reason);
    if (retry) return { closeOrigin: "runner_recovery", closeReason: "native session cleanup recovery after close failure", closeRetry: Number(retry[1]) };
    return {
      closeOrigin: closeOrigin ?? "unclassified",
      closeReason: warmCloseReasons.has(reason) || runnerCloseOrigins.has(reason) ? reason : "unclassified",
    };
  }

  private report(operation: () => void): void {
    try { operation(); }
    catch { process.emitWarning("Native session diagnostic reporting failed"); }
  }

  record(chunk: string): void {
    const epoch = this.active;
    if (epoch && isNativeSandboxDiskFullReport(chunk)) epoch.sandboxDiskFull = true;
    const providerFailureLine = nativeProviderFailureLineFromText(chunk);
    if (epoch && providerFailureLine) epoch.providerFailureLine = providerFailureLine;
    const owner = epoch?.owner ?? this.lastOwner;
    if (chunk.startsWith(closePrefix)) {
      const close = this.transportClose(chunk.slice(closePrefix.length).trim());
      if (close.closeOrigin === "unclassified") this.selfClosed = true;
      // Log the bounded close attribution even if the triggering run still has a recorder.
      this.report(() => this.reportDiagnostic(owner, "transport_close_requested", close));
    } else if (!epoch?.sink) {
      this.report(() => this.reportDiagnostic(owner, "session_diagnostic"));
    }
    this.write(chunk);
  }

  /**
   * A runnerd replaced in-run, for the run now active here (a retained session's newest run). Exit code and
   * signal only, so neither the server log nor the disk-full observation ever reads Runner text from it.
   */
  runnerReplaced(exit: { code: number | null; signal: string | null }): void {
    const exitCode = Number.isSafeInteger(exit.code) ? exit.code : null;
    const signal = typeof exit.signal === "string" && /^SIG[A-Z0-9]{1,16}$/.test(exit.signal) ? exit.signal : null;
    this.active?.runnerReplaced?.({ exitCode, signal });
    const ended = `${exitCode === null ? "" : ` with code ${exitCode}`}${signal ? ` (signal ${signal})` : ""}`;
    this.report(() => this.reportDiagnostic(this.active?.owner ?? this.lastOwner, "runner_replaced", { exitCode, signal }));
    this.write(`[paperclip-runner] runnerd diagnostic: the runnerd this recovery replaced ended${ended || " with no exit code or signal"}\n`);
  }

  private write(chunk: string): void {
    const epoch = this.active;
    if (!epoch?.sink) return;
    try {
      void epoch.sink("stderr", chunk).catch(() => this.report(() => this.failed(epoch.owner)));
    } catch {
      this.report(() => this.failed(epoch.owner));
    }
  }
}

export function nativeSessionDiagnostics(session: object): NativeSessionDiagnostics | undefined {
  return sessions.get(session);
}
