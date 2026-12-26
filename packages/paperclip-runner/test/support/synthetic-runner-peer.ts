// A synthetic Runner on the far side of a real control-plane socket. The handshake, the proofs and the encrypted frames
// are the controller's own; only the process on the other end is a test. It keeps an outbox as runnerd does: an event
// stays in it until the controller acknowledges it, and every reconnect sends what is left again, in order, in one pass.
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createCipheriv, createDecipheriv, createHash, createHmac } from "node:crypto";
import type { DurableRecoveryIdentity } from "../../src/contracts/durable-recovery.js";
import {
  durableRecoveryInternals,
  type DurablePrpControlPlane,
  type RunnerProcessHandle,
  type RunnerProcessLaunchSpec,
  type RunnerProcessResult,
} from "../../src/control-plane/durable-prp-control-plane.js";

type Frame = Record<string, unknown>;
export interface SyntheticEvent { eventType: string; payload: Frame; priority?: 0 | 1 | 2 }

const framed = (domain: string, parts: readonly Buffer[]): Buffer => {
  const values: Buffer[] = [Buffer.from(domain), Buffer.from([0])];
  for (const part of parts) {
    const length = Buffer.alloc(8);
    length.writeBigUInt64BE(BigInt(part.length));
    values.push(length, part);
  }
  return Buffer.concat(values);
};
const digest = (domain: string, parts: readonly Buffer[]) => createHash("sha256").update(framed(domain, parts)).digest();
const hmac = (key: Buffer, domain: string, parts: readonly Buffer[]) => createHmac("sha256", key).update(framed(domain, parts)).digest();
const nonce = (prefix: "P3C1" | "P3S1", counter: number): Buffer => {
  const value = Buffer.alloc(12);
  value.write(prefix, 0, "ascii");
  value.writeBigUInt64BE(BigInt(counter), 4);
  return value;
};

interface WarmReceipt { transitionId: string; newIdentity: DurableRecoveryIdentity; connection: { connectUrl: string } }
interface Channel { socket: WebSocket; send(value: Frame): void; sentSourceSeq: number }

export class SyntheticRunnerPeer {
  readonly threadId = "thread-1";
  readonly providerSessionId = "provider-session-1";
  /** Every command the Runner executed, by type, in order. */
  readonly executed: string[] = [];
  /** The `ackedSourceSeq` the Runner reported at each authentication. */
  readonly resumedAt: number[] = [];
  #activeTurnId: string | null = null;
  /** Emitted right after a turn.start is answered. */
  onTurnStart: (() => SyntheticEvent[]) | null = null;
  /** A relaunched Runner restores its provider before it answers its first command, and reports the resumed session behind its backlog. */
  restoresProvider = false;
  /** A turn.stop ends the turn without an event that says so. */
  stopsSilently = false;
  /** Close the socket once this source sequence has been sent. */
  cutAfterSourceSeq: number | null = null;
  /** Send at most so many events, and the next ones after `ms`, as a Runner on a busy machine or behind a slow line does. */
  pace: { events: number; ms: number } | null = null;
  #paced: ReturnType<typeof setTimeout> | null = null;
  /** The last event of each run this Runner has left by a warm attachment, as acknowledged then. */
  readonly leftRunsAt: number[] = [];
  /** Run once every event is acknowledged: runnerd takes nothing more from its provider before that, not even the end of a turn. */
  onAllAcknowledged: (() => void) | null = null;
  /** The old run's last events, which the Runner reports while it attaches the next run. */
  onAttach: (() => SyntheticEvent[]) | null = null;
  /** Awaited between the acknowledgement of run.attach and the sign-in for the new run. */
  beforeRotation: (() => Promise<void>) | null = null;
  /** A run.attach whose result waits, as runnerd's does, until every event of the run it leaves is acknowledged. */
  #attachment: Frame | null = null;
  #warmTransitionId: string | null = null;
  #identity: DurableRecoveryIdentity;
  #artifact = { version: "", digest: "" };
  #credential = "";
  #connectUrl = "";
  #outbox: Array<{ sourceSeq: number; frame: Frame }> = [];
  #results = new Map<string, Frame>();
  #nextSourceSeq = 1;
  #acked = 0;
  #lastControllerSeq = 0;
  #channel: Channel | null = null;
  #lifecycle = "ready";
  #exit!: (result: RunnerProcessResult) => void;
  readonly #completion = new Promise<RunnerProcessResult>(resolveExit => { this.#exit = resolveExit; });
  readonly #child = { pid: undefined, exitCode: null as number | null, signalCode: null, kill: () => { this.exit(); return true; } };

  /** `stateDirectory` is the Runner's own: the provider state in it is what a close reads to see the provider settled. */
  constructor(identity: DurableRecoveryIdentity, readonly stateDirectory: string) { this.#identity = identity; }

  get activeTurnId(): string | null { return this.#activeTurnId; }
  set activeTurnId(turnId: string | null) {
    this.#activeTurnId = turnId;
    mkdirSync(this.stateDirectory, { recursive: true, mode: 0o700 });
    for (const file of ["codex-provider-state.json", "acpx-provider-state.json"]) {
      writeFileSync(join(this.stateDirectory, file), JSON.stringify({ lifecycle: turnId ? "turn_active" : "session_open", activeProviderTurnId: turnId, pendingEvents: [], queuedEvents: [] }), { mode: 0o600 });
    }
  }

  get ackedSourceSeq(): number { return this.#acked; }
  get lastSourceSeq(): number { return this.#nextSourceSeq - 1; }
  get alive(): boolean { return this.#child.exitCode === null; }
  /** Bytes of the unacknowledged events as the Runner's outbox counts them. */
  get outboxBytes(): number { return this.#outbox.reduce((sum, entry) => sum + Buffer.byteLength(JSON.stringify(entry.frame)), 0); }

  /** The Runner's own durable state, as its host reads it. */
  readonly durableState = async (): Promise<Frame> => ({
    schema: "paperclip.runner.durable.state.v1", ...this.#identity, lifecycle: this.#lifecycle,
    ackedSourceSeq: this.#acked, nextSourceSeq: this.#nextSourceSeq, lastControllerCommandSeq: this.#lastControllerSeq,
    outbox: this.#outbox.map(entry => ({ sourceSeq: entry.sourceSeq })), diagnostics: [],
  });

  readonly launch = (spec: RunnerProcessLaunchSpec): RunnerProcessHandle => {
    const argument = (name: string) => spec.args[spec.args.indexOf(name) + 1]!;
    this.#artifact = { version: argument("--runner-version"), digest: argument("--runner-digest") };
    this.#credential = spec.environment.PAPERCLIP_RUNNER_BOOTSTRAP_TICKET!;
    this.connect(argument("--connect-url"));
    return { child: this.#child, completion: this.#completion, isExitConfirmed: () => !this.alive } as RunnerProcessHandle;
  };

  /** Dial this controller and stay until the socket closes. A second dial is the caller's. */
  connect(connectUrl: string): Promise<void> {
    this.#connectUrl = connectUrl;
    return this.#session();
  }
  reconnect(): Promise<void> { return this.#session(); }
  disconnect(): void { this.#channel?.socket.close(); this.#channel = null; }
  /** The provider ends its turn on its own. */
  completeTurn(payload: Frame = {}): void {
    const turnId = this.activeTurnId;
    this.activeTurnId = null;
    this.emit({ eventType: "turn.completed", priority: 0, payload: { providerTurnId: turnId, ...payload } });
  }
  /** The provider begins a turn that nobody asked for. */
  startOwnTurn(turnId: string): void {
    this.activeTurnId = turnId;
    this.emit({ eventType: "turn.started", priority: 0, payload: { providerTurnId: turnId, origin: "provider" } });
  }
  exit(): void {
    if (!this.alive) return;
    this.#child.exitCode = 0;
    this.disconnect();
    this.#exit({ code: 0, signal: null, stdout: "", stderr: "" });
  }

  /** Commit events to the outbox; a connected Runner sends them at once. */
  emit(...events: SyntheticEvent[]): void {
    for (const event of events) {
      const sourceSeq = this.#nextSourceSeq++;
      const who = this.#identity;
      this.#outbox.push({ sourceSeq, frame: {
        protocol: "paperclip.runner", version: 1, kind: "event", ...who,
        payload: { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceSeq, sourceEventId: `synthetic:${sourceSeq}`,
          sourceInstanceId: who.runnerInstanceId, sourceKind: "runner", runId: who.runId, normalizedSessionId: who.normalizedSessionId,
          turnId: who.turnId, itemId: who.itemId, eventType: event.eventType, priority: event.priority ?? 1,
          emittedAt: "2026-12-15T07:00:00.000Z", payload: event.payload },
      } });
    }
    this.#flush();
  }

  #applyAck(ackedSourceSeq: unknown): void {
    this.#acked = Math.max(this.#acked, Number(ackedSourceSeq));
    const kept = this.#outbox.findIndex(entry => entry.sourceSeq > this.#acked);
    this.#outbox = kept < 0 ? [] : this.#outbox.slice(kept);
    const next = this.onAllAcknowledged;
    if (next === null || this.#outbox.length > 0) return;
    this.onAllAcknowledged = null;
    next();
  }

  #answerAttachment(channel: Channel): void {
    if (this.#attachment === null || this.#outbox.length > 0) return;
    channel.send(this.#attachment);
    this.#attachment = null;
  }

  /** The controller has the result of run.attach: leave the old run's connection and sign in for the new run. */
  async #rotate(receipt: WarmReceipt): Promise<void> {
    this.leftRunsAt.push(this.#acked);
    this.disconnect();
    await this.beforeRotation?.();
    this.#identity = receipt.newIdentity;
    this.#warmTransitionId = receipt.transitionId;
    this.#acked = 0;
    this.#nextSourceSeq = 1;
    this.#lastControllerSeq = 0;
    await this.connect(receipt.connection.connectUrl);
  }

  #flush(): void {
    const channel = this.#channel;
    if (channel === null || this.#paced !== null) return;
    let sent = 0;
    for (const entry of this.#outbox) {
      if (entry.sourceSeq <= channel.sentSourceSeq) continue;
      if (this.pace !== null && sent++ >= this.pace.events) {
        this.#paced = setTimeout(() => { this.#paced = null; this.#flush(); }, this.pace.ms);
        return;
      }
      channel.send(entry.frame);
      channel.sentSourceSeq = entry.sourceSeq;
      if (this.cutAfterSourceSeq !== null && entry.sourceSeq >= this.cutAfterSourceSeq) {
        this.cutAfterSourceSeq = null;
        this.disconnect();
        return;
      }
    }
  }

  async #session(): Promise<void> {
    const credential = Buffer.from(this.#credential);
    const authKey = digest("paperclip-runner-auth-key-v1", [credential]);
    const credentialId = `sha256:${digest("paperclip-runner-credential-id-v1", [credential]).toString("hex")}`;
    const socket = new WebSocket(this.#connectUrl);
    const queued: Array<Frame | null> = [];
    const waiters: Array<(frame: Frame | null) => void> = [];
    const publish = (frame: Frame | null) => { const waiter = waiters.shift(); if (waiter) waiter(frame); else queued.push(frame); };
    const nextRaw = () => queued.length > 0 ? Promise.resolve(queued.shift()!) : new Promise<Frame | null>(resolveFrame => waiters.push(resolveFrame));
    socket.addEventListener("message", message => publish(JSON.parse(String(message.data)) as Frame));
    socket.addEventListener("close", () => publish(null));
    socket.addEventListener("error", () => publish(null));
    await new Promise<void>((resolveOpen, rejectOpen) => {
      socket.addEventListener("open", () => resolveOpen(), { once: true });
      socket.addEventListener("error", () => rejectOpen(new Error("synthetic runner socket failed")), { once: true });
    });
    const plain = (kind: string, version: unknown, payload: Frame) =>
      socket.send(JSON.stringify({ protocol: "paperclip.runner", version, kind, payload }));
    this.resumedAt.push(this.#acked);
    plain("auth_hello", 1, {
      ...(this.#warmTransitionId === null ? {} : { warmTransitionId: this.#warmTransitionId }),
      credentialId, clientNonce: "client-nonce-synthetic", protocolMin: 1, protocolMax: 1, warmTransitionVersion: 1, recoveryCursorVersion: 1,
      resume: { ackedSourceSeq: this.#acked, nextSourceEventSeq: this.#nextSourceSeq, lastControllerCommandSeq: this.#lastControllerSeq },
      ...this.#identity, runnerVersion: this.#artifact.version, runnerDigest: this.#artifact.digest,
    });
    const challenge = (await nextRaw())?.payload as Frame | undefined;
    if (challenge === undefined) throw new Error("controller refused the synthetic runner");
    const { serverProof, ...challengeFields } = challenge;
    const canonical = Buffer.from(durableRecoveryInternals.canonicalJson(challengeFields));
    const proof = Buffer.from(String(serverProof));
    const clientProof = hmac(authKey, "paperclip-runner-client-proof-v1", [canonical, proof]).toString("hex");
    plain("auth_response", challenge.selectedVersion, { credentialId, clientNonce: challenge.clientNonce, serverNonce: challenge.serverNonce, clientProof });
    const binding = digest("paperclip-runner-session-binding-v1", [canonical, proof, Buffer.from(clientProof)]);
    const sessionId = `sha256:${binding.toString("hex")}`;
    const aad = (direction: "client_to_core" | "core_to_client", counter: number) =>
      Buffer.from(`paperclip.runner.secure-frame.v1\0${sessionId}\0${direction}\0${counter}`);
    const toClient = hmac(authKey, "paperclip-runner-core-to-client-key-v1", [binding]);
    const toCore = hmac(authKey, "paperclip-runner-client-to-core-key-v1", [binding]);
    let receiveCounter = 0, sendCounter = 0;
    const next = async (): Promise<Frame | null> => {
      const frame = await nextRaw();
      if (frame === null) return null;
      const sealed = Buffer.from(String(frame.ciphertext), "hex");
      const decipher = createDecipheriv("aes-256-gcm", toClient, nonce("P3S1", receiveCounter));
      decipher.setAAD(aad("core_to_client", receiveCounter));
      decipher.setAuthTag(sealed.subarray(-16));
      receiveCounter += 1;
      return JSON.parse(Buffer.concat([decipher.update(sealed.subarray(0, -16)), decipher.final()]).toString("utf8")) as Frame;
    };
    const send = (value: Frame) => {
      if (socket.readyState !== WebSocket.OPEN) return;
      const cipher = createCipheriv("aes-256-gcm", toCore, nonce("P3C1", sendCounter));
      cipher.setAAD(aad("client_to_core", sendCounter));
      const ciphertext = Buffer.concat([cipher.update(JSON.stringify(value)), cipher.final(), cipher.getAuthTag()]);
      socket.send(JSON.stringify({ schema: "paperclip.runner.secure-frame.v1", counter: sendCounter, ciphertext: ciphertext.toString("hex") }));
      sendCounter += 1;
    };
    const welcome = await next();
    if (welcome?.kind !== "welcome") throw new Error("controller did not welcome the synthetic runner");
    const admitted = welcome.payload as { connectionLeaseToken?: string; ackedSourceSeq?: number; pendingCommands?: Frame[] };
    if (admitted.connectionLeaseToken) this.#credential = admitted.connectionLeaseToken;
    // The controller can have saved a cursor whose acknowledgement never arrived.
    if (typeof admitted.ackedSourceSeq === "number") this.#applyAck(admitted.ackedSourceSeq);
    const channel: Channel = { socket, send, sentSourceSeq: this.#acked };
    if (this.#warmTransitionId !== null) {
      send({ protocol: "paperclip.runner", version: 1, ...this.#identity, connectionId: welcome.connectionId, connectionLeaseId: welcome.connectionLeaseId,
        kind: "warm_transition_activated", payload: { transitionId: this.#warmTransitionId } });
      const confirmed = await next();
      if (confirmed?.kind !== "warm_transition_activated_ack") return;
      this.#warmTransitionId = null;
    }
    this.#channel = channel;
    // runnerd answers the commands the welcome carries, then sends its whole outbox, then reads the next control frame.
    for (const command of admitted.pendingCommands ?? []) this.#execute(channel, command);
    this.#flush();
    for (;;) {
      const frame = await next();
      if (frame === null) break;
      if (frame.kind === "ack") this.#applyAck((frame.payload as Frame).ackedSourceSeq);
      else if (frame.kind === "command") this.#execute(channel, frame.payload as Frame);
      else if (frame.kind === "command_result_ack") {
        const { commandType: type, warmTransition } = frame.payload as Frame;
        if (type === "runner.suspend" || type === "runner.shutdown") { this.exit(); return; }
        if (type === "run.attach") { void this.#rotate(warmTransition as WarmReceipt).catch(() => undefined); return; }
      }
      this.#flush();
      this.#answerAttachment(channel);
    }
    if (this.#channel === channel) this.#channel = null;
  }

  #execute(channel: Channel, command: Frame): void {
    const commandId = String(command.commandId), type = String(command.type);
    let result = this.#results.get(commandId);
    const after: SyntheticEvent[] = [];
    if (this.restoresProvider) {
      this.restoresProvider = false;
      this.emit({ eventType: "session.resumed", priority: 0, payload: { threadId: this.threadId, sessionId: this.providerSessionId, runtimeIdentity: { executionKind: "remote_service" } } });
    }
    if (result === undefined) {
      this.executed.push(type);
      this.#lastControllerSeq = Number(command.controllerSeq);
      result = this.#answer(type, command.payload as Frame, after);
      this.#results.set(commandId, result);
    }
    const answer: Frame = { protocol: "paperclip.runner", version: 1, kind: "command_result", ...this.#identity, payload: {
      commandId, commandType: type, controllerSeq: command.controllerSeq, status: "completed", result,
    } };
    if (type === "run.attach") {
      this.#attachment = answer;
      this.emit(...this.onAttach?.() ?? []);
      this.onAttach = null;
      this.#answerAttachment(channel);
      return;
    }
    channel.send(answer);
    this.emit(...after);
  }

  #answer(type: string, payload: Frame, after: SyntheticEvent[]): Frame {
    const session = { threadId: this.threadId, sessionId: this.providerSessionId, driverSessionId: this.threadId, providerSessionId: this.providerSessionId };
    switch (type) {
      case "session.open":
        after.push({ eventType: "session.started", priority: 0, payload: { ...session, runtimeIdentity: { executionKind: "remote_service" } } });
        return { status: "opened", ...session };
      case "turn.start": {
        const turnId = String(payload.turnId ?? `provider-turn-${this.executed.filter(entry => entry === "turn.start").length}`);
        this.activeTurnId = turnId;
        after.push({ eventType: "turn.started", priority: 0, payload: { providerTurnId: turnId } }, ...this.onTurnStart?.() ?? []);
        return { providerTurnId: turnId };
      }
      case "session.snapshot": return { ...session, status: this.activeTurnId ? "turn_active" : "session_open", activeProviderTurnId: this.activeTurnId,
        warmAttachReady: this.activeTurnId === null, warmAttachBlockers: this.activeTurnId === null ? [] : ["active_turn"],
        ...(payload.includePendingRuntimeRequests ? { provider: "acpx", runtimeRequestsLive: true, runtimeRequestTurnId: this.#identity.turnId, pendingRuntimeRequests: [] } : {}) };
      case "turn.stop": case "turn.interrupt": {
        const turnId = this.activeTurnId;
        this.activeTurnId = null;
        if (turnId && !this.stopsSilently) after.push({ eventType: "turn.interrupted", priority: 0, payload: { providerTurnId: turnId } });
        return { status: "stopped", providerTurnId: turnId, providerExitConfirmed: true };
      }
      case "run.attach": return { status: "attached", ...session };
      case "runner.suspend": this.#lifecycle = "suspended"; return { status: "suspended" };
      case "runner.drain": return { status: "drained", retainedEventsDrained: true };
      default: return { status: "completed" };
    }
  }
}

export type SyntheticRegistration = (core: DurablePrpControlPlane) => Promise<{ connectUrl: string; release: () => void }>;
