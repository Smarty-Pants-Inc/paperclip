import { signal } from "smarts-editor";

import type { May, Why } from "./smarts-api";

/**
 * One live connection for one open document, with the person's own sign-in.
 * Requests get one reply each; "update" and "aw" messages go to listeners. A
 * heartbeat notices a dead network and closes the socket, so that the editor's
 * sync starts again.
 */
type Msg = Record<string, unknown> & { t: string; id?: number };

/** The service closes with these when the document is over for this person. */
const ENDS: Record<number, "gone" | "deleted" | "off"> = { 4403: "gone", 4404: "deleted", 4409: "off" };
export type Ended = { how: "gone" | "deleted" | "off"; say: string };

const HEARTBEAT_MS = 5_000;
const HEARTBEAT_TIMEOUT_MS = 4_000;
/** A document coming in, or an edit of this many letters going out, may take a slow line longer than a heartbeat. */
const LARGE = 64 * 1024;
const LARGE_TIMEOUT_MS = 60_000;
/** The slowest line on which a large edit still arrives, in letters a millisecond. */
const SLOWEST = 16;

/** A refused edit: the service's code, and its words for the person. */
export class Refused extends Error {
  constructor(readonly code: string, readonly say: string | null) {
    super(code);
  }
}

export function toBase64(data: Uint8Array): string {
  let s = "";
  for (let i = 0; i < data.length; i += 0x8000) s += String.fromCharCode(...data.subarray(i, i + 0x8000));
  return btoa(s);
}

export function fromBase64(s: unknown): Uint8Array {
  const bin = atob(String(s));
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

export class Connection {
  readonly open$ = signal(false);
  /** Edits sent but not yet confirmed as saved. */
  readonly unsaved$ = signal(0);
  /** Set once the document is over for this person. This connection never opens again. */
  readonly ended$ = signal<Ended | null>(null);
  readonly may$ = signal<May>({ read: true, write: true });
  /** False while the service has no room to open this document for editing. It says so itself when it has. */
  readonly room$ = signal(true);
  /** The words of an edit that was refused because the document is full. */
  readonly full$ = signal<string | null>(null);

  private ws: WebSocket | null = null;
  private opening: Promise<void> | null = null;
  private nextId = 1;
  /** Large messages under way, in either direction. */
  private large = 0;
  private heardAt = 0;
  private closed = false;
  private heartbeat: ReturnType<typeof setInterval> | undefined;
  private readonly waiting = new Map<number, { resolve: (m: Msg) => void; reject: (e: Error) => void }>();
  private readonly onMessages = new Set<(m: Msg) => void>();
  private readonly onCloses = new Set<() => void>();
  private readonly onOpens = new Set<() => void>();

  constructor(private readonly url: string, private readonly viewer: string) {}

  private static add<T>(to: Set<T>, fn: T) {
    to.add(fn);
    return () => void to.delete(fn);
  }
  onMessage(fn: (m: Msg) => void) { return Connection.add(this.onMessages, fn); }
  onClose(fn: () => void) { return Connection.add(this.onCloses, fn); }
  onOpen(fn: () => void) { return Connection.add(this.onOpens, fn); }

  get isOpen() { return this.ws?.readyState === WebSocket.OPEN && this.open$.peek(); }
  /** No further try: the document is over, or the page was left. */
  get isOver() { return this.closed || this.ended$.peek() !== null; }

  /** The document is over for this person: the service said so, or Paperclip did while there was no connection. */
  end(how: Ended["how"], say: string) {
    this.ended$.value ??= { how, say };
  }

  /** Whether whoever is signed in now is the person this page was opened for. What it still holds isn't anybody else's. */
  isStill(person: string | undefined): boolean {
    if (person === this.viewer) return true;
    this.end("gone", "Somebody else has signed in in this browser. Open this document again.");
    return false;
  }

  ensureOpen(): Promise<void> {
    if (this.isOver) return Promise.reject(new Error("this document is closed"));
    if (this.isOpen) return Promise.resolve();
    return this.opening ??= new Promise<void>((resolve, reject) => {
      const ws = new WebSocket(this.url);
      this.ws = ws;
      let welcomed = false;
      const receive = (msg: Msg) => {
        if (msg.t === "packet") return (msg.m as Msg[]).forEach(receive);
        if (msg.t === "editing") return void (this.room$.value = msg.on === true);
        if (msg.t === "may") return void (this.may$.value = { read: true, write: msg.write === true, why: msg.why as Why | undefined });
        if (msg.t === "welcome") {
          if (!this.isStill((msg.user as { id?: string } | undefined)?.id)) {
            reject(new Error("signed in as someone else"));
            return this.drop("signed in as someone else");
          }
          welcomed = true;
          this.opening = null;
          if (msg.may) this.may$.value = msg.may as May;
          this.open$.value = true;
          this.beat(ws);
          resolve();
          return this.onOpens.forEach(fn => fn());
        }
        const asked = typeof msg.id === "number" ? this.waiting.get(msg.id) : undefined;
        if (!asked) return this.onMessages.forEach(fn => fn(msg));
        this.waiting.delete(msg.id!);
        if (msg.t === "nack") {
          const refused = new Refused(String(msg.error ?? "refused"), msg.say ? String(msg.say) : null);
          if (refused.code === "too-large") this.full$.value = refused.say ?? "This document is full. Your last change isn’t saved.";
          asked.reject(refused);
        } else {
          if (msg.t === "ack" && msg.dup !== true) this.full$.value = null;
          asked.resolve(msg);
        }
      };
      ws.onmessage = ev => {
        this.heardAt = performance.now();
        let msg: Msg;
        try { msg = JSON.parse(String(ev.data)) as Msg; } catch { return; }
        receive(msg);
      };
      ws.onclose = ev => {
        const how = ENDS[ev.code];
        if (how) this.end(how, ev.reason || "This document is closed to you now.");
        if (!welcomed) reject(new Error(`the live connection didn’t open (${ev.code})`));
        this.lost(ws);
      };
    });
  }

  private beat(ws: WebSocket) {
    clearInterval(this.heartbeat);
    this.heartbeat = setInterval(() => {
      const asked = performance.now();
      // The answer waits behind a large message that is still on its way. Anything heard since shows that the line is there.
      const late = setTimeout(() => { if (this.ws === ws && this.large === 0 && this.heardAt < asked) this.drop("no heartbeat"); }, HEARTBEAT_TIMEOUT_MS);
      this.request({ t: "ping" }).catch(() => {}).finally(() => clearTimeout(late));
    }, HEARTBEAT_MS);
  }

  /** Whether the service answers now. An open connection says little: a dead network may not have been noticed yet. */
  async answers(): Promise<boolean> {
    let late: ReturnType<typeof setTimeout> | undefined;
    const patience = new Promise<false>(resolve => { late = setTimeout(() => resolve(false), HEARTBEAT_TIMEOUT_MS); });
    return Promise.race([this.request({ t: "ping" }).then(() => true, () => false), patience]).finally(() => clearTimeout(late));
  }

  /** Treats the connection as gone now; a dead network may never say so. */
  drop(reason: string) {
    const ws = this.ws;
    if (!ws) return;
    try { ws.close(4000, reason); } catch { /* already closing */ }
    this.lost(ws);
  }

  private lost(ws: WebSocket) {
    if (this.ws !== ws) return;
    this.ws = null;
    this.opening = null;
    clearInterval(this.heartbeat);
    ws.onmessage = ws.onclose = null;
    this.room$.value = true; // the next connection is told anew
    this.open$.value = false;
    for (const { reject } of this.waiting.values()) reject(new Error("connection closed"));
    this.waiting.clear();
    this.onCloses.forEach(fn => fn());
  }

  /** The page was left. */
  close() {
    this.closed = true;
    this.drop("left");
  }

  /** Resolves when the person may write and there is room; rejects if the connection closes first. */
  untilWritable(): Promise<void> {
    const ready = () => this.room$.peek() && this.may$.peek().write;
    if (ready() && this.isOpen) return Promise.resolve();
    return new Promise((resolve, reject) => {
      const offs = [
        this.onClose(() => done(() => reject(new Error("connection closed")))),
        this.room$.subscribe(() => queueMicrotask(look)),
        this.may$.subscribe(() => queueMicrotask(look)),
      ];
      const done = (end: () => void) => { offs.splice(0).forEach(off => off()); end(); };
      const look = () => { if (offs.length && ready() && this.isOpen) done(resolve); };
    });
  }

  pull(msg: Msg): Promise<Msg> {
    return this.patiently(this.request(msg), LARGE_TIMEOUT_MS);
  }

  private async patiently(answer: Promise<Msg>, ms: number): Promise<Msg> {
    this.large += 1;
    const ws = this.ws;
    const patience = setTimeout(() => { if (this.ws === ws) this.drop("a large message did not arrive"); }, ms);
    try { return await answer; }
    finally { clearTimeout(patience); this.large -= 1; }
  }

  private expect(id: number) {
    return new Promise<Msg>((resolve, reject) => this.waiting.set(id, { resolve, reject }));
  }

  request(msg: Msg): Promise<Msg> {
    if (this.ws?.readyState !== WebSocket.OPEN) return Promise.reject(new Error("not connected"));
    const id = this.nextId++;
    const answer = this.expect(id);
    const text = JSON.stringify({ ...msg, id });
    this.ws.send(text);
    return text.length > LARGE ? this.patiently(answer, LARGE_TIMEOUT_MS + text.length / SLOWEST) : answer;
  }

  /** Several edits that are saved together or not at all. Each gets its own answer. */
  together(msgs: Msg[]): Promise<Msg[]> {
    if (!this.isOpen) return Promise.reject(new Error("not connected"));
    const m = msgs.map(msg => ({ ...msg, id: this.nextId++ }));
    const answers = Promise.all(m.map(({ id }) => this.expect(id)));
    this.ws!.send(JSON.stringify({ t: "together", m }));
    return answers;
  }

  send(msg: Msg) {
    if (this.isOpen) this.ws!.send(JSON.stringify(msg));
  }
}
