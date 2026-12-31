// A room is one document: the people connected to it, their presence, and, while
// somebody changes it, its live Yjs documents, which sit in a document thread
// (doc-host.ts). Every read and write of the live documents runs through one
// serial queue, so no one is ever sent state that is not yet committed.
//
// The order for an edit (a "push") is:
//   0. if the document has no room yet, ask for it: memory.ts finds it, or says there is none;
//   1. see from what the log holds (known.ts) whether it brings anything new;
//   2. write it, attributed, to the store in one committed transaction (batched
//      with any other pushes that arrived meanwhile);
//      (an agent's call by itself, and only if what it changes is still as the agent read it: Keeper);
//   3. only then acknowledge it to its sender and relay it to everyone else,
//      in each connection's next packet (packets.ts), and pass it to the live
//      documents if they are loaded.
// If the store write fails, every connection is closed, so each client resyncs
// from what is really stored.
//
// The edit log is the truth and the live documents follow it. No save waits for
// them: they are loaded only when a new stored copy is due, and copies are made
// beside the saves. Whoever opens the document gets the last stored copy as it is,
// and the edits after it.
//
// A document is folded when it has been quiet and memory is needed: its documents
// go, its people stay. With no room to open it, people are told so ("editing"
// off) and stand in line.
import { randomUUID } from "node:crypto";

import * as decoding from "lib0/decoding";
import * as encoding from "lib0/encoding";
import type { WebSocket } from "ws";
import * as Y from "yjs";

import { type DocHost, type OpenDoc, ThreadDied } from "./doc-host.ts";
import { kindOf } from "./kind-of.ts";
import { deletesNothing, Known, reaches } from "./known.ts";
import * as memory from "./memory.ts";
import { metrics } from "./metrics.ts";
import { type MissedEdits, Outbox } from "./packets.ts";
import { MESSAGE, type Share, shareOf, tellWhatWaits } from "./share.ts";
import { BaseReplaced, type CommittedUpdate, CommitWithdrawn, DocumentClosed, type Outline, SLICE, type StoredUpdate, type SmartStore } from "./store.ts";
import { CLOSE, type Close, type May, sayRefused } from "./words.ts";

export type Person = { id: string; name: string };

/**
 * A connection of this service itself, which keeps its own copy of the documents
 * beside the room and writes for somebody (an agent). All of it is
 * called in the turn in which it happens, and must not throw.
 */
export type Keeper = {
  /** Each saved edit, in order; `own`: it came from this connection. Nothing of it is sent on the connection besides. */
  saved: (docId: string, update: Uint8Array, by: string, own: boolean) => void;
  /**
   * Asked right before the edits of one message are written, when `saved` has told everything that is stored:
   * may they still be saved? If not, none of them is.
   */
  may: () => boolean;
  /** A save failed, and what became of it isn't known: its copy may lack something from here on. */
  lost: (why: string) => void;
};

export type Conn = {
  id: string;
  ws: WebSocket;
  user: Person;
  /** What this person may ask of the service, over all their connections. */
  share: Share;
  /** Why edits from here can't be saved just now. Changed by `tellWhatWaits` only, which also tells the page. */
  waits: { noRoom: boolean; tooMuch: boolean };
  awarenessClients: Set<number>;
  /** Set by Room.cut: this person's access ended; nothing more is read from or sent to them. */
  cut?: boolean;
  /**
   * Set by the access rules, only read here: true while this person's access is
   * not confirmed. Their edits then wait, neither saved nor refused, until
   * Room.release, or are dropped by Room.cut or when they leave.
   */
  held?: () => boolean;
  /**
   * Set by the access rules, asked for each edit that arrives: true once Paperclip has said yes
   * to a question that was put after this call. False if they are cut, or gone and nobody answers.
   */
  asked?: () => Promise<boolean>;
  /**
   * Set by the access rules: what this person may do by Paperclip's newest answer, also once this connection has closed.
   * Whoever may not write still gets everybody's edits.
   */
  may?: () => May;
  keeper?: Keeper;
  outbox: Outbox;
  /** When this person last edited the document in this connection; 0 if never. */
  editedAt: number;
  /** `alive`: it only shows that this connection is still there. */
  send: (msg: Record<string, unknown>, alive?: true) => void;
};

/** `group`: what is saved together or not at all: the edits of one message. */
type PendingPush = { bytes: number; conn: Conn; reqId: number; docId: string; opId: string; update: Uint8Array; clientIds: number[]; group: object };

/** What an edit counts among what its page has unanswered (packets.ts), however small it is. */
const costOf = (p: PendingPush) => p.bytes + MESSAGE;

/** What the front thread keeps of a document. `known`: what the log holds; null if that can't be told cheaply, undefined if not looked up yet. */
type LiveDoc = { lastSeq: string; snapshotSeq: string; copyBytes: number; updatesSinceSnapshot: number; bytesSinceSnapshot: number; snapshotTimer: NodeJS.Timeout | null; due: boolean; notBefore: number; known: Known | null | undefined };
type Presence = { clock: number; state: Record<string, unknown> | null; conn: Conn | null; from: Conn; version: number; encoded: Uint8Array };
type Made = { state: Uint8Array; sv: Uint8Array; deletes: Uint8Array; structs: number };
type Covered = { edits: number; bytes: number };
type Pulled = { data: Uint8Array<ArrayBuffer>; sv: string };
/**
 * Large content on its way to people. Its bytes count against the ceiling until
 * the last user lets go; `with` is what it is sent together with, kept as long.
 */
type Shared = { bytes: number; users: number; with?: Shared };
/** A document read to be sent. */
type Whole = Pulled & Shared & { seq: string };
/** The large part of a document as stored, as base64. It never changes, so everyone who opens the document shares it, however long that takes. */
type Base = Shared & { seq: string; data: Promise<Buffer>; timer: NodeJS.Timeout | null };
/** A document as stored, to be sent in parts: the edits after the base and, for a newcomer, the base itself. */
type Stored = Shared & {
  outline: Outline;
  base: Buffer | null;
  /** The deletions the base holds, as they are sent to someone returning. */
  deletes: Buffer;
  /** The edits, as the inside of one JSON list of base64, a buffer for each page read. */
  pages: Buffer[];
  /** Where each edit lies in there, and what somebody has who has all of it; null if it deletes something, which doesn't show in that. */
  edits: { page: number; from: number; to: number; sv: Uint8Array | null }[];
  sv: string | null;
  seq: string;
};
/** Something read once for everyone who asks. Shared only while nothing was relayed since it was begun. */
type Asked<T> = { from: number; read: Promise<T>; timer: NodeJS.Timeout | null };

const DOC_ID = /^[\w:.\-]{1,128}$/;
/** A Smart has two parts, its page and its root. Each part costs a look at the store whenever the document opens. */
const PARTS_MOST = 8;
/** Of one connection: how many cursors it may show, and how much each may say. A larger one shows who is there, and no more. */
const CURSORS_MOST = 4;
const CURSOR_BYTES = 32 * 1024;
/** What one more question of a page counts among what it has unanswered (packets.ts): a whole document is on its way for a pull. */
const PULL_COST = 64 * 1024;
const SEED_COST = 16 * 1024;
/** The page's own name for an edit. It's kept with it. */
const OP_ID_MAX = 200;
const SNAPSHOT_QUIET_MS = Number(process.env.SMARTS_COPY_QUIET_MS ?? 15_000);
/** SMARTS_COPY_EVERY: that many times rarer, for a measurement that no copy may disturb. */
const RARER = Number(process.env.SMARTS_COPY_EVERY ?? 1);
const SNAPSHOT_EVERY_UPDATES = 500 * RARER;
const SNAPSHOT_EVERY_BYTES = 1024 * 1024 * RARER;
/**
 * On a busy document the next copy waits this many times as long as the last
 * one took, up to a limit: copies of a large one would otherwise take a fair part
 * of the core that saves need. The edits after the last copy are cheap to serve.
 */
const SNAPSHOT_REST = 40;
const SNAPSHOT_REST_MAX_MS = 15_000;
/** Saved edits a thread has not taken yet, in bytes: past this the next save waits for it. While the documents are read, no more than this is kept for them. */
const BEHIND_LIMIT = 2 * 1024 * 1024;

export function b64(data: Uint8Array) {
  return Buffer.from(data.buffer, data.byteOffset, data.byteLength).toString("base64");
}

const bufferOf = (d: Uint8Array) => Buffer.from(d.buffer, d.byteOffset, d.byteLength);

export function unb64(data: unknown): Uint8Array {
  if (typeof data !== "string") throw new Error("expected base64 string");
  return new Uint8Array(Buffer.from(data, "base64"));
}

type AwarenessEntry = { clientId: number; clock: number; state: Record<string, unknown> | null };

function decodeAwareness(update: Uint8Array): AwarenessEntry[] {
  const decoder = decoding.createDecoder(update);
  const len = decoding.readVarUint(decoder);
  const out: AwarenessEntry[] = [];
  for (let i = 0; i < len; i++) {
    const clientId = decoding.readVarUint(decoder);
    const clock = decoding.readVarUint(decoder);
    const state = JSON.parse(decoding.readVarString(decoder)) as Record<string, unknown> | null;
    out.push({ clientId, clock, state });
  }
  return out;
}

function encodeEntry(e: AwarenessEntry): Uint8Array {
  const encoder = encoding.createEncoder();
  encoding.writeVarUint(encoder, e.clientId);
  encoding.writeVarUint(encoder, e.clock);
  encoding.writeVarString(encoder, JSON.stringify(e.state));
  return encoding.toUint8Array(encoder);
}

/** A connection as the room keeps it. `send` queues a message for its next packet. */
export function newConn(ws: WebSocket, user: Person): Conn {
  const outbox = new Outbox(ws);
  const conn: Conn = {
    id: randomUUID(),
    ws,
    user,
    share: shareOf(user.id),
    waits: { noRoom: false, tooMuch: false },
    awarenessClients: new Set(),
    outbox,
    editedAt: 0,
    send: (msg, alive) => {
      if (!conn.cut && ws.readyState === ws.OPEN) outbox.reply(JSON.stringify(msg), alive);
    },
  };
  return conn;
}

/** How long a base stays at hand after it was read or last asked for. */
const BASE_MS = 2_000;
const EMPTY_UPDATE = "AAA=";
/** What is kept of each edit beside its text while the edits after a base are at hand (Stored.edits), and what base64 and the list add to it. */
const EDIT_BYTES = 200 + 6;
/** By how much the edits after a base may grow while there is no room to read them yet. */
const HEADROOM = 64 * 1024;
/** The most that is kept of a stored document beside its base: the edits up to `lastSeq`, and what the base holds, as read and as sent. */
const partsBytes = (o: Outline) => Math.ceil((o.tailBytes * 4) / 3) + EDIT_BYTES * o.tailRows + 3 * ((o.sv?.byteLength ?? 0) + (o.deletes?.byteLength ?? 0));
const MORE = Buffer.from('","more":[');
const COMMA = Buffer.from(",");

/** What loading a whole document takes in buffers while it lasts: it is read in slices. */
const loadBytes = (sizes: { snapshotBytes: number; tailBytes: number }[]) => 2 * sizes.reduce((n, d) => n + d.snapshotBytes + d.tailBytes, 0) + 4 * SLICE;

/** Whoever reads something for others keeps it until they have it: they `take` it in the same turn as they get it. */
function take(w: Shared) {
  w.users += 1;
}
function letGo(w: Shared) {
  w.users -= 1;
  if (w.users > 0) return;
  memory.documentSent(w.bytes);
  if (w.with) letGo(w.with);
}

/**
 * The edits somebody with state `sv` may lack, as pieces of the list. Pieces that
 * lie close go together with what is between them: the page makes nothing of an
 * edit it has, and many small pieces cost more to send.
 */
function lacking(s: Stored, sv: Uint8Array): Buffer[] {
  const near = Math.max(1024, s.bytes / 64);
  const runs: { page: number; from: number; to: number }[] = [];
  for (const e of s.edits) {
    if (e.sv !== null && reaches(sv, e.sv)) continue;
    const last = runs.at(-1);
    if (last && last.page === e.page && e.from - last.to <= near) last.to = e.to;
    else runs.push({ page: e.page, from: e.from, to: e.to });
  }
  return runs.flatMap((r, i) => [...(i ? [COMMA] : []), s.pages[r.page].subarray(r.from, r.to)]);
}

/** Documents that a thread has ended under: they get twice the room from the start. Else each time one of them is opened anew, it would end a thread again. */
const tooMuch = new Set<string>();

const idOf = (msg: Record<string, unknown>) => (typeof msg?.id === "number" ? msg.id : -1);

export class Room implements memory.Tenant {
  readonly id: string;
  readonly conns = new Set<Conn>();
  lastUsed = performance.now();
  private readonly store: SmartStore;
  private readonly docs = new Map<string, LiveDoc>();
  /** Every document this document was seen to have, live or not: what a receiver that fell behind may have missed. */
  private readonly docIds = new Set<string>();
  /** The thread that holds this document's documents; null while it is folded. */
  private host: DocHost | null = null;
  private wasOpen = false;
  /** False once people were told there is no room to edit, until there is. */
  private editing = true;
  private readonly bases = new Map<string, Base>();
  private readonly outlines = new Map<string, Asked<Outline>>();
  /** For those returning, and for newcomers. */
  private readonly tails = new Map<string, Asked<Stored>>();
  private readonly wholes = new Map<string, Asked<Stored>>();
  /** The live documents: not loaded, being loaded (edits saved meanwhile wait in `after`), or loaded. */
  private live: "no" | "loading" | "yes" = "no";
  private after: { doc: string; update: Uint8Array }[] = [];
  private afterDropped = false;
  private loading: Promise<void> | null = null;
  private behindBytes = 0;
  private copying = false;
  private readonly presence = new Map<number, Presence>();
  private presenceVersion = 0;
  private readonly presenceSeen = new WeakMap<Conn, number>();
  /** The number of the last edit sent to anyone here. */
  private lastSent = 0;
  private chain: Promise<unknown> = Promise.resolve();
  private jobs = 0;
  private pending: PendingPush[] = [];
  /** The edits of the save under way. */
  private saving: PendingPush[] = [];
  /** Edits of people whose access is not confirmed just now (Conn.held), in the order they came. */
  private parked: PendingPush[] = [];
  /** Their claims on the seed and "it is stored" (seed, seeded), which write to the store too. */
  private parkedSeeds: { conn: Conn; again: () => void }[] = [];
  private drainScheduled = false;
  /** The connection that holds the seed grant in this process, if any. */
  private seedHolder: string | null = null;
  private readonly onEmpty: (room: Room) => void;

  constructor(id: string, store: SmartStore, onEmpty: (room: Room) => void) {
    this.id = id;
    this.deaths = tooMuch.has(id) ? 1 : 0;
    this.store = store;
    this.onEmpty = onEmpty;
  }

  /** Runs fn after everything queued before it on this room. */
  private run<T>(fn: () => Promise<T>): Promise<T> {
    this.jobs += 1;
    const p = this.chain.then(fn).finally(() => (this.jobs -= 1));
    this.chain = p.catch(() => undefined);
    return p;
  }

  // ---- open, folded, and in between (memory.ts asks and tells) ----

  /** The thread that has room for this document's documents; null if there is none. It does not load them. Runs in the queue. */
  private async open(called = false): Promise<DocHost | null> {
    if (this.host && !this.host.dead) return this.host;
    if (this.lost && this.inLine && !called) return null; // memory.ts calls when there may be room
    if (this.host) {
      // Its thread died. Any save it was waiting for has settled by now (same queue), so the store has everything.
      this.threadDied();
      this.lost = true;
      this.closed();
    }
    const started = performance.now();
    const sizes = await this.store.sizes(this.id);
    // Each time its thread died under it, it is taken to need that much more, until there is no room for it.
    const cost = (1 + this.deaths) * sizes.reduce((n, d) => n + memory.costMb({ structs: d.structs ?? undefined, bytes: d.structs === null ? d.snapshotBytes + d.tailBytes : d.snapshotBytes }) + (d.tailRows * 480 + d.tailBytes) / 1048576, 0);
    this.lastUsed = performance.now();
    const need = [Math.max(0.1, cost), loadBytes(sizes)] as const;
    const host = await memory.place(this, ...need);
    if (!host) {
      metrics.noRoom += 1;
      if (!this.lost) this.tellEditing(false);
      this.inLine = true;
      memory.waitInLine(this, ...need);
      return null;
    }
    try {
      // What a save has to know, before anyone is told that they can edit.
      for (const { docId } of sizes) await this.learn(docId);
    } catch (err) {
      // It had its turn, and the store could not be read: it keeps its place and is tried again, without anyone asking.
      memory.release(this);
      this.inLine = this.conns.size > 0;
      if (this.inLine) memory.backInLine(this, ...need);
      throw err;
    }
    if (host.dead) {
      this.threadDied(); // it ended while that was read
      return this.open(true);
    }
    this.lost = this.inLine = false;
    this.host = host;
    this.lastUsed = performance.now();
    metrics.recordOpen(performance.now() - started);
    if (this.wasOpen) metrics.woken += 1;
    this.wasOpen = true;
    this.tellEditing(true);
    return host;
  }

  /** Loads every document from the store into the thread, once. Runs beside the queue: edits saved meanwhile follow. */
  private load(): Promise<void> {
    if (this.live === "yes") return Promise.resolve();
    return (this.loading ??= this.loadNow().finally(() => (this.loading = null)));
  }

  private async loadNow() {
    const host = this.host;
    if (!host || host.dead) throw new ThreadDied("no thread has room for it");
    const bytes = loadBytes(await this.store.sizes(this.id)); // it may have grown since it got its seat
    if (!memory.passes(this, bytes)) throw new Error("too large to load beside the others just now");
    // Before anything is kept for it: saved edits wait in `after` only while it is read.
    const release = await memory.buffers(bytes);
    let releaseMore = () => {};
    try {
      if (this.host !== host || host.dead) throw new ThreadDied("folded meanwhile");
      this.live = "loading";
      const docs: OpenDoc[] = [];
      const read = new Map<string, string>(); // up to which edit, by document
      // It may have grown again while it waited: that is counted first, and no more than that is read. The rest follows.
      const sizes = await this.store.sizes(this.id);
      const now = loadBytes(sizes);
      if (now > bytes) {
        if (!memory.passes(this, now)) throw new Error("grown too large to load beside the others just now");
        releaseMore = memory.moreBuffers(now - bytes);
      }
      for (const { docId, lastSeq } of sizes) {
        const l = await memory.largeRead(() => this.store.load(this.id, docId, lastSeq));
        this.docIds.add(docId);
        read.set(docId, l.lastSeq);
        docs.push({ doc: docId, updates: [...(l.snapshot ? [l.snapshot] : []), ...l.updates] as OpenDoc["updates"] });
      }
      if (this.host !== host || host.dead) throw new ThreadDied("folded meanwhile");
      const size = await host.ask<{ structs: number; bytes: number }>({ op: "open", document: this.id, docs }, docs.flatMap((d) => d.updates.map((u) => u.buffer)));
      while (this.afterDropped) await this.readAfter(host, read);
      if (this.host !== host || host.dead) throw new ThreadDied("folded meanwhile");
      // In one turn, so every edit saved since the read follows, in order. One that was read too changes nothing.
      this.live = "yes";
      this.follow(this.takeAfter());
      memory.resize(this, memory.costMb(size));
      this.openBytes = size.bytes;
      this.structs = size.structs;
    } catch (err) {
      if (this.host === host) {
        this.live = "no";
        this.takeAfter();
      }
      throw err;
    } finally {
      release();
      releaseMore();
    }
  }

  /** More was saved while the documents were read than is kept for them: takes that from the log, a page at a time. What is saved from here on is kept again. */
  private async readAfter(host: DocHost, read: Map<string, string>) {
    this.takeAfter();
    for (const { docId } of await this.store.sizes(this.id)) {
      const pages = this.store.editsSince(this.id, docId, read.get(docId) ?? "0");
      for (;;) {
        const next = await memory.largeRead(() => pages.next());
        if (next.done) break;
        const page = next.value;
        await host.ask({ op: "apply", document: this.id, edits: page.map((e) => ({ doc: docId, update: e.update })) });
        memory.traffic(4 * page.reduce((n, e) => n + e.update.byteLength, 0));
        read.set(docId, page.at(-1)!.seq);
      }
    }
  }

  /** The edits saved while the documents were read; they are kept no longer. */
  private takeAfter() {
    const edits = this.after;
    this.after = [];
    this.afterDropped = false;
    this.behind(-edits.reduce((n, e) => n + e.update.byteLength, 0));
    return edits;
  }

  /** Saved edits that the live documents have not taken yet, in bytes. They count against the ceiling, and past BEHIND_LIMIT the next save waits. */
  private behind(bytes: number) {
    this.behindBytes += bytes;
    memory.records(bytes);
  }

  /** Passes saved edits on to the live documents; nobody waits for the answer. */
  private follow(edits: { doc: string; update: Uint8Array }[]) {
    if (edits.length === 0 || this.live === "no") return;
    const bytes = edits.reduce((n, e) => n + e.update.byteLength, 0);
    if (this.live === "loading") {
      if (this.afterDropped) return;
      this.after.push(...edits);
      this.behind(bytes);
      if (this.behindBytes <= BEHIND_LIMIT) return;
      // No save waits for this: the log has them, and they are read from there (readAfter).
      this.takeAfter();
      this.afterDropped = true;
      return;
    }
    const host = this.host;
    if (!host || host.dead) return;
    this.behind(bytes);
    this.openBytes += bytes; // at most; the next copy tells
    this.caught = host
      .ask<{ structs: number }>({ op: "apply", document: this.id, edits })
      .then((a) => void (this.structs = a.structs))
      .catch((err) => {
        // The log has them. A document that can't take an edit is loaded again when it is next needed.
        if (!(err instanceof ThreadDied)) console.error(`[smarts ${this.id}] an edit did not apply`, kindOf(err));
        if (this.host === host) this.live = "no";
      })
      .finally(() => this.behind(-bytes));
  }
  private caught: Promise<void> = Promise.resolve();
  private openBytes = 0;
  private structs = 0;
  private deaths: number;
  private threadDied() {
    this.deaths += 1;
    if (tooMuch.size >= 1_000) tooMuch.delete(tooMuch.values().next().value!);
    tooMuch.add(this.id);
  }
  /** Its thread ended under it, and there is no other yet. People were let in, so their saves go on: only new stored copies wait. */
  private lost = false;
  private inLine = false;

  private closed() {
    this.host = null;
    this.live = "no";
    this.takeAfter();
    memory.release(this);
  }

  idle() {
    return this.host !== null && !this.copying && !this.loading && this.jobs === 0 && this.pending.length === 0 && this.parked.length === 0;
  }

  editedAt() {
    let at = 0;
    for (const c of this.conns) at = Math.max(at, c.editedAt);
    return at;
  }

  roomAgain() {
    void this.openAgain();
  }

  private async openAgain() {
    if (this.jobs > 0 && !this.host && this.editing) return; // on its way already
    if ((this.host && !this.host.dead) || this.conns.size === 0) return;
    await this.run(() => this.open(true)).catch((err) => console.error(`[smarts ${this.id}] could not open`, kindOf(err)));
  }

  fold(): Promise<void> {
    return this.run(() => this.foldNow());
  }

  /** Saves a snapshot of what is newer than the last one, then gives the documents up. The edit log already has everything. */
  private async foldNow() {
    const host = this.host;
    if (!host) return;
    const states: (Made & { docId: string; seq: string; of: Covered })[] = [];
    const release = await memory.buffers(2 * this.openBytes);
    try {
      if (!host.dead && this.live === "yes") {
        for (const [docId, doc] of this.docs) {
          if (doc.lastSeq === doc.snapshotSeq) continue;
          const seq = doc.lastSeq;
          const of = { edits: doc.updatesSinceSnapshot, bytes: doc.bytesSinceSnapshot };
          states.push({ ...(await host.ask<Made>({ op: "snapshot", document: this.id, doc: docId })), docId, seq, of });
        }
        await host.ask({ op: "close", document: this.id });
      }
    } catch (err) {
      if (!(err instanceof ThreadDied)) console.error(`[smarts ${this.id}] fold without a snapshot`, kindOf(err));
    }
    this.closed();
    metrics.folded += 1;
    try {
      for (const s of states) await this.written(s.docId, s.seq, s, s.of);
    } catch (err) {
      console.error(`[smarts ${this.id}] snapshot not written`, kindOf(err));
    } finally {
      release();
    }
  }

  private tellEditing(on: boolean) {
    if (this.editing === on) return;
    this.editing = on;
    for (const c of this.conns) tellWhatWaits(c, { noRoom: !on });
  }

  // ---- people ----

  join(conn: Conn) {
    this.conns.add(conn);
    conn.outbox.source = {
      presence: () => this.presenceFor(conn),
      missed: (seq) => this.missedBy(conn, seq),
    };
    conn.share.joins(conn);
    if (this.presence.size) conn.outbox.cursors();
    if (!this.editing) tellWhatWaits(conn, { noRoom: true });
    else if (!this.host && this.jobs === 0) setImmediate(() => memory.openAhead(() => this.openAgain()));
  }

  /**
   * Ends one connection's access now. Synchronous: once this returns, nothing
   * more is sent on it and nothing it sends is read.
   *   - Everything queued for it is dropped.
   *   - Its edits that are not committed are refused: they are not stored and
   *     nobody sees them. An edit whose COMMIT was already on its way to
   *     Postgres stands like any earlier edit, but is not acknowledged to it.
   *   - Its presence leaves the document.
   *   - Its socket closes with 4403 and the reason in words, and the client stops
   *     reconnecting. If earlier bytes are still stuck in the socket (a stalled
   *     receiver), a close frame would only follow them, so the socket is
   *     destroyed instead: that client sees a plain drop, and the door refuses it.
   */
  cut(conn: Conn, close: Close) {
    if (conn.cut) return;
    conn.cut = true;
    this.pending = this.pending.filter((p) => p.conn !== conn);
    this.leave(conn);
    if (conn.ws.bufferedAmount > 0) conn.ws.terminate();
    else conn.ws.close(close.code, close.say);
  }

  /** Ends it for everyone here: the document is gone, or the service is. What isn't committed is refused. */
  cutAll(close: Close) {
    for (const c of [...this.conns]) this.cut(c, close);
  }

  /** Saves everything that has arrived so far, and then nothing more until the returned function is called: what comes meanwhile waits. */
  async standStill(): Promise<() => void> {
    await Promise.all(this.arriving);
    let go!: () => void;
    const until = new Promise<void>((done) => (go = done));
    await new Promise<void>((begun) => void this.run(() => (begun(), until)));
    return go;
  }

  /** Once everything that has arrived so far is saved or refused. It only looks on: two who wait here at once would else wait for each other, for ever. */
  async settled() {
    while (this.arriving.size || this.jobs > 0 || this.pending.length) {
      await Promise.all(this.arriving);
      await this.chain;
    }
  }

  /**
   * The same for one person or agent on all their connections, also one that ended
   * by itself a moment ago: what it sent before is on its way to COMMIT all the same.
   */
  cutPerson(userId: string, close: Close) {
    const theirs = new Set([...this.conns, ...[...this.pending, ...this.saving].map((p) => p.conn)]);
    for (const c of theirs) if (c.user.id === userId) this.cut(c, close);
  }

  /**
   * This person's access is confirmed again: saves what waited, in order. If
   * they are held again before it is saved, it waits again.
   */
  release(conn: Conn) {
    if (conn.cut || conn.held?.()) return;
    const theirs = this.parked.filter((p) => p.conn === conn);
    if (theirs.length > 0) {
      this.parked = this.parked.filter((p) => p.conn !== conn);
      // Before anything newer of theirs that is already waiting for the next save.
      this.pending = [...theirs, ...this.pending];
      this.scheduleDrain();
    }
    // After their edits, which are first in the queue now.
    const seeds = this.parkedSeeds.filter((s) => s.conn === conn);
    if (seeds.length === 0) return;
    this.parkedSeeds = this.parkedSeeds.filter((s) => s.conn !== conn);
    for (const s of seeds) s.again();
  }

  /**
   * Sets aside the edits of people who are held (and whatever follows an edit already set aside); returns the rest.
   * Each person is asked for once: their access may run out while this goes on, and one edit of two that belong together would go alone.
   */
  private setHeldAside(batch: PendingPush[]): PendingPush[] {
    const aside = new Set(this.parked.map((q) => q.conn));
    for (const conn of new Set(batch.map((p) => p.conn))) if (conn.held?.()) aside.add(conn);
    return batch.filter((p) => {
      if (!aside.has(p.conn)) return true;
      // Gone while unconfirmed: nobody will confirm them here again. Their own page still has the edit.
      if (this.conns.has(p.conn)) this.parked.push(p);
      return false;
    });
  }

  leave(conn: Conn) {
    if (!this.conns.delete(conn)) return;
    this.parked = this.parked.filter((p) => p.conn !== conn);
    this.parkedSeeds = this.parkedSeeds.filter((s) => s.conn !== conn);
    conn.outbox.close();
    conn.share.leaves(conn);
    let gone = false;
    for (const clientId of conn.awarenessClients) {
      const cur = this.presence.get(clientId);
      if (cur && cur.conn === conn) {
        this.setPresence({ clientId, clock: cur.clock + 1, state: null }, conn);
        gone = true;
      }
    }
    if (gone) for (const c of this.conns) c.outbox.cursors();
    this.dropSeenDepartures();
    if (this.seedHolder === conn.id) {
      // After every edit it already sent (same queue): if it left before saying
      // its seed is stored, the grant goes back and waiting devices may claim it.
      // Waiting devices are told even if the database cannot record the release:
      // a grant whose holder is gone is claimable anyway (claimSeed checks which
      // holders are still connected), so they may simply ask again.
      void this.run(async () => {
        if (this.seedHolder !== conn.id) return;
        this.seedHolder = null;
        try {
          await this.store.releaseSeed(this.id, conn.id);
        } catch (err) {
          console.error(`[smarts ${this.id}] seed release not recorded`, kindOf(err));
        }
        this.notify({ t: "seed-changed", done: false }, null);
      }).catch((err) => console.error(`[smarts ${this.id}] seed release failed`, kindOf(err)));
    }
    if (this.conns.size === 0) {
      memory.leaveLine(this);
      this.dropStored();
      const last = Promise.all(this.arriving).then(() => this.run(async () => undefined)).then(() => this.copyAll()); // a stored copy of everything, for whoever opens it next
      const closing = ++this.closings;
      void last.then(() => this.run(async () => {
        if (this.conns.size > 0 || closing !== this.closings) return;
        await this.foldNow();
        if (this.conns.size > 0) return this.roomAgain();
        // Someone came and left meanwhile, and their edit may be waiting behind this. Their leaving closes the room, after it.
        if (closing !== this.closings) return;
        memory.forget(this);
        for (const p of this.presence.values()) this.countPresence(-p.encoded.byteLength);
        this.presence.clear();
        this.editing = true;
        this.forgetDocs();
        this.onEmpty(this);
      })).catch((err) => console.error(`[smarts ${this.id}] closing failed`, kindOf(err)));
    }
  }

  private closings = 0;

  private notify(msg: Record<string, unknown>, except: Conn | null) {
    for (const c of this.conns) if (c !== except) c.send(msg);
  }

  /** Puts one saved edit in the outbox of everyone but its sender. A keeper is told at once, also of its own. */
  private relay(docId: string, update: Uint8Array, seq: number, by: string, sender: Conn) {
    const text = editMessage(docId, b64(update), seq, by);
    this.lastSent = seq;
    for (const c of this.conns) {
      if (c.keeper) c.keeper.saved(docId, update, by, c === sender);
      else if (c !== sender) c.outbox.edit(text, seq);
    }
  }

  /**
   * The next saved edits after `seq` that this connection did not make itself,
   * read back from the log, but none beyond the last one relayed so far: a later
   * one may be saved already and is about to be relayed, and would come twice.
   */
  private async missedBy(conn: Conn, seq: number): Promise<MissedEdits> {
    const through = this.lastSent;
    // A few at a time, like all large reads, so that many people catching up leave the database connections to saves.
    const rows = await memory.largeRead(() => this.store.editsAfter(this.id, [...this.docIds], seq, through));
    const upTo = rows.at(-1)?.seq ?? through;
    // Their bytes, once. Uncounted, twelve people catching up took 180 MB at the peak; counted once, 40; counted eight times,
    // as all the forms they pass through, 75, and this thread stood still six times as often to collect.
    memory.traffic(rows.reduce((n, r) => n + r.update.byteLength, 0));
    return {
      messages: rows.filter((r) => r.connectionId !== conn.id).map((r) => ({ text: editMessage(r.docId, b64(r.update), r.seq, r.by), seq: r.seq })),
      upTo,
      // Asked in the same turn as the connection is switched back to live edits, so none falls between.
      caughtUp: () => upTo === this.lastSent,
    };
  }

  handle(conn: Conn, msg: Record<string, unknown>) {
    if (conn.cut) return;
    const reqId = idOf(msg);
    switch (msg.t) {
      case "pull":
        return this.pull(conn, reqId, msg);
      case "push":
        return this.push(conn, [msg]);
      case "together":
        return this.push(conn, Array.isArray(msg.m) ? msg.m : []);
      case "aw":
        return this.awareness(conn, msg);
      case "seed":
        return this.claim(conn, () => this.seed(conn, reqId));
      case "seeded":
        return this.claim(conn, () => this.seeded(conn, reqId));
      case "ping":
        return conn.send({ t: "pong", id: reqId, at: Date.now() }, true);
      default:
        return conn.send({ t: "error", id: reqId, error: "unknown message" });
    }
  }

  private pull(conn: Conn, reqId: number, msg: Record<string, unknown>) {
    const docId = String(msg.doc ?? "");
    if (!DOC_ID.test(docId)) return this.nack(conn, reqId, "bad doc id");
    let sv: Uint8Array;
    try {
      sv = unb64(msg.sv);
      Y.decodeStateVector(sv);
    } catch {
      return this.nack(conn, reqId, "bad state vector");
    }
    // Until it has left: whoever asks again and again without reading the answers isn't read any more either.
    conn.outbox.request(PULL_COST);
    const left = () => conn.outbox.request(-PULL_COST);
    if (msg.parts === true) {
      const answer = () => this.sendParts(conn, reqId, docId, sv, left);
      memory.serve(() => answer().catch((err) => {
        if (!(err instanceof BaseReplaced)) throw err;
        this.dropStored(); // a newer copy took its place while it was read: that one, then
        return answer();
      })).catch((err) => {
        left();
        this.nack(conn, reqId, "pull failed");
        console.error(`[smarts ${this.id}] pull failed`, kindOf(err));
      });
      return;
    }
    memory.serve(() => this.readForSending(docId, sv))
      .then((p) => {
        take(p);
        conn.outbox.document({
          sent: () => (left(), letGo(p)),
          head: `{"t":"pulled","id":${reqId},"doc":${JSON.stringify(docId)},"data":"`,
          bodies: [bufferOf(p.data)],
          tail: `","sv":"${p.sv}","seq":${JSON.stringify(p.seq)}}`,
        });
        this.andAfter(conn, docId, p.seq);
      })
      .catch((err) => {
        left();
        this.nack(conn, reqId, "pull failed");
        console.error(`[smarts ${this.id}] pull failed`, kindOf(err));
      });
  }

  /**
   * Answers with the document as it is stored: `data`, then the edits after it
   * in `more`. Nothing is merged here, so it costs the service about the same
   * however large the document is. `sv` is null if telling it would mean
   * reading the document: the receiver then takes it from what it got.
   */
  private async sendParts(conn: Conn, reqId: number, docId: string, sv: Uint8Array, left: () => void) {
    const head = `{"t":"pulled","id":${reqId},"doc":${JSON.stringify(docId)},"data":"`;
    if (sv.byteLength > 1) {
      if (await this.sendMissing(conn, head, docId, sv, left)) return;
      // They lack part of the copy itself. Working out which part is dear: done if nobody else waits, else they get all of it.
      if ((this.live === "yes" && !this.host?.dead) || (memory.readerFree() && memory.buffersFit(memory.MERGE * (await this.sizeOf(docId))))) {
        const p = await this.readForSending(docId, sv);
        take(p);
        conn.outbox.document({ sent: () => (left(), letGo(p)), head, bodies: [bufferOf(p.data), MORE], tail: `],"sv":"${p.sv}","seq":${JSON.stringify(p.seq)}}` });
        this.andAfter(conn, docId, p.seq);
        return;
      }
    }
    const s = await this.ask(this.wholes, docId, () => this.readStoredParts(docId, true));
    take(s);
    conn.outbox.document({ sent: () => (left(), letGo(s)), head, bodies: [...(s.base ? [s.base] : []), MORE, ...s.pages], tail: this.ending(s) });
    this.andAfter(conn, docId, s.seq);
  }

  /**
   * Called as an answer is queued that holds a document up to `seq`. Edits saved
   * while it was read were sent before it, and the editor's sync engine lets go of
   * an edit to a document it still waits for: so those are sent once more, after it.
   */
  private andAfter(conn: Conn, docId: string, seq: string) {
    if (Number(this.docs.get(docId)?.lastSeq ?? 0) > Number(seq)) conn.outbox.since(Number(seq));
  }

  private readonly ending = (s: Stored) => `],"sv":${s.sv === null ? null : `"${s.sv}"`},"seq":${JSON.stringify(s.seq)}}`;

  /** For someone returning who has all of the copy but perhaps its deletions: those, and the edits after it that they may lack. False if they lack more. */
  private async sendMissing(conn: Conn, head: string, docId: string, sv: Uint8Array, left: () => void): Promise<boolean> {
    const has = (o: Outline) => o.sv !== null && o.deletes !== null && reaches(sv, o.sv);
    if (!has(await this.ask(this.outlines, docId, () => this.store.outline(this.id, docId)))) return false;
    const s = await this.ask(this.tails, docId, () => this.readStoredParts(docId, false));
    if (!has(s.outline)) return false; // a newer copy meanwhile
    take(s);
    conn.outbox.document({ sent: () => (left(), letGo(s)), head, bodies: [s.deletes, MORE, ...lacking(s, sv)], tail: this.ending(s) });
    this.andAfter(conn, docId, s.seq);
    return true;
  }

  /** Reads once for everyone who asks while nothing new is relayed, and keeps it a moment for the next. */
  private ask<T extends Outline | Stored>(kept: Map<string, Asked<T>>, docId: string, read: () => Promise<T>): Promise<T> {
    const a = kept.get(docId);
    // A client may ask for a document before it listens for edits, so the answer has to be as new as the question.
    if (a && a.from === this.lastSent) return a.read;
    this.forget(kept, docId);
    const mine: Asked<T> = { from: this.lastSent, read: read(), timer: null };
    kept.set(docId, mine);
    mine.read.then(
      () => {
        if (kept.get(docId) !== mine) return;
        mine.timer = setTimeout(() => kept.get(docId) === mine && this.forget(kept, docId), BASE_MS);
        mine.timer.unref();
      },
      () => void (kept.get(docId) === mine && kept.delete(docId)),
    );
    return mine.read;
  }

  private forget<T extends Outline | Stored>(kept: Map<string, Asked<T>>, docId: string) {
    const a = kept.get(docId);
    if (!a) return;
    kept.delete(docId);
    if (a.timer) clearTimeout(a.timer);
    a.read.then((s) => "users" in s && letGo(s), () => undefined);
  }

  /** What was read to be sent is not at hand any more: whoever asks next gets what is stored then. */
  private dropStored() {
    for (const docId of [...this.outlines.keys()]) this.forget(this.outlines, docId);
    for (const docId of [...this.tails.keys()]) this.forget(this.tails, docId);
    for (const docId of [...this.wholes.keys()]) this.forget(this.wholes, docId);
    for (const docId of [...this.bases.keys()]) this.dropBase(docId);
  }

  /**
   * Reads what is stored of a document. Room for all of it is asked for in one go
   * and kept until the last receiver has it: nobody waits for room while keeping
   * some, or two could wait for each other, and nothing is kept without counting.
   */
  private async readStoredParts(docId: string, whole: boolean): Promise<Stored> {
    for (let round = 1; ; round++) {
      const outline = await this.store.outline(this.id, docId);
      const s: Stored = { outline, base: null, deletes: Buffer.alloc(0), pages: [], edits: [], sv: null, seq: outline.baseSeq ?? "0", bytes: 0, users: 1 }; // the room's own hold
      if (outline.baseSeq === null) return { ...s, base: Buffer.from(EMPTY_UPDATE), sv: "AA==" };
      this.docIds.add(docId);
      s.bytes = partsBytes(outline) + HEADROOM;
      const base = await this.roomFor(s, docId, whole);
      try {
        // More may have been written while this waited, and whoever asks is owed all of it. No more is read than there is room for.
        const now = await this.store.outline(this.id, docId);
        const bytes = partsBytes(now);
        if (now.baseSeq !== outline.baseSeq || (bytes > s.bytes && round < 4)) {
          letGo(s); // a newer copy took its place, or this one has grown by more than was allowed for: room for that, then
          continue;
        }
        memory.settle(s.bytes, bytes); // after four rounds of heavy writing it is counted first and read all the same
        s.bytes = bytes;
        s.outline = now;
        if (!whole && now.deletes) s.deletes = Buffer.from(b64(now.deletes));
        await this.readPages(docId, s);
        if (base) s.base = await base.data;
      } catch (err) {
        letGo(s);
        throw err;
      }
      return s;
    }
  }

  /** Waits until there is room for the edits and, if asked for, the base, which others may be reading or have at hand. */
  private async roomFor(s: Stored, docId: string, whole: boolean): Promise<Base | null> {
    const size = Math.ceil(s.outline.baseBytes / 3) * 4;
    const atHand = () => (whole && this.bases.get(docId)?.seq === s.outline.baseSeq ? this.bases.get(docId)! : null);
    for (;;) {
      const had = atHand();
      const bytes = s.bytes + (whole && !had ? size : 0);
      if (bytes > 0) await memory.documentRoom(bytes);
      if (!whole) return null;
      let base = atHand();
      if (base && !had) memory.documentSent(size); // somebody else began to read it meanwhile
      if (!base && had) {
        memory.documentSent(s.bytes); // it was let go of meanwhile: room for both, then
        continue;
      }
      if (base?.timer) this.keepBase(docId, base);
      base ??= this.readBase(docId, s.outline, size);
      take(base);
      s.with = base;
      return base;
    }
  }

  private async readPages(docId: string, s: Stored) {
    const known = s.outline.sv && new Known(s.outline.sv);
    if (s.outline.tailRows > 0) {
      for await (const page of this.store.editsSince(this.id, docId, s.seq, s.outline.lastSeq)) {
        const texts = page.map((e) => `"${b64(e.update)}"`);
        let at = s.pages.length ? 1 : 0; // the comma between pages
        for (const [i, e] of page.entries()) {
          known?.add(e.update);
          s.edits.push({ page: s.pages.length, from: at, to: at + texts[i].length, sv: deletesNothing(e.update) ? Y.encodeStateVector(Y.parseUpdateMeta(e.update).to) : null });
          at += texts[i].length + 1;
        }
        s.pages.push(Buffer.from((s.pages.length ? "," : "") + texts.join(","), "latin1"));
        memory.traffic(4 * s.pages.at(-1)!.byteLength);
        s.seq = page.at(-1)!.seq;
      }
    }
    if (known) s.sv = b64(known.stateVector());
  }

  /** Reads the base, for which there is room; the room keeps it a moment after it was read or last asked for. */
  private readBase(docId: string, outline: Outline, size: number): Base {
    this.dropBase(docId);
    metrics.basesRead += 1;
    const read = async () => {
      const data = Buffer.from(new ArrayBuffer(size));
      // First room for the slices, then a turn to read: whoever has a turn waits for nothing but the database.
      const release = await memory.buffers(4 * Math.min(SLICE, outline.baseBytes));
      try {
        await memory.largeRead(() => this.store.base(this.id, docId, outline, (piece, at) => data.write(piece, at, "latin1")));
      } finally {
        release();
      }
      memory.traffic(4 * size);
      return data;
    };
    const b: Base = { seq: outline.baseSeq!, bytes: size, users: 1, data: read(), timer: null };
    this.bases.set(docId, b);
    b.data.then(
      () => this.bases.get(docId) === b && this.keepBase(docId, b),
      () => void (this.bases.get(docId) === b && this.dropBase(docId)),
    );
    return b;
  }

  private keepBase(docId: string, b: Base) {
    if (b.timer) clearTimeout(b.timer);
    b.timer = setTimeout(() => this.bases.get(docId) === b && this.dropBase(docId), BASE_MS);
    b.timer.unref();
  }

  private dropBase(docId: string) {
    const b = this.bases.get(docId);
    if (!b) return;
    this.bases.delete(docId);
    if (b.timer) clearTimeout(b.timer);
    letGo(b);
  }

  private async readForSending(docId: string, sv: Uint8Array): Promise<Whole> {
    // As base64. A returning person usually lacks little, but may lack all of it.
    const most = async () => Math.ceil(((await this.sizeOf(docId)) * 4) / 3) + 1024;
    let expected = await most();
    await memory.documentRoom(expected);
    let p: Pulled & { seq: string };
    try {
      const now = await most(); // it may have grown while this waited: that is counted before it is read
      memory.settle(expected, now);
      expected = now;
      p = await this.readDoc(docId, sv);
    } catch (err) {
      memory.documentSent(expected);
      throw err;
    }
    memory.settle(expected, p.data.byteLength);
    memory.traffic(4 * p.data.byteLength);
    const w: Whole = { ...p, bytes: p.data.byteLength, users: 1 }; // this function's own hold, given up once the first receivers have theirs
    setImmediate(() => letGo(w));
    return w;
  }

  /** What each document takes stored, as last seen. */
  private readonly storedBytes = new Map<string, number>();
  private async sizeOf(docId: string): Promise<number> {
    for (const d of await this.store.sizes(this.id)) this.storedBytes.set(d.docId, d.snapshotBytes + d.tailBytes);
    return this.storedBytes.get(docId) ?? 0;
  }

  private async readDoc(docId: string, sv: Uint8Array): Promise<Pulled & { seq: string }> {
    if (this.live === "yes" && this.host && !this.host.dead) {
      try {
        return await (async () => {
          if (!this.host) throw new ThreadDied("folded meanwhile");
          const seq = this.docs.get(docId)?.lastSeq ?? "0"; // passed on to the thread before this is asked; what is saved from here on isn't in the answer
          const p = await this.host.ask<Pulled>({ op: "pull", document: this.id, doc: docId, sv });
          return { ...p, seq };
        })();
      } catch (err) {
        if (!(err instanceof ThreadDied)) throw err;
      }
    }
    // Folded, opening, or no room: the stored copy. It holds only saved edits, so it needs no queue.
    try {
      return await this.readStored(docId, sv);
    } catch (err) {
      // The reader thread ended under it (its heap was full). Nothing is lost: ask the next one, once.
      if (!(err instanceof ThreadDied)) throw err;
      return this.readStored(docId, sv);
    }
  }

  private readStored(docId: string, sv: Uint8Array): Promise<Pulled & { seq: string }> {
    return memory.withReader(async (reader) => {
      const stored = async () => {
        const size = (await this.store.sizes(this.id)).find((d) => d.docId === docId);
        const bytes = (size?.snapshotBytes ?? 0) + (size?.tailBytes ?? 0);
        this.storedBytes.set(docId, bytes);
        return { bytes, lastSeq: size?.lastSeq ?? "0" };
      };
      const { bytes } = await stored();
      const release = await memory.buffers(memory.MERGE * bytes);
      const now = await stored().catch((err) => (release(), Promise.reject(err))); // it may have grown while this waited: counted first, and no more is read
      const releaseMore = memory.moreBuffers(memory.MERGE * Math.max(0, now.bytes - bytes));
      try {
        const l = await this.store.load(this.id, docId, now.lastSeq);
        const updates = [...(l.snapshot ? [l.snapshot] : []), ...l.updates] as OpenDoc["updates"];
        const p = await reader.ask<Pulled>({ op: "copy", updates, sv }, updates.map((u) => u.buffer));
        return { ...p, seq: l.lastSeq };
      } finally {
        release();
        releaseMore();
      }
    });
  }

  private nack(conn: Conn, id: number, error: string, say = sayRefused(error)) {
    conn.send({ t: "nack", id, error, say });
  }

  /** The edits of one message: saved together, or none of them. */
  private push(conn: Conn, msgs: Record<string, unknown>[]) {
    const group = {};
    const edits: PendingPush[] = [];
    let bad: string | null = null;
    for (const msg of msgs) {
      const docId = String(msg?.doc ?? "");
      const opId = String(msg?.op ?? "");
      if (msg?.t !== "push" || !DOC_ID.test(docId) || !opId || opId.length > OP_ID_MAX) bad ??= "bad push";
      else
        try {
          const update = unb64(msg.data);
          // Decodes the whole update before anything touches the document; throws if malformed.
          const clientIds = [...Y.parseUpdateMeta(update).to.keys()];
          edits.push({ bytes: update.byteLength, conn, reqId: idOf(msg), docId, opId, update, clientIds, group });
        } catch {
          bad ??= "malformed update";
        }
    }
    if (bad !== null) {
      for (const msg of msgs) this.nack(conn, idOf(msg), bad);
      return;
    }
    if (edits.length === 0) return;
    const bytes = edits.reduce((n, p) => n + p.bytes, 0);
    for (const p of edits) metrics.recordPush();
    if (!conn.share.saves(edits.length, bytes)) {
      for (const p of edits) this.nack(conn, p.reqId, "too-much");
      return;
    }
    const cost = edits.reduce((n, p) => n + costOf(p), 0);
    conn.outbox.request(cost);
    memory.traffic(4 * bytes); // as text, as bytes, and as text again for the others
    const enter = () => {
      this.pending.push(...edits);
      this.scheduleDrain();
    };
    this.afterAsking(conn, enter, () => conn.outbox.request(-cost));
  }

  /** Paperclip is asked about this person after their edit or claim arrived. The answers come in the order of the questions. */
  private afterAsking(conn: Conn, go: () => void, dropped?: () => void) {
    if (!conn.asked) return go();
    const arrival: Promise<void> = conn.asked().then((yes) => {
      this.arriving.delete(arrival);
      if (yes && !conn.cut) go();
      else dropped?.();
    });
    this.arriving.add(arrival);
  }
  /** Edits and claims that arrived and wait for Paperclip's answer about who sent them. The room stays while there are any. */
  private readonly arriving = new Set<Promise<void>>();

  private scheduleDrain() {
    if (this.drainScheduled) return;
    this.drainScheduled = true;
    void this.run(() => this.drain()).catch((err) => console.error(`[smarts ${this.id}] drain failed`, kindOf(err)));
  }

  /** Every edit received so far, but of the messages of keepers only the oldest: each is compared and saved by itself, and people's edits go in between. */
  private takeNext(): PendingPush[] {
    const all = this.pending.splice(0);
    const oldest = all.find((p) => p.conn.keeper)?.group;
    this.pending = all.filter((p) => p.conn.keeper && p.group !== oldest);
    if (this.pending.length === 0) return all;
    this.scheduleDrain();
    return all.filter((p) => !p.conn.keeper || p.group === oldest);
  }

  /** Commits every push received so far, then acknowledges and relays them: in one transaction, and one more for a keeper's. */
  private async drain() {
    this.drainScheduled = false;
    const batch = (this.saving = this.takeNext());
    try {
      // First what needs no comparing: nobody's edit waits for that of a keeper which came with it, and the keeper's is compared with it.
      await this.commitBatch(batch.filter((p) => !p.conn.keeper));
      await this.commitBatch(batch.filter((p) => p.conn.keeper));
    } finally {
      this.saving = [];
      // Answered or dropped. One set aside, or let go again since and waiting for the next save, is neither: it is counted off then, once.
      const waiting = new Set([...this.parked, ...this.pending]);
      for (const p of batch) if (!waiting.has(p)) p.conn.outbox.request(-costOf(p));
    }
  }

  private async commitBatch(all: PendingPush[]): Promise<void> {
    // What is still this save's to answer. An edit set aside leaves it for good: it comes back through `pending`, in a later save.
    let batch = this.setHeldAside(all.filter((p) => !p.conn.cut));
    if (batch.length === 0) return;
    const effective: { p: PendingPush; doc: LiveDoc; stored: StoredUpdate }[] = [];
    const noEffect: PendingPush[] = [];
    try {
      if (!(await this.open()) && !this.lost) {
        // The client keeps these edits and sends them again once editing is on.
        for (const p of batch) this.nack(p.conn, p.reqId, "no-room");
        return;
      }
      batch = this.withoutNewParts(batch);
      if (batch.length === 0) return;
      if (this.behindBytes > BEHIND_LIMIT) await this.caught;
      for (const docId of new Set(batch.map((p) => p.docId))) await this.learn(docId);
      batch = this.setHeldAside(batch.filter((p) => !p.conn.cut)); // asking takes time
      batch = this.withoutReaders(batch);
      if (batch.length === 0) return;
      batch = this.withRoom(batch);
      // Compared last, in the turn in which the save begins. No other save of this room comes in between: they are made one after the other.
      if (batch[0]?.conn.keeper && !batch[0].conn.keeper.may()) {
        for (const p of batch) this.nack(p.conn, p.reqId, "changed");
        return;
      }
      this.lastUsed = performance.now();
      for (const p of batch) {
        p.conn.editedAt = this.lastUsed;
        const doc = this.docs.get(p.docId)!;
        if (doc.known?.covers(p.update)) noEffect.push(p);
        else effective.push({ p, doc, stored: { documentId: this.id, docId: p.docId, update: p.update, actorUserId: p.conn.user.id, connectionId: p.conn.id, opId: p.opId, yjsClientIds: p.clientIds } });
      }
    } catch (err) {
      console.error(`[smarts ${this.id}] could not take edits`, kindOf(err));
      return this.failAndReset(batch, "store unavailable");
    }

    let committed: CommittedUpdate[];
    try {
      committed = await this.store.commit(
        effective.map((e) => e.stored),
        () => effective.some(({ p: { conn } }) => withdrawn(conn)),
      );
    } catch (err) {
      if (err instanceof CommitWithdrawn) {
        // Someone in this batch was cut, is held, or may only read, before it was committed: save everyone else's.
        return this.commitBatch(batch);
      }
      if (err instanceof DocumentClosed) {
        // Locked or deleted in Paperclip, in order with the saves: this one came after it.
        const refused = new Set(effective.map((e) => e.p.group));
        for (const p of batch) if (refused.has(p.group)) this.nack(p.conn, p.reqId, err.why);
        for (const p of noEffect) if (!refused.has(p.group)) this.ackNothingNew(p);
        if (err.why === "gone") this.cutAll(CLOSE.deleted);
        return;
      }
      console.error(`[smarts ${this.id}] commit failed`, kindOf(err));
      return this.failAndReset(batch, "store unavailable");
    }

    // Committed: now, and only now, acknowledge and relay.
    const saved: { doc: string; update: Uint8Array }[] = [];
    for (let i = 0; i < effective.length; i++) {
      const { p, doc } = effective[i];
      const c = committed[i];
      p.conn.send({ t: "ack", id: p.reqId, op: p.opId, seq: c.seq, dup: c.duplicate });
      metrics.acksSent += 1;
      if (!c.duplicate && c.seq) {
        doc.lastSeq = c.seq;
        doc.updatesSinceSnapshot += 1;
        doc.bytesSinceSnapshot += p.bytes;
        doc.known?.add(p.update);
        saved.push({ doc: p.docId, update: p.update });
        this.relay(p.docId, p.update, Number(c.seq), p.conn.user.id, p.conn);
        metrics.broadcastsSent += Math.max(0, this.conns.size - 1);
        this.scheduleSnapshot(p.docId, doc);
      }
    }
    this.follow(saved);
    this.countKnown();
    for (const p of this.setHeldAside(noEffect)) this.ackNothingNew(p);
  }

  private ackNothingNew(p: PendingPush) {
    metrics.noEffectUpdates += 1;
    p.conn.send({ t: "ack", id: p.reqId, op: p.opId, seq: null, dup: true });
    metrics.acksSent += 1;
  }

  /** The edits of those who may write. A reader's page sends what the service seems to lack when it opens: nothing new is confirmed, anything else refused. */
  private withoutReaders(batch: PendingPush[]): PendingPush[] {
    const isNew = (p: PendingPush) => !this.docs.get(p.docId)?.known?.covers(p.update);
    const brings = new Set(batch.filter(isNew).map((p) => p.group));
    return batch.filter((p) => {
      const may = p.conn.may?.();
      if (!may || may.write) return true;
      if (!brings.has(p.group)) this.ackNothingNew(p);
      else this.nack(p.conn, p.reqId, may.why?.code ?? "read-only", may.why?.say);
      return false;
    });
  }

  /** Refuses what would give the document more parts than it may have. No page of ours makes any but its two. */
  private withoutNewParts(batch: PendingPush[]): PendingPush[] {
    const parts = new Set(this.docs.keys());
    const refused = new Set<object>();
    for (const p of batch) {
      if (parts.size < PARTS_MOST) parts.add(p.docId);
      else if (!parts.has(p.docId)) refused.add(p.group);
    }
    return batch.filter((p) => {
      if (!refused.has(p.group)) return true;
      metrics.limits.parts += 1;
      this.nack(p.conn, p.reqId, "too many parts");
      return false;
    });
  }

  /**
   * What fits under the largest size (memory.ts), in order; the rest is refused, and nothing of it is stored. Asked right before
   * the save, one save at a time: by then every edit before these is counted. What brings nothing new takes no room.
   */
  private withRoom(batch: PendingPush[]): PendingPush[] {
    let stored = 0;
    for (const d of this.docs.values()) stored += d.copyBytes + d.bytesSinceSnapshot;
    if (stored + batch.reduce((n, p) => n + p.bytes, 0) <= memory.LARGEST_BYTES) return batch;
    const groups = new Map<object, number>();
    for (const p of batch) groups.set(p.group, (groups.get(p.group) ?? 0) + (this.docs.get(p.docId)!.known?.covers(p.update) ? 0 : p.bytes));
    const refused = new Set<object>();
    for (const [group, bytes] of groups) {
      if (bytes === 0 || stored + bytes <= memory.LARGEST_BYTES) stored += bytes;
      else refused.add(group);
    }
    if (refused.size === 0) return batch;
    return batch.filter((p) => {
      if (!refused.has(p.group)) return true;
      metrics.tooLarge += 1;
      this.nack(p.conn, p.reqId, "too-large");
      return false;
    });
  }

  private failAndReset(batch: PendingPush[], error: string) {
    for (const p of batch) this.nack(p.conn, p.reqId, error);
    this.host?.ask({ op: "close", document: this.id }).catch(() => undefined);
    if (this.host) this.closed();
    this.forgetDocs();
    // An edit may be stored though its save failed: only the answer was lost. It is never relayed, so whoever comes back must read it.
    this.dropStored();
    for (const c of this.conns) {
      c.keeper?.lost(error);
      c.ws.close(CLOSE.notSaved.code, CLOSE.notSaved.say);
    }
  }

  /** Looks up what the log holds of a document, before the first edit to it here. In the queue, so nothing is saved meanwhile. */
  private async learn(docId: string) {
    let doc = this.docs.get(docId);
    if (doc && doc.known !== undefined) return;
    const o = await this.store.outline(this.id, docId);
    let known: Known | null = o.baseSeq === null ? new Known() : o.sv && o.deletes ? new Known(o.sv, o.deletes) : null;
    let lastSeq = o.baseSeq ?? "0";
    if (o.tailRows > 0) {
      for await (const page of this.store.editsSince(this.id, docId, lastSeq)) {
        for (const e of page) known?.add(e.update);
        lastSeq = page.at(-1)!.seq;
      }
    }
    this.docIds.add(docId);
    if (doc) doc.known = known;
    else this.docs.set(docId, (doc = { lastSeq, snapshotSeq: o.copied ? o.baseSeq! : "0", copyBytes: o.baseBytes, updatesSinceSnapshot: o.tailRows, bytesSinceSnapshot: o.tailBytes, snapshotTimer: null, due: false, notBefore: 0, known }));
    this.countKnown();
  }

  private knownBytes = 0;
  /** What is known of each document grows with its authors and deletions: counted against the memory ceiling. */
  private countKnown() {
    let bytes = 0;
    for (const d of this.docs.values()) bytes += d.known?.bytes ?? 0;
    memory.records(bytes - this.knownBytes);
    this.knownBytes = bytes;
  }

  /** Forgets what is known of the live documents; the next use loads them from the store. */
  private forgetDocs() {
    for (const doc of this.docs.values()) if (doc.snapshotTimer) clearTimeout(doc.snapshotTimer);
    this.docs.clear();
    this.countKnown();
  }

  private scheduleSnapshot(docId: string, doc: LiveDoc) {
    if (doc.due) return; // already on its way
    // By size, in proportion to the document: one that grows by large pastes would otherwise be copied whole again and again.
    const much = Math.max(SNAPSHOT_EVERY_BYTES, this.openBytes / 2);
    const now = doc.updatesSinceSnapshot >= SNAPSHOT_EVERY_UPDATES || doc.bytesSinceSnapshot >= much;
    if (doc.snapshotTimer) {
      // Never copied yet: the first copy comes after the first quiet time's length, typing or not.
      if (!now && doc.snapshotSeq === "0") return;
      clearTimeout(doc.snapshotTimer);
    }
    doc.due = now;
    doc.snapshotTimer = setTimeout(() => {
      doc.snapshotTimer = null;
      doc.due = true;
      void this.copyDoc(docId, doc).finally(() => {
        doc.due = false;
        if (this.docs.get(docId) === doc && this.conns.size > 0 && doc.lastSeq !== doc.snapshotSeq) this.scheduleSnapshot(docId, doc);
      });
    }, now ? (doc.bytesSinceSnapshot >= 4 * much ? 0 : Math.max(0, doc.notBefore - performance.now())) : SNAPSHOT_QUIET_MS);
    doc.snapshotTimer.unref();
  }

  /** Stored copies of everything newer than the last one. */
  private async copyAll() {
    if (!this.host || this.host.dead) return;
    for (const [docId, doc] of [...this.docs]) {
      if (this.conns.size > 0) return;
      if (doc.snapshotTimer) clearTimeout(doc.snapshotTimer);
      doc.snapshotTimer = null;
      if (doc.lastSeq !== doc.snapshotSeq) await this.copyDoc(docId, doc);
    }
  }

  /**
   * A stored copy is derived from committed updates only; it is a speed-up,
   * never the only copy. Made and written beside the saves, one at a time.
   */
  private copyDoc(docId: string, doc: LiveDoc): Promise<void> {
    const p = this.copies.then(async () => {
      if (!this.host || this.host.dead || this.docs.get(docId) !== doc || doc.lastSeq === doc.snapshotSeq) return;
      this.copying = true;
      try {
        if (this.live !== "yes") await memory.whenQuiet(() => this.load());
        const host = this.host;
        if (!host) return;
        const release = await memory.buffers(2 * this.openBytes);
        try {
          memory.tidy();
          // Every edit up to here was passed on before this is asked.
          const seq = doc.lastSeq;
          const of = { edits: doc.updatesSinceSnapshot, bytes: doc.bytesSinceSnapshot };
          const started = performance.now();
          const made = await host.ask<Made>({ op: "snapshot", document: this.id, doc: docId });
          const since = doc.bytesSinceSnapshot - of.bytes; // saved after the copy was asked for
          this.openBytes = this.docs.size === 1 ? made.state.byteLength + since : Math.max(this.openBytes, made.state.byteLength);
          memory.passes(this, loadBytes([{ snapshotBytes: this.openBytes, tailBytes: 0 }]));
          memory.resize(this, memory.costMb({ structs: made.structs, bytes: this.openBytes }));
          await this.written(docId, seq, made, of);
          memory.traffic(3 * made.state.byteLength);
          const now = performance.now();
          doc.notBefore = now + Math.min(SNAPSHOT_REST_MAX_MS, SNAPSHOT_REST * (now - started));
        } finally {
          release();
        }
      } catch (err) {
        if (!(err instanceof ThreadDied)) console.error(`[smarts ${this.id}] no new stored copy`, kindOf(err));
      } finally {
        this.copying = false;
      }
    });
    this.copies = p;
    return p;
  }
  private copies: Promise<void> = Promise.resolve();

  /** `of`: how much of what came after the last copy this one holds. */
  private async written(docId: string, seq: string, made: Made, of: Covered) {
    await this.store.writeSnapshot(this.id, docId, made.state, seq, this.docs.size === 1 ? made.structs : null, made.sv, made.deletes);
    const doc = this.docs.get(docId);
    if (!doc) return;
    // Looked up anew since this copy was written, it is counted already.
    if (doc.snapshotSeq !== seq) {
      doc.snapshotSeq = seq;
      doc.copyBytes = made.state.byteLength;
      doc.updatesSinceSnapshot = Math.max(0, doc.updatesSinceSnapshot - of.edits);
      doc.bytesSinceSnapshot = Math.max(0, doc.bytesSinceSnapshot - of.bytes);
    }
    if (doc.known === null) doc.known = undefined; // it can be told now
  }

  // ---- presence: each person's newest cursor ----

  private setPresence(e: AwarenessEntry, from: Conn) {
    this.countPresence(-(this.presence.get(e.clientId)?.encoded.byteLength ?? 0));
    this.presence.set(e.clientId, { clock: e.clock, state: e.state, conn: e.state === null ? null : from, from, version: ++this.presenceVersion, encoded: encodeEntry(e) });
    this.countPresence(this.presence.get(e.clientId)!.encoded.byteLength);
  }

  /** Each cursor is kept twice, as it is and as it is sent. */
  private countPresence(bytes: number) {
    memory.records(2 * bytes);
  }

  /** What changed since this connection's last packet, as one message, or null. */
  private presenceFor(conn: Conn): string | null {
    const seen = this.presenceSeen.get(conn) ?? 0;
    if (seen === this.presenceVersion) return null;
    this.presenceSeen.set(conn, this.presenceVersion);
    const parts: Uint8Array[] = [];
    for (const p of this.presence.values()) {
      // A newcomer needs nobody's departure.
      if (p.version > seen && p.from !== conn && (seen > 0 || p.state !== null)) parts.push(p.encoded);
    }
    if (parts.length === 0) return null;
    const count = encoding.createEncoder();
    encoding.writeVarUint(count, parts.length);
    return `{"t":"aw","data":"${Buffer.concat([encoding.toUint8Array(count), ...parts]).toString("base64")}"}`;
  }

  /** People who left, once everyone still here was told. */
  private dropSeenDepartures() {
    let least = this.presenceVersion;
    for (const c of this.conns) least = Math.min(least, this.presenceSeen.get(c) ?? 0);
    for (const [id, p] of this.presence) if (p.state === null && p.version <= least) {
      this.presence.delete(id);
      this.countPresence(-p.encoded.byteLength);
    }
  }

  private awareness(conn: Conn, msg: Record<string, unknown>) {
    let entries: AwarenessEntry[];
    try {
      entries = decodeAwareness(unb64(msg.data));
    } catch {
      return conn.send({ t: "error", error: "malformed presence" });
    }
    let accepted = false;
    // A page also sends its cursor when it hasn't moved, every 15 seconds: without that the others would take its person for gone.
    let moved = false;
    for (const e of entries) {
      const cur = this.presence.get(e.clientId);
      // A connection speaks only for itself: presence must name the signed-in person,
      // and a client id introduced by another connection is not this one's to change.
      if (cur?.conn && cur.conn !== conn) continue;
      if (!cur && e.state === null) continue; // nobody was told of it
      if (!conn.awarenessClients.has(e.clientId) && conn.awarenessClients.size >= CURSORS_MOST) {
        metrics.limits.cursors += 1;
        continue;
      }
      const user = (e.state?.user ?? null) as { id?: string } | null;
      if (e.state !== null && user?.id !== conn.user.id) continue;
      if (e.state !== null) e.state = { ...e.state, user: { ...user, name: conn.user.name } }; // as Paperclip knows them, not as the page says
      if (e.state !== null && Buffer.byteLength(JSON.stringify(e.state)) > CURSOR_BYTES) {
        const { color } = e.state;
        metrics.limits.cursors += 1;
        e.state = { user: conn.user, ...(typeof color === "string" && color.length < 100 ? { color } : {}) };
      }
      const curClock = cur?.clock ?? -1;
      if (curClock < e.clock || (curClock === e.clock && e.state === null && cur?.state !== null)) {
        moved ||= JSON.stringify(cur?.state ?? null) !== JSON.stringify(e.state);
        this.setPresence(e, conn);
        if (e.state === null) conn.awarenessClients.delete(e.clientId);
        else conn.awarenessClients.add(e.clientId);
        accepted = true;
      }
    }
    if (accepted) {
      metrics.awarenessRelayed += 1;
      for (const c of this.conns) if (c !== conn) c.outbox.cursors(moved);
    }
  }

  /** What a page asks about the first content counts among what it has unanswered, while Paperclip is asked and while it runs. */
  private claim(conn: Conn, go: () => void) {
    conn.outbox.request(SEED_COST);
    const asked = () => conn.outbox.request(-SEED_COST);
    this.afterAsking(conn, () => (go(), asked()), asked);
  }

  private runSeed(conn: Conn, fn: () => Promise<void>) {
    conn.outbox.request(SEED_COST);
    return this.run(fn).finally(() => conn.outbox.request(-SEED_COST));
  }

  private seed(conn: Conn, reqId: number) {
    void this.runSeed(conn, async () => {
      const mayClaim = () => {
        if (this.conns.has(conn) && conn.held?.()) this.parkedSeeds.push({ conn, again: () => this.seed(conn, reqId) });
        return this.conns.has(conn) && !conn.held?.();
      };
      if (!mayClaim()) return;
      if (conn.may?.().write === false) return conn.send({ t: "seed", id: reqId, granted: false, done: false });
      const live = [...this.conns].map((c) => c.id);
      const r = await this.store.claimSeed(this.id, conn.id, live, () => withdrawn(conn)).catch((err) => this.notWritten(err));
      if (r === "withdrawn") return this.seed(conn, reqId);
      if (!r) return conn.send({ t: "seed", id: reqId, granted: false, done: false });
      if (r.granted && !this.conns.has(conn)) {
        // Gone while it was written: the grant goes back, as when a holder leaves.
        await this.store.releaseSeed(this.id, conn.id);
        return this.notify({ t: "seed-changed", done: false }, null);
      }
      if (r.granted) this.seedHolder = conn.id;
      conn.send({ t: "seed", id: reqId, granted: r.granted, done: r.done });
    }).catch(() => this.nack(conn, reqId, "seed claim failed"));
  }

  private seeded(conn: Conn, reqId: number) {
    void this.runSeed(conn, async () => {
      if (conn.cut) return;
      if (conn.held?.()) {
        if (this.conns.has(conn)) this.parkedSeeds.push({ conn, again: () => this.seeded(conn, reqId) });
        return;
      }
      const marked = conn.may?.().write !== false && (await this.store.markSeeded(this.id, conn.id, () => withdrawn(conn)).catch((err) => this.notWritten(err)));
      if (marked === "withdrawn") return this.seeded(conn, reqId);
      const ok = marked === true;
      if (ok && this.seedHolder === conn.id) this.seedHolder = null;
      conn.send({ t: "seeded", id: reqId, ok });
      if (ok) this.notify({ t: "seed-changed", done: true }, conn);
    }).catch(() => this.nack(conn, reqId, "seed mark failed"));
  }

  /**
   * Nothing was written, and nobody is told that it was. Null: the document was locked or deleted in Paperclip.
   * "withdrawn": something changed about the person while it waited, and what holds for them now decides.
   */
  private notWritten(err: unknown): null | "withdrawn" {
    if (err instanceof CommitWithdrawn) return "withdrawn";
    if (!(err instanceof DocumentClosed)) throw err;
    if (err.why === "gone") this.cutAll(CLOSE.deleted);
    return null;
  }
}

/** Asked last thing before a write is committed: whether this person may still write, as far as is known by then. */
const withdrawn = (conn: Conn): boolean => conn.cut || Boolean(conn.held?.()) || conn.may?.().write === false;

function editMessage(docId: string, data: string, seq: number, by: string): string {
  return `{"t":"update","doc":${JSON.stringify(docId)},"data":"${data}","seq":"${seq}","by":${JSON.stringify(by)}}`;
}
