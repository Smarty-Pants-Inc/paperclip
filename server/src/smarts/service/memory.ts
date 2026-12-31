// The memory ceiling: the most resident memory the whole service may use at
// its peak, opening spikes included (SMARTS_MEMORY_MB, default 4096).
//
// Memory is handed out as threads with a hard heap limit, and every limit is
// counted whole, used or not. A thread starts only if the sum still fits:
//
//   front allowance + a share per connection + everything queued for sending
//   + requests not answered yet + documents on their way out
//   + what is known of documents without holding them, and saved edits on their way to a thread
//   + the reader thread + large buffers in flight
//   + for each document thread, its full heap limit and a fixed cost
//
// Resident memory itself can't be the measure: after a fold V8 keeps the freed
// pages for some seconds (and reuses them, in any thread), so the process looks
// full when it is not. It is still read, as a check: near the ceiling no new
// thread starts, whatever the sum says.
//
// Room is made by folding: a document nobody edited for QUIET_MS gives its
// document up and keeps its people. Nothing edited more recently is ever folded.
//
// Someone who thinks for a minute has not left. While a person who edited a
// folded document in the last HOLD_MS is still connected, documents that are
// only being opened must leave enough room for the largest of those to return.
// It is one place, shared: two such people returning at the same moment, with
// every other document in use, is the case where the second still waits.
import { readFileSync } from "node:fs";
import v8 from "node:v8";
import vm from "node:vm";

import { DocHost, type Heap, type Kind } from "./doc-host.ts";
import { metrics } from "./metrics.ts";
import { waiting as outboxes } from "./packets.ts";

const MB = 1024 * 1024;

function setting(name: string, fallback: number): number {
  const v = Number(process.env[name] ?? fallback);
  if (!Number.isFinite(v) || v <= 0) throw new Error(`${name} must be a positive number`);
  return v;
}

export const CEILING_MB = setting("SMARTS_MEMORY_MB", 4096);
/** A document may be folded once nobody has edited it for this long. */
export const QUIET_MS = setting("SMARTS_FOLD_QUIET_MS", 30_000);
/** With room to spare it stays open, up to this long. */
const IDLE_MS = Math.max(QUIET_MS, setting("SMARTS_FOLD_IDLE_MS", 300_000));
/** How long after their last edit a connected person's return is kept room for. */
const HOLD_MS = setting("SMARTS_EDITOR_HOLD_MS", 300_000);

// The parts of the sum, in MB. Measured in this POC's sandbox, not derived.
/** The front thread's allowance. Its heap has no limit of its own, so `traffic` enforces it. */
const FRONT_MB = Math.min(300, Math.max(130, CEILING_MB / 16));
/** Of that, what is not heap or buffers: Node itself, its code, its stacks. */
const FRONT_FIXED_MB = 55;
const PER_CONNECTION_MB = 0.05;
/**
 * A thread for ordinary documents leaves this much of the ceiling free, for what
 * comes and goes all the time: people, what is queued for them, their unanswered
 * edits. Else a full service would go over its own sum with the next edit.
 */
const FLOW_MB = Math.max(8, CEILING_MB / 64);
/** With less heap than this a thread spends its time collecting garbage: at 17 MB it did not even start within 20 s. */
const LEAST_HEAP_MB = 24;
const THREAD_MB = 16; // what a thread costs beside its heap
/** Counted whole, like every thread. With a larger ceiling more copies are read at the same time. */
const READER_LIMIT_MB = Math.min(128, Math.max(40, CEILING_MB / 32));
const BUFFERS_MB = Math.max(30, CEILING_MB / 16); // large copies in flight: loading, sending, folding
/** What merging a stored document takes in buffers, in times its size. */
export const MERGE = 5;
/**
 * The most that may be stored of one document, in bytes: what can still be merged within the share for buffers
 * (38.4 MB at a ceiling of 3,072; the largest that was measured there, four at once, had 37). An edit that goes past it
 * is refused (Room.withRoom). One that is larger already still opens, read "alone", past that share.
 * SMARTS_LARGEST_MB sets another limit; "off" sets none, for tests of what a small ceiling does with larger ones.
 */
export const LARGEST_BYTES = process.env.SMARTS_LARGEST_MB === "off" ? Infinity : Math.floor(process.env.SMARTS_LARGEST_MB ? setting("SMARTS_LARGEST_MB", 0) * MB : (BUFFERS_MB * MB) / MERGE);
/** Whole documents on their way to people: this much is always kept for them. */
const DOCUMENTS_MB = Math.max(24, CEILING_MB / 16);
/** Of a thread's heap, what Yjs and Node themselves take, and how much of the rest documents may fill: V8 needs slack to collect in. */
const EMPTY_HEAP_MB = 12;
const FILL = 0.75;
/** From here on a document is "large" (about 2,000 blocks): it never shares a thread with ordinary ones. */
const LARGE_MB = 12;
const IDLE_THREAD_MS = 10_000;

/** What an open document costs in heap, from its number of Yjs structs and its size. Before it was ever opened: from its size alone. */
export function costMb(size: { structs?: number; bytes: number }): number {
  return 0.1 + (size.structs === undefined ? size.bytes * 16 : size.structs * 480 + size.bytes) / MB;
}

/** What the manager needs to know of a document. */
export type Tenant = {
  readonly id: string;
  /** When it was last edited, or opened. */
  lastUsed: number;
  /** Open, with no work under way or waiting. */
  idle: () => boolean;
  /** Gives up its thread; everything in it is saved. */
  fold: () => Promise<void>;
  /** When someone still connected here last edited it; 0 if nobody did. */
  editedAt: () => number;
  /** There may be room now. */
  roomAgain: () => void;
};

/**
 * Counts what passes through the front thread. V8 lets its garbage grow by
 * hundreds of MB under heavy traffic, because no limit tells it not to. So
 * after every few MB it is looked at, and collected if over its allowance.
 */
export function traffic(bytes: number) {
  passed += bytes;
  if (passed < 4 * MB) return;
  passed = 0;
  const h = v8.getHeapStatistics();
  const heldMb = (h.total_heap_size + h.external_memory) / MB;
  if (heldMb < FRONT_MB - FRONT_FIXED_MB) return;
  const started = performance.now();
  collect ??= gcFunction();
  collect();
  metrics.frontCollections += 1;
  metrics.frontCollectionMs = Math.max(metrics.frontCollectionMs, performance.now() - started);
}
let passed = 0;
/** Before a large copy comes in: collects now if the front thread is over its allowance. */
export const tidy = () => traffic(4 * MB);
let collect: (() => void) | null = null;
function gcFunction(): () => void {
  v8.setFlagsFromString("--expose-gc");
  return vm.runInNewContext("gc") as () => void;
}

type Seats = { host: DocHost; tenants: Map<Tenant, number>; emptySince: number; timer: NodeJS.Timeout | null };

const seats: Seats[] = [];
/**
 * What it takes in buffers to pass each seated document through this thread
 * whole, to load it or to copy it. That happens some time after it got its seat,
 * so it is counted all along. One larger than the share goes alone (`buffers`):
 * the largest is what counts, not the sum.
 */
const passing = new Map<Tenant, number>();
/** Those waiting for room, first come first: what each needs, and what it is loaded through. */
const line = new Map<Tenant, { mb: number; loadBytes: number }>();
/** Folded documents whose editors are still connected, and what each would need to return. */
const away = new Map<Tenant, number>();
/** What the rooms keep of their documents without holding them, all together: what is stored (known.ts), and saved edits on their way to a thread. */
let recordBytes = 0;
export function records(more: number) {
  recordBytes += more;
}
/** The thread for whole pages (page-host.ts) while it has nothing to do: how to end it. A document that needs its room comes first. */
let spare: (() => Promise<void>) | null = null;
export const spareThread = (end: (() => Promise<void>) | null) => void (spare = end);
/**
 * Room for that thread: null if there is none. It is asked of what is really in use, because every other thread is counted
 * with its limit and rarely comes near it. As long as it is there it is counted in full.
 */
export function aside(mb: number): (() => void) | null {
  if (process.memoryUsage.rss() / MB + mb > CEILING_MB) return null;
  records(mb * MB);
  return () => {
    records(-mb * MB);
    callLine();
  };
}
/** Whole documents on their way out: one buffer each, however many people it goes to. */
const documents = { bytes: 0, queue: [] as { bytes: number; go: () => void }[] };

/** Waits until a document of about `bytes` may be made for sending, and counts it. Then `settle` says its true size, and `documentSent` that it left. */
export async function documentRoom(bytes: number) {
  if (documents.queue.length > 0 || !documentFits(bytes)) await new Promise<void>((go) => documents.queue.push({ bytes, go }));
  else documents.bytes += bytes;
}
export function settle(expected: number, actual: number) {
  documents.bytes += actual - expected;
}
export function documentSent(bytes: number) {
  documents.bytes -= bytes;
  while (documents.queue.length && documentFits(documents.queue[0].bytes)) {
    const next = documents.queue.shift()!;
    documents.bytes += next.bytes;
    next.go();
  }
}
/** The kept share, or beyond it whatever the ceiling has left: with room to spare nobody waits for a slow receiver. */
function documentFits(bytes: number) {
  const after = (documents.bytes + bytes) / MB;
  return documents.bytes === 0 || after <= DOCUMENTS_MB || countedMb() + bytes / MB <= CEILING_MB;
}
const isEditor = (t: Tenant) => {
  const at = t.editedAt();
  return at > 0 && performance.now() - at < HOLD_MS;
};
let connections = () => 0;
let reader: DocHost | null = null;
let readerTimer: NodeJS.Timeout | null = null;
let readerJobs = 0;
let sweep: { at: number; timer: NodeJS.Timeout } | null = null;
let turn: Promise<unknown> = Promise.resolve();

/** Process flags override each thread's own limit without a word: with one of them the ceiling would not exist. */
export function start(countConnections: () => number) {
  connections = countConnections;
  const flags = [...process.execArgv, ...(process.env.NODE_OPTIONS ?? "").split(/\s+/)];
  const bad = flags.find((f) => /^--(max|min|initial)[-_](old|semi|heap|young)|^--(max|initial)[-_]heap/.test(f));
  if (bad) throw new Error(`${bad} switches the memory ceiling off: it overrides the limit of every document thread. Start without it; SMARTS_MEMORY_MB sets the ceiling.`);
  const least = FRONT_MB + READER_LIMIT_MB + THREAD_MB + BUFFERS_MB + DOCUMENTS_MB + THREAD_MB + 64;
  if (CEILING_MB < least) throw new Error(`SMARTS_MEMORY_MB=${CEILING_MB} is too small: the service needs ${Math.ceil(least)} MB to open anything`);
}

/** The share for large buffers, or the largest that is on its way or has yet to come. */
function buffersMb(more = 0, without?: Set<Tenant>) {
  let largest = Math.max(inFlight, more);
  for (const [t, bytes] of passing) if (!without?.has(t)) largest = Math.max(largest, bytes);
  return Math.max(BUFFERS_MB, largest / MB);
}
const fixedMb = () => FRONT_MB + connections() * PER_CONNECTION_MB + (outboxes.bytes + recordBytes) / MB + Math.max(DOCUMENTS_MB, documents.bytes / MB) + READER_LIMIT_MB + THREAD_MB + buffersMb();
const countedMb = () => fixedMb() + seats.reduce((n, s) => n + s.host.limitMb + THREAD_MB, 0);
const capacity = (limitMb: number) => (limitMb - EMPTY_HEAP_MB) * FILL;
const filled = (s: Seats) => [...s.tenants.values()].reduce((n, x) => n + x, 0);

function onDeath(host: DocHost, code: string) {
  metrics.threadDeaths += 1;
  console.error(`[smarts] a ${host.kind} document thread ended (${code}); its documents reload from the store`);
  if (reader === host) reader = null;
  const i = seats.findIndex((s) => s.host === host);
  if (i < 0) return;
  const [lost] = seats.splice(i, 1);
  // The people on it were let in already: they return before anyone in line, and room is kept for all of them.
  for (const [t, mb] of lost.tenants) displaced.set(t, mb);
  for (const t of lost.tenants.keys()) t.roomAgain();
}

async function startHost(kind: Kind, limitMb: number): Promise<DocHost> {
  const host = new DocHost(kind, limitMb, onDeath);
  await host.ready;
  if (host.realLimitMb > limitMb * 1.05) {
    await host.end();
    throw new Error(`a document thread was given ${limitMb} MB and got ${Math.round(host.realLimitMb)} MB: the memory ceiling is not in force`);
  }
  return host;
}

/** documents whose thread ended under them, until they are open again. */
const displaced = new Map<Tenant, number>();
/** Those of them that were given a new place and are being looked up: if that fails they are displaced again. */
const lostItsThread = new WeakSet<Tenant>();

/** Several documents to a thread where there is plenty; at a small ceiling, a large one alone. */
const usualLimit = (kind: Kind) => Math.min(640, (CEILING_MB - fixedMb()) * (kind === "large" ? 1 / 6 : 0.45));
const leastLimit = (mb: number) => Math.max(LEAST_HEAP_MB, Math.ceil(mb / FILL + EMPTY_HEAP_MB) + 2);
const kindOf = (mb: number): Kind => (mb >= LARGE_MB ? "large" : "ordinary");

// Before anything is folded, the whole move is worked out on paper: `Paper` is
// the threads as they would be.
type Paper = { unused: number; threads: { seat: Seats | null; kind: Kind; limitMb: number; filled: number }[] };
type Plan = { seat: Seats | null; limitMb: number; dropEmpty: boolean };

function paper(folded: Set<Tenant>, dropEmpty: boolean, loadBytes: number): Paper {
  const p: Paper = { unused: CEILING_MB - countedMb() + buffersMb() - buffersMb(loadBytes, folded), threads: [] };
  for (const s of seats) {
    if (s.host.dead) continue;
    let mb = 0;
    let n = 0;
    for (const [t, x] of s.tenants) if (!folded.has(t)) (mb += x), (n += 1);
    if (n === 0 && dropEmpty) p.unused += s.host.limitMb + THREAD_MB;
    else p.threads.push({ seat: s, kind: s.host.kind, limitMb: s.host.limitMb, filled: mb });
  }
  return p;
}

/** Puts a document of `mb` on the paper: in the fullest thread it fits (the others can empty, and end), or in a new one. */
function put(p: Paper, mb: number, smallest: boolean) {
  const kind = kindOf(mb);
  const fits = p.threads.filter((t) => t.kind === kind && t.filled + mb <= capacity(t.limitMb)).sort((a, b) => b.filled - a.filled)[0];
  if (fits) {
    fits.filled += mb;
    return fits;
  }
  const spare = p.unused - THREAD_MB - (kind === "ordinary" ? FLOW_MB : 0);
  const least = leastLimit(mb);
  if (spare < least) return null;
  const limitMb = smallest ? least : Math.floor(Math.min(spare, Math.max(least, usualLimit(kind))));
  const t = { seat: null, kind, limitMb, filled: mb };
  p.threads.push(t);
  p.unused -= limitMb + THREAD_MB;
  return t;
}

/** How to seat this document once `folded` are folded, still leaving room for those who go ahead of it; or null. */
function planWith(tenant: Tenant, mb: number, loadBytes: number, folded: Set<Tenant>): Plan | null {
  const ahead: number[] = [];
  if (!isEditor(tenant) && !displaced.has(tenant)) {
    for (const [t, x] of displaced) if (t !== tenant) ahead.push(x);
    let largest = 0;
    for (const [t, x] of away) if (t !== tenant && isEditor(t)) largest = Math.max(largest, x);
    for (const s of seats) for (const [t, x] of s.tenants) if (folded.has(t) && isEditor(t)) largest = Math.max(largest, x);
    if (largest > 0) ahead.push(largest);
  }
  for (const dropEmpty of [false, true]) {
    for (const smallest of [false, true]) {
      const p = paper(folded, dropEmpty, loadBytes);
      const seat = put(p, mb, smallest);
      if (seat && ahead.every((x) => put(p, x, true))) return { seat: seat.seat, limitMb: seat.limitMb, dropEmpty };
    }
  }
  return null;
}

/** The fewest quiet documents to fold, longest quiet first, so that this one has room; or null if that is not enough. */
function planFor(tenant: Tenant, mb: number, loadBytes = 0): { fold: Tenant[]; plan: Plan } | null {
  const quiet = tenants()
    .filter((t) => t !== tenant && t.idle() && performance.now() - t.lastUsed >= QUIET_MS)
    // Those nobody here edited lately go first.
    .sort((a, b) => Number(isEditor(a)) - Number(isEditor(b)) || a.lastUsed - b.lastUsed);
  const folded = new Set<Tenant>();
  let plan = planWith(tenant, mb, loadBytes, folded);
  for (const t of quiet) {
    if (plan) break;
    folded.add(t);
    plan = planWith(tenant, mb, loadBytes, folded);
  }
  if (!plan) return null;
  for (const t of [...folded]) {
    folded.delete(t);
    const without = planWith(tenant, mb, loadBytes, folded);
    if (without) plan = without;
    else folded.add(t);
  }
  return { fold: [...folded], plan };
}

function endIfEmpty(s: Seats, after: number) {
  if (s.tenants.size > 0 || s.timer) return;
  s.timer = setTimeout(() => {
    s.timer = null;
    if (s.tenants.size === 0) void drop(s).then(callLine);
  }, after);
  s.timer.unref();
}

async function drop(s: Seats) {
  const i = seats.indexOf(s);
  if (i >= 0) seats.splice(i, 1);
  if (s.timer) clearTimeout(s.timer);
  await s.host.end();
}

const tenants = () => seats.flatMap((s) => [...s.tenants.keys()]);

/**
 * A thread for this document, or null if there is no room even after folding
 * the quiet ones. One request at a time, so two can't be promised the same room.
 * `loadBytes`: the large buffers it will be loaded through, now or later (`passing`).
 */
export function place(tenant: Tenant, mb: number, loadBytes = 0): Promise<DocHost | null> {
  const p = turn.then(async () => {
    lostItsThread.delete(tenant);
    // Folding takes time, and others go on meanwhile: work it out again after each round.
    for (let round = 0; round < 10; round++) {
      const next = planFor(tenant, mb, loadBytes);
      if (!next) {
        if (!spare) return null;
        await spare();
        continue;
      }
      if (next.fold.length) {
        for (const t of next.fold) if (t.idle()) await t.fold();
        continue;
      }
      const { plan } = next;
      let s = plan.seat;
      if (!s) {
        if (plan.dropEmpty) for (const x of seats.filter((y) => y.tenants.size === 0)) await drop(x);
        if (process.memoryUsage.rss() / MB > CEILING_MB - 16) return null;
        s = { host: await startHost(kindOf(mb), plan.limitMb), tenants: new Map(), emptySince: performance.now(), timer: null };
        seats.push(s);
      }
      s.tenants.set(tenant, mb);
      passing.set(tenant, loadBytes);
      away.delete(tenant);
      if (displaced.delete(tenant)) lostItsThread.add(tenant);
      leaveLine(tenant);
      arm();
      return s.host;
    }
    return null;
  });
  turn = p.catch(() => undefined);
  return p;
}

/** Its true cost is known, or has changed. */
export function resize(tenant: Tenant, mb: number) {
  for (const s of seats) if (s.tenants.has(tenant)) s.tenants.set(tenant, mb);
}

/** What passing it through whole takes now: it has grown, or its size is known. False, and nothing changes, if there is no room for more than was kept. */
export function passes(tenant: Tenant, bytes: number): boolean {
  const kept = passing.get(tenant);
  if (kept === undefined) return true;
  passing.set(tenant, bytes);
  if (bytes <= Math.max(kept, BUFFERS_MB * MB) || countedMb() <= CEILING_MB) return true;
  passing.set(tenant, kept);
  return false;
}

export function release(tenant: Tenant) {
  passing.delete(tenant);
  for (const s of seats) {
    const mb = s.tenants.get(tenant);
    if (mb === undefined) continue;
    s.tenants.delete(tenant);
    if (isEditor(tenant)) away.set(tenant, mb);
    if (s.tenants.size === 0) endIfEmpty(s, line.size ? 0 : IDLE_THREAD_MS);
  }
  callLine();
}

/** Nobody is connected to it any more. */
export function forget(tenant: Tenant) {
  leaveLine(tenant);
  const kept = away.delete(tenant);
  if (displaced.delete(tenant) || kept) callLine();
}

export function waitInLine(tenant: Tenant, mb: number, loadBytes: number) {
  line.set(tenant, { mb, loadBytes });
  arm();
}

/** It was called and could not be opened after all: first in line again, not last. */
export function backInLine(tenant: Tenant, mb: number, loadBytes: number) {
  if (lostItsThread.has(tenant)) displaced.set(tenant, mb);
  const others = [...line].filter(([t]) => t !== tenant);
  line.clear();
  line.set(tenant, { mb, loadBytes });
  for (const [t, x] of others) line.set(t, x);
  arm();
}

export function leaveLine(tenant: Tenant) {
  line.delete(tenant);
}

let calling = false;
/**
 * Calls those in line for whom there is room now: whoever was editing first, then
 * whoever came first. While one who was editing is being let in, nobody who only
 * opens a document is called: they are at the next turn, a second later at most.
 */
function callLine() {
  if (calling || line.size === 0) return;
  calling = true;
  setImmediate(() => {
    calling = false;
    const inOrder = [...line].sort(([a], [b]) => Number(isEditor(b)) - Number(isEditor(a)));
    let editorCalled = false;
    for (const [t, { mb, loadBytes }] of inOrder) {
      if ((editorCalled && !isEditor(t)) || !planFor(t, mb, loadBytes)) continue;
      editorCalled ||= isEditor(t);
      t.roomAgain();
    }
    arm();
  });
}

/** One timer: every second while someone waits in line, else for the next document that has been quiet for IDLE_MS. */
function arm() {
  const now = performance.now();
  const open = tenants();
  if (line.size === 0 && open.length === 0) return;
  const at = line.size ? now + 1_000 : Math.max(now + 250, Math.min(...open.map((t) => t.lastUsed + IDLE_MS)) + 5);
  if (sweep && sweep.at <= at) return;
  if (sweep) clearTimeout(sweep.timer);
  const timer = setTimeout(() => {
    sweep = null;
    if (line.size) return callLine();
    const t = tenants().find((x) => x.idle() && performance.now() - x.lastUsed >= IDLE_MS);
    if (t) void t.fold().catch(() => undefined).then(arm);
    else arm();
  }, at - now);
  timer.unref();
  sweep = { at, timer };
}

// ---- large buffers in flight ----
/** One larger than the share kept for them still goes, alone, and counts in full (`buffersMb`): no thread starts beside it on room it uses. */
let inFlight = 0;
const queue: { bytes: number; go: () => void }[] = [];

/** Waits until `bytes` of large buffers fit beside those already in flight. Returns the release. */
export async function buffers(bytes: number): Promise<() => void> {
  const limit = BUFFERS_MB * MB;
  if (queue.length > 0 || (inFlight > 0 && inFlight + bytes > limit)) await new Promise<void>((go) => queue.push({ bytes, go }));
  else inFlight += bytes;
  return releaser(bytes);
}

/** What has its buffers needs more than it asked for: counted at once, before it is read. */
export function moreBuffers(bytes: number): () => void {
  inFlight += bytes;
  return releaser(bytes);
}
/** Whether `bytes` of large buffers fit now without going over the ceiling: for work that has another way. */
export const buffersFit = (bytes: number) => inFlight + bytes <= BUFFERS_MB * MB || countedMb() - buffersMb() + buffersMb(inFlight + bytes) <= CEILING_MB;

function releaser(bytes: number): () => void {
  const limit = BUFFERS_MB * MB;
  let done = false;
  return () => {
    if (done) return;
    done = true;
    inFlight -= bytes;
    while (queue.length && (inFlight === 0 || inFlight + queue[0].bytes <= limit)) {
      const next = queue.shift()!;
      inFlight += next.bytes;
      next.go();
    }
  };
}

/** People waiting for a document just now: work that can wait lets them go first. */
let serving = 0;
export async function serve<T>(fn: () => Promise<T>): Promise<T> {
  serving += 1;
  try {
    return await fn();
  } finally {
    serving -= 1;
    void openNext();
    void workNext();
  }
}

/** Nobody waits for the reader thread. */
export const readerFree = () => readerJobs === 0;

// Large reads share the database connections with everyone's saves: at most this many at a time.
// Whoever waits for more than one thing here asks in this order, so no two wait for each other:
// room for documents (`documentRoom`), then for buffers (`buffers`), then a turn to read (`largeRead`).
const LARGE_READS = 3;
let largeReads = 0;
const readers: (() => void)[] = [];
export async function largeRead<T>(fn: () => Promise<T>): Promise<T> {
  if (largeReads >= LARGE_READS) await new Promise<void>((go) => readers.push(go));
  else largeReads += 1;
  try {
    return await fn();
  } finally {
    const next = readers.shift();
    if (next) next();
    else largeReads -= 1;
  }
}

const work: (() => Promise<unknown>)[] = [];
let working = false;
/** Runs `fn`, which loads whole documents into threads, one at a time and when nobody waits for a document. */
export function whenQuiet<T>(fn: () => Promise<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    work.push(() => fn().then(resolve, reject));
    void workNext();
  });
}

async function workNext() {
  if (working) return;
  working = true;
  while (serving === 0 && readerJobs === 0 && work.length) await work.shift()!();
  working = false;
}

const later: (() => Promise<unknown>)[] = [];
let opening = false;
/**
 * Runs `fn`, which finds a document its room ahead of its first edit, when
 * nobody waits for a document, and one at a time: when everyone comes back at
 * once, after a restart, people see theirs first. An edit asks for room at once.
 */
export function openAhead(fn: () => Promise<unknown>) {
  later.push(fn);
  void openNext();
}

async function openNext() {
  if (opening) return;
  opening = true;
  while (serving === 0 && readerJobs === 0 && later.length) await later.shift()!().catch(() => undefined);
  opening = false;
}

/** Runs `fn` with the reader thread, which starts when needed and ends when idle. */
export async function withReader<T>(fn: (host: DocHost) => Promise<T>): Promise<T> {
  readerJobs += 1;
  if (readerTimer) clearTimeout(readerTimer);
  readerTimer = null;
  try {
    if (!reader || reader.dead) reader = new DocHost("reader", READER_LIMIT_MB, onDeath);
    const host = reader;
    await host.ready;
    return await fn(host);
  } finally {
    readerJobs -= 1;
    if (readerJobs === 0) {
      void openNext();
      void workNext();
      readerTimer = setTimeout(() => {
        const r = reader;
        reader = null;
        void r?.end();
      }, IDLE_THREAD_MS);
      readerTimer.unref();
    }
  }
}

export async function report() {
  const threads = await Promise.all(
    seats.map(async (s) => {
      const h = await s.host.ask<Heap>({ op: "heap" }).catch(() => null);
      return { kind: s.host.kind, limitMb: s.host.limitMb, realLimitMb: Math.round(s.host.realLimitMb), usedMb: h && Math.round(h.usedMb), totalMb: h && Math.round(h.totalMb), externalMb: h && Math.round(h.externalMb), longestGcMs: h && h.longestGcMs, documents: s.tenants.size, expectedMb: Math.round(filled(s)) };
    }),
  );
  let peak: number | null = null;
  try {
    peak = Math.round(Number(readFileSync("/proc/self/status", "utf8").match(/VmHWM:\s+(\d+)/)?.[1]) / 1024);
  } catch {
    // not Linux
  }
  return { ceilingMb: CEILING_MB, countedMb: Math.round(countedMb()), residentMb: Math.round(process.memoryUsage.rss() / MB), peakResidentMb: peak, buffersInFlightMb: Math.round(inFlight / MB), open: tenants().length, inLine: line.size, editorsAway: [...away.keys()].filter(isEditor).length, threads };
}
