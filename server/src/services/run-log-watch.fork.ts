import { randomUUID } from "node:crypto";
import { isUuidLike } from "@paperclipai/shared";
import type { Db } from "@paperclipai/db";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { logger } from "../middleware/logger.js";
import { registerCrossProcessWorkTopic, sendCrossProcessWorkBatch } from "./cross-process-work.js";
import { readServerProcessRole } from "./server-process-role.js";

// Fork: which running runs somebody watches. A run's log may wait longer for the object store only while nobody does.
//
// The process that holds a page's socket knows the runs the page shows (`live.interests`); the process that owns the run writes
// its log. The first tells the second at once, and again every RENEW_MS. A watch the owner has not heard of for LEASE_MS ends.
// The signal carries ids only and grants nothing: a false one can only make a log write as often as it did before this file.
// Without PAPERCLIP_RUN_LOG_BACKGROUND_FLUSH_MS nothing here runs, and nothing is sent.
export const RUN_LOG_WATCH_TOPIC = "run-log-watch";
const LEASE_MS = 30_000;
const RENEW_MS = 10_000;
/** At most one statement in this time, however often pages change what they show. */
const SEND_GAP_MS = 100;
const RETRY_MS = 1_000;
/** After this many failed sends in a row the next renewal says everything again. */
const MAX_TRIES = 3;
/** A page says hello as soon as it connects. A client that has not by then is an older one, which receives every run of its company. */
const HELLO_MS = 500;
/** A page that said hello, and has not named its runs by then, is taken for an older client too. */
const NAMING_MS = 5_000;
/** With more changes than this waiting to be sent, one item says that anybody may be watching anything. */
const MAX_PENDING = 2_000;
const EVERYTHING = "everything";
const EVERY_RUN = "*";
/** Sent with every renewal by a process that serves pages, also when nobody watches anything: silence is a lost signal, not an empty house. */
const PAGES_SERVED = "pages";
/** A process that is no longer heard may still hold pages. For this long after its last lease every run counts as watched. */
const LOST_MS = 60_000;

/** PAPERCLIP_RUN_LOG_BACKGROUND_FLUSH_MS. Another value is refused when the server starts, so a typo never changes the interval silently. */
export function runLogBackgroundFlushMs(env: Record<string, string | undefined> = process.env): number | undefined {
  const raw = env.PAPERCLIP_RUN_LOG_BACKGROUND_FLUSH_MS?.trim();
  if (!raw) return undefined;
  const value = /^[0-9]{1,6}$/.test(raw) ? Number(raw) : Number.NaN;
  if (!(value >= 1_000 && value <= 30_000))
    throw new Error("PAPERCLIP_RUN_LOG_BACKGROUND_FLUSH_MS must be a whole number of milliseconds from 1000 to 30000");
  return value;
}

const key = (companyId: string, runId: string) => `${companyId}:${runId}`;
/** Watched by a connection or a reader of this process: how many. */
const interests = new Map<string, number>();
/** Watched by another process, or read a moment ago: until when. */
const leases = new Map<string, number>();
/** The logs this process writes. */
const writers = new Map<string, Set<() => void>>();
let active = false;
let everythingUntil = 0;
let announce: ((keys: readonly string[]) => void) | undefined;
/** The processes that serve pages and are heard. Without any, this process may not believe that nobody watches a run. */
const heard = new Map<string, NodeJS.Timeout>();
/** Without peers, this process holds every page itself. */
let alone = false;

function covered(item: string, now: number) {
  return interests.has(item) || (leases.get(item) ?? 0) > now;
}
function watched(companyId: string, runId: string, now = Date.now()) {
  return everythingUntil > now || covered(key(companyId, runId), now) || covered(key(companyId, EVERY_RUN), now);
}
const companyOf = (item: string) => item.slice(0, item.indexOf(":"));

/** Apply a change, then wake each writer whose run became watched by it: it writes what is waiting at once. */
function becomingWatched(changed: readonly string[] | null, change: () => void) {
  const now = Date.now(), items = changed && new Set(changed);
  const affected = [...writers.keys()].filter(writer => {
    const [companyId, runId] = [companyOf(writer), writer.slice(writer.indexOf(":") + 1)];
    return (items === null || items.has(writer) || items.has(key(companyId, EVERY_RUN))) && !watched(companyId, runId, now);
  });
  change();
  for (const writer of affected) for (const wake of writers.get(writer) ?? []) wake();
}

function everythingWatchedFor(ms: number) {
  const until = Date.now() + ms;
  becomingWatched(null, () => { everythingUntil = Math.max(everythingUntil, until); });
}
function hear(processId: string) {
  clearTimeout(heard.get(processId));
  const lost = setTimeout(() => { heard.delete(processId); everythingWatchedFor(LOST_MS); }, LEASE_MS);
  lost.unref?.();
  heard.set(processId, lost);
}

function addInterest(items: readonly string[]) {
  if (!active || !items.length) return;
  const fresh = items.filter(item => !interests.has(item));
  becomingWatched(fresh, () => { for (const item of items) interests.set(item, (interests.get(item) ?? 0) + 1); });
  if (fresh.length) announce?.(fresh);
}
function removeInterest(items: readonly string[]) {
  for (const item of items) {
    const left = (interests.get(item) ?? 1) - 1;
    if (left > 0) interests.set(item, left);
    else interests.delete(item);
  }
}

/** One live connection. A page names the runs it shows; until a client does, it may be an older one, which counts on every piece of every run. */
export function watchRunLogsOfConnection(companyId: string) {
  let held: string[] = [];
  let stopped = false;
  const hold = (next: string[]) => {
    if (stopped || !active) return;
    const previous = held;
    held = next;
    addInterest(next);
    removeInterest(previous);
  };
  let deadline: NodeJS.Timeout | undefined;
  const holdEveryRunIn = (delay: number) => {
    clearTimeout(deadline);
    if (!active || stopped) return;
    deadline = setTimeout(() => hold([key(companyId, EVERY_RUN)]), delay);
    deadline.unref?.();
  };
  let named = false;
  holdEveryRunIn(HELLO_MS);
  return {
    /** `null`: the client said hello, so it will name its runs. */
    set(runIds: ReadonlySet<string> | null) {
      if (runIds === null) { if (!named) holdEveryRunIn(NAMING_MS); return; }
      named = true;
      clearTimeout(deadline);
      hold([...runIds].filter(isUuidLike).map(runId => key(companyId, runId.toLowerCase())));
    },
    stop() {
      if (stopped) return;
      clearTimeout(deadline);
      stopped = true;
      removeInterest(held);
      held = [];
    },
  };
}

/** A consumer inside the server that relays one run's output as it comes. */
export function watchRunLog(companyId: string, runId: string): () => void {
  const items = [key(companyId, runId)];
  let held = active;
  addInterest(items);
  return () => { if (held) { held = false; removeInterest(items); } };
}

/** Somebody read the log of a run that is still going, without a live connection. A poll keeps the watch. */
export function noteRunLogRead(companyId: string, runId: string): void {
  if (!active) return;
  const item = key(companyId, runId), now = Date.now();
  // Half a lease left is enough: a reader that polls does not send a signal for each read.
  if (interests.has(item) || (leases.get(item) ?? 0) - now > LEASE_MS / 2) return;
  becomingWatched([item], () => leases.set(item, now + LEASE_MS));
  announce?.([item]);
}

export interface RunLogBackground {
  /** Nobody watches the run now, and this process would hear of it if somebody did. */
  mayWait(): boolean;
  /** Called when somebody starts to watch. Returns the unsubscribe. */
  onWatched(wake: () => void): () => void;
}

/**
 * What the writer of one run's log asks. For the first `watchedForMs` the run counts as watched: a person who has just written
 * waits for its first words, and a process that has just taken a run over has not heard yet who watches it.
 */
export function runLogBackground(companyId: string, runId: string, watchedForMs = 0): RunLogBackground {
  const from = Date.now() + watchedForMs;
  const item = key(companyId, runId);
  return {
    mayWait() {
      const now = Date.now();
      return (alone || heard.size > 0) && now >= from && !watched(companyId, runId, now);
    },
    onWatched(wake) {
      let wakes = writers.get(item);
      if (!wakes) writers.set(item, wakes = new Set());
      wakes.add(wake);
      return () => {
        wakes.delete(wake);
        if (!wakes.size && writers.get(item) === wakes) writers.delete(item);
      };
    },
  };
}

/** How long a run counts as watched after its process took it over from another: one renewal, and time for it to arrive. */
export const RUN_LOG_TAKEOVER_WATCH_MS = RENEW_MS + 5_000;

/**
 * A background write commits many pieces of output at once, often for many runs together. All of them go to the live stream, as always, but
 * the queue between the server processes drops its backlog above 1 MiB. So pieces that waited go out in turn, this much at a time.
 */
const TURN_MS = 100;
const TURN_BYTES = 64 * 1024;
const turns: Array<{ runId: string; bytes: number; go: () => void }> = [];
/** How many pieces of a run are in the line. A later piece of that run, waited or not, stands behind them. */
const inLine = new Map<string, number>();
let lineBytes = 0, allowance = TURN_BYTES;
let nextTurns: NodeJS.Timeout | undefined;

/** When this piece may go to the live stream: `undefined` is now. */
export function livePieceTurn(runId: string, bytes: number, waited: boolean): Promise<void> | undefined {
  if (!waited && !inLine.has(runId)) return undefined;
  planTurns();
  if (!turns.length && allowance > 0) { allowance -= bytes; return undefined; }
  inLine.set(runId, (inLine.get(runId) ?? 0) + 1);
  lineBytes += bytes;
  return new Promise(go => { turns.push({ runId, bytes, go }); });
}
function planTurns() {
  if (nextTurns) return;
  nextTurns = setTimeout(takeTurns, TURN_MS);
  nextTurns.unref?.();
}
function takeTurns() {
  // A long line moves faster, so it stays bounded whatever the runs write.
  allowance = Math.max(TURN_BYTES, lineBytes / 32);
  nextTurns = undefined;
  if (turns.length) planTurns();
  while (turns.length && allowance > 0) {
    const { runId, bytes, go } = turns.shift()!;
    allowance -= bytes;
    lineBytes -= bytes;
    const left = inLine.get(runId)! - 1;
    if (left) inLine.set(runId, left);
    else inLine.delete(runId);
    go();
  }
}

/** What may be logged of a database error: its code, never its text, which can hold a statement and its values. */
function errorCode(error: unknown): string {
  for (let cause = error, depth = 0; depth < 4 && cause !== null && typeof cause === "object"; depth++) {
    const { code } = cause as { code?: unknown };
    if (typeof code === "string" && /^[A-Z0-9_]{1,40}$/.test(code)) return code;
    cause = (cause as { cause?: unknown }).cause;
  }
  return "unknown";
}

/** One statement at a time, at most one in SEND_GAP_MS, and at most MAX_TRIES for the same items while the database refuses. */
function createAnnouncer(db: Db, presence: readonly string[]) {
  const pending = new Set<string>();
  const add = (items: readonly string[]) => {
    for (const item of items) pending.add(item);
    if (pending.size <= MAX_PENDING) return;
    pending.clear();
    for (const item of [...presence, EVERYTHING]) pending.add(item);
  };
  let timer: NodeJS.Timeout | undefined;
  let sending = false, stopped = false, failures = 0, sentAt = 0;
  const plan = (delay: number) => {
    if (stopped || sending || timer) return;
    timer = setTimeout(() => { timer = undefined; void send(); }, delay);
    timer.unref?.();
  };
  async function send() {
    const batch = [...pending];
    pending.clear();
    if (!batch.length) return;
    sending = true;
    sentAt = Date.now();
    try {
      await sendCrossProcessWorkBatch(db, RUN_LOG_WATCH_TOPIC, batch);
      failures = 0;
    } catch (error) {
      if (failures === 0) logger.warn({ code: errorCode(error), runs: batch.length }, "could not announce the watched run logs");
      failures++;
      if (failures < MAX_TRIES) add(batch);
    } finally {
      sending = false;
      if (pending.size) plan(failures ? RETRY_MS : SEND_GAP_MS);
    }
  }
  return {
    announce(items: readonly string[]) {
      add(items);
      plan(failures ? RETRY_MS : Math.max(0, sentAt + SEND_GAP_MS - Date.now()));
    },
    stop() { stopped = true; clearTimeout(timer); pending.clear(); },
  };
}

/**
 * Connect the watchers of this process with the writers, when the setting is on. Without a database, one process holds both. A
 * writer that cannot hear of a watcher writes as if there were one: until this is called, and after `stop`, which writes at once what
 * is waiting. When a process that serves pages has not been heard for LEASE_MS, what is waiting is written too.
 */
export function registerRunLogWatch(crossProcessDb: Db | null): { stop(): void } {
  if (runLogBackgroundFlushMs() === undefined) return { stop() {} };
  const stops: Array<() => void> = [];
  const servesPages = readServerProcessRole() !== "controller";
  const presence = servesPages ? [`${PAGES_SERVED}:${randomUUID()}`] : [];
  active = true;
  if (crossProcessDb) {
    const announcer = createAnnouncer(crossProcessDb, presence);
    // A process that serves pages and owns runs hears its own renewal, through the same connection as those of its peers.
    stops.push(registerCrossProcessWorkTopic(crossProcessDb, RUN_LOG_WATCH_TOPIC, { roles: ["controller"], payload: "batch", selfDelivery: true }));
    stops.push(subscribeDatabaseWork(crossProcessDb, RUN_LOG_WATCH_TOPIC, (event, items) => {
      if (event !== "settled") return;
      const until = Date.now() + LEASE_MS;
      // Without items the list was too long, or notifications were missed: anybody may be watching anything.
      if (!items?.size || items.has(EVERYTHING)) everythingWatchedFor(LEASE_MS);
      const valid = [...items ?? []].filter(item => {
        const [companyId, runId, ...rest] = item.split(":");
        if (rest.length || !runId) return false;
        if (companyId === PAGES_SERVED && isUuidLike(runId)) hear(runId);
        return isUuidLike(companyId) && (runId === EVERY_RUN || isUuidLike(runId));
      });
      becomingWatched(valid, () => { for (const item of valid) leases.set(item, until); });
    }));
    announce = announcer.announce;
    stops.push(() => { announce = undefined; announcer.stop(); });
    announce([...presence, ...interests.keys()]);
  } else alone = true;
  const renewal = setInterval(() => {
    const now = Date.now();
    for (const [item, until] of leases) if (until <= now) leases.delete(item);
    announce?.([...presence, ...interests.keys()]);
  }, RENEW_MS);
  renewal.unref?.();
  return {
    stop() {
      active = false;
      clearInterval(renewal);
      for (const stop of stops.splice(0)) stop();
      for (const lost of heard.values()) clearTimeout(lost);
      heard.clear();
      alone = false;
      for (const wakes of writers.values()) for (const wake of wakes) wake();
    },
  };
}
