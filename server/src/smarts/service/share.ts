// One person's share of this service, over all their windows and documents, so
// that nobody can use it up for the others, by mistake or on purpose. Whoever
// writes, pastes and reads meets none of these limits.
//
//   - WINDOWS: so many live connections at once, and so many for everybody.
//   - READ: what may arrive from them. Past it nothing more is read from their
//     sockets for a while; it waits on their side.
//   - SAVED: what is stored of their edits, by day rather than by minute, because
//     the log of edits keeps everything. Past it an edit is refused ("too-much"),
//     the page keeps it, and is told when it may send it again.
//   - ASKED: how often Paperclip is asked about them because of an edit. Past it
//     their next edits wait a little longer, and share a question.
//   - LARGE: messages that arrive in many pieces take memory before anybody can
//     look at them. Only a few may be on their way at once, one for each person;
//     the others wait their turn on the sender's side.
//
// Nothing here looks at a clock while nothing happens: a timer runs only while
// somebody waits, and once after somebody left, to forget them.
import * as memory from "./memory.ts";
import { metrics } from "./metrics.ts";
import { waiting } from "./packets.ts";
import type { Conn } from "./room.ts";
import { CLOSE, type Close, sayRefused } from "./words.ts";

const KB = 1024, MB = 1024 * KB;

/** One person's windows, and everybody's: one for each MB of the ceiling. */
const WINDOWS_EACH = 40;
const WINDOWS_ALL = memory.CEILING_MB;
/** What a message costs beside its bytes, and an edit in the database beside its own. */
export const MESSAGE = KB;
const ROW = 440;
/** After a refused edit nothing is taken for this long, so that the page doesn't ask again at once. */
const REST_MS = 3_000;
const ON = { t: "editing", on: true };
const NO_ROOM = { t: "editing", on: false, why: "no-room" };
const TOO_MUCH = { t: "editing", on: false, why: "too-much", say: sayRefused("too-much") };
/** Of a message that isn't complete yet, this much is read from anybody. */
const PIECE = 64 * KB;
const LARGE_AT_ONCE = Math.max(1, Math.floor(memory.CEILING_MB / 256));
/** A large message has to be here after this long, if others wait for its place. */
const LARGE_MS = 60_000;
export const MESSAGE_MOST = 16 * MB;

/** An allowance that fills up again. What is taken may leave a debt; until it's paid there is nothing more. */
class Allowance {
  private left: number;
  private at = performance.now();
  private readonly most: number;
  private readonly perSecond: number;

  constructor(most: number, perSecond: number) {
    this.left = this.most = most;
    this.perSecond = perSecond;
  }

  private now() {
    const at = performance.now();
    this.left = Math.min(this.most, this.left + ((at - this.at) / 1000) * this.perSecond);
    this.at = at;
    return this.left;
  }

  take(n: number) {
    this.left = this.now() - n;
  }

  /** In how many ms there is some again; 0: there is some now. */
  owed(): number {
    return Math.ceil((Math.max(0, -this.now()) / this.perSecond) * 1000);
  }

  /** In how many ms it is full again. */
  full(): number {
    return Math.ceil(((this.most - this.now()) / this.perSecond) * 1000);
  }
}

export class Share {
  readonly id: string;
  readonly windows = new Set<Conn>();
  private readonly read = new Allowance(24 * MB, MB);
  private readonly saved = new Allowance(64 * MB, 16 * KB);
  private readonly asked = new Allowance(120, 40);
  private readonly opened = new Allowance(100, 8);
  /** Until these are over, nothing is read from this person, or no edit of theirs is taken. */
  private reading: NodeJS.Timeout | null = null;
  private saving: NodeJS.Timeout | null = null;

  constructor(id: string) {
    this.id = id;
  }

  /** One more window. Null: it may open. */
  opens(): Close | null {
    if (this.windows.size < WINDOWS_EACH && open < WINDOWS_ALL) return null;
    metrics.limits.windows += 1;
    return this.windows.size < WINDOWS_EACH ? CLOSE.crowded : CLOSE.tooManyWindows;
  }

  /** False if they have opened documents again and again, faster than anybody does. */
  opensAgain(): boolean {
    if (this.opened.owed() > 0) {
      metrics.limits.opens += 1;
      return false;
    }
    this.opened.take(1);
    return true;
  }

  /** A message has arrived whole. */
  receives(bytes: number) {
    this.read.take(bytes + MESSAGE);
    const wait = this.read.owed();
    if (wait === 0 || this.reading) return;
    metrics.limits.read += 1;
    this.reading = setTimeout(() => {
      this.reading = null;
      for (const c of this.windows) c.outbox.rest(false);
    }, wait);
    for (const c of this.windows) c.outbox.rest(true);
  }

  /** Whether edits of this size may be saved now. If not, their pages are told, and told again when they may. */
  saves(edits: number, bytes: number): boolean {
    if (!this.saving && this.saved.owed() === 0) {
      this.saved.take(bytes + edits * ROW);
      return true;
    }
    if (!this.saving) {
      metrics.limits.saved += 1;
      this.saving = setTimeout(() => {
        this.saving = null;
        for (const c of this.windows) tellWhatWaits(c, { tooMuch: false });
      }, Math.max(REST_MS, this.saved.owed()));
      for (const c of this.windows) tellWhatWaits(c, { tooMuch: true });
    }
    return false;
  }

  /** One more question about them because of an edit: put it in so many ms. */
  asks(): number {
    this.asked.take(1);
    return this.asked.owed();
  }

  joins(conn: Conn) {
    this.windows.add(conn);
    open += 1;
    if (this.reading) conn.outbox.rest(true);
    if (this.saving) tellWhatWaits(conn, { tooMuch: true });
  }

  leaves(conn: Conn) {
    if (this.windows.delete(conn)) open -= 1;
    forgetLater(this);
  }

  /** When everything they had is there again. */
  rested(): number {
    return Math.max(this.read.full(), this.saved.full(), this.asked.full(), this.opened.full());
  }
}

/**
 * Two things can keep edits from being saved: there is no room for the document (memory.ts), and this person has sent too
 * much. Whichever changes, the page hears what holds of both: that it can go on only when neither is in the way.
 */
export function tellWhatWaits(conn: Conn, change: Partial<Conn["waits"]>) {
  const now = () => (conn.waits.noRoom ? NO_ROOM : conn.waits.tooMuch ? TOO_MUCH : ON);
  const before = now();
  Object.assign(conn.waits, change);
  if (now() !== before) conn.send(now());
}

/** Everybody's windows. */
let open = 0;
const shares = new Map<string, Share>();
export function shareOf(personId: string): Share {
  let share = shares.get(personId);
  if (!share) shares.set(personId, (share = new Share(personId)));
  return share;
}

const forgetting = new WeakSet<Share>();
/** Kept until it has filled up again: else whoever closes everything and comes back would begin anew. */
function forgetLater(share: Share) {
  if (share.windows.size > 0 || forgetting.has(share)) return;
  forgetting.add(share);
  setTimeout(() => {
    forgetting.delete(share);
    if (share.windows.size > 0) return;
    if (share.rested() > 0) return forgetLater(share);
    shares.delete(share.id);
  }, share.rested() + 1).unref();
}

// ---- messages that aren't complete yet ----

type Arriving = { conn: Conn; bytes: number; since: number };
const arriving = new Map<Conn, Arriving>();
/** Those of them that are read past PIECE, and those that wait for that, first come first. */
const taken = new Set<Arriving>();
const line: Arriving[] = [];
let hurry: NodeJS.Timeout | null = null;

/** So many bytes have come of a message that isn't complete. Counted against the ceiling until it is. */
export function piece(conn: Conn, bytes: number) {
  let a = arriving.get(conn);
  if (!a) arriving.set(conn, (a = { conn, bytes: 0, since: 0 }));
  a.bytes += bytes;
  waiting.bytes += bytes;
  if (a.bytes <= PIECE || taken.has(a) || line.includes(a)) return;
  line.push(a);
  next();
  if (taken.has(a)) return;
  metrics.limits.large += 1;
  conn.outbox.wait(true);
}

/** Its message is complete, or its connection has ended. */
export function whole(conn: Conn) {
  const a = arriving.get(conn);
  if (!a) return;
  arriving.delete(conn);
  waiting.bytes -= a.bytes;
  const at = line.indexOf(a);
  if (at >= 0) {
    line.splice(at, 1);
    conn.outbox.wait(false);
  }
  if (taken.delete(a)) next();
}

function next() {
  const busy = new Set([...taken].map((a) => a.conn.share));
  for (let i = 0; i < line.length && taken.size < LARGE_AT_ONCE; ) {
    const a = line[i];
    if (busy.has(a.conn.share)) {
      i += 1;
      continue;
    }
    line.splice(i, 1);
    a.since = performance.now();
    taken.add(a);
    busy.add(a.conn.share);
    a.conn.outbox.wait(false);
  }
  // Whoever sends slowly may take as long as they like, but not while others wait.
  if (hurry) clearTimeout(hurry);
  hurry = null;
  const oldest = [...taken].sort((a, b) => a.since - b.since)[0];
  if (oldest && line.some((a) => !busy.has(a.conn.share))) {
    hurry = setTimeout(() => {
      hurry = null;
      oldest.conn.ws.terminate();
    }, Math.max(0, oldest.since + LARGE_MS - performance.now()));
  }
}

// ---- documents that are being opened ----

const OPENING_AT_ONCE = 16;
const OPENING_LINE = 200;
let opening = 0;
const doors: (() => void)[] = [];

/**
 * Runs `fn`, which asks Paperclip who somebody is, a few at a time: until it has answered nobody knows whose share this is.
 * Null if too many wait already.
 */
export async function atTheDoor<T>(fn: () => Promise<T>): Promise<T | null> {
  if (opening >= OPENING_AT_ONCE) {
    if (doors.length >= OPENING_LINE) return null;
    await new Promise<void>((go) => doors.push(go));
  } else opening += 1;
  try {
    return await fn();
  } finally {
    const go = doors.shift();
    if (go) go();
    else opening -= 1;
  }
}
