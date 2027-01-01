// Who may still be here, and still write. Paperclip is asked as the person
// (door.ts) when they open a document, while it is open, and for each edit.
//
// A "seat" is one sign-in on one document, however many windows it has open.
//
//   - EDITS: an edit is saved only after a yes to a question that was put after
//     the edit had arrived (`asked`). Edits that come while one question is under
//     way share the next one.
//   - READING: a yes counts CONFIRMED_MS, from the moment the question was put.
//     Without a newer one the seat is HELD: nothing is handed to its socket,
//     nothing it sends is read (both in packets.ts), and nothing of its own that
//     is still waiting is committed (Room.release). The person keeps their unsaved
//     edits and sees that they are waiting. A packet handed over before the hold is
//     already on its way.
//   - NO MORE ACCESS: every connection of the seat is cut (Room.cut), and what was
//     waiting is dropped.
//   - NO MORE WRITING: the seat stays and its pages are told (`may`); its edits
//     are refused from then on.
//   - NO ANSWER is neither a yes nor a no: everything waits, GIVE_UP_MS at most.
//
// Paperclip has no event for "this person lost access" or "signed out" that a
// removed person's own feed would carry, so this asks. That is one small read per
// seat per ASK_EVERY_MS while a document is open, one more for the edits, and
// none when nobody is there.
import type { Answer, SignIn } from "./door.ts";
import type { Conn, Room } from "./room.ts";
import { CLOSE, type Close, type May } from "./words.ts";

const ASK_EVERY_MS = 900;
/** The least time between two questions about one seat, however fast somebody types. */
const ASK_GAP_MS = 50;
const CONFIRMED_MS = 1_800;
/** Unconfirmed this long: close the connection, unsaved edits stay in the browser. */
const GIVE_UP_MS = 20_000;

const CLOSE_FOR: Record<Extract<Answer, { is: "no" }>["why"], Close> = { "signed-out": CLOSE.signedOut, "no-access": CLOSE.noAccess, deleted: CLOSE.deleted, off: CLOSE.switchedOff };

type Watched = { conn: Conn; room: Room };

class Seat {
  readonly key: string;
  readonly documentId: string;
  readonly signIn: SignIn;
  readonly watched = new Map<Conn, Watched>();
  may: May;
  /** When the question was put that `may` answers. */
  mayAskedAt = 0;
  held = false;
  confirmedUntil = 0;
  lastYesAt = Date.now();
  expiry: NodeJS.Timeout | null = null;
  /** The next question, if none is under way. */
  timer: NodeJS.Timeout | null = null;
  asking = false;
  lastAskedAt = 0;
  /** Edits that wait for the answer to the next question. */
  waiting: ((yes: boolean) => void)[] = [];
  over = false;

  constructor(key: string, documentId: string, signIn: SignIn, may: May) {
    this.key = key;
    this.documentId = documentId;
    this.signIn = signIn;
    this.may = may;
  }
}

export class Access {
  private readonly seats = new Map<string, Seat>();
  readonly counters = { asked: 0, yes: 0, no: 0, unknown: 0, held: 0 };
  private readonly ask: (documentId: string, signIn: SignIn) => Promise<Answer>;

  constructor(ask: (documentId: string, signIn: SignIn) => Promise<Answer>) {
    this.ask = ask;
  }

  /** Watches a connection that was let in on a yes to a question put at `askedAt`. */
  watch(room: Room, conn: Conn, signIn: SignIn, may: May, askedAt: number) {
    const key = JSON.stringify([room.id, conn.user.id, Object.entries(signIn).sort()]);
    const seat = this.seats.get(key) ?? new Seat(key, room.id, signIn, may);
    this.seats.set(key, seat);
    conn.outbox.open = () => Date.now() < seat.confirmedUntil && !conn.cut;
    // Read by the room: while held, this person's waiting edits are not committed.
    conn.held = () => Date.now() >= seat.confirmedUntil;
    conn.asked = () => this.beforeSaving(seat);
    conn.may = () => seat.may;
    seat.watched.set(conn, { conn, room });
    conn.ws.once("close", () => {
      seat.watched.delete(conn);
      // Edits it sent before it closed are still asked for, and saved on a yes.
      if (!seat.watched.size && !seat.waiting.length && !seat.asking) this.end(seat);
    });
    this.confirm(seat, may, askedAt);
    if (!seat.asking && !seat.timer) this.schedule(seat, ASK_EVERY_MS);
  }

  /** True once Paperclip has said yes to a question that is put from now on. Answers come in the order of the calls. */
  private beforeSaving(seat: Seat): Promise<boolean> {
    if (seat.over) return Promise.resolve(false);
    return new Promise((go) => {
      seat.waiting.push(go);
      if (!seat.asking) this.schedule(seat, Math.max(0, seat.lastAskedAt + ASK_GAP_MS - Date.now()));
    });
  }

  private schedule(seat: Seat, ms: number) {
    if (seat.timer) clearTimeout(seat.timer);
    seat.timer = null;
    if (seat.over) return;
    if (ms === 0) return void this.question(seat);
    seat.timer = setTimeout(() => void this.question(seat), ms);
  }

  private async question(seat: Seat) {
    seat.timer = null;
    seat.asking = true;
    // Whatever arrives from here on waits for the question after this one.
    const edits = seat.waiting;
    seat.waiting = [];
    const answer = await this.put(seat);
    if (answer.is === "yes") {
      this.confirm(seat, answer.may, seat.lastAskedAt);
      for (const go of edits) go(true);
    } else if (answer.is === "no") {
      // A cut can't be undone: it clears the person's screen with what they had not
      // sent yet. So hold at once, and cut only on a second no.
      seat.confirmedUntil = 0;
      this.expire(seat);
      const again = await this.put(seat);
      if (again.is === "no") return this.cut(seat, CLOSE_FOR[again.why], edits);
      if (again.is === "yes") this.confirm(seat, again.may, seat.lastAskedAt);
      if (again.is === "yes") for (const go of edits) go(true);
      else seat.waiting = [...edits, ...seat.waiting];
    } else seat.waiting = [...edits, ...seat.waiting];
    seat.asking = false;
    if (seat.over) return;
    const gone = seat.watched.size === 0;
    if (gone && (!seat.waiting.length || Date.now() - seat.lastYesAt > GIVE_UP_MS)) return this.end(seat);
    const soon = seat.waiting.length > 0 && answer.is === "yes";
    this.schedule(seat, soon ? Math.max(0, seat.lastAskedAt + ASK_GAP_MS - Date.now()) : ASK_EVERY_MS);
  }

  private async put(seat: Seat): Promise<Answer> {
    seat.lastAskedAt = Date.now();
    this.counters.asked += 1;
    const answer = await this.ask(seat.documentId, seat.signIn);
    this.counters[answer.is] += 1;
    return answer;
  }

  private confirm(seat: Seat, may: May, askedAt: number) {
    // Another window that is just opening brings an answer of its own, perhaps an older one.
    if (askedAt >= seat.mayAskedAt) {
      if (seat.may.write !== may.write || seat.may.why?.code !== may.why?.code) for (const { conn } of seat.watched.values()) conn.send({ t: "may", ...may });
      seat.may = may;
      seat.mayAskedAt = askedAt;
    }
    seat.lastYesAt = Math.max(seat.lastYesAt, askedAt);
    seat.confirmedUntil = Math.max(seat.confirmedUntil, askedAt + CONFIRMED_MS);
    if (Date.now() >= seat.confirmedUntil) {
      // The yes itself came too late to count, perhaps the very first one: held, until one that does.
      if (!seat.held) this.expire(seat);
      return;
    }
    seat.held = false;
    for (const w of seat.watched.values()) {
      w.conn.outbox.resume();
      w.room.release(w.conn);
    }
    if (seat.expiry) clearTimeout(seat.expiry);
    seat.expiry = setTimeout(() => this.expire(seat), Math.max(0, seat.confirmedUntil - Date.now()));
  }

  /** Not confirmed in time: hold. Held too long: close, and let the page ask why. */
  private expire(seat: Seat) {
    if (seat.expiry) clearTimeout(seat.expiry);
    this.counters.held += 1;
    seat.held = true;
    for (const w of seat.watched.values()) if (!w.conn.cut) w.conn.outbox.hold();
    seat.expiry = setTimeout(() => {
      for (const w of [...seat.watched.values()]) w.conn.ws.terminate();
    }, Math.max(0, seat.lastYesAt + GIVE_UP_MS - Date.now()));
  }

  private cut(seat: Seat, close: Close, edits: ((yes: boolean) => void)[]) {
    seat.confirmedUntil = 0;
    for (const { conn, room } of [...seat.watched.values()]) room.cut(conn, close);
    for (const go of edits) go(false);
    seat.asking = false;
    this.end(seat);
  }

  private end(seat: Seat) {
    seat.over = true;
    if (seat.timer) clearTimeout(seat.timer);
    if (seat.expiry) clearTimeout(seat.expiry);
    for (const go of seat.waiting) go(false);
    seat.waiting = [];
    if (this.seats.get(seat.key) === seat) this.seats.delete(seat.key);
  }
}
