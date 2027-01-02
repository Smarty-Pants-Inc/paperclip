// Who may still be here, and still write. Paperclip is asked as the person (door.ts), and only when
// there is a reason to; while nothing happens, nothing is asked.
//
// A "seat" is one sign-in on one document, however many windows it has open. It is asked about
//
//   - when the document is opened;
//   - for each EDIT: it is saved only after a yes to a question that was put after the edit had
//     arrived (`asked`). Edits that come while one question is under way share the next one;
//   - when SOMEBODY'S RIGHTS MAY HAVE CHANGED, as the database says (line.ts), and once more when
//     that line was down;
//   - when its SIGN-IN runs out: Paperclip says with each yes when that will be;
//   - when there is SOMETHING TO HAND OVER and the last yes is older than AGAIN_MS. A yes counts
//     CONFIRMED_MS for that, from the moment the question was put; without one, it waits
//     (packets.ts). So nothing new reaches somebody who was removed, even if a change of their
//     rights was never heard of.
//
// What the answers do:
//
//   - NO MORE ACCESS: every connection of the seat is cut (Room.cut), and what was waiting is
//     dropped.
//   - NO MORE WRITING: the seat stays and its pages are told (`may`); its edits are refused from
//     then on.
//   - NO ANSWER is neither a yes nor a no. After CONFIRMED_MS the seat is HELD, and at once if the
//     line is down: nothing is handed to its socket, nothing it sends is read (both in packets.ts),
//     and nothing of its own that is still waiting is committed (Room.release). The person keeps
//     their unsaved edits and sees that they are waiting. It is asked about again until there is an
//     answer, GIVE_UP_MS at most; then its connections are closed, and the page asks why.
import type { Answer, SignIn } from "./door.ts";
import type { Conn, Room } from "./room.ts";
import { shareOf } from "./share.ts";
import { CLOSE, type Close, type May } from "./words.ts";

/** So often at most is a seat asked about while there is a lasting reason, unless an edit of its own waits: no answer yet, much to hand over, rights that change again and again. */
const AGAIN_MS = 900;
/** The least time between two questions about one seat, however fast somebody types. For one person's edits in many documents share.ts adds to that. */
const ASK_GAP_MS = 50;
const CONFIRMED_MS = 1_800;
/** Unclear this long: close the connection, unsaved edits stay in the browser. */
const GIVE_UP_MS = 20_000;
/** The longest a timer can wait. */
const TIMER_MAX_MS = 2 ** 31 - 1;

const CLOSE_FOR: Record<Extract<Answer, { is: "no" }>["why"], Close> = { "signed-out": CLOSE.signedOut, "no-access": CLOSE.noAccess, deleted: CLOSE.deleted, off: CLOSE.switchedOff };

type Yes = Pick<Extract<Answer, { is: "yes" }>, "may" | "until">;
type Watched = { conn: Conn; room: Room };

class Seat {
  readonly key: string;
  readonly personId: string;
  readonly documentId: string;
  readonly signIn: SignIn;
  readonly watched = new Map<Conn, Watched>();
  may: May;
  /** When the question was put that `may` answers. */
  mayAskedAt = 0;
  /** Until when the last yes is enough to hand something over. */
  confirmedUntil = 0;
  held = false;
  /** Since when nobody knows whether this person may still be here: a question is open, or the line is down. */
  unclearSince: number | null = null;
  /** What happens if that goes on: first held, then closed. */
  patience: NodeJS.Timeout | null = null;
  /** The sign-in's last moment, and the question that is put then. */
  until = 0;
  runsOut: NodeJS.Timeout | null = null;
  asking = false;
  lastAskedAt = 0;
  /** How long after the last question a change of rights is asked about: at once, but later and later if one follows the other, up to AGAIN_MS. */
  gap = ASK_GAP_MS;
  /** When the next question is to be put, if there is a reason for one. */
  nextAt: number | null = null;
  timer: NodeJS.Timeout | null = null;
  /** Edits that wait for the answer to the next question. */
  waiting: ((yes: boolean) => void)[] = [];
  over = false;

  constructor(key: string, personId: string, documentId: string, signIn: SignIn, may: May) {
    this.key = key;
    this.personId = personId;
    this.documentId = documentId;
    this.signIn = signIn;
    this.may = may;
  }
}

export class Access {
  private readonly seats = new Map<string, Seat>();
  /** `changes`: how often the database said that rights may have changed. */
  readonly counters = { asked: 0, yes: 0, no: 0, unknown: 0, held: 0, changes: 0, lineDown: 0 };
  private readonly ask: (documentId: string, signIn: SignIn) => Promise<Answer>;
  /** Since when a change of rights would be heard of; null: it wouldn't. */
  private listeningSince: number | null = null;
  /** An answer to a question from before this moment may be out of date. */
  private changedAt = 0;

  constructor(ask: (documentId: string, signIn: SignIn) => Promise<Answer>) {
    this.ask = ask;
  }

  /** Somebody's rights may have changed: nobody says whose. */
  changed() {
    this.counters.changes += 1;
    this.changedAt = Date.now();
    for (const seat of this.seats.values()) this.askWithin(seat, seat.lastAskedAt + seat.gap - Date.now());
  }

  /** The line on which that is said is up, or down. */
  line(up: boolean) {
    this.listeningSince = up ? Date.now() : null;
    if (!up) {
      this.counters.lineDown += 1;
      for (const seat of this.seats.values()) this.hold(seat);
      return;
    }
    this.changedAt = Date.now();
    for (const seat of this.seats.values()) this.askWithin(seat, 0);
  }

  /** Watches a connection that was let in on a yes to a question put at `askedAt`. */
  watch(room: Room, conn: Conn, signIn: SignIn, yes: Yes, askedAt: number) {
    const key = JSON.stringify([room.id, conn.user.id, Object.entries(signIn).sort()]);
    const seat = this.seats.get(key) ?? new Seat(key, conn.user.id, room.id, signIn, yes.may);
    this.seats.set(key, seat);
    conn.outbox.open = () => !conn.cut && this.mayHandOver(seat);
    // Read by the room: while held, this person's waiting edits are not committed.
    conn.held = () => seat.held;
    conn.asked = () => this.beforeSaving(seat);
    conn.may = () => seat.may;
    if (seat.held) conn.outbox.hold();
    seat.watched.set(conn, { conn, room });
    conn.ws.once("close", () => {
      seat.watched.delete(conn);
      // Edits it sent before it closed are still asked for, and saved on a yes.
      if (!seat.watched.size && !seat.waiting.length && !seat.asking) this.end(seat);
    });
    this.confirm(seat, yes, askedAt);
    if (askedAt <= this.changedAt) this.askWithin(seat, 0);
  }

  /** True once Paperclip has said yes to a question that is put from now on. Answers come in the order of the calls. */
  private beforeSaving(seat: Seat): Promise<boolean> {
    if (seat.over) return Promise.resolve(false);
    return new Promise((go) => {
      seat.waiting.push(go);
      if (!seat.asking && seat.waiting.length === 1) this.askForEdits(seat);
    });
  }

  /** Edits that come until then share the question. */
  private askForEdits(seat: Seat) {
    this.askWithin(seat, shareOf(seat.personId).asks());
  }

  /** Whether the last yes is young enough to hand something over now. Before it's too old, a new one is asked for, so that a steady stream doesn't stop. */
  private mayHandOver(seat: Seat): boolean {
    if (seat.held) return false;
    const now = Date.now();
    if (now >= seat.confirmedUntil - CONFIRMED_MS + AGAIN_MS && !seat.asking && seat.nextAt === null) this.askWithin(seat, 0);
    return now < seat.confirmedUntil;
  }

  /** The next question is put at the latest in `ms`. If one is under way, this is about the one after it. */
  private askWithin(seat: Seat, ms: number) {
    if (seat.over) return;
    const at = Math.max(Date.now() + ms, seat.lastAskedAt + ASK_GAP_MS);
    if (seat.nextAt !== null && seat.nextAt <= at) return;
    seat.nextAt = at;
    if (!seat.asking) this.schedule(seat);
  }

  private schedule(seat: Seat) {
    if (seat.timer) clearTimeout(seat.timer);
    seat.timer = null;
    if (seat.nextAt === null || seat.asking) return;
    const wait = seat.nextAt - Date.now();
    if (wait <= 0) return void this.question(seat);
    seat.timer = setTimeout(() => void this.question(seat), wait);
  }

  private async question(seat: Seat) {
    seat.timer = null;
    seat.nextAt = null;
    seat.asking = true;
    // Whatever arrives from here on waits for the question after this one.
    const edits = seat.waiting;
    seat.waiting = [];
    let answer = await this.put(seat);
    if (answer.is === "no") {
      // A cut can't be undone: it clears the person's screen with what they had not
      // sent yet. So hold at once, and cut only on a second no.
      this.hold(seat);
      answer = await this.put(seat);
      if (answer.is === "no") return this.cut(seat, CLOSE_FOR[answer.why], edits);
    }
    seat.asking = false;
    if (answer.is === "yes") {
      this.confirm(seat, answer, seat.lastAskedAt);
      for (const go of edits) go(true);
    } else seat.waiting = [...edits, ...seat.waiting];
    if (seat.over) return;
    if (!seat.watched.size && (!seat.waiting.length || Date.now() - (seat.unclearSince ?? Infinity) > GIVE_UP_MS)) return this.end(seat);
    // While the line is down, the next question is put when it's up again.
    const listening = this.listeningSince !== null;
    if (listening && seat.unclearSince !== null) this.askWithin(seat, seat.lastAskedAt + AGAIN_MS - Date.now());
    else if (listening && seat.waiting.length) this.askForEdits(seat);
    this.schedule(seat);
  }

  private async put(seat: Seat): Promise<Answer> {
    const now = Date.now();
    seat.gap = now - seat.lastAskedAt > AGAIN_MS ? ASK_GAP_MS : Math.min(2 * seat.gap, AGAIN_MS);
    seat.lastAskedAt = now;
    if (seat.unclearSince === null) {
      seat.unclearSince = seat.lastAskedAt;
      seat.patience = setTimeout(() => this.hold(seat), CONFIRMED_MS);
    }
    this.counters.asked += 1;
    const answer = await this.ask(seat.documentId, seat.signIn);
    this.counters[answer.is] += 1;
    return answer;
  }

  private confirm(seat: Seat, { may, until }: Yes, askedAt: number) {
    // Another window that is just opening brings an answer of its own, perhaps an older one.
    if (askedAt >= seat.mayAskedAt) {
      if (seat.may.write !== may.write || seat.may.why?.code !== may.why?.code) for (const { conn } of seat.watched.values()) conn.send({ t: "may", ...may });
      seat.may = may;
      seat.mayAskedAt = askedAt;
      if (seat.until !== until || !seat.runsOut) this.endsAt(seat, until);
    }
    seat.confirmedUntil = Math.max(seat.confirmedUntil, askedAt + CONFIRMED_MS);
    // What changed between this question and the line's coming up wasn't heard of: only a newer yes counts.
    if (this.listeningSince === null || askedAt < this.listeningSince) return this.hold(seat);
    // The yes came too late to count, or a newer question is still open: it stays as unclear as it was.
    if (Date.now() >= seat.confirmedUntil || seat.asking) return;
    if (seat.patience) clearTimeout(seat.patience);
    seat.patience = null;
    seat.unclearSince = null;
    seat.held = false;
    for (const w of seat.watched.values()) {
      w.conn.outbox.resume();
      w.room.release(w.conn);
    }
  }

  private endsAt(seat: Seat, until: number) {
    if (seat.runsOut) clearTimeout(seat.runsOut);
    seat.until = until;
    seat.runsOut = setTimeout(() => {
      seat.runsOut = null;
      this.askWithin(seat, 0);
    }, Math.min(Math.max(0, until - Date.now()) + 1, TIMER_MAX_MS));
  }

  /** Unclear for too long, or the line is down: hold. Held too long: close, and let the page ask why. */
  private hold(seat: Seat) {
    if (seat.held || seat.over) return;
    this.counters.held += 1;
    seat.held = true;
    seat.unclearSince ??= Date.now();
    for (const w of seat.watched.values()) if (!w.conn.cut) w.conn.outbox.hold();
    if (seat.patience) clearTimeout(seat.patience);
    seat.patience = setTimeout(() => {
      for (const w of [...seat.watched.values()]) w.conn.ws.terminate();
    }, Math.max(0, seat.unclearSince + GIVE_UP_MS - Date.now()));
  }

  private cut(seat: Seat, close: Close, edits: ((yes: boolean) => void)[]) {
    seat.held = true;
    for (const { conn, room } of [...seat.watched.values()]) room.cut(conn, close);
    for (const go of edits) go(false);
    seat.asking = false;
    this.end(seat);
  }

  private end(seat: Seat) {
    seat.over = true;
    for (const timer of [seat.timer, seat.patience, seat.runsOut]) if (timer) clearTimeout(timer);
    for (const go of seat.waiting) go(false);
    seat.waiting = [];
    if (this.seats.get(seat.key) === seat) this.seats.delete(seat.key);
  }
}
