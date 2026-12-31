// When what people have typed is a finished version. Until then agents, search
// and links see the last one, never half a sentence.
//
//   - The last person goes back, or opens something else: now. Whoever only lost
//     their connection hasn't gone: they may be in the middle of a sentence.
//   - Nobody has typed for QUIET_MS.
//   - Somebody has typed for STEADY_MS without such a break: at the next short
//     pause, and at the latest LATEST_MS after that.
//   - Right before the document is locked, and when Smarts are switched off.
//
// The times are those of the saved edits, so they are the same after a restart:
// what isn't finished then is found in the log. Nothing is looked at while there
// is nothing unfinished.
import { NoRoom } from "./own.ts";
import { BlockTooLarge } from "./sections.ts";
import { DocumentClosed, type SmartStore } from "./store.ts";
import { textOf } from "./text.ts";

const QUIET_MS = 5 * 60_000;
const STEADY_MS = 30 * 60_000;
const LATEST_MS = 5 * 60_000;
const PAUSE_MS = 3_000;
/** After a page that took so long, the next one waits this many times as long, up to a limit: whoever opens and leaves pages again and again keeps nobody else waiting. */
const REST = 3;
const REST_MAX_MS = 5_000;
/** After a failure: again after this long. */
const AGAIN_MS = 30_000;

type Unfinished = { first: number; last: number; timer: NodeJS.Timeout | null };

export class Finisher {
  private readonly store: SmartStore;
  private readonly page: string;
  private readonly withRight: <T>(work: () => Promise<T>) => Promise<T>;
  private readonly settled: (documentId: string) => Promise<void>;
  private readonly tell: () => void;
  private readonly unfinished = new Map<string, Unfinished>();
  /** People who typed and then lost their connection, by document. */
  private readonly lost = new Map<string, Set<string>>();
  private readonly turns = new Map<string, Promise<boolean>>();
  /** Until the next page may be made a version of, if nobody waits for it. */
  private line: Promise<unknown> = Promise.resolve();
  private over = false;

  /**
   * `page`: the part that holds the page; a comment alone makes no version. `settled`: once everything that has arrived
   * for a document is saved. `tell`: there is a finished version for Paperclip's server to save.
   */
  constructor(input: { store: SmartStore; page: string; withRight: <T>(work: () => Promise<T>) => Promise<T>; settled: (documentId: string) => Promise<void>; tell: () => void }) {
    this.store = input.store;
    this.page = input.page;
    this.withRight = input.withRight;
    this.settled = input.settled;
    this.tell = input.tell;
  }

  /** An edit was saved. */
  saved(documentId: string, docId: string, at = Date.now()) {
    if (docId !== this.page) return;
    const u = this.unfinished.get(documentId);
    if (u) u.last = Math.max(u.last, at);
    this.schedule(documentId, u ?? { first: at, last: at, timer: null });
  }

  came(documentId: string, userId: string) {
    this.lost.get(documentId)?.delete(userId);
  }

  /** `left`: they went back or opened something else; if not, the connection just ended. `empty`: whether nobody has it open now. */
  async went(documentId: string, userId: string, how: { left: boolean; typed: boolean; empty: () => boolean }) {
    if (!how.left && how.typed) this.lost.set(documentId, (this.lost.get(documentId) ?? new Set()).add(userId));
    if (!how.empty()) return;
    await this.settled(documentId); // what they typed last may still be on its way
    if (how.empty() && this.unfinished.has(documentId) && !this.lost.get(documentId)?.size) await this.finish(documentId);
  }

  /** What was typed before this process started, and isn't finished. */
  async catchUp() {
    for (const { documentId, first, last } of await this.store.unfinished(this.page)) if (!this.unfinished.has(documentId)) this.schedule(documentId, { first, last, timer: null });
  }

  /** Everything, now. */
  async all() {
    await this.catchUp();
    await Promise.all([...this.unfinished.keys()].map((id) => this.finish(id, true)));
  }

  end() {
    this.over = true;
    for (const { timer } of this.unfinished.values()) if (timer) clearTimeout(timer);
  }

  private schedule(documentId: string, u: Unfinished) {
    this.unfinished.set(documentId, u);
    if (u.timer) clearTimeout(u.timer);
    const steady = Math.min(Math.max(u.first + STEADY_MS, u.last + PAUSE_MS), u.first + STEADY_MS + LATEST_MS);
    this.wait(documentId, u, Math.min(u.last + QUIET_MS, steady) - Date.now());
  }

  private wait(documentId: string, u: Unfinished, ms: number) {
    if (this.over) return;
    u.timer = setTimeout(() => void this.finish(documentId), Math.max(0, ms));
    u.timer.unref();
  }

  /** Makes a version of what is saved now. False if it couldn't be made. `now`: somebody waits for it, so it doesn't wait for its place. */
  finish(documentId: string, now = false): Promise<boolean> {
    return now ? this.inTurn(documentId) : this.inLine(() => this.inTurn(documentId));
  }

  /** One after the other for each document. */
  private inTurn(documentId: string): Promise<boolean> {
    const mine = (this.turns.get(documentId) ?? Promise.resolve(true)).then(() => this.finishNow(documentId));
    this.turns.set(documentId, mine);
    void mine.then(() => this.turns.get(documentId) === mine && this.turns.delete(documentId));
    return mine;
  }

  private inLine(make: () => Promise<boolean>): Promise<boolean> {
    let took = 0;
    const mine = this.line.then(() => {
      const since = performance.now();
      return make().finally(() => (took = performance.now() - since));
    });
    this.line = mine.catch(() => undefined).then(() => new Promise((go) => setTimeout(go, Math.min(REST_MAX_MS, REST * took)).unref()));
    return mine;
  }

  private async finishNow(documentId: string): Promise<boolean> {
    const u = this.unfinished.get(documentId);
    if (u?.timer) clearTimeout(u.timer);
    this.unfinished.delete(documentId);
    try {
      await this.settled(documentId);
      const made = await this.withRight(async () => {
        if (!(await this.store.hasUnfinished(documentId, this.page))) return false;
        return textOf(this.store, documentId, this.page, (text) => this.store.saveVersion(documentId, this.page, text));
      });
      this.lost.delete(documentId);
      if (made) this.tell();
      return true;
    } catch (err) {
      // Locked meanwhile: its draft stays as it is until it's unlocked and somebody types again. Deleted: there is nothing left to do.
      if (err instanceof DocumentClosed) return false;
      console.error("[smarts] a finished version was not made:", err instanceof Error ? err.message : err);
      if (err instanceof BlockTooLarge || err instanceof NoRoom) return false; // it won't get smaller by waiting
      const again = this.unfinished.get(documentId) ?? u ?? { first: Date.now(), last: Date.now(), timer: null };
      this.unfinished.set(documentId, again);
      if (again.timer) clearTimeout(again.timer);
      this.wait(documentId, again, AGAIN_MS);
      return false;
    }
  }
}
