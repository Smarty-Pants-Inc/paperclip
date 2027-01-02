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
// If somebody brought an older version back meanwhile, what that replaced becomes
// a version of its own, right before the one that came back. So Paperclip has
// both, and the replaced one is its newest only until the next one is saved.
//
// The times are those of the saved edits, so they are the same after a restart:
// what isn't finished then is found in the log. Nothing is looked at while there
// is nothing unfinished.
import { kindOf } from "./kind-of.ts";
import { NoRoom } from "./own.ts";
import { BlockTooLarge } from "./sections.ts";
import { DocumentClosed, type SmartStore } from "./store.ts";
import { type Text, textOf } from "./text.ts";

const QUIET_MS = 5 * 60_000;
const STEADY_MS = 30 * 60_000;
const LATEST_MS = 5 * 60_000;
const PAUSE_MS = 3_000;
/** After a page that took so long, the next one waits this many times as long, up to a limit: whoever opens and leaves pages again and again keeps nobody else waiting. */
const REST = 3;
const REST_MAX_MS = 5_000;
/** After a failure: again after this long. */
const AGAIN_MS = 30_000;

/** "never": this page can't be made into a text, however often it is tried. */
export type Outcome = "finished" | "not now" | "never";
type Unfinished = { first: number; last: number; timer: NodeJS.Timeout | null };

export class Finisher {
  private readonly store: SmartStore;
  private readonly page: string;
  private readonly withRight: <T>(work: () => Promise<T>) => Promise<T>;
  private readonly settled: (documentId: string) => Promise<void>;
  private readonly tell: () => void;
  private readonly unfinished = new Map<string, Unfinished>();
  /** Connections that broke after their person had typed, or perhaps had, by document. */
  private readonly lost = new Map<string, Set<{ userId: string }>>();
  private readonly turns = new Map<string, Promise<Outcome>>();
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
    for (const one of this.lost.get(documentId) ?? []) if (one.userId === userId) this.lost.get(documentId)!.delete(one);
  }

  /**
   * `left`: they went back or opened something else; if not, the connection just ended. `typed`: whether anything of theirs
   * was saved in it. `empty`: whether nobody has it open now.
   */
  async went(documentId: string, userId: string, how: { left: boolean; typed: () => boolean; empty: () => boolean }) {
    // Their first words may still be on their way. Until that's known they count as somebody who typed, also for whoever goes after them.
    const broke = how.left ? null : { userId };
    if (broke) this.lost.set(documentId, (this.lost.get(documentId) ?? new Set()).add(broke));
    else if (!how.empty()) return;
    await this.settled(documentId); // what they typed last may still be on its way
    if (broke && !how.typed()) this.lost.get(documentId)?.delete(broke);
    if (how.empty() && this.unfinished.has(documentId) && !this.lost.get(documentId)?.size) await this.finish(documentId);
  }

  /** What was typed before this process started, and isn't finished. */
  async catchUp() {
    for (const { documentId, first, last } of await this.store.unfinished(this.page)) if (!this.unfinished.has(documentId)) this.schedule(documentId, { first, last, timer: null });
  }

  /** Everything, now. */
  async all() {
    await this.catchUp();
    await Promise.all([...this.unfinished.keys()].map((id) => this.finishAtOnce(id)));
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

  /** Makes a version of what is saved now, when its turn comes: nobody waits for it. */
  finish(documentId: string): Promise<Outcome> {
    let took = 0;
    const mine = this.line.then(() => {
      const since = performance.now();
      return this.finishAtOnce(documentId).finally(() => (took = performance.now() - since));
    });
    this.line = mine.catch(() => undefined).then(() => new Promise((go) => setTimeout(go, Math.min(REST_MAX_MS, REST * took)).unref()));
    return mine;
  }

  /** The same for somebody who waits for it, of what is saved once `before` is done. One after the other for each document. */
  finishAtOnce(documentId: string, before = () => this.settled(documentId)): Promise<Outcome> {
    const mine = (this.turns.get(documentId) ?? Promise.resolve()).then(() => this.finishNow(documentId, before));
    this.turns.set(documentId, mine);
    void mine.then(() => this.turns.get(documentId) === mine && this.turns.delete(documentId));
    return mine;
  }

  private async finishNow(documentId: string, before: () => Promise<void>): Promise<Outcome> {
    const u = this.unfinished.get(documentId);
    if (u?.timer) clearTimeout(u.timer);
    this.unfinished.delete(documentId);
    try {
      await before();
      const made = await this.withRight(() => this.make(documentId));
      this.lost.delete(documentId);
      if (made) this.tell();
      return "finished";
    } catch (err) {
      // Locked meanwhile: its draft stays as it is until it's unlocked and somebody types again. Deleted: there is nothing left to do.
      if (err instanceof DocumentClosed) return "not now";
      console.error("[smarts] a finished version was not made:", kindOf(err));
      if (err instanceof BlockTooLarge || err instanceof NoRoom) return "never"; // it won't get smaller by waiting
      const again = this.unfinished.get(documentId) ?? u ?? { first: Date.now(), last: Date.now(), timer: null };
      this.unfinished.set(documentId, again);
      if (again.timer) clearTimeout(again.timer);
      this.wait(documentId, again, AGAIN_MS);
      return "not now";
    }
  }

  /** A version of everything there is, and before it one of each text that an older version replaced. False if there was nothing to make one of. */
  private async make(documentId: string): Promise<boolean> {
    const save = (text: Text) => this.store.saveVersion(documentId, this.page, text);
    let next = await this.store.nextVersion(documentId, this.page);
    if (!next) return false;
    // Typed, and then brought back to what Paperclip has: nothing has changed in the end, and an approval that waits for that text stays.
    if (next.replaced !== null && (await textOf(this.store, documentId, this.page, async (text) => (await this.store.isSaved(documentId, text)) && (await save(text), true)))) return true;
    let made = false;
    for (; next?.replaced; next = await this.store.nextVersion(documentId, this.page)) made = (await textOf(this.store, documentId, this.page, save, next.replaced)) || made;
    return (await textOf(this.store, documentId, this.page, save)) || made;
  }
}
