// An agent's text on a page that people may have open. A plugin's text, or a
// person's from another program, comes the same way.
//
// Paperclip's server has asked everything that can refuse it but what only this
// process knows: whether the text was made from the newest version, and whether
// somebody is writing in the same lines. The answer is one of three: saved, not
// saved, or, when the database didn't say, not known. After "not known" the
// same call may come again: it finds its version, or is made now, and never both.
//
//   1. The text is compared with the version it was made from (compare.ts), and
//      that difference is made on the page as it is now (change.ts).
//   2. It is saved as an edit in the agent's name, and in the same transaction
//      the text as a finished version. What people have typed and not finished
//      stays in the draft, and isn't in that version.
//   3. If somebody's edit was saved in between and touches what this one depends
//      on, it is made again on the page as it is then. Else it's the same as if
//      it had come after that edit.
//
// Nothing is saved any more once nobody waits for the answer.
import { randomUUID } from "node:crypto";

import type { Finisher } from "./finish.ts";
import { storedBytes } from "../markdown/size.ts";
import { kindOf } from "./kind-of.ts";
import { COMPARED_BYTES, NoRoomNow, PageTooLarge, withPageThread } from "./page-host.ts";
import type { Attempt, Edit, PageCall } from "./page-thread.ts";
import { agentName, b64, newKeeper, type Room } from "./room.ts";
import type { AgentVersion, Newest, SmartStore } from "./store.ts";
import { bytesOf, storedOf } from "./text.ts";

/** A cursor that has stood still for longer isn't somebody writing. */
const BUSY_MS = 10_000;
/** So much of the caller's time is left for the way back. */
const SPARE_MS = 500;
const ATTEMPTS = 8;
/** Such an edit is named so in the log. Whoever sent the text hasn't typed anything that is still to be finished. */
export const TEXT_EDIT = "text:";

export type AgentText = { callId: string; agentId: string | null; userId: string | null; runId: string | null; baseRevisionId: string; title: string; body: string };
export type NotSaved = "outdated" | "waiting" | "locked" | "gone" | "changed" | "busy" | "too-large" | "no-room" | "late" | "being-locked";
export type Outcome =
  | { saved: true; versionId: string }
  /** `say`: for the agent, if there is more to say than the reason. `line`: which line it's about. */
  | { saved: false; why: NotSaved; say?: string; line?: string }
  | { saved: null };
type Refusal = Exclude<Outcome, { saved: true }>;

type Ask = <A>(call: PageCall) => Promise<A>;
type Input = {
  store: SmartStore;
  page: string;
  roomFor: (documentId: string) => Room;
  finisher: Finisher;
  /** Nothing is saved in this document just now, until it's locked. */
  beingLocked: (documentId: string) => boolean;
  withRight: <T>(work: () => Promise<T>) => Promise<T>;
  /** There is an agent's version that its own server will save, or, if that has died, this one's. */
  tell: () => void;
};

/** What the room answers, in our words. The others are the store's own. */
const REFUSED: Record<string, NotSaved> = { "no-room": "no-room", "too-large": "too-large", locked: "locked", gone: "gone", late: "late", outdated: "outdated", waiting: "waiting" };

const notNow = (err: unknown): Refusal => {
  if (err instanceof PageTooLarge) return { saved: false, why: "too-large" };
  if (!(err instanceof NoRoomNow)) console.error("[smarts] a text for a page:", kindOf(err));
  return { saved: false, why: "no-room" };
};

export class AgentTexts {
  private readonly input: Input;
  constructor(input: Input) {
    this.input = input;
  }

  /** `leftMs`: how long the caller still waits. */
  async write(documentId: string, text: AgentText, leftMs: number): Promise<Outcome> {
    const { store, finisher, withRight } = this.input;
    const end = performance.now() + leftMs - SPARE_MS;
    const late = () => performance.now() > end;
    let sent = false;
    let stop = () => {};
    const work = finisher.inTurn(documentId, () => withRight(async (): Promise<Outcome> => {
      if (late()) return { saved: false, why: "late" };
      // Whoever locks it waits for the agent's transaction, and that one for this answer.
      if (this.input.beingLocked(documentId)) return { saved: false, why: "being-locked" };
      const before = await store.versionOfCall(documentId, text.callId);
      if (before) return { saved: true, versionId: before };
      const newest = await store.newest(documentId);
      if (!newest) return { saved: false, why: "gone" };
      if (newest.locked) return { saved: false, why: "locked" };
      if (newest.waiting) return { saved: false, why: "waiting" };
      if (newest.revisionId !== text.baseRevisionId) return { saved: false, why: "outdated" };
      const lacks = await this.bringOntoPage(documentId, newest, late, (end) => (stop = end));
      if (lacks) return lacks;
      const state = newest.state ?? (await store.newest(documentId))?.state ?? null;
      const outcome = await this.put(state, { ...text, id: randomUUID(), documentId }, late, { canStop: (end) => (stop = end), onSend: () => (sent = true) });
      if (outcome.saved) this.input.tell();
      return outcome;
    }).finally(() => (stop = () => {}))).catch((err): Outcome => {
      const refusal = notNow(err);
      return sent && !(err instanceof PageTooLarge || err instanceof NoRoomNow) ? { saved: null } : refusal;
    });
    let timer: NodeJS.Timeout | undefined;
    // Nothing of it is saved after `end`. But if its COMMIT is on its way then, nobody can say yet what became of it.
    const over = new Promise<Outcome>((go) => (timer = setTimeout(() => {
      go(sent ? { saved: null } : { saved: false, why: "late" });
      stop(); // a text that takes this long to read mustn't hold up the next one
    }, leftMs - SPARE_MS / 2)));
    return Promise.race([work, over]).finally(() => clearTimeout(timer));
  }

  /**
   * A text that was saved while nobody could write in the document, because Smarts were switched off, comes onto the page
   * when it's next used. Says why it can't: whoever wrote on that page would write that text away.
   */
  async catchUp(documentId: string, waitMs: number): Promise<string | null> {
    const { store, finisher, withRight } = this.input;
    if (!(await store.hasOtherText(documentId))) return null;
    const end = performance.now() + waitMs;
    const work = finisher.inTurn(documentId, () => withRight(async () => {
      const newest = await store.newest(documentId);
      if (!newest || newest.locked || newest.waiting) return null;
      return this.bringOntoPage(documentId, newest, () => performance.now() > end);
    })).catch(notNow);
    // Somebody may hold the document's row for longer. Then it comes onto the page after this, and the page asks again.
    let timer: NodeJS.Timeout | undefined;
    const over = new Promise<Refusal>((go) => (timer = setTimeout(() => go({ saved: null }), waitMs)));
    const outcome = await Promise.race([work, over]).finally(() => clearTimeout(timer));
    return outcome && `a text that was saved outside the editor isn't on its page yet: ${outcome.saved === false ? outcome.why : "not known"}`;
  }

  /**
   * If the newest text was saved without its page, what it changed goes onto the page like an agent's text, in the name of
   * whoever saved it. Null if everything is on the page now.
   */
  private async bringOntoPage(documentId: string, newest: Newest, late: () => boolean, canStop?: (end: () => void) => void): Promise<Refusal | null> {
    if (newest.state || (!newest.before && !newest.body)) return null;
    const version = { documentId, id: randomUUID(), callId: null, runId: null, agentId: newest.byAgentId, userId: newest.byUserId, title: newest.title, body: newest.body, baseRevisionId: newest.revisionId, isRevision: true as const };
    const outcome = await this.put(newest.before, version, late, { canStop });
    if (outcome.saved) return null;
    // It's in a line that somebody hadn't finished. That text is saved already, so nobody can be told to send it again: theirs is
    // finished now and replaces it, which the new revision says (../versions.ts).
    if (outcome.saved === false && (outcome.why === "changed" || outcome.why === "busy")) void this.input.finisher.finish(documentId);
    return outcome;
  }

  /**
   * `base`: the page that the text was made from; null for one that never said anything. A text that would be too large as a page
   * of lines goes there whole, as one block of its source: then people see it, and agents go on writing in the document.
   */
  private async put(base: Uint8Array | null, version: Omit<AgentVersion, "state" | "first">, late: () => boolean, { canStop, onSend }: { canStop?: (end: () => void) => void; onSend?: () => void }): Promise<Outcome> {
    const lines = storedBytes(version.body), whole = lines > COMPARED_BYTES;
    const bytes = Math.max(await bytesOf(this.input.store, version.documentId, this.input.page), base?.byteLength ?? 0, whole ? 3 * Buffer.byteLength(version.body) : lines);
    if (bytes > COMPARED_BYTES) throw new PageTooLarge();
    return withPageThread(bytes, (ask, end) => {
      canStop?.(end);
      return this.putWith(ask, base, whole, version, late, onSend);
    });
  }

  private async putWith(ask: Ask, base: Uint8Array | null, whole: boolean, version: Omit<AgentVersion, "state" | "first">, late: () => boolean, onSend?: () => void): Promise<Outcome> {
    const { documentId } = version;
    const { store, page, roomFor } = this.input;
    const room = roomFor(documentId);
    const inbox: Edit[] = [];
    let ready: AgentVersion | null = null;
    let answered: (error: string | null) => void = () => undefined;
    const conn = newKeeper({ id: version.agentId ? agentName(version.agentId) : (version.userId ?? ""), name: "" }, {
      saved: (docId, update, _by, own) => void (own || inbox.push({ doc: docId === page ? "page" : "root", update })),
      may: () => ask<boolean>({ op: "stands", edits: inbox.splice(0) }).catch(() => false),
      late,
      version: () => ready!,
    }, (msg) => answered(msg.t === "ack" ? null : String(msg.error)));
    // From here on it hears of every save. What was saved before is in what it reads now.
    room.enter(conn);
    try {
      const pictures = await store.pictures(documentId);
      const [now, root] = [await storedOf(store, documentId, page), await storedOf(store, documentId, documentId)];
      await ask<void>({ op: "agent", documentId, base, page: now.updates, root: root.updates, title: version.title, body: version.body, pictures, whole });
      for (let round = 1; round <= ATTEMPTS && !late(); round++) {
        const attempt = await ask<Attempt>({ op: "attempt", edits: inbox.splice(0), cursors: [...room.cursors(page, BUSY_MS)] });
        if ("refused" in attempt) return { saved: false, why: attempt.refused.code, say: attempt.refused.say, line: attempt.refused.line };
        ready = { ...version, state: attempt.state, first: attempt.first };
        onSend?.();
        const error = await new Promise<string | null>((resolve) => {
          answered = resolve; // all edits of one message get the same answer
          room.handle(conn, { t: "together", m: attempt.edits.map(({ doc, update }) => ({ t: "push", id: 0, doc: doc === "page" ? page : documentId, op: `${TEXT_EDIT}${randomUUID()}`, data: b64(update) })) });
        });
        if (error === null) return { saved: true, versionId: version.id };
        if (REFUSED[error]) return { saved: false, why: REFUSED[error] };
        // By now it's certain in the database. If that can be asked, so is this answer.
        if (error === "store unavailable") return (await store.hasVersion(version.id)) ? { saved: true, versionId: version.id } : { saved: false, why: "no-room" };
        if (error === "being-made") await new Promise((go) => setTimeout(go, 100));
      }
      return { saved: false, why: late() ? "late" : "changed" };
    } finally {
      room.leave(conn);
    }
  }
}
