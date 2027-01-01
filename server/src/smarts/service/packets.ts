// One outbox per connection: at most one packet every PACKET_MS, holding
// everything new for that person.
//
//   - The first message after a quiet moment goes out at once; what follows
//     within PACKET_MS shares the next packet.
//   - Saved edits and replies are queued in order. Cursors are not queued: the
//     room keeps each person's newest one, and a packet takes those that changed
//     since this connection's last packet (`Source.presence`).
//   - The next packet waits until the last one has left the socket. A receiver
//     that falls behind by more than QUEUE_LIMIT bytes loses its queue of edits,
//     not the edits: it catches up from the edit log (`Source.missed`).
//   - While the access rules say no (`Outbox.open`), nothing leaves: it waits
//     here, or is dropped here and read back later, as for a slow receiver.
//     They are asked only when there is something to tell. A sign of life tells
//     nothing: the answer to a ping, or a cursor that is where it was. It leaves
//     without asking, unless the connection is held.
//     This file also decides alone when a socket is read (`listen`), so that a
//     hold, the limit on unanswered requests and the person's share (share.ts)
//     don't undo each other.
//   - One timer serves every connection. It exists only within PACKET_MS of a
//     packet, so with nothing to send no timer runs.
import type { WebSocket } from "ws";

import { metrics } from "./metrics.ts";

export const PACKET_MS = 50;
const QUEUE_LIMIT = 64 * 1024;
/**
 * Replies (receipts, pongs) are never dropped: the log can't answer a request.
 * So what one connection may have unanswered is bounded instead: past this many
 * bytes of its requests and our replies, nothing more is read from its socket.
 */
const UNANSWERED_LIMIT = 256 * 1024;

/** A long message in parts, so that one copy of a document, in `bodies`, is shared by everyone it is sent to. */
export type Parts = { head: string; bodies: Buffer[]; tail: string; sent: () => void };
/** `back`: read back from the log, for someone who fell behind. */
type Item = { text: string; seq: number; back?: true; alive?: true } | Parts;
const isEdit = (i: Item): i is { text: string; seq: number; back?: true } => "seq" in i && i.seq > 0;

export type MissedEdits = { messages: { text: string; seq: number }[]; upTo: number; caughtUp: () => boolean };

/**
 * An answer made for this person alone (their pins), not the document's
 * traffic. Only the newest is kept, and it is judged as it leaves: one that no
 * longer counts is never sent; `stale` is called, to ask again.
 */
export type OwnAnswer = { text: string; counts: () => boolean; sent: () => void; stale: () => void };

export type Source = {
  /** Everyone's newest cursor that changed since the last call, as one message, or null. */
  presence: () => string | null;
  /** The next saved edits after `seq`, from the edit log. */
  missed: (seq: number) => Promise<MissedEdits>;
};

/** Bytes waiting in all outboxes, and requests received but not answered: counted against the memory ceiling. */
export const waiting = { bytes: 0 };

// Outboxes that sent a packet less than PACKET_MS ago, oldest first.
let cooling: Outbox[] = [];
let timer: NodeJS.Timeout | null = null;
// Outboxes with a first message after a quiet moment: sent once the current work is done, so a batch goes out whole.
let ready: Outbox[] = [];

function armTimer() {
  if (timer || cooling.length === 0) return;
  timer = setTimeout(onTimer, Math.max(1, Math.ceil(cooling[0].sentAt + PACKET_MS - performance.now())));
}

function onTimer() {
  timer = null;
  const now = performance.now();
  let i = 0;
  while (i < cooling.length && cooling[i].sentAt + PACKET_MS <= now) i++;
  const due = cooling.slice(0, i);
  cooling = cooling.slice(i);
  for (const o of due) {
    o.cooling = false;
    o.flush();
  }
  armTimer();
}

export class Outbox {
  /** Managed by this file: when the last packet was handed to the socket, and whether PACKET_MS has yet to pass. */
  sentAt = 0;
  cooling = false;
  private isReady = false;
  private items: Item[] = [];
  private bytes = 0;
  private replyBytes = 0;
  private requestBytes = 0;
  /** The reasons not to read from this person's socket. */
  private over = false;
  private held = false;
  private resting = false;
  private waits = false;
  private own: OwnAnswer | null = null;
  /** Tells whoever keeps a document that this connection is done with it. */
  private sending: (() => void) | null = null;
  private presenceChanged = false;
  /** Of these cursors, at least one has moved, come or gone. */
  private presenceTells = false;
  /** A packet has been handed to the socket and has not left it yet. */
  private inFlight = false;
  /** Set while this receiver is behind: the number of the last edit it has, or has queued. */
  private behind: { seq: number; reading: boolean } | null = null;
  private closed = false;
  private readonly ws: WebSocket;
  source: Source | null = null;
  /** Set by the access rules (access.ts), asked when there is something to tell: whether it may leave just now. Whoever turns it on again calls `resume`. */
  open: () => boolean = () => true;

  constructor(ws: WebSocket) {
    this.ws = ws;
  }

  /** Queues a reply or notice. */
  reply(text: string, alive?: true) {
    if (this.closed) return;
    this.replyBytes += text.length;
    this.add({ text, seq: 0, alive }, text.length);
    this.pace();
  }

  /** `bytes` of this person's requests came in (or, negative, were dealt with). */
  request(bytes: number) {
    if (this.closed) return;
    this.requestBytes += bytes;
    waiting.bytes += bytes;
    this.pace();
  }

  private pace() {
    this.over = this.requestBytes + this.replyBytes > UNANSWERED_LIMIT;
    this.listen();
  }

  private listen() {
    const stop = this.over || this.held || this.resting || this.waits;
    if (this.closed || this.ws.readyState !== this.ws.OPEN || stop === this.ws.isPaused) return;
    if (stop) this.ws.pause();
    else this.ws.resume();
  }

  /** This person's access is not confirmed: nothing more is read from them (and `open` says no). */
  hold() {
    this.held = true;
    this.listen();
  }

  /** Confirmed again, or still: what waited goes out, and they are read again unless they have too much unanswered. */
  resume() {
    this.held = false;
    this.listen();
    if (this.hasSome()) this.want();
  }

  /** This person has sent more than their share (share.ts): nothing more is read from them for a while. */
  rest(on: boolean) {
    this.resting = on;
    this.listen();
  }

  /** The rest of a large message waits its turn (share.ts). */
  wait(on: boolean) {
    this.waits = on;
    this.listen();
  }

  /** Sets, replaces or (null) withdraws this person's own answer. */
  answer(own: OwnAnswer | null) {
    if (this.closed) return;
    waiting.bytes += (own?.text.length ?? 0) - (this.own?.text.length ?? 0);
    this.own = own;
    if (own) this.want();
  }

  document(parts: Parts) {
    if (this.closed) return parts.sent();
    // The bodies are shared buffers, counted where they are kept; not per receiver.
    this.add(parts, parts.head.length + parts.tail.length);
  }

  /** Queues one saved edit; `text` is shared by all receivers. */
  edit(text: string, seq: number) {
    if (this.closed || this.behind) return;
    this.add({ text, seq }, text.length);
    if (this.bytes - this.replyBytes > QUEUE_LIMIT && (this.inFlight || !this.open())) this.fallBehind();
  }

  /** This receiver has everything up to `seq` only, whatever was sent to it before: it gets what is newer from the edit log, after what is queued. */
  since(seq: number) {
    if (this.closed) return;
    // Another object, so that a page being read just now is dropped: it may begin later than this.
    this.behind = { seq: Math.min(seq, this.behind?.seq ?? seq), reading: false };
    this.want();
  }

  /** `tells`: one has moved, come or gone; else they only show that their people are still there. */
  cursors(tells = true) {
    if (this.closed) return;
    this.presenceChanged = true;
    this.presenceTells ||= tells;
    this.want();
  }

  /** Forgets everything queued and never sends again. */
  close() {
    if (this.closed) return;
    this.answer(null);
    this.closed = true;
    waiting.bytes -= this.bytes + this.requestBytes;
    if (this.ws.isPaused) this.ws.resume(); // or its close would never be read
    for (const i of this.items) if ("bodies" in i) i.sent();
    this.sending?.();
    this.sending = null;
    this.items = [];
    this.bytes = 0;
    this.behind = null;
  }

  private add(item: Item, bytes: number) {
    this.items.push(item);
    this.bytes += bytes;
    waiting.bytes += bytes;
    this.want();
  }

  private hasSome() {
    return this.items.length > 0 || this.presenceChanged || this.behind !== null || this.own !== null;
  }

  /** Whether what waits tells anything about the document or its people. */
  private tells() {
    return this.presenceTells || this.behind !== null || this.own !== null || this.items.some((i) => !("alive" in i && i.alive));
  }

  private want() {
    if (this.inFlight || this.cooling || this.isReady) return;
    this.isReady = true;
    if (ready.push(this) === 1) {
      setImmediate(() => {
        const now = ready;
        ready = [];
        for (const o of now) {
          o.isReady = false;
          o.flush();
        }
      });
    }
  }

  private fallBehind() {
    // What was just read back stays (one page at most): dropped each time someone types, it would never arrive on a slow line.
    const drop = (i: Item): i is { text: string; seq: number } => isEdit(i) && !i.back;
    const first = this.items.find(drop);
    if (!first) return;
    metrics.receiversFellBehind += 1;
    this.behind = { seq: first.seq - 1, reading: false };
    const kept = this.items.filter((i) => !drop(i));
    let bytes = 0;
    for (const i of kept) bytes += "text" in i ? i.text.length : i.head.length + i.tail.length;
    waiting.bytes += bytes - this.bytes;
    this.items = kept;
    this.bytes = bytes;
  }

  private async catchUp(behind: { seq: number; reading: boolean }) {
    behind.reading = true;
    try {
      const page = await this.source!.missed(behind.seq);
      if (this.closed || this.behind !== behind) return;
      behind.seq = page.upTo;
      if (page.caughtUp()) this.behind = null;
      metrics.editsReadBack += page.messages.length;
      for (const m of page.messages) this.add({ ...m, back: true }, m.text.length);
      this.want();
    } catch {
      // The log can't be read just now. The connection holds nothing newer than
      // `behind.seq`; closing it makes the client resync from its own state.
      if (!this.closed) this.ws.close(1013, "could not catch up");
    } finally {
      behind.reading = false;
    }
  }

  /** Sends one packet if there is something to send, it may leave, and the last one has left. Called by this file only. */
  flush() {
    if (this.closed || this.inFlight || this.cooling || this.held || !this.hasSome()) return;
    if (this.ws.readyState !== this.ws.OPEN || (this.tells() && !this.open())) return;
    // Not only when nothing waits: someone who types has a receipt in every packet, and would never catch up.
    if (this.behind && !this.behind.reading && !this.items.some(isEdit)) void this.catchUp(this.behind);

    const first = this.items[0];
    if (first && "bodies" in first) {
      this.items.shift();
      this.took(first.head.length + first.tail.length);
      this.sending = first.sent;
      this.ws.send(first.head, { fin: false });
      for (const b of first.bodies) this.ws.send(b, { fin: false, binary: false });
      return this.hand(first.tail);
    }
    const parts: string[] = [];
    let n = 0;
    let bytes = 0;
    for (; n < this.items.length; n++) {
      const item = this.items[n];
      if ("bodies" in item) break;
      parts.push(item.text);
      bytes += item.text.length;
      if (item.seq === 0) this.replyBytes -= item.text.length;
    }
    if (n === this.items.length) this.items = [];
    else this.items = this.items.slice(n);
    this.took(bytes);
    this.pace();
    const own = this.own;
    if (own) {
      this.answer(null);
      if (own.counts()) {
        parts.push(own.text);
        own.sent();
      } else own.stale();
    }
    if (this.presenceChanged) {
      this.presenceChanged = this.presenceTells = false;
      const p = this.source?.presence();
      if (p) parts.push(p);
    }
    if (parts.length === 0) return;
    metrics.messagesPacked += parts.length;
    this.hand(parts.length === 1 ? parts[0] : `{"t":"packet","m":[${parts.join(",")}]}`);
  }

  private took(bytes: number) {
    this.bytes -= bytes;
    waiting.bytes -= bytes;
  }

  private hand(text: string) {
    this.inFlight = true;
    this.sentAt = performance.now();
    this.cooling = true;
    cooling.push(this);
    armTimer();
    metrics.packetsSent += 1;
    this.ws.send(text, () => {
      this.inFlight = false;
      this.sending?.();
      this.sending = null;
      if (!this.closed && !this.cooling && this.hasSome()) this.flush();
    });
  }
}
