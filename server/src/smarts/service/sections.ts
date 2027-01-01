// Reads a large page a section at a time. As one live Yjs document a page of
// 6.4 MB takes about a hundred, more than there is for it beside the documents
// that people have open. Its Markdown needs only a few blocks at once.
//
// So the stored update is gone through once, and for every part of it (a
// "struct") it is noted which block it belongs to: it says so itself, or the
// part does that it was written beside or inside. Then a small document is made
// of one section after another, from the same bytes, in which everything else is
// marked as gone (Yjs' own GC). Yjs puts each together as it would the whole
// page: a part is only ever placed by others of the same block.
//
// The cells of a large table are sections of their own.
import * as decoding from "lib0/decoding";
import * as encoding from "lib0/encoding";
import * as Y from "yjs";

/** What a struct and a byte take in a live document. */
const cost = (structs: number, bytes: number) => structs * 480 + 2 * bytes;
/** A section is about this large. One block that takes more is a section by itself, up to the most: some 25,000 structs. */
const SECTION = 3 * 1048576;
const MOST = 14 * 1048576;
export class BlockTooLarge extends Error {
  constructor() {
    super("one text on this page was put together in too many pieces to be read");
  }
}

/** For long work on this thread: people's edits go on in between, every few hundredths of a second. */
export class Turns {
  private since = performance.now();
  due = () => performance.now() - this.since > 20;
  async next() {
    await new Promise((go) => setImmediate(go));
    this.since = performance.now();
  }
}

/** Lists that grow without holding every number as an object. */
class Numbers {
  private all = new Uint32Array(4096);
  length = 0;
  push(n: number) {
    if (this.length === this.all.length) {
      const more = new Uint32Array(this.all.length * 2);
      more.set(this.all);
      this.all = more;
    }
    this.all[this.length++] = n;
  }
  get = (i: number) => this.all[i];
  set = (i: number, n: number) => void (this.all[i] = n);
}

/** A part of the page that is read as one: a block, or (`of`) some of its cells. */
type Unit = { block: string; of: number; structs: number; bytes: number };
const NONE = 0;
/** Not looked up yet, and being looked up. */
const UNKNOWN = 0xffffffff, LOOKING = 0xfffffffe;

// A struct begins with one byte: its kind, and what follows.
const KIND = 31, GONE = 0, MISSING = 10, HAS_KEY = 32, HAS_RIGHT = 64, HAS_LEFT = 128;

/** Goes over one struct's content, in Yjs' first format (yjs/src/structs), and says how long it is and whether it is a type of its own. */
function skip(d: decoding.Decoder, kind: number): { length: number; type: boolean } {
  const one = { length: 1, type: false };
  switch (kind) {
    case 1: return { length: decoding.readVarUint(d), type: false }; // deleted
    case 2: { // JSON
      const length = decoding.readVarUint(d);
      for (let i = 0; i < length; i++) skipBytes(d);
      return { length, type: false };
    }
    case 3: skipBytes(d); return one; // binary
    case 4: { // letters, counted as JavaScript does: two for those of four bytes
      let length = 0;
      for (const end = decoding.readVarUint(d) + d.pos; d.pos < end; d.pos++) {
        const byte = d.arr[d.pos];
        if ((byte & 0xc0) !== 0x80) length += byte >= 0xf0 ? 2 : 1;
      }
      return { length, type: false };
    }
    case 5: skipBytes(d); return one; // embed
    case 6: skipBytes(d); skipBytes(d); return one; // format
    case 7: { // type
      const ref = decoding.readVarUint(d);
      if (ref === 3 || ref === 5) skipBytes(d); // XML, by name
      return { length: 1, type: true };
    }
    case 8: { // any
      const length = decoding.readVarUint(d);
      for (let i = 0; i < length; i++) decoding.readAny(d);
      return { length, type: false };
    }
    case 9: skipBytes(d); decoding.readAny(d); return one; // a document
    default: throw new Error(`an edit of a kind that isn't known here (${kind})`);
  }
}
const skipBytes = (d: decoding.Decoder) => {
  const n = decoding.readVarUint(d);
  d.pos += n;
};

export class Sections {
  private readonly update: Uint8Array;
  /** Per author: their number, and which of the structs below are theirs. */
  private readonly authors: { client: number; from: number; to: number; end: number; clock: number }[] = [];
  private readonly byClient = new Map<number, number>();
  // Per struct: its first number, where it starts, and its unit; and the one it says it belongs with, until that is looked up.
  private readonly clock = new Numbers();
  private readonly at = new Numbers();
  private readonly unit = new Numbers();
  private refAuthor = new Numbers();
  private refClock = new Numbers();
  /** Where the deletions begin. */
  private end = 0;
  /** The lists that hold a table's cells, by row. */
  private readonly cells = new Set<number>();
  private readonly units: Unit[] = [{ block: "", of: NONE, structs: 0, bytes: 0 }];
  private unitOf = new Map<string, number>();

  static async of(update: Uint8Array): Promise<Sections> {
    const s = new Sections(update);
    await s.read();
    return s;
  }

  private constructor(update: Uint8Array) {
    this.update = update;
  }

  private async read() {
    const turns = new Turns();
    const d = decoding.createDecoder(this.update);
    const clients: number[] = []; // as they are referred to, before all of them are known
    const known = new Map<number, number>();
    const number = (client: number) => {
      let n = known.get(client);
      if (n === undefined) known.set(client, (n = clients.push(client) - 1));
      return n;
    };
    for (let left = decoding.readVarUint(d); left > 0; left--) {
      let structs = decoding.readVarUint(d);
      const client = decoding.readVarUint(d);
      let clock = decoding.readVarUint(d);
      const author = { client, from: this.clock.length, to: 0, end: 0, clock: 0 };
      for (; structs > 0; structs--) {
        if (structs % 256 === 0 && turns.due()) await turns.next();
        const i = this.clock.length;
        this.clock.push(clock);
        this.at.push(d.pos);
        const info = decoding.readUint8(d);
        const kind = info & KIND;
        let unit = NONE, ref = 0, refClock = 0, length: number;
        if (kind === GONE || kind === MISSING) length = decoding.readVarUint(d);
        else {
          if (info & HAS_LEFT) (ref = number(decoding.readVarUint(d))), (refClock = decoding.readVarUint(d)), (unit = UNKNOWN);
          if (info & HAS_RIGHT) {
            const [a, c] = [number(decoding.readVarUint(d)), decoding.readVarUint(d)];
            if (unit !== UNKNOWN) (ref = a), (refClock = c), (unit = UNKNOWN);
          }
          let key: string | null = null, root: string | null = null;
          if (!(info & (HAS_LEFT | HAS_RIGHT))) {
            if (decoding.readVarUint(d) === 1) root = decoding.readVarString(d);
            else (ref = number(decoding.readVarUint(d))), (refClock = decoding.readVarUint(d)), (unit = UNKNOWN);
            if (info & HAS_KEY) key = decoding.readVarString(d);
          }
          const content = skip(d, kind);
          length = content.length;
          if (root === "blocks" && key !== null) unit = this.unitFor(NONE, key);
          else if (content.type && key === "prop:cells") this.cells.add(i);
        }
        this.refAuthor.push(ref);
        this.refClock.push(refClock);
        this.unit.push(unit);
        clock += length;
      }
      author.to = this.clock.length;
      author.end = d.pos;
      author.clock = clock;
      this.byClient.set(client, this.authors.push(author) - 1);
    }
    this.end = d.pos;
    for (let i = 0; i < this.clock.length; i++) {
      if (i % 256 === 0 && turns.due()) await turns.next();
      this.resolve(i, clients);
    }
    this.unitOf = new Map();
    this.refAuthor = this.refClock = new Numbers();
    for (const { from, to, end } of this.authors)
      for (let i = from; i < to; i++) {
        const u = this.units[this.unit.get(i)];
        u.structs += 1;
        u.bytes += (i + 1 < to ? this.at.get(i + 1) : end) - this.at.get(i);
      }
  }

  private unitFor(of: number, key: string): number {
    const id = `${of}\n${key}`;
    let n = this.unitOf.get(id);
    if (n === undefined) this.unitOf.set(id, (n = this.units.push({ block: of === NONE ? key : this.units[of].block, of, structs: 0, bytes: 0 }) - 1));
    return n;
  }

  private find(client: number, clock: number): number {
    const a = this.authors[this.byClient.get(client) ?? -1];
    if (!a || a.from === a.to || clock < this.clock.get(a.from) || clock >= a.clock) return -1;
    let lo = a.from, hi = a.to - 1;
    while (lo < hi) {
      const mid = (lo + hi + 1) >> 1;
      if (clock < this.clock.get(mid)) hi = mid - 1;
      else lo = mid;
    }
    return lo;
  }

  /** The key under which a struct stands inside another, if it says so itself. */
  private keyOf(i: number): string | null {
    const info = this.update[this.at.get(i)];
    if (info & (HAS_LEFT | HAS_RIGHT) || !(info & HAS_KEY)) return null;
    const d = decoding.createDecoder(this.update);
    d.pos = this.at.get(i) + 2; // after that byte, and "inside another"
    decoding.readVarUint(d);
    decoding.readVarUint(d);
    return decoding.readVarString(d);
  }

  /** The unit of a struct: that of the one it was written beside, or inside. */
  private resolve(i: number, clients: number[]) {
    const path: number[] = [];
    const ref = (at: number) => this.find(clients[this.refAuthor.get(at)], this.refClock.get(at));
    let unit = this.unit.get(i);
    for (let at = i; unit === UNKNOWN; ) {
      this.unit.set(at, LOOKING);
      path.push(at);
      at = ref(at);
      unit = at < 0 ? NONE : this.unit.get(at); // it refers to something that isn't here: Yjs waits for that
    }
    if (unit === LOOKING) unit = NONE; // to itself, in the end: the same
    while (path.length) {
      const at = path.pop()!;
      const key = unit === NONE ? null : this.keyOf(at);
      // A table keeps its cells by row, in one list, or each under a key of its own.
      if (key !== null && (this.cells.has(ref(at)) || (this.units[unit].of === NONE && key.startsWith("prop:cells.")))) unit = this.unitFor(unit, key);
      this.unit.set(at, unit);
    }
  }

  /** Every section as a small document: `use` is told which blocks are in it, some perhaps with a part of their cells. */
  async each(use: (blocks: Y.Map<Y.Map<unknown>>, ids: Set<string>) => void) {
    const turns = new Turns();
    const takes = this.units.map((u) => cost(u.structs, u.bytes));
    const all = takes.map((_, i) => i).slice(1).sort((a, b) => takes[b] - takes[a]);
    for (let n = 0; n < all.length; ) {
      const inside = new Uint8Array(this.units.length);
      const ids = new Set<string>();
      let used = 0, room = SECTION;
      for (; n < all.length; n++) {
        const i = all[n], { block, of } = this.units[i];
        if (!inside[i]) {
          // Cells come with their table itself, however long its list of rows is: that is not counted against the section.
          const table = of === NONE || inside[of] ? 0 : takes[of];
          if (takes[i] + table > MOST) throw new BlockTooLarge();
          if (used > 0 && used + takes[i] + table > Math.min(MOST, room + table)) break;
          used += takes[i] + table;
          room += table;
          inside[i] = 1;
          if (of !== NONE) inside[of] = 1;
        }
        ids.add(block);
      }
      const doc = new Y.Doc();
      try {
        Y.applyUpdate(doc, this.only(inside));
        use(doc.getMap("blocks"), ids);
      } finally {
        doc.destroy();
      }
      await turns.next();
    }
  }

  /** The update with only these units in it: the same bytes, and everything between them marked as gone. */
  private only(inside: Uint8Array): Uint8Array {
    const e = encoding.createEncoder();
    encoding.writeVarUint(e, this.authors.length);
    const kept = (i: number) => inside[this.unit.get(i)] === 1 || (this.update[this.at.get(i)] & KIND) === MISSING;
    for (const { client, from, to, end, clock } of this.authors) {
      const structs = encoding.createEncoder();
      let n = 0;
      for (let i = from; i < to; ) {
        const first = i, keep = kept(i);
        while (i < to && kept(i) === keep) i++;
        if (keep) {
          encoding.writeUint8Array(structs, this.update.subarray(this.at.get(first), i < to ? this.at.get(i) : end));
          n += i - first;
        } else {
          encoding.writeUint8(structs, GONE);
          encoding.writeVarUint(structs, (i < to ? this.clock.get(i) : clock) - this.clock.get(first));
          n += 1;
        }
      }
      encoding.writeVarUint(e, n);
      encoding.writeVarUint(e, client);
      encoding.writeVarUint(e, from < to ? this.clock.get(from) : 0);
      encoding.writeUint8Array(e, encoding.toUint8Array(structs));
    }
    encoding.writeUint8Array(e, this.update.subarray(this.end));
    return encoding.toUint8Array(e);
  }
}
