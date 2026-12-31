// The thread for work on a whole page: a text as a page, a page's text for a
// finished version, and an agent's text on it. That takes a second for a large page, and up to a hundred
// MB. Here it holds up nobody's typing, and it can be ended when it takes too
// much (page-host.ts). It has no socket and no database, and does one thing
// after the other.
import { parentPort } from "node:worker_threads";

import * as Y from "yjs";

import { type Block, blocks, flavour, newSmart } from "../markdown/blocks.ts";
import { fromMarkdown, type Options, toMarkdown } from "../markdown/index.ts";
import { attempt, make, meets, noteOf, Refused } from "./change.ts";
import { compare, type Plan, titleOf } from "./compare.ts";
import { blockToMarkdown } from "./markdown.ts";
import { kidsOf, watch } from "./parts.ts";

type Pictures = [key: string, address: string][];
export type Edit = { doc: "page" | "root"; update: Uint8Array };
export type PageCall =
  /** The page of a text, and whether it gives back every letter of it. Asked by Paperclip's server (../existing.ts). */
  | { op: "import"; documentId: string; title: string; markdown: string }
  /** What it says now. */
  | { op: "text"; page: Uint8Array[]; pictures: Pictures }
  /** An agent's text: what it changes in `base`, the page it was made from. Null: that one said nothing yet. `whole`: the text as one block of source. */
  | { op: "agent"; whole: boolean; documentId: string; base: Uint8Array | null; page: Uint8Array[]; root: Uint8Array[]; title: string; body: string; pictures: Pictures }
  /** That change on the page as it is now, once `edits` are on it too. */
  | { op: "attempt"; edits: Edit[]; cursors: [line: string, name: string][] }
  /** Whether the last attempt is still what would be made now. */
  | { op: "stands"; edits: Edit[] }
  | { op: "end" };
export type TextOf = { title: string; body: string; state: Uint8Array };
export type Attempt = { edits: Edit[]; first: boolean } | { refused: { code: "changed" | "busy"; say: string; line: string } };

const newDoc = () => new Y.Doc({ gc: false });
const docOf = (updates: Uint8Array[]) => {
  const doc = newDoc();
  doc.transact(() => { for (const u of updates) Y.applyUpdate(doc, u); });
  return doc;
};
const optionsFor = (page: Y.Doc, pictures: Pictures): Options => {
  const addresses = new Map(pictures);
  const picture = (key: string) => addresses.get(key) ?? "";
  return { picture, other: (block: Block) => blockToMarkdown(blocks(page), block, { picture }) };
};

/** The page without a word on it: what an agent has read of a document of which there is no finished version yet. */
function empty(page: Y.Doc, documentId: string): Y.Doc {
  if (!noteThere(page)) return newSmart("", documentId).page;
  page.transact(() => {
    for (const b of [...blocks(page).values()]) {
      if (flavour(b) === "affine:note") (b.get("sys:children") as Y.Array<string>).delete(0, kidsOf(b).length);
      else if (!/^affine:(page|surface)$/.test(flavour(b))) blocks(page).delete(String(b.get("sys:id")));
    }
  });
  return page;
}

/** An agent's text, on its way onto the page. */
class Agent {
  private readonly page: Y.Doc;
  private readonly root: Y.Doc;
  private readonly plan: Plan;
  private readonly documentId: string;
  private readonly title: string;
  private readonly body: string;
  private readonly pictures: Pictures;
  private readonly whole: boolean;
  private touched = new Set<string>();
  private uses = new Set<string>();
  private readonly numbers = new Set<number>();
  readonly version: TextOf;

  constructor(call: Extract<PageCall, { op: "agent" }>) {
    this.documentId = call.documentId;
    this.title = call.title;
    this.body = call.body;
    this.pictures = call.pictures;
    this.whole = call.whole;
    // One whole page after the other: of a large one there isn't room for several.
    const base = call.base ? docOf([call.base]) : empty(docOf(call.page), call.documentId);
    this.plan = compare(base, call.body, call.title, optionsFor(base, call.pictures), call.whole);
    base.transact(() => make(base, this.plan, optionsFor(base, call.pictures)));
    this.version = { title: call.title, body: call.body, state: Y.encodeStateAsUpdate(base) };
    base.destroy();
    this.page = docOf(call.page);
    this.root = docOf(call.root);
    watch(this.page, (part) => this.touched.add(part));
  }

  take(edits: Edit[]) {
    for (const e of edits) Y.applyUpdate(e.doc === "page" ? this.page : this.root, e.update);
  }

  /** No two authors of a page may ever have the same number: one of two edits would be lost without an error. */
  private number(): number {
    for (;;) {
      const [high, low] = crypto.getRandomValues(new Uint32Array(2));
      const n = (high % 2 ** 21) * 2 ** 32 + low;
      if (n > 0 && !this.numbers.has(n) && !this.page.store.clients.has(n) && !this.root.store.clients.has(n)) return this.numbers.add(n), n;
    }
  }

  attempt(cursors: [string, string][]): Attempt {
    this.touched.clear();
    if (!noteThere(this.page)) {
      const made = fromMarkdown(this.body, this.title, this.documentId, this.whole);
      this.uses = new Set(["*"]);
      return { first: true, edits: [{ doc: "root", update: Y.encodeStateAsUpdate(made.root) }, { doc: "page", update: Y.encodeStateAsUpdate(made.page) }] };
    }
    try {
      const { update, uses } = attempt(this.page, this.plan, new Map(cursors), optionsFor(this.page, this.pictures), this.number());
      this.uses = uses;
      return { first: false, edits: [{ doc: "page", update }, ...this.titleInList()] };
    } catch (err) {
      if (!(err instanceof Refused)) throw err;
      return { refused: { code: err.code, say: err.message, line: err.line } };
    }
  }

  stands = () => !meets(this.touched, this.uses);

  /** The title stands in the document's list of pages too. */
  private titleInList(): Edit[] {
    if (!this.plan.title) return [];
    const copy = docOf([Y.encodeStateAsUpdate(this.root)]);
    copy.clientID = this.number();
    const before = Y.encodeStateVector(copy);
    const entry = (copy.getMap("meta").get("pages") as Y.Array<Y.Map<unknown>> | undefined)?.get(0);
    if (!(entry instanceof Y.Map) || entry.get("title") === this.plan.title.to) return [];
    entry.set("title", this.plan.title.to);
    return [{ doc: "root", update: Y.encodeStateAsUpdate(copy, before) }];
  }
}
const noteThere = (page: Y.Doc) => blocks(page).size > 0 && noteOf(page) !== null;

let agent: Agent | null = null;
function answer(call: PageCall): unknown {
  switch (call.op) {
    case "import": {
      const { root, page } = fromMarkdown(call.markdown, call.title, call.documentId);
      const made = { root: Y.encodeStateAsUpdate(root), page: Y.encodeStateAsUpdate(page) };
      return { ...made, same: toMarkdown(docOf([made.page])) === call.markdown };
    }
    case "text": {
      const page = docOf(call.page);
      const said = noteThere(page) ? { title: titleOf(page).replace(/\s+/g, " ").trim(), body: toMarkdown(page, optionsFor(page, call.pictures)) } : { title: "", body: "" };
      return { ...said, state: call.page.length === 1 ? call.page[0] : Y.mergeUpdates(call.page) } satisfies TextOf;
    }
    case "agent": return (agent = new Agent(call)).version;
    case "attempt": return agent!.take(call.edits), agent!.attempt(call.cursors);
    case "stands": return agent!.take(call.edits), agent!.stands();
    case "end": return void (agent = null);
  }
}

parentPort!.on("message", ({ id, call }: { id: number; call: PageCall }) => {
  try {
    parentPort!.postMessage({ id, value: answer(call) });
  } catch (err) {
    parentPort!.postMessage({ id, error: err instanceof Error ? (err.stack ?? err.message) : String(err) });
  }
});
