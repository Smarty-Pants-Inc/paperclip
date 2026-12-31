// Makes a plan (compare.ts) on the page as it is now. People may have gone on
// writing since the agent read it, and what they typed isn't in the agent's
// text. So everything the plan writes over, moves or takes away has to read as
// it did then; if not, nothing of the plan is made, and the agent is told.
// Whatever else is on the page by now stays as it is.
import * as Y from "yjs";

import { type Block, blocks, children, flavour, idOf, isBlank } from "../markdown/blocks.ts";
import { type Options, type Snapshot, snapshot, type Source, sources, tail } from "../markdown/source.ts";
import { axis } from "../markdown/table.ts";
import { type Runs, runsOf } from "../markdown/text.ts";
import { type Line, type Place, type Plan, pictureIn, said, type Step } from "./compare.ts";
import { orderBetween } from "./order.ts";
import { same } from "../pairs.ts";
import { isOwn, kidsOf, watch } from "./parts.ts";

/** Nothing on the page was changed. `say`: for the agent, in words. */
export class Refused extends Error {
  readonly code: "changed" | "busy";
  /** The line it's about, as the agent has read it. */
  readonly line: string;
  constructor(code: "changed" | "busy", say: string, line: string) {
    super(say);
    this.code = code;
    this.line = line.slice(0, 200);
  }
}

/** Whose cursor stands in which line, and hasn't been still for long. */
export type Cursors = Map<string, string>;

const FINISH = "Your text wasn't saved. Write somewhere else in this document, or send it again once their version is finished: at the latest 5 minutes after they stop typing, or when they leave the document.";
const changed = (line: Line) => new Refused("changed", `Somebody has changed this line since the version you read, and isn't finished yet. ${FINISH}`, line.text);

/** Where each line stands, looked up once. */
class Places {
  private readonly at = new Map<string, { parent: string; list: string[] }>();
  constructor(page: Y.Doc) {
    for (const [id, b] of blocks(page)) {
      const list = kidsOf(b);
      for (const kid of list) this.at.set(kid, { parent: id, list });
    }
  }
  of = (id: string) => this.at.get(id) ?? null;
}

/** Whether the plan may be made on this page. Says what that depends on. */
export function check(page: Y.Doc, plan: Plan, cursors: Cursors, options: Options, uses: Set<string>) {
  const all = blocks(page);
  const places = new Places(page);
  const there = (line: Line): Block => {
    uses.add(`is:${line.id}`);
    const b = all.get(line.id);
    if (!b || !places.of(line.id)) throw new Refused("changed", `Somebody has taken this line out since the version you read, and isn't finished yet. ${FINISH}`, line.text);
    return b;
  };
  const free = (line: Line) => {
    const who = cursors.get(line.id);
    if (who) throw new Refused("busy", `${who} is writing in this line just now. ${FINISH}`, line.text);
  };
  const reads = (line: Line) => {
    const b = there(line);
    uses.add(`has:${line.id}`);
    if (said(snapshot(b, options)) !== said(line.now)) throw changed(line);
    return b;
  };
  /** The line with everything in it, but for what the plan itself takes out of it. */
  const family = (line: Line) => {
    free(line);
    const b = reads(line);
    uses.add(`in:${line.id}`);
    if (line.now.kind === "affine:table") tableParts(line, uses);
    const stay = (id: string) => !plan.moved.has(id) && !(all.has(id) && isBlank(all.get(id)!));
    if (JSON.stringify(kidsOf(b).filter(stay)) !== JSON.stringify(line.kids.map((k) => k.id).filter(stay)) && line.now.kind !== "other") throw changed(line);
    for (const kid of line.kids) if (stay(kid.id)) family(kid);
  };
  /** It stands where it stood: between the same two lines, of those that are still beside it. */
  const inPlace = (line: Line) => {
    const now = places.of(line.id)!;
    uses.add(`at:${line.id}`);
    const at = new Map(now.list.map((id, i) => [id, i]));
    const mine = at.get(line.id)!;
    const near = (from: number, by: number) => {
      for (let i = from; i >= 0 && i < line.siblings.length; i += by) {
        const id = line.siblings[i].id;
        uses.add(`at:${id}`);
        if (at.has(id)) return at.get(id)!;
      }
      return null;
    };
    const left = near(line.at - 1, -1), right = near(line.at + 1, 1);
    if (now.parent !== line.parent || (left !== null && left > mine) || (right !== null && right < mine)) {
      throw new Refused("changed", `Somebody has moved this line since the version you read, and isn't finished yet. ${FINISH}`, line.text);
    }
  };
  const inside = (place: Place) => {
    if (place.parent !== null && !all.has(place.parent) && !added.has(place.parent)) throw new Refused("changed", `Somebody has taken out a line that you wrote something into, and isn't finished yet. ${FINISH}`, "");
    if (place.parent !== null) uses.add(`is:${place.parent}`);
  };
  const added = new Set(plan.steps.flatMap((s) => (s.do === "add" ? [s.id] : [])));
  for (const s of plan.steps) {
    if (s.do === "add") inside(s.place);
    else if (s.do === "say") {
      free(s.line);
      reads(s.line);
      if (s.line.now.kind === "affine:table") tableParts(s.line, uses);
    } else if (s.do === "move") {
      family(s.line);
      inPlace(s.line);
      inside(s.place);
    } else if (s.do === "remove") {
      // Somebody has taken it out too: then it's done.
      uses.add(`is:${s.line.id}`);
      if (!all.has(s.line.id) || !places.of(s.line.id)) continue;
      family(s.line);
      inPlace(s.line);
    } else {
      const b = there(s.table);
      uses.add(`grid:${s.table.id}`);
      if (JSON.stringify(axis(b, "columns")) !== JSON.stringify(columnsOf(s.table, plan))) throw changed(s.table);
      const rows = axis(b, "rows");
      if (s.do === "cell") {
        uses.add(`cell:${s.table.id}/${s.row}:${s.column}`);
        if (!rows.includes(s.row) || JSON.stringify(cellOf(b, s.row, s.column)) !== JSON.stringify(s.was)) throw changed(s.table);
      } else if (s.do === "no row") {
        for (const c of axis(b, "columns")) uses.add(`cell:${s.table.id}/${s.id}:${c}`);
        if (rows.includes(s.id) && JSON.stringify(axis(b, "columns").map((c) => cellOf(b, s.id, c))) !== s.was) throw changed(s.table);
      }
    }
  }
  if (plan.title) {
    const top = pageOf(page);
    uses.add(`has:${idOf(top)}`);
    if (cursors.has(idOf(top)) || String(top.get("prop:title") ?? "") !== plan.title.was) throw new Refused("changed", `Somebody has changed the title since the version you read, and isn't finished yet. ${FINISH}`, plan.title.was);
  }
}

const cellOf = (table: Block, row: string, column: string) => {
  const text = table.get(`prop:cells.${row}:${column}.text`);
  return text instanceof Y.Text ? runsOf(text) : [];
};
function tableParts(line: Line, uses: Set<string>) {
  uses.add(`grid:${line.id}`);
  uses.add(`cells:${line.id}`);
}
/** The table's columns as the agent has read them: each step on it names some of them, all are in the plan. */
const columnsOf = (table: Line, plan: Plan) => plan.columns.get(table.id) ?? [];

const pageOf = (page: Y.Doc) => [...blocks(page).values()].find((b) => flavour(b) === "affine:page")!;
export const noteOf = (page: Y.Doc) => {
  const all = blocks(page);
  return kidsOf(pageOf(page)).map((id) => all.get(id)).find((b) => b && flavour(b) === "affine:note") ?? null;
};

/** Makes it. `uses`: where something is put, for `check`'s list. Call it in one transaction. */
export function make(page: Y.Doc, plan: Plan, options: Options, uses: Set<string> = new Set()) {
  const all = blocks(page);
  const note = noteOf(page)!;
  const parentOf = new Map<string, string>();
  for (const [id, b] of all) for (const kid of kidsOf(b)) parentOf.set(kid, id);
  const put = (id: string, place: Place) => {
    const into = place.parent === null ? null : all.get(place.parent)!;
    /** On the page itself: beside a line of whichever part of it that stands in. */
    const beside = (ids: Iterable<string>) => {
      for (const x of ids) {
        uses.add(`is:${x}`);
        uses.add(`at:${x}`);
        const parent = parentOf.get(x);
        if (parent !== undefined && all.has(x) && (into ? parent === place.parent : flavour(all.get(parent)!) === "affine:note")) return { x, parent };
      }
      return null;
    };
    const after = beside(place.after());
    const before = after ? null : beside(place.before());
    const parent = after?.parent ?? before?.parent ?? idOf(into ?? note);
    const list = children(all.get(parent)!);
    const index = after ? list.toArray().indexOf(after.x) + 1 : before ? list.toArray().indexOf(before.x) : 0;
    uses.add(after ? `after:${after.x}` : before ? `before:${before.x}` : `first:${parent}`);
    list.insert(index, [id]);
    parentOf.set(id, parent);
  };
  const takeOut = (id: string) => {
    const parent = parentOf.get(id);
    if (parent === undefined) return;
    const list = children(all.get(parent)!);
    list.delete(list.toArray().indexOf(id), 1);
    parentOf.delete(id);
  };
  const remove = (id: string) => {
    const b = all.get(id);
    if (!b) return;
    for (const kid of kidsOf(b)) remove(kid);
    parentOf.delete(id);
    all.delete(id);
    sources(page).delete(id);
  };
  for (const s of plan.steps) {
    if (s.do === "add") {
      const b = s.block.clone() as Block;
      all.set(s.id, b);
      if (kidsOf(b).length) b.set("sys:children", new Y.Array<string>());
      put(s.id, s.place);
    } else if (s.do === "say") say(all.get(s.line.id)!, s.to);
    else if (s.do === "move") {
      takeOut(s.line.id);
      put(s.line.id, s.place);
    } else if (s.do === "remove") {
      uses.add(`before:${s.line.id}`);
      uses.add(`after:${s.line.id}`);
      takeOut(s.line.id);
      remove(s.line.id);
    } else inTable(all.get(s.table.id)!, s);
  }
  if (plan.title) {
    const title = pageOf(page).get("prop:title") as Y.Text;
    setWords(title, [{ insert: plan.title.to, attributes: {} }]);
  }
  const kept = sources(page);
  for (const [id, source] of plan.sources) {
    const b = all.get(id);
    if (!b) continue; // somebody has taken it out meanwhile
    // Of a line that somebody is changing, `seen` is what it said when this was written.
    const was = kept.get(id);
    const now: Source = { ...source, parent: source.parent || idOf(note), seen: plan.seen.get(id) ?? was?.seen ?? snapshot(b, options) };
    if (JSON.stringify(was) !== JSON.stringify(now)) kept.set(id, now);
  }
  // Always written: an edit that changes nothing at all isn't saved, and neither would be the version that goes with it.
  tail(page).set("trailing", plan.trailing);
}

function inTable(table: Block, s: Extract<Step, { table: Line }>) {
  if (s.do === "cell") {
    const key = `prop:cells.${s.row}:${s.column}.text`;
    const text = table.get(key);
    if (text instanceof Y.Text) setWords(text, s.to ? runsOf(s.to) : []);
    else if (s.to) table.set(key, s.to.clone());
  } else if (s.do === "row") {
    const rows = axis(table, "rows"), order = (id: string | undefined) => (id === undefined ? null : String(table.get(`prop:rows.${id}.order`)));
    const at = s.after === null ? 0 : rows.indexOf(s.after) + 1 || rows.length;
    table.set(`prop:rows.${s.id}.rowId`, s.id);
    table.set(`prop:rows.${s.id}.order`, orderBetween(order(rows[at - 1]), order(rows[at])));
    for (const { column, to } of s.cells) table.set(`prop:cells.${s.id}:${column}.text`, to?.clone() ?? new Y.Text());
  } else {
    for (const key of [...table.keys()]) if (key.startsWith(`prop:rows.${s.id}.`) || key.startsWith(`prop:cells.${s.id}:`)) table.delete(key);
  }
}

/** Makes a line say and be what `to` does. Its words are changed word by word, so comments on the others stay where they are. */
function say(b: Block, to: Block) {
  const picture = flavour(b) === "affine:image" && pictureIn(String(to.get("prop:text")));
  if (picture) return void b.set("prop:caption", picture[1].replace(/\\(.)/g, "$1"));
  if (flavour(b) === "affine:table") {
    for (const key of [...b.keys()]) if (/^prop:(rows|columns|cells)\./.test(key)) b.delete(key);
    for (const [key, value] of to.entries()) if (/^prop:(rows|columns|cells)\./.test(key)) b.set(key, value instanceof Y.Text ? value.clone() : value);
    return;
  }
  for (const [key, value] of to.entries()) {
    if (!/^prop:(type|checked|order|language|kind)$/.test(key) || b.get(key) === value) continue;
    b.set(key, value);
  }
  const text = b.get("prop:text"), next = to.get("prop:text");
  if (text instanceof Y.Text && next instanceof Y.Text) setWords(text, runsOf(next));
}

const MARKS = ["bold", "italic", "strike", "code", "link"] as const;

/** Makes `text` say `next`, touching only the words that differ. */
export function setWords(text: Y.Text, next: Runs) {
  const words = (s: string): string[] => s.match(/\s+|[^\s]+/g) ?? [];
  const from = words(text.toString()), to = words(next.map((r) => r.insert).join(""));
  let at = 0, i = 0, j = 0;
  for (const [x, y] of [...same(from, to), [from.length, to.length]]) {
    const gone = from.slice(i, x).join("").length, come = to.slice(j, y).join("");
    if (gone) text.delete(at, gone);
    if (come) text.insert(at, come);
    at += come.length + (from[x]?.length ?? 0);
    i = x + 1;
    j = y + 1;
  }
  // Then the marks that Markdown has; comments and colours stay as they are.
  const have: Record<string, unknown>[] = [];
  for (const d of text.toDelta() as { insert: string; attributes?: Record<string, unknown> }[]) for (let n = 0; n < d.insert.length; n++) have.push(d.attributes ?? {});
  let pos = 0;
  for (const run of next) {
    const want = Object.fromEntries(MARKS.map((m) => [m, run.attributes[m] || null]));
    let start = -1;
    for (let n = 0; n <= run.insert.length; n++) {
      const differs = n < run.insert.length && MARKS.some((m) => (have[pos + n]?.[m] || null) !== want[m]);
      if (differs && start < 0) start = n;
      if (!differs && start >= 0) {
        text.format(pos + start, n - start, want);
        start = -1;
      }
    }
    pos += run.insert.length;
  }
}

/** The same plan on a copy of this page, and what that depends on. Throws Refused. */
export function attempt(page: Y.Doc, plan: Plan, cursors: Cursors, options: Options, writer: number): { update: Uint8Array; uses: Set<string> } {
  const uses = new Set(["*"]);
  check(page, plan, cursors, options, uses);
  const copy = new Y.Doc({ gc: false });
  Y.applyUpdate(copy, Y.encodeStateAsUpdate(page));
  copy.clientID = writer;
  const before = Y.encodeStateVector(copy);
  watch(copy, (part) => isOwn(part) && uses.add(part));
  copy.transact(() => make(copy, plan, options, uses));
  const update = Y.encodeStateAsUpdate(copy, before);
  copy.destroy();
  return { update, uses };
}

/** Whether a save that touched these parts leaves a change alone that depends on those. */
export const meets = (touched: Iterable<string>, uses: Set<string>) => {
  for (const part of touched) if (uses.has(part) || (part.startsWith("cell:") && uses.has(`cells:${part.slice(5, part.indexOf("/"))}`))) return true;
  return false;
};
export type { Snapshot };
