import * as Y from "yjs";

export type Block = Y.Map<unknown>;
export const blocks = (page: Y.Doc) => page.getMap<Block>("blocks");
export const children = (block: Block) => block.get("sys:children") as Y.Array<string>;
export const flavour = (block: Block) => String(block.get("sys:flavour"));
export const idOf = (block: Block) => String(block.get("sys:id"));
export const textOf = (block: Block) => block.get("prop:text") as Y.Text;

export function addBlock(page: Y.Doc, parent: Block | null, kind: string, props: Record<string, unknown>, version = 1) {
  const block = new Y.Map<unknown>();
  const id = crypto.randomUUID();
  blocks(page).set(id, block);
  block.set("sys:id", id);
  block.set("sys:flavour", kind);
  block.set("sys:version", version);
  block.set("sys:children", new Y.Array<string>());
  for (const [key, value] of Object.entries(props)) block.set("prop:" + key, value);
  if (parent) children(parent).push([id]);
  return block;
}

const map = (data: Record<string, unknown>) => new Y.Map(Object.entries(data));

/** BlockSuite stores the index and the content in separate sync parts. A root
 * update contains the page reference, NOT the update for its contents. */
export function newSmart(title: string, documentId?: string) {
  const root = new Y.Doc({ guid: documentId, gc: false });
  const page = new Y.Doc({ guid: "page", gc: false });
  root.getMap("spaces").set(page.guid, page);
  root.getMap("meta").set("pages", Y.Array.from([map({
    id: page.guid, title, createDate: Date.now(), tags: new Y.Array(),
  })]));
  const top = addBlock(page, null, "affine:page", { title: new Y.Text(title) }, 2);
  addBlock(page, top, "affine:surface", {
    elements: map({ type: "$blocksuite:internal:native$", value: new Y.Map() }),
  }, 5);
  const note = addBlock(page, top, "affine:note", {
    xywh: "[0,0,498,92]", background: map({ dark: "#252525", light: "#ffffff" }),
    index: "a0", lockedBySelf: false, hidden: false, displayMode: "both",
    edgeless: map({ style: map({
      borderRadius: 8, borderSize: 4, borderStyle: "none", shadowType: "--affine-note-shadow-box",
    }) }),
  });
  return { root, page, note };
}

/** The blocks that have a form in Markdown. Any other is one piece with everything in it. */
const KNOWN = /^affine:(page|note|paragraph|list|code|table|image|divider)$|^smarty:source$/;

/** An empty line, as the editor puts one under a table or where somebody pressed Enter. Markdown has no word for it. */
export const isBlank = (block: Block) =>
  flavour(block) === "affine:paragraph" && String(block.get("prop:type") ?? "text") === "text" && !(block.get("prop:text") as Y.Text | undefined)?.length;

/** Walk the current outline, never the import order or detached blocks. */
export function* outline(page: Y.Doc) {
  const all = blocks(page);
  const top = [...all.values()].find(b => flavour(b) === "affine:page");
  if (!top) throw new Error("Smart has no page");
  const visited = new Set<string>();
  const pending = [{ block: top, parent: top }];
  while (pending.length) {
    const entry = pending.pop()!;
    const { block } = entry;
    if (visited.has(idOf(block))) throw new Error("Repeated Smart block");
    visited.add(idOf(block));
    const kind = flavour(block);
    if (kind === "affine:surface") continue;
    if (kind !== "affine:page" && kind !== "affine:note") yield entry;
    if (!KNOWN.test(kind)) continue;
    for (const id of children(block).toArray().reverse()) {
      const child = all.get(id);
      if (!child) throw new Error("Missing Smart block: " + id);
      pending.push({ block: child, parent: block });
    }
  }
}
