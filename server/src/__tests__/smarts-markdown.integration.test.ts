import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { expect, it } from "vitest";
import * as Y from "yjs";

const server = fileURLToPath(new URL("../../", import.meta.url));

function transfer(data: object) {
  const result = execFileSync(process.execPath, ["--import", "tsx", "src/__tests__/helpers/markdown-transfer.ts"], {
    cwd: server, input: JSON.stringify(data), encoding: "utf8", timeout: 20_000,
  });
  return JSON.parse(result);
}

function open(bytes: string) {
  const doc = new Y.Doc();
  Y.applyUpdate(doc, Buffer.from(bytes, "base64"));
  return doc;
}

type Block = Y.Map<unknown>;
const text = (block: Block) => block.get("prop:text") as Y.Text;

// The only writes are to independent copies of the public BlockSuite wire
// format. Each process exits; nothing to clean up on disk.
it("exports the live outline in a fresh process without rewriting untouched Markdown", () => {
  const input = [
    "---\r\nx: y\r\n---", "##   Café ###", "One word", "Two words", "* [ ] __tick__",
    "~~~sh  example\necho hi\n~~~", "|  A | B |\n| :-: | --- |\n| one | two |",
    "<aside>raw</aside>", "![alt](a.png)", "[^fn]: note",
  ];
  const join = (parts: string[]) => parts.join("\n\n") + "\n";
  const title = "東京";
  const { root, page } = transfer({ markdown: join(input), title });
  const pages = open(root).getMap("meta").get("pages") as Y.Array<Block>;
  expect(pages.get(0).get("title")).toBe(title);

  const updates: string[] = [];
  const expected: string[] = [];
  function check(change: (blocks: Block[], ids: Y.Array<string>, all: Y.Map<Block>, parts: string[]) => void) {
    const doc = open(page);
    const all = doc.getMap<Block>("blocks");
    const find = (kind: string) => [...all.values()].find(b => b.get("sys:flavour") === kind)!;
    expect(String(find("affine:page").get("prop:title"))).toBe(title);
    const ids = find("affine:note").get("sys:children") as Y.Array<string>;
    const blocks = ids.toArray().map(id => all.get(id)!);
    expect(blocks).toHaveLength(input.length);
    expect(blocks[0]!.get("prop:kind")).toBe("header");
    expect(blocks[5]!.get("prop:language")).toBe("shellscript");
    const parts = input.slice();
    change(blocks, ids, all, parts);
    expected.push(join(parts));
    updates.push(Buffer.from(Y.encodeStateAsUpdate(doc)).toString("base64"));
  }

  check(() => {});
  check(b => {
    b[1]!.set("prop:collapsed", true);
    b[4]!.set("prop:order", 9);
    b[5]!.set("prop:wrap", true);
    b[5]!.set("prop:language", "bash");
    text(b[2]!).format(0, 1, { comment: "thread" });
  });
  check((b, _, __, parts) => {
    text(b[2]!).insert(0, "First: ");
    parts[2] = "First: One word";
  });
  check((b, _, __, parts) => {
    b[4]!.set("prop:checked", true);
    parts[4] = "* [x] __tick__";
  });
  check((b, _, __, parts) => {
    text(b[5]!).insert(7, "!");
    parts[5] = parts[5]!.replace("hi", "hi!");
  });
  check((b, _, __, parts) => {
    const cell = [...b[6]!.entries()].find(([key, value]) => key.startsWith("prop:cells.") && String(value) === "two")![1] as Y.Text;
    cell.insert(3, "!");
    parts[6] = parts[6]!.replace("two", "two!");
  });
  check((b, ids, all, parts) => {
    text(b[2]!).delete(3, 5);
    const next = b[2]!.clone();
    next.set("sys:id", "split");
    next.set("prop:text", new Y.Text("word"));
    all.set("split", next);
    ids.insert(3, ["split"]);
    parts.splice(2, 1, "One", "word");
  });
  check((b, ids, _, parts) => {
    text(b[2]!).insert(8, " " + String(text(b[3]!)));
    ids.delete(3);
    parts.splice(2, 2, "One word Two words");
  });
  check((_, ids, __, parts) => {
    const moved = ids.get(7);
    ids.delete(7);
    ids.insert(2, [moved]);
    parts.splice(2, 0, ...parts.splice(7, 1));
  });
  check((_, ids, __, parts) => {
    ids.delete(1);
    parts.splice(1, 1);
  });
  check((b, ids, all, parts) => {
    const pasted = b[2]!.clone();
    pasted.set("sys:id", "paste");
    all.set("paste", pasted);
    ids.insert(6, ["paste"]);
    parts.splice(6, 0, parts[2]!);
  });
  expect(transfer({ pages: updates })).toEqual(expected);
}, 45_000);
