// One end of a real, two-process Yjs transfer. No state besides the wire
// updates is shared by the importer, the editing client and the exporter.
import { readFileSync } from "node:fs";
import * as Y from "yjs";
import { fromMarkdown, toMarkdown } from "../../smarts/markdown/index.ts";

const request = JSON.parse(readFileSync(0, "utf8"));
function encode(doc: Y.Doc) {
  return Buffer.from(Y.encodeStateAsUpdate(doc)).toString("base64");
}

if (request.markdown !== undefined) {
  const { root, page } = fromMarkdown(request.markdown, request.title);
  process.stdout.write(JSON.stringify({ root: encode(root), page: encode(page) }));
} else {
  const results = request.pages.map((update: string) => {
    const page = new Y.Doc();
    Y.applyUpdate(page, Buffer.from(update, "base64"));
    return toMarkdown(page);
  });
  process.stdout.write(JSON.stringify(results));
}
