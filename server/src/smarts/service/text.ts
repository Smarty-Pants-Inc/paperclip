// The page of a Smart as it is saved now: its title, its text as Markdown, and
// the whole of it as one Yjs update. What it takes comes out of the share for
// such work (own.ts): a page that fits is put together whole, a larger one is
// read a section at a time (sections.ts).
import * as Y from "yjs";

import * as memory from "./memory.ts";
import { largeToMarkdown, toMarkdown } from "./markdown.ts";
import * as own from "./own.ts";
import type { SmartStore } from "./store.ts";

export type Text = { title: string; body: string; state: Uint8Array; seq: string };

/** `use` has the text for as long as it is counted. Throws BlockTooLarge for a page with a single block that is too large. */
export async function textOf<T>(store: SmartStore, documentId: string, docId: string, use: (text: Text) => Promise<T>): Promise<T> {
  const size = (await store.sizes(documentId)).find((d) => d.docId === docId);
  const bytes = (size?.snapshotBytes ?? 0) + (size?.tailBytes ?? 0);
  const options = { picture: await store.pictures(documentId) };
  const stored = async () => {
    const { snapshot, updates, lastSeq } = await store.load(documentId, docId);
    const all = [...(snapshot ? [snapshot] : []), ...updates];
    return { state: all.length === 1 ? all[0] : Y.mergeUpdates(all), seq: lastSeq };
  };
  if (own.heapOf(bytes) <= own.ONE)
    return own.during(own.heapOf(bytes), async () => {
      const { state, seq } = await stored();
      const doc = new Y.Doc();
      Y.applyUpdate(doc, state);
      const text = toMarkdown(doc, options);
      doc.destroy();
      return use({ ...text, state, seq });
    });
  return own.during(own.ONE, async () => {
    const release = await memory.buffers(3 * bytes);
    try {
      const { state, seq } = await stored();
      return await use({ ...(await largeToMarkdown(state, options)), state, seq });
    } finally {
      release();
    }
  });
}
