// The page of a Smart as it is saved now: its title, its text as Markdown, and
// the whole of it as one Yjs update. What it takes comes out of the share for
// such work (own.ts): a small page is put together whole, a larger one is read a
// section at a time (sections.ts), so that people's edits go on in between.
import * as Y from "yjs";

import * as memory from "./memory.ts";
import { largeToMarkdown, type Markdown, toMarkdown } from "./markdown.ts";
import { mergedInTurns } from "./merge.ts";
import { BlockTooLarge } from "./sections.ts";
import * as own from "./own.ts";
import type { SmartStore } from "./store.ts";

export type Text = Markdown & { state: Uint8Array; seq: string };
/** Up to this size, in bytes, a page is read whole: that takes some hundredths of a second. */
const SMALL = 128 * 1024;

/**
 * `use` has the text for as long as it is counted. `through`: as it was right after this edit, not as it is now.
 * Throws BlockTooLarge for a page with a single block that is too large.
 */
export async function textOf<T>(store: SmartStore, documentId: string, docId: string, use: (text: Text) => Promise<T>, through: string | null = null): Promise<T> {
  const size = through === null ? (await store.sizes(documentId)).find((d) => d.docId === docId) : null;
  const bytes = through === null ? (size?.snapshotBytes ?? 0) + (size?.tailBytes ?? 0) : ((await store.before(documentId, docId, through))?.bytes ?? 0);
  const options = { picture: await store.pictures(documentId) };
  const stored = async () => {
    if (through !== null) return { state: (await store.at(documentId, docId, through)) ?? Y.encodeStateAsUpdate(new Y.Doc()), seq: through };
    const { snapshot, updates, lastSeq } = await store.load(documentId, docId);
    const all = [...(snapshot ? [snapshot] : []), ...updates];
    return { state: await mergedInTurns(all), seq: lastSeq };
  };
  const whole = (state: Uint8Array) => {
    const doc = new Y.Doc();
    Y.applyUpdate(doc, state);
    const text = toMarkdown(doc, options);
    doc.destroy();
    return text;
  };
  const fits = own.heapOf(bytes) <= own.ONE;
  if (bytes <= SMALL)
    return own.during(own.heapOf(bytes), async () => {
      const { state, seq } = await stored();
      return use({ ...whole(state), state, seq });
    });
  return own.during(own.ONE, async () => {
    const release = await memory.buffers(3 * bytes);
    try {
      const { state, seq } = await stored();
      const text = await largeToMarkdown(state, options).catch((err) => {
        if (fits && err instanceof BlockTooLarge) return whole(state); // one block that is no section, on a page that isn't too large
        throw err;
      });
      return await use({ ...text, state, seq });
    } finally {
      release();
    }
  });
}
