// The page of a Smart as it is saved now: its title, its text as Markdown, and
// the whole of it as one Yjs update. A thread of its own reads it (page-thread.ts).
import * as memory from "./memory.ts";
import { withPageThread } from "./page-host.ts";
import type { TextOf } from "./page-thread.ts";
import type { SmartStore } from "./store.ts";

export type Text = TextOf & { seq: string };

/** Everything stored of one part of a document, to be put together elsewhere, and its last edit. */
export async function storedOf(store: SmartStore, documentId: string, docId: string): Promise<{ updates: Uint8Array[]; seq: string }> {
  const { snapshot, updates, lastSeq } = await memory.largeRead(() => store.load(documentId, docId));
  return { updates: [...(snapshot ? [snapshot] : []), ...updates], seq: lastSeq };
}

export async function bytesOf(store: SmartStore, documentId: string, docId: string): Promise<number> {
  const size = (await store.sizes(documentId)).find((d) => d.docId === docId);
  return (size?.snapshotBytes ?? 0) + (size?.tailBytes ?? 0);
}

/** Rejects with PageTooLarge if the page takes more memory than there is for it. */
export async function textOf(store: SmartStore, documentId: string, docId: string): Promise<Text> {
  return withPageThread(await bytesOf(store, documentId, docId), async (ask) => {
    const pictures = await store.pictures(documentId);
    const { updates, seq } = await storedOf(store, documentId, docId);
    return { ...(await ask<TextOf>({ op: "text", page: updates, pictures })), seq };
  });
}
