import { browserBuildCommit } from "./build-commit";

const STORE = "opens";
const LIMIT = 64;

// One origin-local ring. Neither the key nor the value identifies a person, task,
// company or time of day. Five uint32s keep every bit of the loaded build SHA.
type Sample = [chat: number, reload: number, newest: number, editable: number,
  count: number, total: number, longest: number, ...build: number[]];

function valid(row: unknown): row is Sample {
  return Array.isArray(row) && row.length === 12 && row.every((n, i) =>
    Number.isSafeInteger(n) && n >= (i >= 2 && i < 7 ? -1 : 0) && n <= (i < 2 ? 1 : 0xffffffff));
}

async function transact<T>(mode: IDBTransactionMode, run: (store: IDBObjectStore) => IDBRequest<T>) {
  let db: IDBDatabase | undefined;
  try {
    db = await new Promise<IDBDatabase>((resolve, reject) => {
      const open = indexedDB.open("paperclip:open-timings", 1);
      open.onupgradeneeded = () => open.result.createObjectStore(STORE, { autoIncrement: true });
      open.onsuccess = () => resolve(open.result);
      open.onerror = () => reject(open.error);
    });
    const tx = db.transaction(STORE, mode);
    const request = run(tx.objectStore(STORE));
    return await new Promise<T>((resolve, reject) => {
      tx.oncomplete = () => resolve(request.result);
      tx.onabort = () => reject(tx.error);
    });
  } catch {
    // Private browsing, denial or a full device: drop the sample, never report it.
    return undefined;
  } finally {
    db?.close();
  }
}

export function appendOpen(chat: boolean, reload: boolean, newest: number, editable: number,
  count: number, total: number, longest: number) {
  const build = browserBuildCommit();
  const words = build && /^[0-9a-f]{40}$/i.test(build)
    ? build.match(/.{8}/g)!.map(word => Number.parseInt(word, 16)) : [0, 0, 0, 0, 0];
  const sample = [Number(chat), Number(reload), Math.round(newest), Math.round(editable),
    count, Math.round(total), Math.round(longest), ...words];
  if (!valid(sample)) return;
  void transact("readwrite", store => {
    const added = store.add(sample);
    // Append and trim in the same transaction, including when two tabs finish together.
    added.onsuccess = () => {
      const key = Number(added.result);
      if (key > LIMIT) store.delete(IDBKeyRange.upperBound(key - LIMIT));
    };
    return added;
  });
}

export const chatOpen = {
  async read() {
    const rows = await transact("readonly", store => store.getAll(undefined, LIMIT));
    return (rows ?? []).filter(valid).map(([chat, reload, newestMs, editableMs, longTaskCount, longTaskMs, longestTaskMs, ...words]: Sample) => ({
      page: chat ? "chat" : "task",
      navigation: reload ? "reload" : "direct",
      newestMs, editableMs, longTaskCount, longTaskMs, longestTaskMs,
      build: words.some(Boolean) ? words.map(n => n.toString(16).padStart(8, "0")).join("") : null,
    }));
  },
  async clear() {
    await transact("readwrite", store => store.clear());
  },
};
