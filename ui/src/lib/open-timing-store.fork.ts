import { browserBuildCommit } from "./build-commit";

const STORE = "opens";
const NEXT = "next";
const LIMIT = 64;
const outcomes = ["complete", "hidden", "navigated-away", "reload-before-quiet", "timeout", "missing"] as const;
export type Outcome = typeof outcomes[number];

// Five uint32s keep every bit of the loaded build SHA. No strings, page IDs,
// account IDs or wall clock timestamps belong in either store.
type Sample = [chat: number, reload: number, newest: number, editable: number,
  count: number, total: number, longest: number, outcome: number, ...build: number[]];

function valid(row: unknown): row is Sample {
  return Array.isArray(row) && row.length === 13 && row[7] < outcomes.length && row.every((n, i) =>
    Number.isSafeInteger(n) && n >= (i >= 2 && i < 7 ? -1 : 0) && n <= (i < 2 ? 1 : 0xffffffff));
}

function connect() {
  return new Promise<IDBDatabase>((resolve, reject) => {
    const open = indexedDB.open("paperclip:open-timings", 1);
    open.onupgradeneeded = () => {
      open.result.createObjectStore(STORE);
      open.result.createObjectStore(NEXT);
    };
    open.onsuccess = () => resolve(open.result);
    open.onerror = () => reject(open.error);
  });
}

function done(tx: IDBTransaction) {
  return new Promise<void>((resolve, reject) => {
    tx.oncomplete = () => resolve();
    tx.onabort = () => reject(tx.error);
  });
}

// Reserve a ring position while the page is alive. IndexedDB serializes this
// across tabs. On pagehide there may be no further callbacks, so the final
// write must be possible synchronously, including an explicit commit.
type Slot = { db: IDBDatabase; key: number };

// A page the browser puts into its back/forward memory stops in the middle of whatever it was doing. An unfinished
// reservation would keep its lock there, and the browser discards the page as soon as the next chat asks for the same
// lock. So a page takes its unfinished reservation back when it leaves, and makes it once it has returned.
let shown = Promise.resolve();
let reserving: IDBTransaction | undefined;
window.addEventListener("pagehide", event => {
  if (!event.persisted) return;
  shown = new Promise(resolve => window.addEventListener("pageshow", () => resolve(), { once: true }));
  try { reserving?.abort(); } catch { /* It has committed already. */ }
});

async function reserve(placeholder: Sample, ready: (slot: Slot) => void) {
  const db = await connect();
  for (;;) {
    await shown;
    try {
      const tx = reserving = db.transaction([NEXT, STORE], "readwrite");
      const cursor = tx.objectStore(NEXT);
      const next = cursor.get(0);
      next.onsuccess = () => {
        const key = Number.isInteger(next.result) && next.result >= 0 && next.result < LIMIT ? next.result : 0;
        cursor.put((key + 1) % LIMIT, 0);
        // Keep an interrupted write distinguishable from zero work and from the old slot.
        tx.objectStore(STORE).put(placeholder, key);
        tx.commit?.(); // Otherwise the lock is held until this page runs again.
        ready({ db, key });
      };
      return await done(tx);
    } catch (error) {
      if (!error) continue; // Taken back on leaving: a transaction that failed by itself names an error.
      db.close();
      throw error;
    }
  }
}

export function prepareOpen(chat: boolean, reload: boolean) {
  const build = browserBuildCommit();
  const words = build && /^[0-9a-f]{40}$/i.test(build)
    ? build.match(/.{8}/g)!.map(word => Number.parseInt(word, 16)) : [0, 0, 0, 0, 0];
  const tuple = (outcome: Outcome, newest = -1, editable = -1, count = -1, total = -1, longest = -1): Sample => [
    Number(chat), Number(reload), Math.round(newest), Math.round(editable),
    count, Math.round(total), Math.round(longest), outcomes.indexOf(outcome), ...words,
  ];
  let slot: Slot | undefined;
  let sample: Sample | undefined;
  function commit() {
    if (!slot || !sample) return;
    const { db, key } = slot;
    try {
      if (!valid(sample)) return;
      const tx = db.transaction(STORE, "readwrite");
      tx.objectStore(STORE).put(sample, key);
      tx.commit?.();
    } catch {
      // If the final transaction fails, the reserved row stays marked missing.
    } finally {
      db.close();
    }
  }
  void reserve(tuple("missing"), reserved => {
    slot = reserved;
    commit();
  }).catch(() => undefined);
  return (outcome: Outcome, newest: number, editable: number, count?: number, total?: number, longest?: number) => {
    sample = tuple(outcome, newest, editable, count, total, longest);
    commit();
  };
}

export const chatOpen = {
  async read() {
    let db: IDBDatabase | undefined;
    try {
      db = await connect();
      const tx = db.transaction([NEXT, STORE]);
      const next = tx.objectStore(NEXT).get(0);
      const store = tx.objectStore(STORE);
      const keys = store.getAllKeys(undefined, LIMIT);
      const rows = store.getAll(undefined, LIMIT);
      await done(tx);
      // A clear, a dropped sample or a slower tab can leave holes on either side of the wrap.
      const pivot = Math.max(0, keys.result.findIndex(key => Number(key) >= next.result));
      return [...rows.result.slice(pivot), ...rows.result.slice(0, pivot)].filter(valid).map(
        ([chat, reload, newestMs, editableMs, longTaskCount, longTaskMs, longestTaskMs, outcome, ...words]: Sample) => ({
          page: chat ? "chat" : "task",
          navigation: reload ? "reload" : "direct",
          outcome: outcomes[outcome],
          newestMs, editableMs, longTaskCount, longTaskMs, longestTaskMs,
          build: words.some(Boolean) ? words.map(n => n.toString(16).padStart(8, "0")).join("") : null,
        }),
      );
    } catch {
      return [];
    } finally {
      db?.close();
    }
  },
  async clear() {
    let db: IDBDatabase | undefined;
    try {
      db = await connect();
      const tx = db.transaction(STORE, "readwrite");
      tx.objectStore(STORE).clear();
      await done(tx);
    } catch {
      // A private, full or disabled store must never affect the app or report data.
    } finally {
      db?.close();
    }
  },
};
