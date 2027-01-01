import { loadStructuredDraft, saveStructuredDraft } from "@/lib/composer-draft";
import { createUuid } from "@/lib/uuid";

export type TextField = "title" | "description";
export const fields: TextField[] = ["title", "description"];
export interface Copy {
  version: 1;
  base: string;
  draft: string;
  tab?: string;
  typedAt?: number;
  /** The text on its way, with the id and time of that save. Copies of older pages have no id. */
  inFlight?: string;
  saveId?: string;
  sentAt?: number;
  submitted?: string;
  conflict?: boolean;
  rejection?: string;
}

const lockName = (tab: string) => `task-text:${tab}`;
function read(key: string) {
  const copy = loadStructuredDraft<Copy | null>(key, null);
  if (copy?.version === 1 && typeof copy.base === "string" && typeof copy.draft === "string") return copy;
}

/** A writer holds its own lock. A reader waits for release, then checks the actual
 * slots under a short claim lock so only one reader adopts a departed writer. */
export class TaskTextCopies {
  private readonly tab = createUuid();
  private readonly gone = new Set<string>();
  private readonly keys: Partial<Record<TextField, string>> = {};
  private readonly watching = new Set<string>();
  private lifetime?: AbortController;
  private release?: () => void;
  private claiming?: string;
  private claimPending = false;
  private again = false;

  constructor(
    private key: (field: TextField, tab?: string) => string,
    private adopt: (field: TextField, copy: Copy, older: boolean) => boolean,
  ) {}

  private matches(key: string, field: TextField) {
    const legacy = this.key(field);
    const [prefix, suffix] = legacy.split(":issue:");
    return key === legacy || (key.startsWith(`${prefix}:tab:`) && key.endsWith(`:issue:${suffix}`));
  }

  private changed = (event: StorageEvent) => {
    if (event.key && event.newValue && fields.some(f => this.matches(event.key!, f))) this.scan();
  };

  start() {
    if (this.lifetime) return;
    this.lifetime = new AbortController();
    if (navigator.locks) {
      const held = new Promise<void>(release => { this.release = release; });
      void navigator.locks.request(lockName(this.tab), () => held);
    } else {
      // An open, empty database acts as a lifetime lock even on plain HTTP.
      // The browser closes it on a crash. No timeout can mistake a background
      // writer for a dead one. No draft or account data goes into this store.
      const name = lockName(this.tab);
      const signal = this.lifetime.signal;
      try {
        const lock = indexedDB.open(name);
        lock.onsuccess = () => {
          const close = () => {
            lock.result.close();
            indexedDB.deleteDatabase(name);
          };
          if (signal.aborted) close();
          else signal.addEventListener("abort", close, { once: true });
        };
      } catch { /* Storage unavailable. */ }
    }
    window.addEventListener("storage", this.changed);
    this.scan();
  }

  stop() {
    window.removeEventListener("storage", this.changed);
    this.lifetime?.abort();
    this.lifetime = undefined;
    this.watching.clear();
    this.release?.();
  }

  save(field: TextField, copy?: Copy) {
    const key = this.keys[field] ?? this.key(field, this.tab);
    const prior = read(key);
    if (prior?.tab && prior.tab !== this.tab && this.claiming !== key) return false;
    if (copy) {
      this.keys[field] = key;
      return saveStructuredDraft(key, { ...copy, tab: this.tab });
    }
    if (!this.keys[field]) return true;
    try {
      localStorage.removeItem(key);
      delete this.keys[field];
      this.scan();
      return true;
    } catch { return false; }
  }

  private watch(tab: string, signal: AbortSignal) {
    if (this.watching.has(tab)) return;
    this.watching.add(tab);
    void navigator.locks.request(lockName(tab), { mode: "shared", signal }, () => {
      this.watching.delete(tab);
      if (!signal.aborted) this.scan();
    }).catch(() => this.watching.delete(tab));
  }

  private readonly older = new Set<string>();
  private departed(tab: string, signal: AbortSignal) {
    if (this.gone.has(tab)) return true;
    if (!this.watching.has(tab)) {
      this.watching.add(tab);
      // Deletion waits for the writer to close its handle. Re-read the
      // slots afterwards: the writer may have finished or another reader won.
      const request = indexedDB.deleteDatabase(lockName(tab));
      request.onsuccess = () => {
        if (signal.aborted) return;
        this.watching.delete(tab);
        this.gone.add(tab);
        this.scan();
      };
    }
    return false;
  }

  private claimWithoutLocks(signal: AbortSignal) {
    return new Promise<void>((resolve, reject) => {
      // Read/write transactions on the same store run one at a time across tabs.
      const open = indexedDB.open("task-text-claims", 1);
      open.onupgradeneeded = () => open.result.createObjectStore("claims");
      open.onerror = () => reject(open.error);
      open.onsuccess = () => {
        const db = open.result;
        const transaction = db.transaction("claims", "readwrite");
        transaction.oncomplete = transaction.onabort = () => resolve();
        transaction.objectStore("claims").get("turn").onsuccess = () => {
          if (!signal.aborted) this.collect(tab => this.departed(tab, signal));
        };
        db.close();
      };
    });
  }

  private collect(departed: (tab: string) => boolean) {
    const keys = Object.keys(localStorage);
    for (const field of fields) {
      const candidates: { key: string; copy: Copy }[] = [];
      for (const key of keys) {
        if (!this.matches(key, field)) continue;
        const copy = read(key);
        if (!copy || copy.tab === this.tab) continue;
        if (copy.tab && !departed(copy.tab)) continue;
        candidates.push({ key, copy });
      }
      candidates.sort((a, b) => (b.copy.typedAt ?? -1) - (a.copy.typedAt ?? -1) ||
        Number(a.key === this.key(field)) - Number(b.key === this.key(field)) || a.key.localeCompare(b.key));
      const [first, ...rest] = candidates;
      for (const { key } of rest) this.older.add(key);
      if (!first || this.keys[field]) continue;
      const { key, copy } = first;
      this.keys[field] = key;
      this.claiming = key;
      try {
        if (!this.adopt(field, copy, this.older.has(key))) delete this.keys[field];
      } finally { this.claiming = undefined; }
    }
  }

  scan() {
    const signal = this.lifetime?.signal;
    if (!signal) return;
    if (this.claimPending) { this.again = true; return; }
    this.claimPending = true;
    const claim = !navigator.locks ? this.claimWithoutLocks(signal) :
      navigator.locks.request(`claim:${this.key("title")}`, { signal }, async () => {
        const locks = await navigator.locks.query();
        if (signal.aborted) return;
        const live = new Set(locks.held?.filter(lock => lock.mode === "exclusive").map(lock => lock.name));
        this.collect(tab => {
          if (!live.has(lockName(tab))) return true;
          this.watch(tab, signal);
          return false;
        });
      });
    void claim.catch(() => { /* Cancelled on departure or storage unavailable. */ }).finally(() => {
      this.claimPending = false;
      if (this.again) { this.again = false; this.scan(); }
    });
  }
}
