// The front thread's handle on the thread for whole pages (page-thread.ts). It
// is there only while there is such work, one piece after the other, and it is
// counted against the memory ceiling as long as it is there.
import { Worker } from "node:worker_threads";

import { kindOf } from "./kind-of.ts";
import * as memory from "./memory.ts";
import type { PageCall } from "./page-thread.ts";

/** The hard limit of its heap, at the most, and what a thread costs beside it. */
const MOST_MB = 176, YOUNG_MB = 24, THREAD_MB = 16;
/** What it takes to compare a page of this size, as it is stored, with an agent's text. Measured with lists, tables and our own documentation. */
const heapFor = (bytes: number) => Math.min(MOST_MB, Math.max(56, Math.ceil(40 + (40 * bytes) / 1048576)));
/** The largest page that a text is compared with, and the largest that a text may become for that. Reading only what a page says takes much less. */
export const COMPARED_BYTES = ((MOST_MB - 40) / 40) * 1048576;
/** It is kept this long for the next piece of work. */
const LINGER_MS = 3_000;

/** It ended before it answered: its heap was full, or it was told to. */
export class PageTooLarge extends Error {
  constructor() {
    super("this page takes more memory than there is for it");
  }
}
/** The service has no room for the thread just now. */
export class NoRoomNow extends Error {}

type Waiting = { resolve: (v: unknown) => void; reject: (e: Error) => void };

class PageThread {
  ended = false;
  readonly heapMb: number;
  private readonly worker: Worker;
  private readonly open = new Map<number, Waiting>();
  private nextId = 1;
  /** Its memory is free, and may be counted free, only once it has exited. */
  readonly over: Promise<void>;

  constructor(heapMb: number) {
    this.heapMb = heapMb;
    this.worker = new Worker(new URL(import.meta.url.endsWith(".ts") ? "./page-thread.ts" : "./page-thread.js", import.meta.url), {
      execArgv: [],
      resourceLimits: { maxOldGenerationSizeMb: heapMb - YOUNG_MB, maxYoungGenerationSizeMb: YOUNG_MB },
    });
    this.worker.unref();
    this.worker.on("message", ({ id, value, error }: { id: number; value?: unknown; error?: string }) => {
      const w = this.open.get(id);
      this.open.delete(id);
      if (error !== undefined) w?.reject(new Error(error));
      else w?.resolve(value);
    });
    this.worker.on("error", (err: NodeJS.ErrnoException) => {
      if (err.code !== "ERR_WORKER_OUT_OF_MEMORY") console.error("[smarts] the thread for whole pages failed:", kindOf(err));
    });
    this.over = new Promise((resolve) => this.worker.once("exit", () => {
      this.ended = true;
      for (const w of this.open.values()) w.reject(new PageTooLarge());
      this.open.clear();
      resolve();
    }));
  }

  ask<T>(call: PageCall): Promise<T> {
    if (this.ended) return Promise.reject(new PageTooLarge());
    const id = this.nextId++;
    return new Promise<T>((resolve, reject) => {
      this.open.set(id, { resolve: resolve as (v: unknown) => void, reject });
      this.worker.postMessage({ id, call });
    });
  }

  ending = false;
  end() {
    this.ending = true;
    void this.worker.terminate();
  }
}

let thread: PageThread | null = null;
let lingering: NodeJS.Timeout | null = null;
let turn: Promise<unknown> = Promise.resolve();
let inLine = 0;

/**
 * Runs `work` with the thread to itself, in its turn. `bytes`: how large the page is, as it is stored. Rejects with
 * PageTooLarge if it doesn't fit.
 * `end`: ends what the thread is at, for whoever has run out of time. The next in line gets a new one.
 */
export function withPageThread<T>(bytes: number, work: (ask: <A>(call: PageCall) => Promise<A>, end: () => void) => Promise<T>): Promise<T> {
  inLine += 1;
  const mine = turn.then(async () => {
    if (lingering) clearTimeout(lingering);
    lingering = null;
    memory.spareThread(null);
    const heapMb = heapFor(bytes);
    if (thread && thread.heapMb < heapMb) thread.end();
    if (thread?.ending) await thread.over;
    if (!thread || thread.ended) {
      const release = memory.aside(heapMb + THREAD_MB);
      if (!release) throw new NoRoomNow("there is no room for the thread that reads whole pages");
      const started = (thread = new PageThread(heapMb));
      void started.over.then(release);
    }
    const mine = thread;
    try {
      return await work((call) => mine.ask(call), () => mine.end());
    } finally {
      if (!mine.ended) await mine.ask({ op: "end" }).catch(() => undefined);
    }
  }).finally(() => {
    inLine -= 1;
    if (inLine > 0 || !thread) return;
    const idle = thread;
    const end = () => {
      memory.spareThread(null);
      idle.end();
      return idle.over;
    };
    memory.spareThread(end);
    lingering = setTimeout(end, LINGER_MS);
    lingering.unref();
  });
  turn = mine.catch(() => undefined);
  return mine;
}
