// The front thread's handle on one document thread (doc-thread.ts).
import { Worker } from "node:worker_threads";

import { kindOf } from "./kind-of.ts";

export type OpenDoc = { doc: string; updates: Uint8Array<ArrayBuffer>[] };
export type Call =
  | { op: "open"; document: string; docs: OpenDoc[] }
  | { op: "apply"; document: string; edits: { doc: string; update: Uint8Array }[] }
  | { op: "pull"; document: string; doc: string; sv: Uint8Array }
  | { op: "snapshot"; document: string; doc: string }
  | { op: "close"; document: string }
  | { op: "copy"; updates: Uint8Array<ArrayBuffer>[]; sv: Uint8Array }
  | { op: "heap" };
export type Answer = { id: number; value?: unknown; error?: string };
export type Heap = { usedMb: number; totalMb: number; limitMb: number; externalMb: number; longestGcMs: number };

/** The thread ended (its heap reached its limit) before it answered. What it was asked may be asked again of another. */
export class ThreadDied extends Error {}

const YOUNG_MB = 12;

export type Kind = "ordinary" | "large" | "reader";

export class DocHost {
  readonly kind: Kind;
  /** The hard limit of this thread's heap, all of it counted against the ceiling. */
  readonly limitMb: number;
  /** The limit V8 says it set. It differs when a process flag overrides ours: see memory.ts. */
  realLimitMb = 0;
  dead = false;
  readonly ready: Promise<void>;
  private readonly worker: Worker;
  private nextId = 1;
  private ending = false;
  private calls: { id: number; call: Call }[] = [];
  private outgoing: ArrayBuffer[] = [];
  private readonly open = new Map<number, { resolve: (v: unknown) => void; reject: (e: Error) => void }>();

  constructor(kind: Kind, limitMb: number, onDeath: (host: DocHost, code: string) => void) {
    this.kind = kind;
    this.limitMb = limitMb;
    this.worker = new Worker(new URL(import.meta.url.endsWith(".ts") ? "./doc-thread.ts" : "./doc-thread.js", import.meta.url), {
      workerData: { kind },
      execArgv: [],
      resourceLimits: { maxOldGenerationSizeMb: limitMb - YOUNG_MB, maxYoungGenerationSizeMb: YOUNG_MB },
    });
    this.worker.unref();
    this.ready = new Promise((resolve, reject) => {
      this.open.set(0, { resolve: (v) => ((this.realLimitMb = (v as { limitMb: number }).limitMb), resolve()), reject });
    });
    this.ready.catch(() => undefined);
    this.worker.on("message", (answers: Answer[]) => {
      for (const a of answers) {
        const w = this.open.get(a.id);
        this.open.delete(a.id);
        if (a.error !== undefined) w?.reject(Object.assign(new Error("a document thread could not do it"), { code: a.error }));
        else w?.resolve(a.value);
      }
    });
    let code = "exit";
    this.worker.on("error", (err: NodeJS.ErrnoException) => {
      code = kindOf(err);
      this.fail();
    });
    // Its memory is free, and may be counted free, only once it has exited.
    this.worker.on("exit", () => {
      this.fail();
      if (!this.ending) onDeath(this, code);
    });
  }

  private fail() {
    this.dead = true;
    for (const [, w] of this.open) w.reject(new ThreadDied(`the ${this.kind} document thread ended`));
    this.open.clear();
  }

  ask<T>(call: Call, transfer: ArrayBuffer[] = []): Promise<T> {
    if (this.dead) return Promise.reject(new ThreadDied(`the ${this.kind} document thread ended`));
    const id = this.nextId++;
    return new Promise<T>((resolve, reject) => {
      this.open.set(id, { resolve: resolve as (v: unknown) => void, reject });
      // Waking a thread costs more than most of what it is asked: what is asked in one turn goes in one message.
      this.outgoing.push(...transfer);
      if (this.calls.push({ id, call }) > 1) return;
      setImmediate(() => {
        const calls = this.calls;
        const all = this.outgoing;
        this.calls = [];
        this.outgoing = [];
        if (!this.dead) this.worker.postMessage(calls, all);
      });
    });
  }

  /** Ends the thread; its heap goes back at once. */
  async end() {
    this.ending = true;
    this.fail();
    await this.worker.terminate();
  }
}
