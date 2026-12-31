// A thread that holds open documents (live Yjs documents), or, as the
// "reader", answers from stored copies without opening them. It has its own
// heap with a hard limit (memory.ts), no socket and no database: the front
// thread hands it bytes and sends or saves what it answers.
import { readlinkSync } from "node:fs";
import os from "node:os";
import { PerformanceObserver } from "node:perf_hooks";
import { parentPort, workerData } from "node:worker_threads";
import v8 from "node:v8";

import * as Y from "yjs";

import type { Answer, Call, OpenDoc } from "./doc-host.ts";
import { kindOf } from "./kind-of.ts";

const port = parentPort!;
// Nobody waits for a thread that keeps documents, but it can work for a second at a
// time, on the core that saves need. So it gives way. Someone does wait for the reader.
if (process.platform === "linux" && (workerData as { kind: string }).kind !== "reader") {
  try {
    os.setPriority(Number(readlinkSync("/proc/thread-self").split("/").pop()), 15); // on Linux this is one thread, not the process
  } catch {
    // it runs like the others
  }
}
/** The longest this thread stood still to collect garbage: everyone on it waits that long. */
let longestGcMs = 0;
new PerformanceObserver((l) => {
  for (const e of l.getEntries()) longestGcMs = Math.max(longestGcMs, e.duration);
}).observe({ entryTypes: ["gc"] });
const documents = new Map<string, Map<string, Y.Doc>>();

// Deleted content is kept (gc: false): dropping it is unproven with Undo and
// with a reconnect after a fold.
const newDoc = () => new Y.Doc({ gc: false });

/** Applies an update and reports whether it changed the document (new structs, deletions or pending structs). */
function applyAndDetect(ydoc: Y.Doc, update: Uint8Array): boolean {
  let changed = false;
  const onUpdate = () => {
    changed = true;
  };
  // `store.pendingStructs` / `pendingDs` are Yjs internals: updates that arrived
  // before the updates they depend on. They must be stored too, or a restart
  // would lose an acknowledged edit. Yjs keeps one waiting list and adds to it in
  // place, so the list's content is compared, not the list: comparing the list
  // missed every such edit after the first.
  const store = ydoc.store as unknown as { pendingStructs: { update: Uint8Array } | null; pendingDs: unknown };
  const pendingBefore = store.pendingStructs?.update;
  const dsBefore = store.pendingDs;
  ydoc.on("update", onUpdate);
  try {
    Y.applyUpdate(ydoc, update, "remote");
  } finally {
    ydoc.off("update", onUpdate);
  }
  return changed || store.pendingStructs?.update !== pendingBefore || store.pendingDs !== dsBefore;
}

/** What the open documents of one document hold, by count: cheap, unlike measuring the heap. */
function structsOf(docs: Map<string, Y.Doc>): number {
  let n = 0;
  for (const d of docs.values()) for (const s of d.store.clients.values()) n += s.length;
  return n;
}

/** Base64 as bytes, made in pieces so no second copy of a large document exists as a string. */
function base64Bytes(data: Uint8Array): Uint8Array<ArrayBuffer> {
  const src = Buffer.from(data.buffer, data.byteOffset, data.byteLength);
  const out = Buffer.from(new ArrayBuffer(Math.ceil(src.length / 3) * 4));
  const step = 3 * 16_384;
  for (let i = 0, at = 0; i < src.length; i += step) at += out.write(src.toString("base64", i, Math.min(src.length, i + step)), at, "latin1");
  return out as unknown as Uint8Array<ArrayBuffer>;
}

/** Its own buffer, so it can be handed over instead of copied. */
function own(data: Uint8Array): Uint8Array<ArrayBuffer> {
  if (data.byteOffset === 0 && data.byteLength === data.buffer.byteLength && data.buffer instanceof ArrayBuffer) return data as Uint8Array<ArrayBuffer>;
  return new Uint8Array(data);
}

const EMPTY = Y.encodeStateAsUpdate(newDoc());
const NOTHING_KNOWN = 1; // an empty state vector is one zero byte

function answer(call: Call): { value: unknown; transfer?: ArrayBuffer[] } {
  switch (call.op) {
    case "open": {
      const docs = new Map<string, Y.Doc>();
      let bytes = 0;
      for (const d of call.docs as OpenDoc[]) {
        const y = newDoc();
        y.transact(() => {
          for (const u of d.updates) {
            bytes += u.byteLength;
            Y.applyUpdate(y, u, "store");
          }
        });
        docs.set(d.doc, y);
      }
      documents.set(call.document, docs);
      return { value: { structs: structsOf(docs), bytes } };
    }
    case "apply": {
      const docs = documents.get(call.document);
      if (!docs) throw new Error("not open here");
      const changed = call.edits.map((e) => {
        let y = docs.get(e.doc);
        if (!y) docs.set(e.doc, (y = newDoc()));
        return applyAndDetect(y, e.update);
      });
      return { value: { changed, structs: structsOf(docs) } };
    }
    case "pull": {
      const y = documents.get(call.document)?.get(call.doc);
      const state = y ? Y.encodeStateAsUpdate(y, call.sv) : EMPTY;
      const data = base64Bytes(state);
      return { value: { data, sv: Buffer.from(y ? Y.encodeStateVector(y) : new Uint8Array([0])).toString("base64") }, transfer: [data.buffer] };
    }
    case "snapshot": {
      const y = documents.get(call.document)?.get(call.doc);
      if (!y) throw new Error("not open here");
      const state = own(Y.encodeStateAsUpdate(y));
      const sv = Y.encodeStateVector(y);
      return { value: { state, sv, deletes: Y.encodeStateAsUpdate(y, sv), structs: structsOf(documents.get(call.document)!) }, transfer: [state.buffer] };
    }
    case "close": {
      for (const y of documents.get(call.document)?.values() ?? []) y.destroy();
      documents.delete(call.document);
      return { value: {} };
    }
    case "copy": {
      // The stored copy, answered without opening the document.
      const merged = call.updates.length === 0 ? EMPTY : call.updates.length === 1 ? call.updates[0] : Y.mergeUpdates(call.updates);
      const state = call.sv.byteLength === NOTHING_KNOWN ? merged : Y.diffUpdate(merged, call.sv);
      const data = base64Bytes(state);
      return { value: { data, sv: Buffer.from(Y.encodeStateVectorFromUpdate(merged)).toString("base64") }, transfer: [data.buffer] };
    }
    case "heap": {
      const h = v8.getHeapStatistics();
      return { value: { usedMb: h.used_heap_size / 1048576, totalMb: h.total_heap_size / 1048576, limitMb: h.heap_size_limit / 1048576, externalMb: h.external_memory / 1048576, longestGcMs: Math.round(longestGcMs) } };
    }
  }
}

port.on("message", (calls: { id: number; call: Call }[]) => {
  let replies: Answer[] = [];
  let transfer: ArrayBuffer[] = [];
  const send = () => {
    if (replies.length) port.postMessage(replies, transfer);
    replies = [];
    transfer = [];
  };
  for (const { id, call } of calls) {
    if (call.op !== "apply") send(); // typing doesn't wait for a whole document
    try {
      const a = answer(call);
      replies.push({ id, value: a.value });
      transfer.push(...(a.transfer ?? []));
    } catch (err) {
      replies.push({ id, error: kindOf(err) });
    }
  }
  send();
});

port.postMessage([{ id: 0, value: { limitMb: v8.getHeapStatistics().heap_size_limit / 1048576, kind: (workerData as { kind: string }).kind } }] satisfies Answer[]);
