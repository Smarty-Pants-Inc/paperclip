// A thread that holds open documents (live Yjs documents), or, as the
// "reader", answers from stored copies without opening them. It has its own
// heap with a hard limit (memory.ts), no socket and no database: the front
// thread hands it bytes and sends or saves what it answers.
import { readlinkSync } from "node:fs";
import os from "node:os";
import { PerformanceObserver } from "node:perf_hooks";
import { parentPort, receiveMessageOnPort, workerData } from "node:worker_threads";
import v8 from "node:v8";

import * as Y from "yjs";

import type { Answer, Call, OpenDoc } from "./doc-host.ts";
import { kindOf } from "./kind-of.ts";
import { merged } from "./merge.ts";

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
          const [first, ...rest] = d.updates;
          if (first) Y.applyUpdate(y, first, "store");
          if (rest.length) Y.applyUpdate(y, merged(rest), "store");
          for (const u of d.updates) bytes += u.byteLength;
        });
        docs.set(d.doc, y);
      }
      documents.set(call.document, docs);
      return { value: { structs: structsOf(docs), bytes } };
    }
    case "apply": {
      const docs = documents.get(call.document);
      if (!docs) throw new Error("not open here");
      // Each on its own costs the more, the more authors a document has. So those that have piled up go in as one.
      const byDoc = new Map<string, Uint8Array[]>();
      for (const e of call.edits) (byDoc.get(e.doc) ?? byDoc.set(e.doc, []).get(e.doc)!).push(e.update);
      for (const [doc, updates] of byDoc) {
        let y = docs.get(doc);
        if (!y) docs.set(doc, (y = newDoc()));
        Y.applyUpdate(y, merged(updates), "remote");
      }
      return { value: { structs: structsOf(docs) } };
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
      const whole = call.updates.length === 0 ? EMPTY : merged(call.updates);
      const state = call.sv.byteLength === NOTHING_KNOWN ? whole : Y.diffUpdate(whole, call.sv);
      const data = base64Bytes(state);
      return { value: { data, sv: Buffer.from(Y.encodeStateVectorFromUpdate(whole)).toString("base64") }, transfer: [data.buffer] };
    }
    case "heap": {
      const h = v8.getHeapStatistics();
      return { value: { usedMb: h.used_heap_size / 1048576, totalMb: h.total_heap_size / 1048576, limitMb: h.heap_size_limit / 1048576, externalMb: h.external_memory / 1048576, longestGcMs: Math.round(longestGcMs) } };
    }
  }
}

type Asked = { id: number; call: Call };

/** All that waits by now, with edits of one document that follow each other joined: a thread that was busy catches up in one go. */
function waiting(calls: Asked[]): (Asked & { also: number[] })[] {
  for (let more = receiveMessageOnPort(port); more; more = receiveMessageOnPort(port)) calls = calls.concat(more.message as Asked[]);
  const out: (Asked & { also: number[] })[] = [];
  for (const { id, call } of calls) {
    const last = out.at(-1);
    if (call.op === "apply" && last?.call.op === "apply" && last.call.document === call.document) {
      last.call.edits.push(...call.edits);
      last.also.push(id);
    } else out.push({ id, call, also: [] });
  }
  return out;
}

port.on("message", (calls: Asked[]) => {
  let replies: Answer[] = [];
  let transfer: ArrayBuffer[] = [];
  const send = () => {
    if (replies.length) port.postMessage(replies, transfer);
    replies = [];
    transfer = [];
  };
  for (const { id, call, also } of waiting(calls)) {
    if (call.op !== "apply") send(); // typing doesn't wait for a whole document
    try {
      const a = answer(call);
      for (const one of [id, ...also]) replies.push({ id: one, value: a.value });
      transfer.push(...(a.transfer ?? []));
    } catch (err) {
      for (const one of [id, ...also]) replies.push({ id: one, error: kindOf(err) });
    }
  }
  send();
});

port.postMessage([{ id: 0, value: { limitMb: v8.getHeapStatistics().heap_size_limit / 1048576, kind: (workerData as { kind: string }).kind } }] satisfies Answer[]);
