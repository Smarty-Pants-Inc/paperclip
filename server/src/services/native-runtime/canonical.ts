import { createHash } from "node:crypto";

/**
 * The canonical form of an event is its JSON with the keys of every object sorted and undefined values dropped. Its sha256 is stored
 * on each native event row and compared when an event is delivered again, so the form below must stay byte-identical to what was
 * stored before. It is written piece by piece into a sink: the hash takes it in chunks, and no array or joined string is built per
 * object. Keys are sorted only when they are not already in order (events built by the runner usually are).
 */
class CanonicalSink {
  chunk = "";
  private readonly flush: ((chunk: string) => void) | null;
  constructor(flush: ((chunk: string) => void) | null) { this.flush = flush; }
  add(piece: string): void {
    this.chunk += piece;
    // Pieces are whole JSON tokens, so a chunk never ends inside a surrogate pair.
    if (this.flush !== null && this.chunk.length >= 16_384) { this.flush(this.chunk); this.chunk = ""; }
  }
}

// Events repeat the same few dozen keys, so `"key":` is built once per key. Bounded: a stream of distinct keys cannot grow it.
const keyPieces = new Map<string, string>();
function keyPiece(key: string): string {
  let piece = keyPieces.get(key);
  if (piece === undefined) {
    piece = `${JSON.stringify(key)}:`;
    if (key.length <= 64) { if (keyPieces.size >= 1_024) keyPieces.clear(); keyPieces.set(key, piece); }
  }
  return piece;
}

function writeCanonical(value: unknown, sink: CanonicalSink): void {
  if (Array.isArray(value)) {
    sink.add("[");
    for (let index = 0; index < value.length; index += 1) {
      if (index > 0) sink.add(",");
      // A hole writes nothing, as Array.prototype.map and join did.
      if (index in value) writeCanonical(value[index], sink);
    }
    sink.add("]");
    return;
  }
  if (typeof value === "object" && value !== null) {
    const record = value as Record<string, unknown>;
    let keys = Object.keys(record);
    let ordered = true, defined = true;
    for (let index = 0; index < keys.length; index += 1) {
      if (record[keys[index]!] === undefined) { defined = false; break; }
      if (index > 0 && keys[index - 1]! >= keys[index]!) ordered = false;
    }
    if (!defined) keys = keys.filter((key) => record[key] !== undefined).sort();
    else if (!ordered) keys.sort();
    sink.add("{");
    for (let index = 0; index < keys.length; index += 1) {
      const key = keys[index]!;
      if (index > 0) sink.add(",");
      sink.add(keyPiece(key));
      writeCanonical(record[key], sink);
    }
    sink.add("}");
    return;
  }
  if (typeof value === "number") sink.add(Number.isFinite(value) ? String(value) : "null");
  else sink.add(JSON.stringify(value) ?? "null");
}

export function canonicalNativeJson(value: unknown): string {
  const sink = new CanonicalSink(null);
  writeCanonical(value, sink);
  return sink.chunk;
}

export function nativeSha256(value: unknown): string {
  const hash = createHash("sha256");
  const sink = new CanonicalSink((chunk) => { hash.update(chunk, "utf8"); });
  writeCanonical(value, sink);
  return hash.update(sink.chunk, "utf8").digest("hex");
}
