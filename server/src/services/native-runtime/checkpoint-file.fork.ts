import { createHash, randomUUID } from "node:crypto";
import { channel } from "node:diagnostics_channel";
import { gunzipSync, gzipSync } from "node:zlib";
import { isUuidLike } from "@paperclipai/shared";
import { type FileCipher, newFileKey, sealedHeaderBytes, startOpen, startSeal, unwrapFileKey, wrapFileKey } from "../sealed-file.fork.js";

export type SavedRun = { companyId: string; issueId: string; runId: string };
export type SavedRecord = { part: string; at: string; material: string };
type Piece = { name: string; bytes: number; rows: number; sha256: string };
export type Listing = { schema: typeof schema; id: string; pieces: Piece[] };
const schema = "paperclip.native-runner-checkpoint-moved.v1";
const MiB = 1024 * 1024;
export const pieceLimit = 12 * MiB;
export const digest = (bytes: Buffer | string) => createHash("sha256").update(bytes).digest("hex");
export const objectPrefix = (run: SavedRun) => `${run.companyId}/runner-checkpoints/${run.runId}/`;
const aad = (run: SavedRun, name: string) => Buffer.from([run.companyId, run.issueId, run.runId, name].join("/"));
const positive = (n: number) => Number.isSafeInteger(n) && n > 0;

export class MovedCheckpoint extends Error {
  readonly code = "native_runner_checkpoint_moved";
  constructor(readonly run: SavedRun) { super("native_runner_checkpoint_moved"); }
}
export class UnreadCheckpoint extends Error {
  constructor(readonly kind: "away" | "refused" | "damaged" = "damaged") { super("native_runner_checkpoint_unreadable"); }
}

// Rebuild in canonical order: jsonb does not preserve object key order. Only
// immutable fields belong in this digest; removals may change between pieces.
export function listing(run: SavedRun, value: Partial<Listing>): Listing {
  if (value?.schema !== schema || typeof value.id !== "string" || !isUuidLike(value.id)
    || !Array.isArray(value.pieces) || !value.pieces.length) throw new UnreadCheckpoint();
  const id = value.id;
  const pieces = value.pieces.map((p, n) => {
    if (p?.name !== objectPrefix(run) + id + "-" + n || !positive(p.bytes) || p.bytes > pieceLimit
      || !positive(p.rows) || !/^[0-9a-f]{64}$/.test(p.sha256)) throw new UnreadCheckpoint();
    return { name: p.name, bytes: p.bytes, rows: p.rows, sha256: p.sha256 };
  });
  return { schema, id, pieces };
}

function binding(run: SavedRun, list: Listing) {
  return createHash("sha256").update(aad(run, JSON.stringify(list))).digest();
}

function validate(row: SavedRecord) {
  if (typeof row.part !== "string" || !row.part || ["header", "moved"].includes(row.part)
    || typeof row.at !== "string" || !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}$/.test(row.at)
    || typeof row.material !== "string" || Buffer.byteLength(row.material) > 4 * MiB
    || JSON.parse(row.material)?.scheme !== "local_encrypted_v1") throw new UnreadCheckpoint();
}

export function checkpointListing(run: SavedRun, id: string, pieces: Piece[]) {
  return listing(run, { schema, id, pieces });
}

export function wrapCheckpointKey(run: SavedRun, index: Listing, key: Buffer, writer: FileCipher | "read" = "read") {
  return wrapFileKey(key, binding(run, index), writer);
}

export function sealPiece(run: SavedRun, id: string, n: number, key: Buffer, rows: SavedRecord[]) {
  const lines = rows.map(row => {
    validate(row);
    return JSON.stringify([row.part, row.at, row.material]);
  }).join("\n");
  if (!rows.length || Buffer.byteLength(lines) > pieceLimit) throw new UnreadCheckpoint();
  const name = objectPrefix(run) + id + "-" + n;
  const { cipher, header } = startSeal(key, aad(run, name));
  const body = cipher.update(gzipSync(lines, { level: 1 }));
  const end = cipher.final();
  const bytes = Buffer.concat([header(), body, end]);
  return { bytes, piece: { name, bytes: bytes.length, rows: rows.length, sha256: digest(bytes) } };
}

export function* pieceGroups(records: Iterable<SavedRecord>) {
  const seen = new Set<string>();
  let group: SavedRecord[] = [], size = 0;
  for (const row of records) {
    if (seen.has(row.part)) throw new UnreadCheckpoint();
    seen.add(row.part);
    const length = Buffer.byteLength(JSON.stringify([row.part, row.at, row.material])) + 1;
    if (group.length && size + length > 2 * MiB) { yield group; group = []; size = 0; }
    size += length; group.push(row);
  }
  if (group.length) yield group;
}

// In-memory encoder for synthetic fixtures. The command instead seals a
// single group at a time and does not wrap its key until the final swap.
export function encodeCheckpoint(run: SavedRun, records: Iterable<SavedRecord>) {
  const key = newFileKey(), id = randomUUID();
  const pieces: Piece[] = [], files = new Map<string, Buffer>();
  try {
    for (const group of pieceGroups(records)) {
      const { bytes, piece } = sealPiece(run, id, pieces.length, key, group);
      files.set(piece.name, bytes);
      pieces.push(piece);
    }
    const index = checkpointListing(run, id, pieces);
    return { files, marker: { ...index, key: wrapCheckpointKey(run, index, key), removed: [] as string[] } };
  } finally { key.fill(0); }
}

// Called only with the live marker and header locked. No await or reference
// to the unwrapped key escapes this section, including on authentication failure.
export function openCheckpointPiece(run: SavedRun, list: Listing, piece: Piece,
  wrapped: Record<string, unknown>, bytes: Buffer): SavedRecord[] {
  channel("paperclip.checkpoint.open").publish({ runId: run.runId });
  const key = unwrapFileKey(wrapped, binding(run, list));
  if (!key) throw new UnreadCheckpoint();
  try {
    const decipher = startOpen(key, aad(run, piece.name), bytes.subarray(0, sealedHeaderBytes));
    const zipped = Buffer.concat([decipher.update(bytes.subarray(sealedHeaderBytes)), decipher.final()]);
    const data = gunzipSync(zipped, { maxOutputLength: pieceLimit });
    try {
      const lines = data.toString("utf8").split("\n");
      if (lines.length !== piece.rows) throw new UnreadCheckpoint();
      return lines.map(line => {
        const [part, at, material] = JSON.parse(line);
        const row = { part, at, material };
        validate(row);
        return row;
      });
    } finally { data.fill(0); }
  } finally { key.fill(0); }
}
