import { createCipheriv, createDecipheriv, createHash, randomBytes, randomUUID } from "node:crypto";
import { channel } from "node:diagnostics_channel";
import { gunzipSync, gzipSync } from "node:zlib";
import { isUuidLike } from "@paperclipai/shared";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";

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

// Format encoder only. It has no database or store access. Each line carries
// the original jsonb text, not a decoded or re-encrypted journal record.
export function encodeCheckpoint(run: SavedRun, records: Iterable<SavedRecord>) {
  const key = randomBytes(32), id = randomUUID(), seen = new Set<string>();
  const pieces: Piece[] = [], files = new Map<string, Buffer>();
  let lines: string[] = [], size = 0;
  function flush() {
    if (!lines.length) return;
    const name = objectPrefix(run) + id + "-" + pieces.length;
    const iv = randomBytes(12), cipher = createCipheriv("aes-256-gcm", key, iv);
    cipher.setAAD(aad(run, name));
    const body = cipher.update(gzipSync(lines.join("\n"), { level: 1 }));
    const end = cipher.final();
    const bytes = Buffer.concat([iv, cipher.getAuthTag(), body, end]);
    files.set(name, bytes);
    pieces.push({ name, bytes: bytes.length, rows: lines.length, sha256: digest(bytes) });
    lines = []; size = 0;
  }
  try {
    for (const row of records) {
      validate(row);
      if (seen.has(row.part)) throw new UnreadCheckpoint();
      seen.add(row.part);
      const line = JSON.stringify([row.part, row.at, row.material]);
      const length = Buffer.byteLength(line) + 1;
      if (size + length > 2 * MiB) flush();
      if (length > pieceLimit) throw new UnreadCheckpoint();
      size += length; lines.push(line);
    }
    flush();
    const index = listing(run, { schema, id, pieces });
    const plain = Buffer.concat([binding(run, index), key]);
    try {
      const wrapped = createLocalEncryptedCipher("read").encryptBytes(plain);
      return { files, marker: { ...index, key: wrapped, removed: [] as string[] } };
    } finally { plain.fill(0); }
  } finally { key.fill(0); }
}

// Called only with the live marker and header locked. No await or reference
// to the unwrapped key escapes this section, including on authentication failure.
export function openCheckpointPiece(run: SavedRun, list: Listing, piece: Piece,
  wrapped: Record<string, unknown>, bytes: Buffer): SavedRecord[] {
  channel("paperclip.checkpoint.open").publish({ runId: run.runId });
  const plain = createLocalEncryptedCipher("read").decryptBytes(wrapped);
  try {
    if (plain.length !== 64 || !plain.subarray(0, 32).equals(binding(run, list))) throw new UnreadCheckpoint();
    const decipher = createDecipheriv("aes-256-gcm", plain.subarray(32), bytes.subarray(0, 12));
    decipher.setAAD(aad(run, piece.name));
    decipher.setAuthTag(bytes.subarray(12, 28));
    const zipped = Buffer.concat([decipher.update(bytes.subarray(28)), decipher.final()]);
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
  } finally { plain.fill(0); }
}
