import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import type { Readable } from "node:stream";
import { readBoundedResponse } from "./runner-api-client.js";
import type { RunnerApiResponseBody } from "./runner-api-response.js";

// Fork-only. What one run has already saved, so that a later page of the same read is cut from that file, and a repeated
// read with the same bytes names it again. Without this, every page asked with the original call and a later
// responseText.offsetBytes cost a full answer, an upload and a new file.
//
// One instance belongs to one run on one controller and lives in memory only. Another run, agent or company never sees
// it, and after a move to another controller it is empty, so the next read is fresh.

/** A page read checks only the pieces it covers, so it needs neither the whole file nor trust in the stored bytes. */
const PIECE_BYTES = 32 * 1024;
const DIGEST_BYTES = 32;
const MAX_REMEMBERED = 128;
/** A file that cannot be reached in this time is not worth waiting for: the read goes on without it. */
export const SAVED_FILE_TIMEOUT_MS = 10_000;
/** The headers that a reply is built from (type, etag and list position). */
const REPLY_HEADERS = ["content-type", "etag", "x-paperclip-has-more", "x-paperclip-limit", "x-paperclip-next-offset", "x-paperclip-next-after-id"];

export interface SavedAnswerArtifact extends Record<string, unknown> {
  artifactId: string;
  url: string;
  contentType: string;
  byteSize: number;
  sha256: string;
}
export interface SavedAnswerFile {
  artifact: SavedAnswerArtifact;
  objectKey: string;
  savedAt: Date;
  /** SHA-256 of each piece, one after the other. Absent when the file is only good for naming it again. */
  pieces?: Buffer;
}
/** What makes two files the same one. The namespace keeps results that are never evicted apart from ordinary reads. */
export type SavedAnswerFileIdentity = { namespace: string; contentType: string; byteSize: number; sha256: string };
type SavedAnswer = { file: SavedAnswerFile; headers: Array<[string, string]> };
export type SavedAnswerPage = { response: Response; bytes: Buffer; start: number; artifact: SavedAnswerArtifact; savedAt: string };

const digest = (bytes: Buffer) => createHash("sha256").update(bytes).digest();
const fileKey = (file: SavedAnswerFileIdentity) => JSON.stringify([file.namespace, file.contentType, file.byteSize, file.sha256]);

export function bodyIdentity(body: RunnerApiResponseBody): { byteSize: number; sha256: string } {
  return Buffer.isBuffer(body) ? { byteSize: body.length, sha256: digest(body).toString("hex") } : { byteSize: body.byteSize, sha256: body.sha256 };
}

export async function pieceDigests(body: RunnerApiResponseBody): Promise<Buffer> {
  const digests: Buffer[] = [];
  let rest: Buffer = Buffer.alloc(0);
  for await (const chunk of Buffer.isBuffer(body) ? [body] : createReadStream(body.path, { highWaterMark: PIECE_BYTES })) {
    rest = rest.length ? Buffer.concat([rest, chunk as Buffer]) : chunk as Buffer;
    for (; rest.length >= PIECE_BYTES; rest = rest.subarray(PIECE_BYTES)) digests.push(digest(rest.subarray(0, PIECE_BYTES)));
  }
  if (rest.length) digests.push(digest(rest));
  return Buffer.concat(digests);
}

/** Reads the stored file once, keeps none of it, and stops at the first byte too many or when the signal ends the wait. */
export async function storedFileIsWhole(open: () => Promise<{ stream: Readable }>, saved: { byteSize: number; sha256: string }, signal: AbortSignal): Promise<boolean> {
  let stream: Readable | undefined;
  const ended = new Promise<boolean>(resolve => {
    signal.addEventListener("abort", () => { stream?.destroy(); resolve(false); }, { once: true });
  });
  const read = async () => {
    stream = (await open()).stream;
    stream.on("error", () => undefined); // An error after the wait has ended must not become an uncaught one.
    if (signal.aborted) { stream.destroy(); return false; }
    const hash = createHash("sha256");
    let length = 0;
    for await (const chunk of stream as AsyncIterable<Buffer>) {
      length += chunk.length;
      if (length > saved.byteSize) return false;
      hash.update(chunk);
    }
    return length === saved.byteSize && hash.digest("hex") === saved.sha256;
  };
  return Promise.race([read().catch(() => false), ended]);
}

export class RunnerApiSavedAnswers {
  #files = new Map<string, SavedAnswerFile>();
  #answers = new Map<string, SavedAnswer>();

  close() { this.#files.clear(); this.#answers.clear(); }

  /**
   * The same operation, path and query, asked for the same caller. The parts of the caller that decide what an answer may
   * show can change while a run goes on, for example when a second person's message is taken into it.
   */
  key(caller: string, operationId: string, url: URL): string {
    const query = new URLSearchParams(url.searchParams);
    query.sort();
    return digest(Buffer.from(JSON.stringify([caller, operationId, url.pathname, query.toString()]))).toString("hex");
  }

  file(identity: SavedAnswerFileIdentity): SavedAnswerFile | undefined { return this.#files.get(fileKey(identity)); }

  addFile(identity: SavedAnswerFileIdentity, file: SavedAnswerFile) { this.#set(this.#files, fileKey(identity), file); }

  /** The stored file is gone or damaged. Neither a page nor a repeated read may name it again. */
  dropFile(artifactId: unknown) {
    for (const [key, file] of this.#files) if (file.artifact.artifactId === artifactId) this.#files.delete(key);
    for (const [key, answer] of this.#answers) if (answer.file.artifact.artifactId === artifactId) this.#answers.delete(key);
  }

  has(key: string): boolean { return this.#answers.has(key); }

  forget(key: string) { this.#answers.delete(key); }

  remember(key: string, artifact: Record<string, unknown>, headers: Headers) {
    const file = [...this.#files.values()].find(saved => saved.artifact.artifactId === artifact.artifactId);
    if (!file?.pieces) return;
    this.#set(this.#answers, key, { file, headers: REPLY_HEADERS.flatMap(name => {
      const value = headers.get(name);
      return value === null ? [] : [[name, value] as [string, string]];
    }) });
  }

  /**
   * Reads one page through the asset route, which checks this run's access again. Returns undefined, and never an error,
   * when nothing is saved or the file cannot be used: the caller then reads fresh.
   */
  async readPage(key: string, offset: number, limit: number, readRange: (url: string, range: string, signal: AbortSignal) => Promise<Response>): Promise<SavedAnswerPage | undefined> {
    const answer = this.#answers.get(key);
    if (!answer) return undefined;
    this.#set(this.#answers, key, answer); // The read used last is the last one to make room.
    const { artifact, pieces, savedAt } = answer.file;
    const firstPiece = Math.floor(Math.min(offset, artifact.byteSize - 1) / PIECE_BYTES);
    const start = firstPiece * PIECE_BYTES;
    // One byte after the page shows whether it ends inside a character.
    const end = Math.min(artifact.byteSize, Math.max(start + PIECE_BYTES, Math.ceil((offset + limit + 1) / PIECE_BYTES) * PIECE_BYTES)) - 1;
    const signal = AbortSignal.timeout(SAVED_FILE_TIMEOUT_MS);
    let bytes: Buffer | undefined;
    try {
      const response = await readRange(artifact.url, `bytes=${start}-${end}`, signal);
      if (response.status === 206 && response.headers.get("etag") === `"${artifact.sha256}"`
        && response.headers.get("content-range") === `bytes ${start}-${end}/${artifact.byteSize}`
        && Number(response.headers.get("content-length") ?? end - start + 1) === end - start + 1) {
        bytes = await readBoundedResponse(response, end - start + 1); // Stops while it reads, whatever the headers said.
      } else await response.body?.cancel();
    } catch { /* A read that fails or stalls is answered by a fresh one. */ }
    if (bytes?.length === end - start + 1 && this.#intact(bytes, pieces!, firstPiece)) {
      return { response: new Response(null, { status: 200, headers: answer.headers }), bytes, start, artifact, savedAt: savedAt.toISOString() };
    }
    this.dropFile(artifact.artifactId);
    return undefined;
  }

  #intact(bytes: Buffer, pieces: Buffer, firstPiece: number): boolean {
    for (let at = 0, piece = firstPiece; at < bytes.length; at += PIECE_BYTES, piece++) {
      if (!digest(bytes.subarray(at, at + PIECE_BYTES)).equals(pieces.subarray(piece * DIGEST_BYTES, (piece + 1) * DIGEST_BYTES))) return false;
    }
    return true;
  }

  #set<Value>(map: Map<string, Value>, key: string, value: Value) {
    map.delete(key);
    map.set(key, value);
    if (map.size > MAX_REMEMBERED) map.delete(map.keys().next().value!);
  }
}
