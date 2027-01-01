// What the service does on its own thread with whole documents: the history and
// finished versions pass through here. It has a fixed share of the memory ceiling (memory.ts),
// counted all the time, so document threads never take it. Work waits for room
// in that share, first come first served. Nothing goes beyond it.
import * as memory from "./memory.ts";

const MB = 1048576;
/** 64 MB at a ceiling of 512. */
const OWN_BYTES = Math.floor((memory.CEILING_MB * MB) / 8);
/** The most for one piece of work, so whoever is first in line gets its turn. */
export const ONE = OWN_BYTES / 3;

/** What a page takes as a live Yjs document, before it is one: rather too much. */
export const heapOf = (bytes: number) => bytes * 16 + 100_000;

/** Larger than one piece of work may be. */
export class NoRoom extends Error {}

let passing = 0;
const waiting: { bytes: number; go: () => void }[] = [];
const fits = (bytes: number) => passing + bytes <= OWN_BYTES;

export function start() {
  // memory.ts needs 320 MB to open anything; this share comes on top.
  if (memory.CEILING_MB * MB - OWN_BYTES < 320 * MB) throw new Error(`SMARTS_MEMORY_MB=${memory.CEILING_MB} is too small: the service needs 366 MB`);
  memory.records(OWN_BYTES);
}

function next() {
  while (waiting.length && fits(waiting[0].bytes)) {
    const w = waiting.shift()!;
    passing += w.bytes;
    w.go();
  }
}

/** Runs `fn` when there is room for `bytes`, and keeps it until that is done: an answer is counted until it has left, too. Never ask for more inside `fn`: two could wait for each other. */
export async function during<T>(bytes: number, fn: () => Promise<T> | T): Promise<T> {
  if (bytes > ONE) throw new NoRoom("this document is too large for that");
  if (waiting.length === 0 && fits(bytes)) passing += bytes;
  else await new Promise<void>((go) => waiting.push({ bytes, go }));
  try {
    return await fn();
  } finally {
    passing -= bytes;
    memory.traffic(bytes / 4);
    next();
  }
}
