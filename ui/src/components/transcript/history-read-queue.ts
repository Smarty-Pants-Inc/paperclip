/**
 * Fork. One page asks for the stored history of only a few finished runs at a time, the newest first. A chat can put many
 * runs on the page at once; asked for together, they keep a server from answering any of them in time.
 */
export const MAX_HISTORY_READS = 6;
const FIRST_RETRY_MS = 2_000;
const LONGEST_RETRY_MS = 60_000;

interface Turn { newest: number; order: number; byPerson: boolean; begin: () => void }

const waiting: Turn[] = [];
let reading = 0;
let readingForPerson = 0;
let asked = 0;
let closedUntil = 0;
let reopen: ReturnType<typeof setTimeout> | undefined;
let wasShown = false;

/** In the background. A page still loading there for the first time is not: it may read what it will show. */
export function pageInBackground(): boolean {
  if (typeof document === "undefined" || document.visibilityState !== "hidden") {
    wasShown = true;
    return false;
  }
  return wasShown;
}

function grant() {
  // What a person asked for by hand does not wait behind the page's own reads.
  for (const turn of waiting.filter(turn => turn.byPerson).slice(0, MAX_HISTORY_READS - readingForPerson)) {
    waiting.splice(waiting.indexOf(turn), 1);
    turn.begin();
  }
  if (!waiting.length || pageInBackground()) return;
  const closedMs = closedUntil - performance.now();
  if (closedMs > 0) {
    clearTimeout(reopen);
    reopen = setTimeout(grant, closedMs);
    return;
  }
  // A person's further reads wait for the person's own, so that Retry for many runs asks for a few at a time too.
  while (reading < MAX_HISTORY_READS) {
    let best: Turn | undefined;
    for (const turn of waiting) {
      if (!turn.byPerson && (!best || turn.newest > best.newest || (turn.newest === best.newest && turn.order < best.order))) best = turn;
    }
    if (!best) return;
    waiting.splice(waiting.indexOf(best), 1);
    best.begin();
  }
}

if (typeof document !== "undefined") {
  pageInBackground();
  document.addEventListener("visibilitychange", grant);
}

/** Resolves with the turn's release when this read may start, or with null when it was given up before that. */
export function historyReadTurn(newest: number, signal: AbortSignal, byPerson = false): Promise<(() => void) | null> {
  return new Promise(resolve => {
    if (signal.aborted) { resolve(null); return; }
    const giveUp = () => {
      const index = waiting.indexOf(turn);
      if (index >= 0) waiting.splice(index, 1);
      resolve(null);
    };
    const turn: Turn = { newest, order: asked += 1, byPerson, begin: () => {
      signal.removeEventListener("abort", giveUp);
      if (byPerson) readingForPerson += 1;
      else reading += 1;
      let released = false;
      resolve(() => {
        if (released) return;
        released = true;
        if (byPerson) readingForPerson -= 1;
        else reading -= 1;
        grant();
      });
    } };
    signal.addEventListener("abort", giveUp, { once: true });
    waiting.push(turn);
    grant();
  });
}

/** The server named a time before which it wants no more of these reads. */
export function holdHistoryReads(ms: number) {
  closedUntil = Math.max(closedUntil, performance.now() + ms * (1 + Math.random() / 4));
}

/** A person asked: do not wait for that time. */
export function allowHistoryReads() {
  closedUntil = 0;
  grant();
}

/** The wait after the given number of failures in a row: 2 s, 4 s, 8 s and so on, spread so that pages do not ask in step. */
export function historyRetryDelay(failures: number, retryAfterMs: number | null, longestMs = LONGEST_RETRY_MS) {
  const wait = Math.min(longestMs, FIRST_RETRY_MS * 2 ** Math.min(failures - 1, 10)) * (1 - Math.random() / 4);
  return retryAfterMs === null ? wait : Math.max(wait, retryAfterMs * (1 + Math.random() / 4));
}
