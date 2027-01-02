// Puts many edits together into one. Yjs' own way takes four times as long for twice as many: a second and a half for
// 10,000, and most of a minute for 50,000. On the front thread nobody's edit is saved meanwhile. So it gets a few at a
// time, and then what came of those. The first may be a whole copy, which is large: that one is copied only once.
import * as Y from "yjs";

const FEW = 64;
const TURN_MS = 20;

function few(all: Uint8Array[]): Uint8Array[][] {
  const out: Uint8Array[][] = [];
  for (let i = 0; i < all.length; i += FEW) out.push(all.slice(i, i + FEW));
  return out;
}

export function merged([first, ...rest]: Uint8Array[]): Uint8Array {
  if (rest.length === 0) return first;
  while (rest.length > 1) rest = few(rest).map((some) => Y.mergeUpdates(some));
  return Y.mergeUpdates([first, rest[0]]);
}

/** The same, and people's edits go on in between. */
export async function mergedInTurns([first, ...rest]: Uint8Array[]): Promise<Uint8Array> {
  if (rest.length === 0) return first;
  let since = performance.now();
  while (rest.length > 1) {
    const next: Uint8Array[] = [];
    for (const some of few(rest)) {
      if (performance.now() - since > TURN_MS) {
        await new Promise((go) => setImmediate(go));
        since = performance.now();
      }
      next.push(Y.mergeUpdates(some));
    }
    rest = next;
  }
  return Y.mergeUpdates([first, rest[0]]);
}
