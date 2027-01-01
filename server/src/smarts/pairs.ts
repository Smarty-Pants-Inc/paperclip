// Which entries of one list are which of another, in order: first those that are
// the same, then, between two of these, those that are most alike.

/** What a comparison by likeness may cost: that many pairs. Past it, what isn't the same counts as new. */
const MOST = 40_000;

/** Pairs of positions, rising in both lists. `alike`: from 0, not the same thing, to 1. */
export function pairs<T>(a: T[], b: T[], key: (t: T) => string, alike: (x: T, y: T) => number): [number, number][] {
  const x = a.map(key), y = b.map(key);
  const out: [number, number][] = [];
  const between = (a0: number, a1: number, b0: number, b1: number) => {
    if (a0 === a1 || b0 === b1 || (a1 - a0) * (b1 - b0) > MOST) return;
    // The best sum of likenesses, from the end.
    const w = b1 - b0 + 1;
    const best = new Float64Array((a1 - a0 + 1) * w), like = new Float64Array((a1 - a0 + 1) * w);
    for (let i = a1 - a0 - 1; i >= 0; i--)
      for (let j = b1 - b0 - 1; j >= 0; j--) {
        const at = i * w + j;
        const l = (like[at] = alike(a[a0 + i], b[b0 + j]));
        best[at] = Math.max(best[at + w], best[at + 1], l > 0 ? l + best[at + w + 1] : 0);
      }
    // Of one line on each side, the new one is the old one rewritten. Of several, only what has a third in common.
    const least = a1 - a0 === 1 && b1 - b0 === 1 ? 0.01 : 0.3;
    for (let i = 0, j = 0; i < a1 - a0 && j < b1 - b0; ) {
      const at = i * w + j;
      if (like[at] > 0 && best[at] === like[at] + best[at + w + 1]) {
        if (like[at] >= least) out.push([a0 + i, b0 + j]);
        i++;
        j++;
      } else if (best[at] === best[at + w]) i++;
      else j++;
    }
  };
  let done = [0, 0];
  for (const [i, j] of [...same(x, y), [a.length, b.length]] as [number, number][]) {
    between(done[0], i, done[1], j);
    if (i < a.length) out.push([i, j]);
    done = [i + 1, j + 1];
  }
  return out;
}

/** The entries that both have, in the same order: a longest such row, or, in long lists, a long one. */
export function same(x: string[], y: string[]): [number, number][] {
  const out: [number, number][] = [];
  const walk = (a0: number, a1: number, b0: number, b1: number) => {
    while (a0 < a1 && b0 < b1 && x[a0] === y[b0]) out.push([a0++, b0++]);
    const end: [number, number][] = [];
    while (a0 < a1 && b0 < b1 && x[a1 - 1] === y[b1 - 1]) end.push([--a1, --b1]);
    if (a0 < a1 && b0 < b1) {
      const n = a1 - a0, m = b1 - b0;
      if (n * m <= 1_000_000) {
        const w = m + 1, len = new Uint16Array((n + 1) * w);
        for (let i = n - 1; i >= 0; i--) for (let j = m - 1; j >= 0; j--) len[i * w + j] = x[a0 + i] === y[b0 + j] ? len[(i + 1) * w + j + 1] + 1 : Math.max(len[(i + 1) * w + j], len[i * w + j + 1]);
        for (let i = 0, j = 0; i < n && j < m; ) {
          if (x[a0 + i] === y[b0 + j]) out.push([a0 + i++, b0 + j++]);
          else if (len[(i + 1) * w + j] >= len[i * w + j + 1]) i++;
          else j++;
        }
      } else {
        // Those that are there once on each side, in their longest common order; then what lies between them.
        const once = (l: string[], from: number, to: number) => {
          const at = new Map<string, number>();
          for (let i = from; i < to; i++) at.set(l[i], at.has(l[i]) ? -1 : i);
          return at;
        };
        const mine = once(x, a0, a1), theirs = once(y, b0, b1);
        const both = [...mine].flatMap(([k, i]) => (i >= 0 && (theirs.get(k) ?? -1) >= 0 ? [[i, theirs.get(k)!] as [number, number]] : []));
        const anchors = rising(both);
        let from: [number, number] = [a0, b0];
        if (anchors.length) for (const [i, j] of [...anchors, [a1, b1] as [number, number]]) {
          walk(from[0], i, from[1], j);
          if (i < a1) out.push([i, j]);
          from = [i + 1, j + 1];
        }
      }
    }
    out.push(...end.reverse());
  };
  walk(0, x.length, 0, y.length);
  return out;
}

/** A longest part of these pairs, sorted by the first, that rises in the second too. */
function rising(all: [number, number][]): [number, number][] {
  const ends: number[] = [], before = new Int32Array(all.length).fill(-1);
  all.forEach(([, j], k) => {
    let lo = 0, hi = ends.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (all[ends[mid]][1] < j) lo = mid + 1;
      else hi = mid;
    }
    if (lo > 0) before[k] = ends[lo - 1];
    ends[lo] = k;
  });
  const out: [number, number][] = [];
  for (let k = ends.at(-1) ?? -1; k >= 0; k = before[k]) out.push(all[k]);
  return out.reverse();
}
