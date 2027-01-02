// How the flows with a server of their own (tests/e2e/native-configs.json) are dealt out to machines.
// scripts/native-e2e.mjs deals out the whole list with it, scripts/ci/edited-flows.mjs the ones a change touches.

/** What is dealt out: a config, or each piece of one that has more than one number in "seconds". */
export const piecesOf = (configs) => configs.flatMap((entry) => (Array.isArray(entry.seconds)
  ? entry.seconds.map((seconds, i) => ({ ...entry, seconds, piece: `${i + 1}/${entry.seconds.length}` }))
  : [entry]));

export const labelOf = ({ config, piece }) => (piece ? `${config} ${piece}` : config);

/** The longest one first, each to the part that has the least so far. Every caller gets the same answer. */
export function deal(entries, parts) {
  const shares = Array.from({ length: parts }, () => ({ seconds: 0, entries: [] }));
  for (const entry of [...entries].sort((a, b) => (b.seconds ?? 60) - (a.seconds ?? 60))) {
    const share = shares.reduce((least, next) => (next.seconds < least.seconds ? next : least));
    share.seconds += entry.seconds ?? 60;
    share.entries.push(entry);
  }
  return shares;
}
