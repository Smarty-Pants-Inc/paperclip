export interface PlainTextSelection {
  start: number;
  end: number;
  direction: "forward" | "backward" | "none";
}

/**
 * Where a caret at `before` in `old` belongs in `next`, the text after a load.
 * `at`: where the owner inserted text into `old`, when it knows. At that point
 * the caret stays with the text it touches: inserted text that begins with a
 * line break was added after the text before it.
 */
export function movedPlainOffset(old: string, next: string, before: number, at?: number): number {
  const added = next.length - old.length;
  if (at !== undefined && added >= 0 && next.startsWith(old.slice(0, at)) && next.endsWith(old.slice(at))) {
    return before < at || (before === at && next[at] === "\n") ? before : before + added;
  }
  // Otherwise the unchanged text before the caret, else the unchanged text after it;
  // where both are unchanged, a caret at the start of a line stays with that line.
  const min = Math.min(old.length, next.length);
  let prefix = 0;
  while (prefix < min && old[prefix] === next[prefix]) prefix++;
  let suffix = 0;
  while (suffix < min && old[old.length - 1 - suffix] === next[next.length - 1 - suffix]) suffix++;
  const fromStart = before <= prefix, fromEnd = old.length - before <= suffix;
  if (fromEnd && (!fromStart || before === 0 || old[before - 1] === "\n")) return next.length - (old.length - before);
  if (fromStart) return before;
  return Math.max(prefix, next.length - suffix);
}
