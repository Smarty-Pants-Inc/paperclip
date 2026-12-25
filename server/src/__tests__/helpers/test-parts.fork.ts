import type { it } from "vitest";

// Fork: a test file too long for one CI lane is played in parts. The file itself plays part 1. For each other part a
// small file sets the part's number and then loads the file. Every case is played in exactly one part.
const PART = Symbol.for("paperclip.fork.test-part");
type Test = typeof it.skip;
const shared = globalThis as { [PART]?: number };

export function playPart(part: number): void { shared[PART] = part; }

/** `test`, but of its cases, in the order they are written, only those of this part. */
export function inParts(test: Test, parts: number): Test {
  const part = shared[PART] ?? 1;
  let cases = 0;
  const mine = () => cases++ % parts === part - 1;
  return new Proxy(test, {
    apply: (target, self, args) => mine() ? Reflect.apply(target, self, args) : undefined,
    get: (target, key) => key === "each"
      ? (rows: readonly unknown[]) => target.each(rows.filter(mine) as unknown[])
      : Reflect.get(target, key),
  });
}
