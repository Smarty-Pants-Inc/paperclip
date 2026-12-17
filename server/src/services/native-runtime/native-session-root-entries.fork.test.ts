import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { isKnownNativeSessionRootEntry } from "./native-session-root-entries.js";
import { LOST_BOX_CUSTODY_ENTRY } from "./lost-box-custody.js";

// The upstream contract test (native-session-root-entries.test.ts) lists the writers it scans; it stays as upstream has it. This is the fork's cover for the writer upstream does
// not know: the lost-box custody module puts one top-level entry in a native session's state root, and that entry must be classified so retirement and a continuity break see it.
describe("the lost-box custody entry in the native session root", () => {
  it("is the only top-level entry the custody module writes, and it is classified", () => {
    const text = readFileSync(new URL("./lost-box-custody.ts", import.meta.url), "utf8");
    const written = new Set<string>();
    for (const [, argument] of text.matchAll(/\bresolve\((?:input\.)?root,\s*([^,)]+)/g)) written.add(argument!.trim());
    expect([...written]).toEqual(["LOST_BOX_CUSTODY_ENTRY"]);
    expect(isKnownNativeSessionRootEntry(LOST_BOX_CUSTODY_ENTRY)).toBe(true);
  });
});
