// Fork: what a copy of a conversation is beside its save. Real files; the shapes are Pi's own.
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { besideTheSave } from "./runner-authority-collision.fork.js";

const line = (entry: object) => `${JSON.stringify(entry)}\n`;
const HEAD = line({ type: "session", version: 3, id: "a" }), ONE = line({ type: "message", id: "1", message: "March" }), TWO = line({ type: "message", id: "2", message: "April" }),
  THREE = line({ type: "message", id: "3", message: "May" });

describe("a copy of a saved conversation", () => {
  let root: string;
  beforeEach(async () => { root = await mkdtemp(join(tmpdir(), "pc-saved-entries-")); });
  afterEach(async () => { await rm(root, { recursive: true, force: true }); });
  async function copy(name: string, text: string | null) {
    const at = join(root, name);
    await mkdir(join(at, "runner", "pi-sessions", "x"), { recursive: true });
    await writeFile(join(at, "manifest.json"), JSON.stringify({ normalizedSessionId: "session" }));
    if (text !== null) await writeFile(join(at, "runner", "pi-sessions", "x", "session.jsonl"), text);
    return at;
  }
  const beside = async (saved: string | null, seen: string | null, session = "session") => besideTheSave(await copy("saved", saved), await copy("copy", seen), session);

  it.each([
    ["the same", HEAD + ONE + TWO, null],
    ["one entry more", HEAD + ONE + TWO + THREE, null],
    ["one entry less", HEAD + ONE, "older"],
    ["one entry less and another one more", HEAD + ONE + THREE, "parted"],
    ["its last entry cut short", (HEAD + ONE + TWO).slice(0, -5), "older"],
    ["no file", null, "older"],
    ["an empty file", "", "older"],
    ["only zeros", "\0".repeat(400), "older"],
    ["written anew by a newer Pi", line({ type: "session", version: 4, id: "a" }) + line({ type: "message", id: "1", v: 4 }) + line({ type: "message", id: "2", v: 4 }), null],
    ["written anew, and one entry less", line({ type: "session", version: 4, id: "a" }) + line({ type: "message", id: "2", v: 4 }), "older"],
    ["another conversation", line({ type: "session", version: 3, id: "b" }) + ONE, null],
  ] as const)("%s", async (_what, seen, expected) => {
    expect(await beside(HEAD + ONE + TWO, seen)).toBe(expected);
  });

  it("entries without an id count one by one", async () => {
    const said = line({ type: "message", message: "Checked." });
    expect(await beside(HEAD + said + said, HEAD + said)).toBe("older");
    expect(await beside(HEAD + said + said, HEAD + said + said + ONE)).toBeNull();
  });

  it("without a saved conversation of this session there is nothing to compare", async () => {
    expect(await beside(null, HEAD)).toBeNull();
    expect(await beside(HEAD + ONE, HEAD, "another session")).toBeNull();
  });
});
