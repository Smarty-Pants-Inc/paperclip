import { createHash } from "node:crypto";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { besideTheSave, savedConversationFiles } from "./runner-authority-collision.fork.js";

describe("conversation files in a Pi save", () => {
  let root: string, sessions: string;
  const contents = '{"type":"session","id":"a"}\n';
  beforeEach(async () => {
    root = await mkdtemp(join(tmpdir(), "pi-save-"));
    sessions = join(root, "runner", "pi-sessions");
    await mkdir(sessions, { recursive: true });
    await writeFile(join(root, "manifest.json"), JSON.stringify({ normalizedSessionId: "a" }));
  });
  afterEach(async () => { await rm(root, { recursive: true, force: true }); });

  async function conversation() {
    const folder = join(sessions, "a");
    await mkdir(folder);
    await writeFile(join(folder, "session.jsonl"), contents);
    return folder;
  }

  it("finds the conversation beside an open turn's file", async () => {
    await conversation();
    await writeFile(join(sessions, "turn-1.json"), "{}");
    expect(await savedConversationFiles(root, "a")).toEqual([{
      path: "pi-sessions/a/session.jsonl", bytes: Buffer.byteLength(contents), sha256: createHash("sha256").update(contents).digest("hex"),
    }]);
  });

  it("finds no conversation when there is only a turn file", async () => {
    await writeFile(join(sessions, "turn-1.json"), "{}");
    expect(await savedConversationFiles(root, "a")).toEqual([]);
  });

  it("does not mistake a folder it cannot search for a missing conversation", async () => {
    const folder = await conversation();
    await chmod(folder, 0);
    try { await expect(savedConversationFiles(root, "a")).rejects.toMatchObject({ code: "EACCES" }); }
    finally { await chmod(folder, 0o700); }
  });

  it("reports an older copy when a file takes the place of the saved conversation's folder", async () => {
    await conversation();
    const copy = join(root, "copy"), copied = join(copy, "runner", "pi-sessions");
    await mkdir(copied, { recursive: true });
    await writeFile(join(copied, "a"), "{}");
    expect(await besideTheSave(root, copy, "a")).toBe("older");
  });
});
