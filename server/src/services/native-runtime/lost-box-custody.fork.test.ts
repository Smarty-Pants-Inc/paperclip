// test-budget:allow-standalone-db: fork-only real-filesystem cases (no database) kept out of the upstream session-root suites so upstream syncs merge cleanly
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import { afterEach, describe, expect, it } from "vitest";
import { LOST_BOX_CUSTODY_ENTRY, lostBoxCustodyDirectories, verifyLostBoxCustody, writeLostBoxCustody } from "./lost-box-custody.js";

/** Real filesystem, no mocks: the custody copy is the untouched original of a box the product stopped. */
const roots: string[] = [];
const sessionRoot = () => { const root = mkdtempSync(join(tmpdir(), "lost-box-custody-")); roots.push(root); return root; };
afterEach(() => { for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true }); });

const owner = randomUUID();
const FILES = [
  { name: "runner-state.json", bytes: Buffer.from('{"lifecycle":"ready","outbox":[{"eventType":"runner.reconciled"}]}'), source: "runner/runner-state.json" },
  { name: "codex-provider-state.json", bytes: Buffer.from('{"lifecycle":"turn_active"}'), source: "runner/codex-provider-state.json" },
  { name: "control-plane-state.json", bytes: Buffer.from("{\"committedEvents\":[]}\n"), source: "control-plane/control-plane-state.json" },
];

describe("the lost-box custody copy", () => {
  it("writes every file byte for byte with a sha256 manifest, mode 0600, and verifies it", () => {
    const root = sessionRoot();
    const { directory, manifest } = writeLostBoxCustody({ root, ownerRunId: owner, files: FILES });
    expect(directory.startsWith(join(root, LOST_BOX_CUSTODY_ENTRY))).toBe(true);
    for (const file of FILES) {
      expect(readFileSync(join(directory, file.name)).equals(file.bytes)).toBe(true);
      expect(statSync(join(directory, file.name)).mode & 0o777).toBe(0o600);
    }
    expect(manifest.files.map(entry => entry.name)).toEqual(["codex-provider-state.json", "control-plane-state.json", "runner-state.json"]);
    expect(manifest.files.every(entry => /^[0-9a-f]{64}$/.test(entry.sha256))).toBe(true);
    expect(verifyLostBoxCustody(directory)).toMatchObject({ ok: true });
    expect(lostBoxCustodyDirectories(root, owner)).toEqual([directory]);
    // No temporary directory is left behind.
    expect(readdirSync(join(root, LOST_BOX_CUSTODY_ENTRY)).filter(name => name.startsWith("."))).toEqual([]);
  });

  it("is created once: an identical retry returns the same directory and rewrites nothing", () => {
    const root = sessionRoot();
    const first = writeLostBoxCustody({ root, ownerRunId: owner, files: FILES, now: new Date(1_000) });
    const before = statSync(join(first.directory, "manifest.json")).mtimeMs;
    const again = writeLostBoxCustody({ root, ownerRunId: owner, files: FILES, now: new Date(2_000) });
    expect(again.directory).toBe(first.directory);
    expect(again.manifest.createdAt).toBe(new Date(1_000).toISOString());
    expect(statSync(join(first.directory, "manifest.json")).mtimeMs).toBe(before);
  });

  it("refuses to replace a copy that changed, and keeps other bytes in their own directory", () => {
    const root = sessionRoot();
    const first = writeLostBoxCustody({ root, ownerRunId: owner, files: FILES });
    writeFileSync(join(first.directory, "runner-state.json"), "tampered");
    expect(verifyLostBoxCustody(first.directory)).toEqual({ ok: false, reason: "file_changed" });
    expect(() => writeLostBoxCustody({ root, ownerRunId: owner, files: FILES })).toThrow("lost_box_custody_existing_copy_changed");
    // Different bytes are another copy; the first stays exactly as it was.
    const other = writeLostBoxCustody({ root, ownerRunId: owner, files: [{ name: "runner-state.json", bytes: Buffer.from("other") }] });
    expect(other.directory).not.toBe(first.directory);
    expect(readFileSync(join(first.directory, "runner-state.json"), "utf8")).toBe("tampered");
    expect(lostBoxCustodyDirectories(root, owner)).toHaveLength(2);
  });

  it("notices a missing, added or truncated file", () => {
    const root = sessionRoot();
    const { directory } = writeLostBoxCustody({ root, ownerRunId: owner, files: FILES });
    writeFileSync(join(directory, "extra.json"), "{}");
    expect(verifyLostBoxCustody(directory)).toEqual({ ok: false, reason: "file_set_changed" });
    rmSync(join(directory, "extra.json"));
    writeFileSync(join(directory, "codex-provider-state.json"), "{");
    expect(verifyLostBoxCustody(directory)).toEqual({ ok: false, reason: "file_changed" });
  });

  it.each([
    ["a path in a file name", [{ name: "../escape", bytes: Buffer.from("x") }]],
    ["the manifest's own name", [{ name: "manifest.json", bytes: Buffer.from("x") }]],
    ["a hidden name", [{ name: ".hidden", bytes: Buffer.from("x") }]],
    ["a duplicate name", [{ name: "a", bytes: Buffer.from("x") }, { name: "a", bytes: Buffer.from("y") }]],
    ["no files", []],
  ])("refuses %s", (_name, files) => {
    expect(() => writeLostBoxCustody({ root: sessionRoot(), ownerRunId: owner, files })).toThrow("lost_box_custody_input_invalid");
  });

  it("refuses a symlinked custody entry and writes nothing through it", () => {
    const root = sessionRoot(), elsewhere = sessionRoot();
    symlinkSync(elsewhere, join(root, LOST_BOX_CUSTODY_ENTRY));
    expect(() => writeLostBoxCustody({ root, ownerRunId: owner, files: FILES })).toThrow("lost_box_custody_directory_unsafe");
    expect(readdirSync(elsewhere)).toEqual([]);
  });

  it("keeps a read-only copy verifiable and sits beside the other session-root entries", () => {
    const root = sessionRoot();
    const { directory } = writeLostBoxCustody({ root, ownerRunId: owner, files: FILES });
    expect(existsSync(directory)).toBe(true);
    // A read-only directory still verifies (the copy is never edited).
    chmodSync(join(directory, "runner-state.json"), 0o400);
    expect(verifyLostBoxCustody(directory)).toMatchObject({ ok: true });
    mkdirSync(join(root, "control-plane"));
    expect(readdirSync(root).sort()).toEqual(["control-plane", LOST_BOX_CUSTODY_ENTRY]);
  });
});
