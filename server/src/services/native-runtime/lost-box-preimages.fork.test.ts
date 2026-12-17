import { randomUUID } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { verifyLostBoxCustody } from "./lost-box-custody.js";
import { persistLostBoxPreimages, readBoundedNoFollow, readPersistedLostBoxPreimages } from "./lost-box-preimages.js";
import { symlinkSync } from "node:fs";

// Real files only: the local journal and supervisor checkpoint as they are on disk right now.
const temporary: string[] = [];
afterEach(() => { for (const dir of temporary.splice(0)) rmSync(dir, { recursive: true, force: true }); });
function world() {
  const root = mkdtempSync(join(tmpdir(), "lost-box-preimages-")), local = mkdtempSync(join(tmpdir(), "lost-box-local-"));
  temporary.push(root, local);
  const journal = join(local, "control-plane-state.json"), supervisor = join(local, "supervisor.json");
  writeFileSync(journal, '{"journal":"as the server held it"}');
  writeFileSync(supervisor, '{"supervisor":"as the server held it"}');
  const sources = [
    { name: "preimage-control-plane-state.json", path: journal, maxBytes: 1024, source: "journal" },
    { name: "preimage-supervisor-checkpoint.json", path: supervisor, maxBytes: 1024, source: "supervisor" },
  ];
  return { root, local, journal, supervisor, sources, runId: randomUUID() };
}

describe("the server's local preimages, written down before the first replacement", () => {
  it("persists both files byte for byte through the verified custody writer, private, and reads them back", () => {
    const w = world();
    const written = persistLostBoxPreimages({ root: w.root, runId: w.runId, sources: w.sources });
    expect(written.reused).toBe(false);
    expect(verifyLostBoxCustody(written.directory)).toMatchObject({ ok: true });
    expect(readPersistedLostBoxPreimages(w.root, w.runId)!.map(file => [file.name, Buffer.from(file.bytes).toString("utf8")])).toEqual([
      ["preimage-control-plane-state.json", '{"journal":"as the server held it"}'], ["preimage-supervisor-checkpoint.json", '{"supervisor":"as the server held it"}']]);
  });
  it("finds the FIRST copy after the files were replaced and writes no second one", () => {
    const w = world();
    const first = persistLostBoxPreimages({ root: w.root, runId: w.runId, sources: w.sources });
    writeFileSync(w.journal, '{"journal":"replaced by the warm restore"}');
    const again = persistLostBoxPreimages({ root: w.root, runId: w.runId, sources: w.sources });
    expect(again).toEqual({ directory: first.directory, reused: true });
    expect(readFileSync(join(first.directory, "preimage-control-plane-state.json"), "utf8")).toBe('{"journal":"as the server held it"}');
    expect(readPersistedLostBoxPreimages(w.root, w.runId)!.find(file => file.name === "preimage-control-plane-state.json")!.bytes.toString()).toBe('{"journal":"as the server held it"}');
  });
  it("records a file that did not exist as absent, so a restart does not read it later as the original", () => {
    const w = world();
    rmSync(w.supervisor);
    const written = persistLostBoxPreimages({ root: w.root, runId: w.runId, sources: w.sources });
    expect(JSON.parse(readFileSync(join(written.directory, "preimage-absent.json"), "utf8"))).toEqual({ absent: ["preimage-supervisor-checkpoint.json"] });
    writeFileSync(w.supervisor, '{"supervisor":"appeared later"}');
    expect(persistLostBoxPreimages({ root: w.root, runId: w.runId, sources: w.sources })).toMatchObject({ directory: written.directory, reused: true });
  });
  it("does not suppress a read that fails or a file that is too large", () => {
    const w = world();
    mkdirSync(join(w.local, "a-directory-not-a-file"));
    expect(() => persistLostBoxPreimages({ root: w.root, runId: w.runId, sources: [{ name: "preimage-x.json", path: join(w.local, "a-directory-not-a-file"), maxBytes: 1024, source: "x" }] })).toThrow();
    writeFileSync(w.journal, "x".repeat(2048));
    expect(() => persistLostBoxPreimages({ root: w.root, runId: w.runId, sources: w.sources })).toThrow("lost_box_preimage_too_large");
    expect(readPersistedLostBoxPreimages(w.root, w.runId)).toBeNull();
  });
  it("keeps one run's preimages apart from another's", () => {
    const w = world();
    const other = randomUUID();
    const one = persistLostBoxPreimages({ root: w.root, runId: w.runId, sources: w.sources });
    writeFileSync(w.journal, '{"journal":"another run saw this"}');
    const two = persistLostBoxPreimages({ root: w.root, runId: other, sources: w.sources });
    expect(two.directory).not.toBe(one.directory);
    expect(readPersistedLostBoxPreimages(w.root, other)!.find(file => file.name === "preimage-control-plane-state.json")!.bytes.toString()).toBe('{"journal":"another run saw this"}');
  });
  it("reads a file within its bound without following a link: a symlink, a directory and an oversize file are refused, an absent one is null", () => {
    const w = world();
    expect(readBoundedNoFollow(w.journal, 1024)!.toString()).toBe('{"journal":"as the server held it"}');
    expect(readBoundedNoFollow(join(w.local, "missing"), 1024)).toBeNull();
    symlinkSync(w.journal, join(w.local, "link.json"));
    expect(() => readBoundedNoFollow(join(w.local, "link.json"), 1024)).toThrow("lost_box_preimage_not_a_regular_file");
    mkdirSync(join(w.local, "dir"));
    expect(() => readBoundedNoFollow(join(w.local, "dir"), 1024)).toThrow("lost_box_preimage_not_a_regular_file");
    expect(() => readBoundedNoFollow(w.journal, 4)).toThrow("lost_box_preimage_too_large");
  });
  it("persists nothing for a source that is a link", () => {
    const w = world();
    rmSync(w.journal);
    symlinkSync(w.supervisor, w.journal);
    expect(() => persistLostBoxPreimages({ root: w.root, runId: w.runId, sources: w.sources })).toThrow("lost_box_preimage_not_a_regular_file");
    expect(readPersistedLostBoxPreimages(w.root, w.runId)).toBeNull();
  });
});
