import { createHash, Hash } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterEach, expect, it, vi } from "vitest";
import { hashFile } from "./file-hash.js";

const roots: string[] = [];
afterEach(async () => {
  vi.restoreAllMocks();
  await Promise.all(roots.splice(0).map(root => fs.rm(root, { recursive: true, force: true })));
});

async function fixture(bytes: Buffer): Promise<string> {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "file-hash-"));
  roots.push(root);
  const file = path.join(root, "archive");
  await fs.writeFile(file, bytes);
  return file;
}

// Regression requested by https://github.com/paperclipai/paperclip/issues/21858.
it("hashes 9 MiB in three updates without changing the digest", async () => {
  const bytes = Buffer.alloc(9 * 1024 * 1024, 0xa5);
  const file = await fixture(bytes);
  const expected = createHash("sha256").update(bytes).digest("hex");
  const update = vi.spyOn(Hash.prototype, "update");
  expect(await hashFile(file)).toBe(expected);
  expect(update).toHaveBeenCalledTimes(3);
  expect(update.mock.calls.map(([chunk]) => Buffer.byteLength(chunk)))
    .toEqual([4 * 1024 * 1024, 4 * 1024 * 1024, 1024 * 1024]);
});

it.each([0, 4 * 1024 * 1024])("preserves the digest for %i bytes and a caller-selected algorithm", async size => {
  const bytes = Buffer.alloc(size, 0x5a);
  const file = await fixture(bytes);
  expect(await hashFile(file, "sha512"))
    .toBe(createHash("sha512").update(bytes).digest("hex"));
});

it("propagates read errors unchanged", async () => {
  const file = await fixture(Buffer.alloc(0));
  await fs.unlink(file);
  await expect(hashFile(file)).rejects.toMatchObject({ code: "ENOENT", path: file });
});

it("runs the caller's chunk check before updating the hash", async () => {
  const file = await fixture(Buffer.alloc(9 * 1024 * 1024));
  const refusal = new Error("Workspace snapshot size changed");
  const update = vi.spyOn(Hash.prototype, "update");
  let size = 0;
  await expect(hashFile(file, "sha256", chunk => {
    size += chunk.length;
    if (size > 4 * 1024 * 1024) throw refusal;
  })).rejects.toBe(refusal);
  expect(update).toHaveBeenCalledTimes(1);
});
