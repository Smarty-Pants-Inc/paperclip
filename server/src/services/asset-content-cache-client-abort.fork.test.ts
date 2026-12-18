import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterAll, describe, expect, it } from "vitest";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { readBoundedStreamBuffer } from "./asset-content-cache.js";

// Caught RED: a client that leaves while a thumbnail's source is being opened
// aborted the read's signal during getObject's stat. The stream, opened with
// that signal, then errored after the reader had let go, with no listener, and
// the server process ended (Fix-line CI 50189366310, e2e shard 2/4).
describe("reading a stored asset for a client that leaves", () => {
  const root = mkdtempSync(path.join(tmpdir(), "asset-client-abort-"));
  mkdirSync(path.join(root, "company"), { recursive: true });
  writeFileSync(path.join(root, "company", "image.png"), Buffer.alloc(8 * 1024 * 1024, 1));
  const provider = createLocalDiskStorageProvider(root);
  afterAll(() => rmSync(root, { recursive: true, force: true }));

  it("rejects the read with the abort and keeps the process when the client leaves while the file is opened", async () => {
    const controller = new AbortController();
    const opening = provider.getObject({ objectKey: "company/image.png", signal: controller.signal });
    controller.abort();
    const object = await opening;
    await expect(readBoundedStreamBuffer(object.stream, 64 * 1024 * 1024, controller.signal)).rejects.toThrow(/abort/i);
    // The stream's own abort error is emitted on a later tick; Vitest fails the run if it is unhandled.
    await new Promise(resolve => setTimeout(resolve, 50));
    expect(object.stream.destroyed).toBe(true);
  });

  it("rejects the read with the abort and keeps the process when the client leaves mid-read", async () => {
    const controller = new AbortController();
    const object = await provider.getObject({ objectKey: "company/image.png", signal: controller.signal });
    setImmediate(() => controller.abort());
    await expect(readBoundedStreamBuffer(object.stream, 64 * 1024 * 1024, controller.signal)).rejects.toThrow(/abort/i);
    await new Promise(resolve => setTimeout(resolve, 50));
    expect(object.stream.destroyed).toBe(true);
  });
});
