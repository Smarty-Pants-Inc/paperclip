// Fork-only. The object journal's read cache keeps the segments it read, within a byte budget. A small Buffer that Node
// allocates is a view on a shared pool slab, so a cached small segment can keep a whole slab alive: the memory the cache
// holds is then a multiple of the bytes its budget counts. This reads many small segments through the real S3 client
// from a loopback S3 boundary, and measures the memory that dropping the cache gives back.
import v8 from "node:v8";
import vm from "node:vm";
import { afterAll, describe, expect, it, vi } from "vitest";
import { createMaintenanceS3Boundary } from "../__tests__/helpers/maintenance/s3-boundary.js";
import { withMaintenanceProvider } from "../__tests__/helpers/maintenance/server-harness.js";
import { createS3StorageProvider } from "../storage/s3-provider.js";
import { clearObjectJournalReadCache, createObjectByteJournal, objectJournalReadCacheBytes } from "./object-byte-journal.js";

v8.setFlagsFromString("--expose_gc");
const gc = vm.runInNewContext("gc") as () => void;
const settledArrayBuffers = async () => {
  for (let pass = 0; pass < 3; pass += 1) {
    gc();
    await new Promise(resolve => setImmediate(resolve));
  }
  return process.memoryUsage().arrayBuffers;
};

describe("the object journal read cache", () => {
  afterAll(() => {
    clearObjectJournalReadCache();
    vi.unstubAllEnvs();
  });

  it("holds no more memory than the bytes its budget counts", async () => {
    const s3 = createMaintenanceS3Boundary();
    await withMaintenanceProvider(s3.server, async endpoint => {
      vi.stubEnv("AWS_ACCESS_KEY_ID", "fixture-only");
      vi.stubEnv("AWS_SECRET_ACCESS_KEY", "fixture-only");
      const provider = createS3StorageProvider({ bucket: "maintenance-test", region: "us-east-1", endpoint, forcePathStyle: true });
      const prefix = "company/agent/run-read-cache";
      const writer = createObjectByteJournal({ provider, prefix });
      // Segments of 20 KB: each is under half of Node's buffer pool, so each read allocates it from a pool slab.
      const segment = 20 * 1024, segments = 300;
      let claimed = await writer.claim({ assertAuthority: async () => undefined });
      for (let index = 0; index < segments; index += 1) {
        // Segments are content-addressed: give each its own bytes.
        const bytes = Buffer.alloc(segment, 97 + (index % 26));
        bytes.write(`segment ${index}`);
        claimed = await writer.append(claimed, bytes);
      }
      const reader = createObjectByteJournal({ provider, prefix });
      const snapshot = (await reader.head())!;

      clearObjectJournalReadCache();
      const empty = await settledArrayBuffers();
      for (let index = 0; index < segments; index += 1) {
        const bytes = await reader.readRange(snapshot.head, index * segment, segment);
        expect(bytes.length).toBe(segment);
      }
      const counted = objectJournalReadCacheBytes();
      expect(counted).toBeGreaterThan(segments * segment);
      const filled = await settledArrayBuffers();
      clearObjectJournalReadCache();
      const released = filled - await settledArrayBuffers();
      // Dropping the cache gives back what it held. That must be within the counted bytes (plus a small margin for
      // memory the measurement itself moves), not a multiple of them.
      expect(released, `released ${released} of ${filled - empty} held; counted ${counted}`)
        .toBeLessThanOrEqual(counted * 1.1 + 1024 * 1024);
    });
    expect(s3.snapshot().errors).toEqual([]);
  }, 120_000);
});
