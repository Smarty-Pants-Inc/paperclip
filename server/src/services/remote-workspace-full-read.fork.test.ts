import { expect, it, vi } from "vitest";
import { createS3StorageProvider } from "../storage/s3-provider.js";
import { createStorageService } from "../storage/service.js";
import type { StorageService } from "../storage/types.js";
import { fullReadOf, recordFullRead } from "./remote-workspace-full-read.fork.js";

const DAY = 24 * 3_600_000, NOW = new Date("2031-03-05T00:00:00Z");
const store = (bucket: string, endpoint?: string, prefix?: string) => createStorageService(createS3StorageProvider({ bucket, region: "us-east-1", endpoint, prefix }));
const save = { id: "00000000-0000-4000-8000-000000000001", companyId: "00000000-0000-4000-8000-000000000002", objectKey: "company/save.pcws", sha256: "sum", manifestDigest: "list" };

/** The receipt as it is written to the row after a read of this save in this store. */
async function receipt(storage: StorageService) {
  let written: unknown;
  const chain = { from: () => chain, where: () => chain, for: () => chain };
  const set = vi.fn((values: { metadata: { queryChunks: unknown[] } }) => { written = values.metadata.queryChunks.find(chunk => typeof chunk === "string"); return { where: async () => undefined }; });
  await recordFullRead({ select: () => chain, update: () => ({ set }) } as never, storage, save, { object: JSON.stringify(["version", "tag", 1, 2]), restores: false }, NOW);
  return JSON.parse(String(written)) as Record<string, unknown>;
}

it("is enough for thirty days in Amazon's store and for seven in any other", async () => {
  for (const [storage, days] of [[store("saves"), 30], [store("saves", "https://s3.eu-central-1.amazonaws.com"), 30], [store("saves", "https://objects.example.test"), 7],
    [store("saves", "https://amazonaws.com.example.test"), 7]] as const) {
    const metadata = await receipt(storage), asked = (after: number) => fullReadOf(storage, { ...save, metadata }, new Date(NOW.getTime() + after));
    expect(asked(days * DAY - 1)).toEqual({ object: JSON.stringify(["version", "tag", 1, 2]), restores: false });
    expect(asked(days * DAY)).toBeUndefined();
  }
});

it("names provider, bucket and key, and says nothing about the same bytes in another place", async () => {
  const storage = store("saves", "https://objects.example.test", "live"), metadata = await receipt(storage);
  expect(metadata.fullRead).toMatchObject({ provider: "s3 objects.example.test", bucket: "saves", key: "live/company/save.pcws", at: NOW.toISOString() });
  const asked = (other: StorageService, change: object = {}) => fullReadOf(other, { ...save, ...change, metadata }, NOW);
  expect(asked(storage)).toBeDefined();
  expect(asked(store("other", "https://objects.example.test", "live"))).toBeUndefined();
  expect(asked(store("saves", "https://elsewhere.example.test", "live"))).toBeUndefined();
  expect(asked(store("saves", undefined, "live"))).toBeUndefined();
  expect(asked(store("saves", "https://objects.example.test"))).toBeUndefined();
  expect(asked(storage, { objectKey: "company/other.pcws" })).toBeUndefined();
  // A receipt from before this, without a place.
  const { provider: _provider, bucket: _bucket, key: _key, ...old } = metadata.fullRead as Record<string, unknown>;
  expect(fullReadOf(storage, { ...save, metadata: { fullRead: old } }, NOW)).toBeUndefined();
});
