import { eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { toolCatalogEntries } from "@paperclipai/db";
import { toolAccessService } from "../../tool-access.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "../../../__tests__/helpers/route-test-harness.js";

// Only the worker's external vault probe is simulated. Let unrelated workers run normally.
vi.mock("node:worker_threads", async importOriginal => {
  const threads = await importOriginal<typeof import("node:worker_threads")>();
  const { EventEmitter } = await import("node:events");
  const { PassThrough } = await import("node:stream");
  class ProbeWorker extends EventEmitter {
    stdout: import("node:stream").Readable = new PassThrough();
    stderr: import("node:stream").Readable = new PassThrough();

    constructor(source: string | URL, options?: import("node:worker_threads").WorkerOptions) {
      super();
      const tool = options?.workerData?.tool;
      if (typeof tool !== "string" || !tool.startsWith("onepassword_")) return new threads.Worker(source, options);
      if (tool !== "onepassword_list_vaults") throw new Error("Unexpected catalog probe");
      queueMicrotask(() => this.emit("message", { result: [{ id: "a".repeat(26), title: "Test vault" }] }));
    }

    async terminate() { return 0; }
  }
  return { ...threads, Worker: ProbeWorker };
});

// Each action's descriptor hash at the base (before the bare-value result). A new hash quarantines the saved catalog entry for re-review on every
// active connection (the publication step), so a result-shape change must not touch any action's name, description, schema, annotations or risk.
const BASE_DESCRIPTOR_HASHES: Record<string, string> = {
  "onepassword_list_vaults": "a8f634dbb05156aa2bf85d8ab94289137fcc37343e1a173f0043cdb046cdbfec",
  "onepassword_list_items": "f1b7f17d103bcdb7fac0b95b944c56e0c1ec36c4133ba3246d8b65e342bf79ee",
  "onepassword_get_item": "6067b7e3434a1db6c99548c379df13d9774ead2bc10a0665d0e6a47f0e4f2796",
  "onepassword_resolve_secret": "71615726d1978531b3e5320b288728b9c53c837db3eca4d3f09db99f0f6d40a2",
  "onepassword_create_item": "0b8209a3c2a28e2ff7dd25e157285ea98813289839f175eee525355ea93d45bd",
  "onepassword_update_item": "c945dad6076278899aa4bac4bef03eecd7e6e38e01f71f763a085ba9335af09a",
  "onepassword_archive_item": "890de70010017d619ce5a65088ee77cb8dd28c729062893c820d69b1b090479d",
  "onepassword_delete_item": "71cd627786a7ff23ec410f5962db561b42115b8d6d87e18944661d05bbe2d70c"
};

// test-budget:allow-standalone-db: isolate the worker boundary from other connector suites.
describeEmbeddedPostgres("1Password action descriptors (fork)", () => {
  const ctx = useEmbeddedPostgres("onepassword-publication-");

  it("keeps every action's descriptor hash unchanged versus the base", async () => {
    const { companyId, userId } = await seedCompanyWithBoardAccess(ctx.db, "Catalog publication");
    const service = toolAccessService(ctx.db, { deploymentMode: "authenticated" });
    const account = Buffer.from(JSON.stringify({ signInAddress: "my.1password.com" })).toString("base64url");
    const connection = await service.connectGalleryApp(companyId, {
      galleryKey: "1password", connectionMethodKey: "service-account",
      credentialValues: { "credentials.authorization": `ops_${account}` },
    }, { actorType: "user", actorId: userId });
    const rows = await ctx.db.select({ name: toolCatalogEntries.toolName, hash: toolCatalogEntries.versionHash })
      .from(toolCatalogEntries).where(eq(toolCatalogEntries.connectionId, connection.connectionId));
    expect(rows).toHaveLength(Object.keys(BASE_DESCRIPTOR_HASHES).length);
    expect(Object.fromEntries(rows.map(({ name, hash }) => [name, hash]))).toEqual(BASE_DESCRIPTOR_HASHES);
  });
});
