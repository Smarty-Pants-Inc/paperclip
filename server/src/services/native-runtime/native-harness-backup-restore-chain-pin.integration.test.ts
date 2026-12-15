// Backup expiration against a real Postgres: a backup that a live marked save names (restored_from_manifest_sha256) is
// the owner the Pi history restore binding follows, so it is not retired while that save depends on it.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { nativeHarnessBackups } from "@paperclipai/db";
import { expect, it } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { retireObsoleteNativeHarnessBackup } from "./native-harness-backup-retention.js";

describeEmbeddedPostgres("native harness backup retention of a restore chain", () => {
  const environment = nativeRestartFixture();

  async function chain() {
    const owner = await environment.seedRun(randomUUID()), failed = await environment.seedRun(randomUUID());
    const { db } = owner, { companyId } = environment.current, scopeDigest = "a".repeat(64);
    const m = (c: string) => `sha256:${c.repeat(64)}`, old = new Date(Date.now() - 30 * 86_400_000);
    const row = (runId: string, issueId: string, manifest: string, status: string, restoredFrom: string | null) => db.insert(nativeHarnessBackups)
      .values({ companyId, issueId, runId, scopeDigest, manifestSha256: manifest, status, reference: {}, createdAt: old, updatedAt: old,
        restoredFromManifestSha256: restoredFrom }).returning().then(rows => rows[0]!);
    const first = await row(owner.runId, owner.issueId, m("1"), "superseded", null);
    const marked = await row(failed.runId, owner.issueId, m("2"), "current", m("1"));
    const retire = (id: string) => db.transaction(tx => retireObsoleteNativeHarnessBackup(tx, { id, companyId, scopeDigest,
      closedBefore: new Date(), dryRun: false }));
    return { db, first, marked, retire, failed, m, row, owner };
  }

  it("keeps the owner while a live marked save names it, and releases it once a later save supersedes the chain", async () => {
    const f = await chain();
    expect(await f.retire(f.first.id)).toBe(false);
    expect((await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, f.first.id)))[0]!.status).toBe("superseded");
    await f.db.update(nativeHarnessBackups).set({ status: "superseded" }).where(eq(nativeHarnessBackups.id, f.marked.id));
    const later = await f.row(f.failed.runId, f.owner.issueId, f.m("3"), "current", null);
    expect(later.status).toBe("current");
    expect(await f.retire(f.marked.id)).toBe(true);
    expect(await f.retire(f.first.id)).toBe(true);
  }, 120_000);
});
