import { createHash, randomUUID } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, rmSync, utimesSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { nativeHarnessBackupExpirationService } from "./native-harness-backup-expiration.js";
import { LOST_BOX_CUSTODY_ENTRY, writeLostBoxCustody } from "./lost-box-custody.js";

// The opt-in evidence retention (off unless PAPERCLIP_NATIVE_HARNESS_BACKUP_EXPIRATION_ENABLED is true) removes OLD continuity archives. A continuity archive that holds a lost-box custody
// directory is the only record of a stopped box's original, so it is never removed. Real files; the evidence duty reads no database rows.
const temporary: string[] = [];
afterEach(() => { for (const dir of temporary.splice(0)) rmSync(dir, { recursive: true, force: true }); });
const DAY = 24 * 60 * 60 * 1000;

function archives() {
  const base = mkdtempSync(join(tmpdir(), "lost-box-retention-"));
  temporary.push(base);
  const scope = createHash("sha256").update("session").digest("hex");
  const root = join(base, scope);
  const old = Date.now() - 30 * DAY;
  const nested = (levels: string[]) => {
    // a quarantined root moved into the archive: the custody entry sits below other directories
    const dir = join(root, "continuity-breaks", `${old}-${randomUUID()}`);
    const inner = join(dir, ...levels);
    mkdirSync(inner, { recursive: true });
    writeFileSync(join(dir, "runner-state.json"), "{}");
    writeLostBoxCustody({ root: inner, ownerRunId: randomUUID(), files: [{ name: "runner-state.json", bytes: Buffer.from("{}") }] });
    utimesSync(dir, new Date(old), new Date(old));
    return dir;
  };
  const archive = (withCustody: boolean) => {
    const dir = join(root, "continuity-breaks", `${old}-${randomUUID()}`);
    mkdirSync(dir, { recursive: true });
    writeFileSync(join(dir, "runner-state.json"), "{}");
    if (withCustody) {
      // the custody entry as a continuity break moves it aside: the whole entry, written by the custody writer
      writeLostBoxCustody({ root: dir, ownerRunId: randomUUID(), files: [{ name: "runner-state.json", bytes: Buffer.from("{}") }] });
    }
    utimesSync(dir, new Date(old), new Date(old));
    return dir;
  };
  return { base, plain: archive(false), kept: archive(true), nested };
}

describe("the opt-in evidence retention never removes a continuity archive that holds a lost-box custody entry", () => {
  it("removes an old plain archive and keeps the one with custody, saying why", async () => {
    const world = archives();
    const service = nativeHarnessBackupExpirationService({} as never, { duty: "evidence", stateBase: world.base, evidenceRetentionDays: 1, dryRun: false });
    const result = await service.tick({});
    expect(existsSync(world.plain), "an old plain archive is retired as before").toBe(false);
    expect(existsSync(world.kept), "the archive with the custody entry stays").toBe(true);
    expect(readdirSync(world.kept)).toContain(LOST_BOX_CUSTODY_ENTRY);
    expect(result.skipped.lost_box_custody).toBe(1);
    expect(result.evidenceRemoved).toBe(1);
  });
  it("counts it as no candidate in a dry run", async () => {
    const world = archives();
    const service = nativeHarnessBackupExpirationService({} as never, { duty: "evidence", stateBase: world.base, evidenceRetentionDays: 1, dryRun: true });
    const result = await service.tick({});
    expect(result.evidenceCandidates).toBe(1);
    expect(result.skipped.lost_box_custody).toBe(1);
    expect(existsSync(world.plain) && existsSync(world.kept)).toBe(true);
  });
  it("keeps an archive whose custody entry is NESTED (a quarantined root moved into a continuity archive), at any depth within the bound", async () => {
    const world = archives();
    const one = world.nested(["quarantined-root"]);
    const deep = world.nested(["a", "b", "c", "quarantined-root"]);
    const service = nativeHarnessBackupExpirationService({} as never, { duty: "evidence", stateBase: world.base, evidenceRetentionDays: 1, dryRun: false });
    const result = await service.tick({});
    expect(existsSync(one) && existsSync(deep) && existsSync(world.kept), "every archive that holds a custody entry stays").toBe(true);
    expect(existsSync(world.plain)).toBe(false);
    expect(result.skipped.lost_box_custody).toBe(3);
  });
  it("keeps an archive it cannot finish looking through (a tree wider than the bound is treated as holding custody)", async () => {
    const world = archives();
    const wide = join(world.plain, "wide");
    mkdirSync(wide);
    for (let index = 0; index < 10_005; index++) mkdirSync(join(wide, `d${index}`));
    const service = nativeHarnessBackupExpirationService({} as never, { duty: "evidence", stateBase: world.base, evidenceRetentionDays: 1, dryRun: false });
    const result = await service.tick({});
    expect(existsSync(world.plain)).toBe(true);
    expect(result.skipped.lost_box_custody).toBeGreaterThanOrEqual(1);
  });
});
