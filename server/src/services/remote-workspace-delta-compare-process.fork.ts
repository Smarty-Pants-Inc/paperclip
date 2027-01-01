// Fork: the process that compares one pair (remote-workspace-delta-compare.fork.ts starts it). It only reads, in the database and in the store, and sends one answer.
import { readFileSync, rmSync } from "node:fs";
import { statfs } from "node:fs/promises";
import os from "node:os";
import { and, eq } from "drizzle-orm";
import { createDb, executionWorkspaceSnapshots as snapshots } from "@paperclipai/db";
import { loadConfig } from "../config.js";
import { getStorageService } from "../storage/index.js";
import type { Comparison, Pair } from "./remote-workspace-delta-compare.fork.js";
import { baseReference, besideReference, compareBesideDelta, wholeReference, type WorkspaceSnapshotRef } from "./remote-workspace-snapshot-storage.js";

const [given, scratch] = process.argv.slice(2) as [string, string], pair = JSON.parse(given) as Pair, began = performance.now();
// The server has ended, or no longer waits: so does this, and it leaves nothing on the disk.
process.once("disconnect", () => { rmSync(scratch, { recursive: true, force: true }); process.exit(1); });
try { os.setPriority(10); } catch { /* It only makes way for the server a little better. */ }

async function compare(): Promise<Comparison> {
  const db = createDb(loadConfig().databaseUrl!), storage = getStorageService();
  const read = async (id: string) => (await db.select().from(snapshots).where(and(eq(snapshots.companyId, pair.companyId), eq(snapshots.executionWorkspaceId, pair.workspaceId), eq(snapshots.id, id))))[0];
  const row = await read(pair.saveId), beside = row && besideReference(row);
  if (!beside || beside.id !== pair.besideId || !row.objectKey) return { result: "not_compared", reason: "delta_gone" };
  const whole = wholeReference(row), named = (row.metadata!.beside as { base: { snapshotId: string; manifestDigest: string } }).base;
  // The two sums that were made in the sandbox, over the whole folder. They stand on the row, so it counts also when a part is gone.
  if (beside.manifestDigest !== whole.manifestDigest) return { result: "different", reason: "sum" };
  const base = baseReference(await read(named.snapshotId));
  if (!base) return { result: "not_compared", reason: "base_gone" };
  const bytes = { whole: whole.byteSize, delta: beside.byteSize, base: base.byteSize };
  const gone = async (): Promise<Comparison | null> => {
    for (const [name, { companyId, objectKey }] of Object.entries({ base, delta: beside, whole } satisfies Record<string, WorkspaceSnapshotRef>)) {
      if (!(await storage.headObject(companyId, objectKey)).exists) return { result: "not_compared", reason: `${name}_gone`, bytes };
    }
    return null;
  };
  const missing = await gone();
  if (missing) return missing;
  if (base.manifestDigest !== named.manifestDigest) return { result: "different", reason: "sum", bytes };
  const disk = await statfs(scratch), room = disk.bavail * disk.bsize - Math.max(2 ** 28, disk.blocks * disk.bsize / 20);
  if (bytes.whole + bytes.delta + bytes.base + Math.max(bytes.whole, bytes.base) > room) return { result: "not_compared", reason: "no_room", bytes };
  try {
    const { entries } = await compareBesideDelta({ storage, whole, beside, base, scratch });
    return { result: "equal", entries, bytes };
  } catch (error) {
    const { message = "", cause } = (error ?? {}) as { message?: string; cause?: { status?: unknown } }, name = /^remote_workspace_snapshot_(base|delta|whole|git)_invalid$/.exec(message)?.[1];
    if (message.endsWith("no_room_to_expand")) return { result: "not_compared", reason: "no_room", bytes };
    // A name of ours is a finding about parts that were here. It stays, whatever the store loses afterwards.
    if (name && cause?.status !== 404) return { result: "different", reason: name, bytes };
    // What was deleted before it was read says nothing about the other one, and neither does an outage.
    return await gone() ?? { result: "not_compared", reason: name ? `${name}_gone` : "failed", bytes };
  }
}

/** What this process, its threads and the Git processes that have ended in it have written. Nothing where the system doesn't count that. */
const written = () => { try { return { written: Number(/^wchar: (\d+)$/mu.exec(readFileSync("/proc/self/io", "utf8"))![1]) }; } catch { return {}; } };
const answer = await compare().catch((): Comparison => ({ result: "not_compared", reason: "failed" }));
process.send!({ ...answer, ...written(), seconds: Math.round((performance.now() - began) / 100) / 10 }, () => process.exit(0));
