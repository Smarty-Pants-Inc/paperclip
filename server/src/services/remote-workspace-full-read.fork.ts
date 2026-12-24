// Fork: a row's receipt of the last time that its save was really fetched and opened. The cleanup of replaced saves needs that
// proof about the newer save before it deletes an older one, and one is enough for as long as the store shows the same object:
// not one for each old save, for each quarter of an hour or for each server. A restore into a sandbox is such a proof too.
import { and, eq, sql } from "drizzle-orm";
import { executionWorkspaceSnapshots as snapshots, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import type { GetObjectResult, HeadObjectResult } from "../storage/types.js";

const FULL_READ = "fullRead";
type Save = Pick<typeof snapshots.$inferSelect, "id" | "companyId" | "sha256" | "manifestDigest">;
export type FullRead = { /** The object, as `storedObjectName` names it. */ object: string; /** Its files came back as well. */ restores: boolean };

/** Names one stored object: its version, tag, time and size. A stored object never changes under one such name. */
export const storedObjectName = (object: Pick<HeadObjectResult | GetObjectResult, "versionId" | "etag" | "lastModified" | "contentLength">) =>
  JSON.stringify([object.versionId ?? null, object.etag ?? null, object.lastModified?.getTime() ?? null, object.contentLength]);

/** The receipt, if it is about the bytes and the list that the row has now. */
export function fullReadOf(save: Save & Pick<typeof snapshots.$inferSelect, "metadata">): FullRead | undefined {
  const read = save.metadata?.[FULL_READ] as Partial<FullRead & Save> | null | undefined;
  return read && typeof read === "object" && typeof read.object === "string" && read.sha256 === save.sha256 && read.manifestDigest === save.manifestDigest
    ? { object: read.object, restores: read.restores === true } : undefined;
}

/**
 * Writes the receipt after the read has passed every check. Without one the save is only fetched once more, so this waits for
 * nobody: a row that somebody holds is left out, and an error is a line in the log.
 */
export async function recordFullRead(db: Pick<Db, "update" | "select">, save: Save, read: FullRead): Promise<void> {
  const [version, tag] = JSON.parse(read.object) as unknown[];
  if (!version && !tag) return; // A time and a size alone do not name an object.
  const receipt = { ...read, sha256: save.sha256, manifestDigest: save.manifestDigest, at: new Date().toISOString() };
  const free = db.select({ id: snapshots.id }).from(snapshots).where(and(eq(snapshots.companyId, save.companyId), eq(snapshots.id, save.id),
    sql`${snapshots.sha256} is not distinct from ${save.sha256} and ${snapshots.manifestDigest} is not distinct from ${save.manifestDigest}`))
    .for("update", { skipLocked: true });
  try {
    await db.update(snapshots).set({ metadata: sql`coalesce(${snapshots.metadata}, '{}'::jsonb) || ${JSON.stringify({ [FULL_READ]: receipt })}::jsonb` })
      .where(sql`${snapshots.id} in ${free}`);
  } catch (error) {
    logger.warn({ err: error, companyId: save.companyId, snapshotId: save.id }, "the receipt of a fetched workspace save was not written");
  }
}
