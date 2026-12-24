// Fork: a row's receipt of the last time that its save was really fetched and opened. The cleanup of replaced saves needs that
// proof about the newer save before it deletes an older one, and one is enough for as long as the store shows the same object:
// not one for each old save, for each quarter of an hour or for each server. A restore into a sandbox is such a proof too.
// It ends after a time, because a store can lose what it still names: then the save is fetched and opened again.
import { and, eq, sql } from "drizzle-orm";
import { executionWorkspaceSnapshots as snapshots, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import type { GetObjectResult, HeadObjectResult, ObjectPlace, StorageService } from "../storage/types.js";

const FULL_READ = "fullRead", DAY_MS = 24 * 3_600_000;
/** How long one read is enough. Amazon states how it keeps an object and checks it by itself; of any other store less is known. */
const enoughFor = ({ provider }: ObjectPlace) => (provider === "amazon" ? 30 : 7) * DAY_MS;
type Save = Pick<typeof snapshots.$inferSelect, "id" | "companyId" | "objectKey" | "sha256" | "manifestDigest">;
export type FullRead = { /** The object, as `storedObjectName` names it. */ object: string; /** Its files came back as well. */ restores: boolean };

/** Names one stored object: its version, tag, time and size. A stored object never changes under one such name. */
export const storedObjectName = (object: Pick<HeadObjectResult | GetObjectResult, "versionId" | "etag" | "lastModified" | "contentLength">) =>
  JSON.stringify([object.versionId ?? null, object.etag ?? null, object.lastModified?.getTime() ?? null, object.contentLength]);

/** Where the row's object lies in the store that this server asks now. */
function placeOf(storage: StorageService, { objectKey }: Save): ObjectPlace | null {
  return objectKey ? storage.placeOf?.(objectKey) ?? { provider: storage.provider, bucket: null, key: objectKey } : null;
}

/** The receipt, if it is about the bytes, the list and the place that the row has now, and is not too old. */
export function fullReadOf(storage: StorageService, save: Save & Pick<typeof snapshots.$inferSelect, "metadata">, now: Date): FullRead | undefined {
  const read = save.metadata?.[FULL_READ] as Partial<FullRead & Save & ObjectPlace & { at: string }> | null | undefined, place = placeOf(storage, save);
  if (!place || !read || typeof read !== "object" || typeof read.object !== "string" || read.sha256 !== save.sha256 || read.manifestDigest !== save.manifestDigest
    || read.provider !== place.provider || read.bucket !== place.bucket || read.key !== place.key) return undefined;
  const age = now.getTime() - Date.parse(String(read.at));
  return age < enoughFor(place) ? { object: read.object, restores: read.restores === true } : undefined;
}

/**
 * Writes the receipt after the read has passed every check. Without one the save is only fetched once more, so this waits for
 * nobody: a row that somebody holds is left out, and an error is a line in the log.
 */
export async function recordFullRead(db: Pick<Db, "update" | "select">, storage: StorageService, save: Save, read: FullRead, now = new Date()): Promise<void> {
  const [version, tag] = JSON.parse(read.object) as unknown[];
  if (!version && !tag) return; // A time and a size alone do not name an object.
  const receipt = { ...read, sha256: save.sha256, manifestDigest: save.manifestDigest, ...placeOf(storage, save), at: now.toISOString() };
  const free = db.select({ id: snapshots.id }).from(snapshots).where(and(eq(snapshots.companyId, save.companyId), eq(snapshots.id, save.id),
    sql`${snapshots.objectKey} is not distinct from ${save.objectKey} and ${snapshots.sha256} is not distinct from ${save.sha256} and ${snapshots.manifestDigest} is not distinct from ${save.manifestDigest}`))
    .for("update", { skipLocked: true });
  try {
    await db.update(snapshots).set({ metadata: sql`coalesce(${snapshots.metadata}, '{}'::jsonb) || ${JSON.stringify({ [FULL_READ]: receipt })}::jsonb` })
      .where(sql`${snapshots.id} in ${free}`);
  } catch (error) {
    logger.warn({ err: error, companyId: save.companyId, snapshotId: save.id }, "the receipt of a fetched workspace save was not written");
  }
}
