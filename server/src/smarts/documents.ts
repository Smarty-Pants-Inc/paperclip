// What the rest of the server says about Smarts.
import { desc, inArray } from "drizzle-orm";
import { smartUpdates, smartVersions, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { kindOf } from "./service/kind-of.js";

type Doc = { smart?: true; lockedAt: Date | null; latestRevisionId: string | null };

/**
 * `smart` says that a document opens in the editor. With the switch off none does: then it is shown as any other. Nor does a
 * locked one whose newest text was saved outside the editor: that can't come onto its page any more, which would show an older one.
 */
export async function smartsAsSwitched<T extends Doc>(db: Db, docs: T[]): Promise<T[]> {
  if (!docs.some((doc) => doc.smart)) return docs;
  const on = Boolean((await instanceSettingsService(db).getExperimental()).enableSmarts);
  const locked = on ? docs.flatMap((doc) => (doc.smart && doc.lockedAt && doc.latestRevisionId ? [doc.latestRevisionId] : [])) : [];
  const onPage = new Set(locked.length ? (await db.select({ id: smartVersions.revisionId }).from(smartVersions).where(inArray(smartVersions.revisionId, locked))).map((row) => row.id) : []);
  return docs.map((doc) => {
    if (on && !(doc.smart && doc.lockedAt && !onPage.has(doc.latestRevisionId))) return doc;
    const { smart: _smart, ...rest } = doc;
    return rest as T;
  });
}

/**
 * When somebody last typed in any Smart: no name, no title; null if nobody ever did.
 * Left out if it can't be read, so that not knowing is never taken for nobody.
 */
export async function lastTyped(db: Db): Promise<{ smartsLastTypedAt?: string | null }> {
  try {
    const [row] = await db.select({ at: smartUpdates.receivedAt }).from(smartUpdates).orderBy(desc(smartUpdates.seq)).limit(1);
    return { smartsLastTypedAt: row?.at.toISOString() ?? null };
  } catch (err) {
    logger.warn({ why: kindOf(err) }, "could not read when somebody last typed in a Smart");
    return {};
  }
}
