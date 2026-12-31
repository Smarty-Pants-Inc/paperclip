// What the rest of the server says about Smarts.
import { desc } from "drizzle-orm";
import { smartUpdates, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { kindOf } from "./service/kind-of.js";

/** `smart` says that a document opens in the editor. With the switch off none does: then it is shown as any other. */
export async function smartsAsSwitched<T extends { smart?: true }>(db: Db, docs: T[]): Promise<T[]> {
  if (!docs.some((doc) => doc.smart) || (await instanceSettingsService(db).getExperimental()).enableSmarts) return docs;
  return docs.map(({ smart: _smart, ...doc }) => doc as T);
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
