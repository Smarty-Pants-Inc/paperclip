import type { Db } from "@paperclipai/db";
import { advanceStoredTime } from "./advance-stored-time.js";

/**
 * Fork: the helper changes every table in one transaction. Beside the server's own work each of the two can hold a row that the
 * other one wants, and PostgreSQL ends one of them. When that is the helper, nothing has moved yet, and it tries again.
 */
export async function advanceStoredTimeBesideWork(db: Db, ms: number, tries = 5): Promise<void> {
  try { await advanceStoredTime(db, ms); }
  catch (error) {
    if (tries <= 1 || (error as { cause?: { code?: string } }).cause?.code !== "40P01") throw error;
    await advanceStoredTimeBesideWork(db, ms, tries - 1);
  }
}
