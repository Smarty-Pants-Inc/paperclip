import { eq } from "drizzle-orm";
import { smartDocuments, type Db } from "@paperclipai/db";
import { conflict } from "../errors.js";

/**
 * Until agents can write in the draft itself, a text saved beside it would drift
 * apart from it, and one of the two would be lost later. So nobody saves one.
 */
export async function assertNotSmart(db: Pick<Db, "select">, documentId: string, byAgent: boolean) {
  const [row] = await db.select({ id: smartDocuments.documentId }).from(smartDocuments).where(eq(smartDocuments.documentId, documentId)).limit(1);
  if (!row) return;
  throw conflict(byAgent
    ? "This document is a Smart. Agents can't change it yet. Save your text under another key."
    : "This document is a Smart. Open it to change it.", { code: "document-is-smart", documentId });
}
