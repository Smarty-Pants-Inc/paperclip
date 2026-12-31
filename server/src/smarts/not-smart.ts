import { and, eq, isNull } from "drizzle-orm";
import { smartDocuments, smartVersions, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { conflict } from "../errors.js";
import { smartsAreOn } from "./switch.js";

const TITLE_MAX = 200;
/** A finished version's title, as a document of a task has it. */
export const titleOf = (version: { title: string }) => version.title.slice(0, TITLE_MAX) || null;

type Text = { title?: string | null; body: string; createdByUserId?: string | null; createdByAgentId?: string | null };

/**
 * A text saved beside a Smart's draft would drift apart from it, and one of the
 * two would be lost later. So nobody saves one while people can write in the
 * draft. The only way past this is a finished version that the documents'
 * process has made (`finished`: its id in smart_versions), for exactly its
 * document, title, text and author, and only until it is saved. Whoever calls
 * this can't talk past it.
 *
 * With the switch off nobody writes in a draft, and every document is written
 * as it always was. Such a text comes onto the page when the document is next
 * used as a Smart (service/agent.ts, catchUp).
 */
export async function assertNotSmart(db: Db, documentId: string, finished?: { versionId: string; text: Text }) {
  const [row] = await db.select({ id: smartDocuments.documentId }).from(smartDocuments).where(eq(smartDocuments.documentId, documentId)).limit(1);
  if (!row || (finished && await isFinished(db, documentId, finished.versionId, finished.text))) return;
  if (!finished && !(await smartsAreOn(db))) return;
  throw conflict("This document is a Smart. Open it to change it.", { code: "document-is-smart", documentId });
}

/** Whether this document is one that is written in live just now. Then a whole text goes onto its page (agent-writes.ts). */
export async function isLiveSmart(db: Db, documentId: string): Promise<boolean> {
  const [row] = await db.select({ id: smartDocuments.documentId }).from(smartDocuments).where(eq(smartDocuments.documentId, documentId)).limit(1);
  return row !== undefined && await smartsAreOn(db);
}

async function isFinished(db: Pick<Db, "select">, documentId: string, versionId: string, text: Text) {
  if (!isUuidLike(versionId)) return false;
  const [version] = await db.select({ title: smartVersions.title, body: smartVersions.body, byUserId: smartVersions.byUserId, byAgentId: smartVersions.byAgentId })
    .from(smartVersions).where(and(eq(smartVersions.id, versionId), eq(smartVersions.documentId, documentId), isNull(smartVersions.revisionId)));
  return version !== undefined && version.body === text.body && titleOf(version) === (text.title ?? null)
    && version.byUserId === (text.createdByUserId ?? null) && version.byAgentId === (text.createdByAgentId ?? null);
}
