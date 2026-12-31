// The one way to make a new Smart: one of Paperclip's documents, empty, with a live draft behind it.
import { and, eq } from "drizzle-orm";
import { issueDocuments, smartDocuments, smartFiles, type Db } from "@paperclipai/db";
import { isArtifactReviewDocumentKey, isSystemIssueDocumentKey } from "@paperclipai/shared";
import { HttpError } from "../errors.js";
import { documentService } from "../services/documents.js";

/** Paperclip gives these keys a meaning of its own; a new Smart never takes one. */
const isPaperclipsOwnKey = (key: string) => key === "plan" || isSystemIssueDocumentKey(key) || isArtifactReviewDocumentKey(key);

/** The key a title makes, without looking at what is taken. */
function keyFromTitle(title: string): string {
  const slug = title.normalize("NFKD").replace(/[\u0300-\u036f]/g, "").toLowerCase().replace(/[^a-z0-9]+/g, "-").slice(0, 56).replace(/^-+|-+$/g, "");
  return slug || "document";
}

function freeKey(wish: string, taken: ReadonlySet<string>): string {
  const free = (key: string) => !taken.has(key) && !isPaperclipsOwnKey(key);
  if (free(wish)) return wish;
  for (let n = 2; ; n += 1) if (free(`${wish}-${n}`)) return `${wish}-${n}`;
}

/**
 * Makes the document and its draft, or neither. Whoever calls this has asked whether the person may write on the task.
 * The key comes from the title unless one is given; the title stays as typed.
 */
export async function makeSmart(db: Db, input: { issueId: string; companyId: string; title: string; userId: string | null; key?: string; picturesFrom?: string }) {
  for (let attempt = 1; ; attempt++) {
    const taken = await db.select({ key: issueDocuments.key }).from(issueDocuments).where(and(eq(issueDocuments.companyId, input.companyId), eq(issueDocuments.issueId, input.issueId)));
    const key = freeKey(input.key ?? keyFromTitle(input.title), new Set(taken.map((row) => row.key)));
    try {
      return await db.transaction(async (tx) => {
        const made = await documentService(tx as unknown as Db).upsertIssueDocument({
          issueId: input.issueId, key, title: input.title || null, format: "markdown", body: "", createdByUserId: input.userId,
        });
        await tx.insert(smartDocuments).values({ documentId: made.document.id, companyId: input.companyId, createdByUserId: input.userId });
        // Only of a Smart on the same task: its pictures are this task's attachments, and whoever may open the new one may open those.
        const pictures = !input.picturesFrom ? [] : await tx.select({ key: smartFiles.key, attachmentId: smartFiles.attachmentId }).from(smartFiles)
          .innerJoin(issueDocuments, and(eq(issueDocuments.documentId, smartFiles.documentId), eq(issueDocuments.issueId, input.issueId)))
          .where(eq(smartFiles.documentId, input.picturesFrom));
        if (pictures.length) await tx.insert(smartFiles).values(pictures.map((p) => ({ ...p, documentId: made.document.id, createdByUserId: input.userId })));
        return made;
      });
    } catch (err) {
      // Somebody else took the key at the same moment: then the next one.
      if (attempt === 5 || !(err instanceof HttpError && err.status === 409)) throw err;
    }
  }
}
