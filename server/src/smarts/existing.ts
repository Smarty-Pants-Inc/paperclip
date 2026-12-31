// A document that is there already becomes a Smart when somebody opens it who
// may write in it. Its text becomes the page, whoever wrote it stays its
// author, and nothing new is saved: the newest revision is the page's first
// finished version.
import { createHash, randomUUID } from "node:crypto";
import { Worker } from "node:worker_threads";
import { and, eq, sql } from "drizzle-orm";
import * as Y from "yjs";
import { documentAnnotationThreads, documents, issueDocuments, smartDocuments, smartUpdates, smartVersions, type Db } from "@paperclipai/db";
import { isArtifactReviewDocumentKey, isSystemIssueDocumentKey } from "@paperclipai/shared";
import { storedBytes } from "./markdown/size.js";
import type { PageCall } from "./service/page-thread.js";

/** A page of more than this, as it is stored, has too little room to grow in the documents' process. It stays in today's view. */
const LARGEST_BYTES = 2_500_000;
const IMPORT_MS = 10_000, IMPORT_HEAP_MB = 256;
type Page = { root: Uint8Array; page: Uint8Array; same: boolean };

/** On a thread of its own: a long text takes a second, and an oddly built one must not hold up the server. */
function pageOf(call: Extract<PageCall, { op: "import" }>): Promise<Page | null> {
  return new Promise((resolve) => {
    const worker = new Worker(new URL(import.meta.url.endsWith(".ts") ? "./service/page-thread.ts" : "./service/page-thread.js", import.meta.url), {
      execArgv: [], env: {}, resourceLimits: { maxOldGenerationSizeMb: IMPORT_HEAP_MB },
    });
    const end = (page: Page | null) => {
      clearTimeout(patience);
      resolve(page);
      void worker.terminate();
    };
    const patience = setTimeout(() => end(null), IMPORT_MS);
    worker.once("message", ({ value }: { value?: Page }) => end(value ?? null)).once("error", () => end(null)).once("exit", () => end(null));
    worker.postMessage({ id: 1, call });
  });
}

const digest = (update: Uint8Array) => createHash("sha256").update(update).digest();

/**
 * Its id, or null if it stays in today's view: it's locked, it isn't Markdown, it's one that Paperclip writes itself, somebody
 * has an open comment in it, which the editor can't show yet, it's too large, or its page would not give back every letter. Whoever calls this has asked whether the person may write in it.
 */
export async function openAsSmart(db: Db, input: { issueId: string; key: string; userId: string }): Promise<{ id: string; made: boolean } | null> {
  if (isSystemIssueDocumentKey(input.key) || isArtifactReviewDocumentKey(input.key)) return null;
  // Somebody may save a new text while this one is read. Then the page is made from that.
  for (let attempt = 0; attempt < 3; attempt++) {
    const [doc] = await db
      .select({ id: documents.id, companyId: documents.companyId, title: documents.title, format: documents.format, body: documents.latestBody, revisionId: documents.latestRevisionId, lockedAt: documents.lockedAt, sourceTrust: documents.sourceTrust, userId: documents.updatedByUserId, agentId: documents.updatedByAgentId, smart: smartDocuments.documentId })
      .from(issueDocuments).innerJoin(documents, eq(documents.id, issueDocuments.documentId)).leftJoin(smartDocuments, eq(smartDocuments.documentId, documents.id))
      .where(and(eq(issueDocuments.issueId, input.issueId), eq(issueDocuments.key, input.key)));
    if (!doc) return null;
    if (doc.smart) return { id: doc.id, made: false };
    if (doc.lockedAt || doc.format !== "markdown" || !doc.revisionId) return null;
    // Nobody has said yet that this text may be trusted, and typing in it would.
    if (doc.sourceTrust?.disposition === "quarantined") return null;
    const { id, revisionId } = doc;
    const [comment] = await db.select({ id: documentAnnotationThreads.id }).from(documentAnnotationThreads).where(and(eq(documentAnnotationThreads.documentId, id), eq(documentAnnotationThreads.status, "open"))).limit(1);
    if (comment || storedBytes(doc.body) > LARGEST_BYTES) return null;
    const made = await pageOf({ op: "import", documentId: id, title: doc.title ?? "", markdown: doc.body });
    if (!made?.same || made.page.byteLength > LARGEST_BYTES) return null;
    const done = await db.transaction(async (tx) => {
      // Whoever saves a text or locks the document waits for this, and sees it.
      const [now] = await tx.select({ revisionId: documents.latestRevisionId, lockedAt: documents.lockedAt }).from(documents).where(eq(documents.id, id)).for("update");
      if (!now || now.lockedAt) return "no";
      if (now.revisionId !== revisionId) return "again";
      const [mine] = await tx.insert(smartDocuments).values({ documentId: id, companyId: doc.companyId, createdByUserId: input.userId, seedState: "done" }).onConflictDoNothing().returning({ id: smartDocuments.documentId });
      if (!mine) return "there";
      const author = doc.userId ? { actorUserId: doc.userId } : { actorAgentId: doc.agentId };
      const connectionId = randomUUID();
      const saved = await tx.insert(smartUpdates).values([[id, made.root], ["page", made.page]].map(([part, update]) => ({
        documentId: id, part: part as string, update: Buffer.from(update as Uint8Array), sha256: digest(update as Uint8Array), ...author, connectionId, opId: "opened",
        yjsClientIds: [...Y.parseUpdateMeta(update as Uint8Array).to.keys()].map(String), byteSize: (update as Uint8Array).byteLength,
      }))).returning({ seq: smartUpdates.seq, part: smartUpdates.part });
      const { seq } = saved.find((row) => row.part === "page")!;
      await tx.insert(smartVersions).values({ documentId: id, uptoSeq: seq, title: doc.title ?? "", body: null, state: Buffer.from(made.page), byUserId: doc.userId, byAgentId: doc.userId ? null : doc.agentId, revisionId });
      await tx.update(smartDocuments).set({ finishedSeq: sql`${seq}` }).where(eq(smartDocuments.documentId, id));
      return "made";
    });
    if (done === "no") return null;
    if (done !== "again") return { id, made: done === "made" };
  }
  return null;
}
