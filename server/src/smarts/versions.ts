// Saves the finished versions that the documents' process has made
// (smart_versions), one after the other, like any other write of a document.
import { and, asc, desc, eq, exists, gt, isNotNull, isNull, ne, notInArray, or, sql } from "drizzle-orm";
import { documents, issueDocuments, issues, smartDocuments, smartUpdates, smartVersions, type Db } from "@paperclipai/db";
import { documentService } from "../services/documents.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { titleOf } from "./not-smart.js";
import { kindOf } from "./service/kind-of.js";

type Lapsed = Awaited<ReturnType<ReturnType<typeof issueThreadInteractionService>["expireStaleRequestConfirmationsForIssueDocument"]>>;
/** `lapsed`: the approvals of the old text, which ended together with it; not there if that is still to be done. */
type Written = Awaited<ReturnType<ReturnType<typeof documentService>["upsertIssueDocument"]>> & { lapsed?: Lapsed };
/** Runs `write`, and after it everything that Paperclip does when this person has changed a document of this task. */
export type AsDocumentWrite = (input: { issueId: string; userId: string }, write: () => Promise<Written | null>) => Promise<void>;

type Log = { error(o: object, m: string): void; warn(o: object, m: string): void };

/** What was typed last isn't in the text that agents and today's view have. */
export class NotFinished extends Error {}

/** Throws NotFinished unless every saved edit of the page is in that text. In a transaction that holds the document's row, no save can come after this. */
export async function assertFinished(db: Pick<Db, "select">, documentId: string): Promise<void> {
  const typed = db.select({ seq: smartUpdates.seq }).from(smartUpdates)
    .where(and(eq(smartUpdates.documentId, documentId), eq(smartUpdates.part, "page"), gt(smartUpdates.seq, smartDocuments.finishedSeq)));
  const waiting = db.select({ id: smartVersions.id }).from(smartVersions)
    .where(and(eq(smartVersions.documentId, documentId), isNull(smartVersions.revisionId), isNotNull(smartVersions.byUserId)));
  const unfinished = await db.select({ id: smartDocuments.documentId }).from(smartDocuments)
    .where(and(eq(smartDocuments.documentId, documentId), or(exists(typed), exists(waiting))));
  if (unfinished.length) throw new NotFinished();
}

export function createSmartVersionSaver(db: Db, asDocumentWrite: AsDocumentWrite, log: Log) {
  let turn: Promise<void> = Promise.resolve();

  /** The oldest that is waiting, of a document that isn't locked; null if there is none but those that have been tried. */
  async function next(tried: string[]) {
    const [row] = await db
      .select({ id: smartVersions.id, issueId: issueDocuments.issueId, userId: sql<string>`${smartVersions.byUserId}` })
      .from(smartVersions)
      .innerJoin(issueDocuments, eq(issueDocuments.documentId, smartVersions.documentId))
      .innerJoin(documents, eq(documents.id, smartVersions.documentId))
      // So far only people write in a draft.
      .where(and(isNull(smartVersions.revisionId), isNotNull(smartVersions.byUserId), isNull(documents.lockedAt), tried.length ? notInArray(smartVersions.id, tried) : undefined))
      .orderBy(asc(smartVersions.createdAt))
      .limit(1);
    return row ?? null;
  }

  /** Null if there was nothing to save: the text and the title are as they were, or somebody else has saved it. */
  function save(versionId: string, issueId: string): Promise<Written | null> {
    return db.transaction(async (tx) => {
      // Whoever answers an approval locks the task, the approval and the document, in this order. So the task comes first here too.
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("no key update");
      const [version] = await tx.select().from(smartVersions).where(and(eq(smartVersions.id, versionId), isNull(smartVersions.revisionId))).for("update");
      if (!version) return null;
      const [current] = await tx
        .select({ issueId: issueDocuments.issueId, key: issueDocuments.key, title: documents.title, body: documents.latestBody, revisionId: documents.latestRevisionId, revisionNumber: documents.latestRevisionNumber })
        .from(documents)
        .innerJoin(issueDocuments, eq(issueDocuments.documentId, documents.id))
        .where(eq(documents.id, version.documentId));
      const [saved] = await tx.select({ uptoSeq: smartVersions.uptoSeq, revisionId: smartVersions.revisionId }).from(smartVersions)
        .where(and(eq(smartVersions.documentId, version.documentId), isNotNull(smartVersions.revisionId))).orderBy(desc(smartVersions.uptoSeq), desc(smartVersions.createdAt)).limit(1);
      const title = titleOf(version);
      if (!current || (saved && saved.uptoSeq > version.uptoSeq)) {
        // A newer one was saved already.
        await tx.delete(smartVersions).where(eq(smartVersions.id, versionId));
        return null;
      }
      if (current.body === version.body && current.title === title) {
        // Something was typed and taken back again, or somebody has commented: a new revision would only cancel an approval that waits for
        // this one. The text's newest copy stands for it from now on, because it says where the words of the comments are. (An agent's own
        // version stays: its call is known by it.) A comment whose mark only the older copies have keeps an entry without a place: it is
        // never looked for by its words.
        const older = await tx.delete(smartVersions).where(and(eq(smartVersions.documentId, version.documentId), eq(smartVersions.revisionId, current.revisionId!), ne(smartVersions.id, versionId), isNull(smartVersions.byAgentId))).returning({ marks: smartVersions.marks });
        const without = Object.fromEntries(older.flatMap(({ marks }) => Object.keys(marks ?? {}).map((thread) => [thread, []])));
        await tx.update(smartVersions).set({ revisionId: current.revisionId, body: null, marks: version.marks && { ...without, ...version.marks } }).where(eq(smartVersions.id, versionId));
        return null;
      }
      // A server on an older build doesn't know Smarts and may have saved a text beside the draft. It stays in the history, and we say so.
      const beside = saved ? saved.revisionId !== current.revisionId : current.revisionNumber > 1;
      if (beside) log.warn({ documentId: version.documentId, revisionId: current.revisionId }, "a text was saved beside a Smart's draft; the draft's next version replaces it");
      const written = await documentService(tx as unknown as Db).upsertIssueDocument({
        issueId: current.issueId, key: current.key, title, format: "markdown", body: version.body ?? "",
        baseRevisionId: current.revisionId, createdByUserId: version.byUserId, lockedDocumentStrategy: "conflict",
        changeSummary: beside ? `Replaces version ${current.revisionNumber}, which was saved outside the editor.` : null,
      }, { finishedSmart: versionId });
      await tx.update(smartVersions).set({ revisionId: written.document.latestRevisionId, body: null }).where(eq(smartVersions.id, versionId));
      const { id, key, companyId, latestRevisionId, latestRevisionNumber } = written.document;
      // An approval that can't be read must not keep the text from being saved.
      const lapsed = await tx.transaction((inner) => issueThreadInteractionService(inner as unknown as Db)
        .expireStaleRequestConfirmationsForIssueDocument({ id: issueId, companyId }, { id, key, latestRevisionId, latestRevisionNumber }, { userId: version.byUserId }))
        .catch((err) => void log.warn({ why: kindOf(err), documentId: id }, "the approvals of a Smart's old text could not end together with it"));
      return { ...written, lapsed: lapsed ?? undefined };
    });
  }

  /** Saves all that are waiting. */
  return function saveAll(): Promise<void> {
    turn = turn.then(async () => {
      const tried: string[] = [];
      for (let row = await next(tried); row; row = await next(tried)) {
        const { id, issueId, userId } = row;
        // One that can't be saved doesn't hold up the others. It is tried again the next time; what follows a saved one isn't.
        let saved = false;
        await asDocumentWrite({ issueId, userId }, async () => {
          const written = await save(id, issueId);
          saved = written !== null;
          return written;
        }).catch((err) => log.error({ why: kindOf(err), versionId: id }, saved
          ? "a finished version of a Smart was saved, but not everything that follows was done"
          : "a finished version of a Smart was not saved"));
        tried.push(id);
      }
    }).catch((err) => log.error({ why: kindOf(err) }, "the finished versions of Smarts could not be read"));
    return turn;
  };
}
