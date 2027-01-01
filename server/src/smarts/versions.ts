// Saves the finished versions that the documents' process has made
// (smart_versions), one after the other, like any other write of a document.
// An agent's is saved by the server that the agent runs in, in the transaction
// of its call (services/documents.ts). Only if that server has died does it come
// through here, a little later.
import { and, asc, desc, eq, exists, gt, isNotNull, isNull, lt, notInArray, or, sql } from "drizzle-orm";
import { documents, issueDocuments, issues, smartDocuments, smartUpdates, smartVersions, type Db } from "@paperclipai/db";
import { logActivityAfterCommit } from "../services/activity-log.js";
import { documentService, type UpsertedDocument } from "../services/documents.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { titleOf } from "./not-smart.js";
import { kindOf } from "./service/kind-of.js";

/** The server that an agent runs in has this long to save its version itself. */
export const LEFT_BEHIND_MS = 10_000;

type Author = { userId: string | null; agentId: string | null; runId: string | null };
/** Runs `write`, and after it everything that Paperclip does when this author has changed a document of this task. */
export type AsDocumentWrite = (input: Author & { issueId: string }, write: () => Promise<UpsertedDocument | null>) => Promise<void>;

type Log = { error(o: object, m: string): void; warn(o: object, m: string): void };

/** What was typed last isn't in the text that agents and today's view have. */
export class NotFinished extends Error {}

/**
 * Throws NotFinished unless every saved edit of the page is in that text. In a transaction that holds the document's row, no save
 * can come after this. A whole text that isn't a revision yet doesn't count: the lock itself completes those (saveWaiting).
 */
export async function assertFinished(db: Pick<Db, "select">, documentId: string): Promise<void> {
  const typed = db.select({ seq: smartUpdates.seq }).from(smartUpdates)
    .where(and(eq(smartUpdates.documentId, documentId), eq(smartUpdates.part, "page"), gt(smartUpdates.seq, smartDocuments.finishedSeq)));
  const waiting = db.select({ id: smartVersions.id }).from(smartVersions)
    .where(and(eq(smartVersions.documentId, documentId), isNull(smartVersions.revisionId), isNull(smartVersions.callId)));
  const unfinished = await db.select({ id: smartDocuments.documentId }).from(smartDocuments)
    .where(and(eq(smartDocuments.documentId, documentId), or(exists(typed), exists(waiting))));
  if (unfinished.length) throw new NotFinished();
}

export function createSmartVersionSaver(db: Db, asDocumentWrite: AsDocumentWrite, log: Log) {
  let turn: Promise<void> = Promise.resolve();

  /** The oldest that is waiting, of a document that isn't locked; null if there is none but those that have been tried. */
  async function next(tried: string[]) {
    const [row] = await db
      .select({ id: smartVersions.id, issueId: issueDocuments.issueId, userId: smartVersions.byUserId, agentId: smartVersions.byAgentId, runId: smartVersions.byRunId })
      .from(smartVersions)
      .innerJoin(issueDocuments, eq(issueDocuments.documentId, smartVersions.documentId))
      .innerJoin(documents, eq(documents.id, smartVersions.documentId))
      .where(and(isNull(smartVersions.revisionId), isNull(documents.lockedAt), tried.length ? notInArray(smartVersions.id, tried) : undefined,
        or(isNull(smartVersions.callId), lt(smartVersions.createdAt, sql`now() - ${LEFT_BEHIND_MS} * interval '1 millisecond'`))))
      .orderBy(asc(smartVersions.createdAt))
      .limit(1);
    return row ?? null;
  }

  const save = (versionId: string, issueId: string) => db.transaction((tx) => saveVersion(tx as unknown as Db, versionId, issueId, {}, log));

  /** Saves all that are waiting. */
  return function saveAll(): Promise<void> {
    turn = turn.then(async () => {
      const tried: string[] = [];
      for (let row = await next(tried); row; row = await next(tried)) {
        const { id, issueId, userId, agentId, runId } = row;
        // One that can't be saved doesn't hold up the others. It is tried again the next time; what follows a saved one isn't.
        let saved = false;
        await asDocumentWrite({ issueId, userId, agentId, runId }, async () => {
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

/**
 * Saves one finished version, in the caller's transaction. Null if there was nothing to save: the text and the title are
 * as they were, or somebody else has saved it. Nothing here refuses an agent's version: it is on the page already.
 */
export async function saveVersion(tx: Db, versionId: string, issueId: string, more: { changeSummary?: string | null; sourceTrust?: typeof documents.$inferInsert.sourceTrust; restored?: { id: string; number: number } }, log: Log): Promise<UpsertedDocument | null> {
  // Whoever answers an approval locks the task, the approval and the document, in this order. So the task comes first here too.
  const [issue] = await tx.select({ identifier: issues.identifier }).from(issues).where(eq(issues.id, issueId)).for("no key update");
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
  // An agent's call is remembered by its version, so that one is never thrown away.
  const ofCall = version.callId !== null;
  if (!current) return null;
  if (!ofCall && ((saved && saved.uptoSeq > version.uptoSeq) || (current.body === version.body && current.title === title))) {
    // A newer one was saved already, or it was typed and taken back again: a new revision would only cancel an approval that waits for this one.
    await tx.delete(smartVersions).where(eq(smartVersions.id, versionId));
    // The words are the same, the lines may not be. An agent's next text is compared with the page as it is now.
    if (current.revisionId && !(saved && saved.uptoSeq > version.uptoSeq)) {
      await tx.update(smartVersions).set({ state: version.state, uptoSeq: version.uptoSeq }).where(and(eq(smartVersions.documentId, version.documentId), eq(smartVersions.revisionId, current.revisionId)));
    }
    return null;
  }
  // A server on an older build doesn't know Smarts and may have saved a text beside the draft. It stays in the history, and we say so.
  const beside = !ofCall && (saved ? saved.revisionId !== current.revisionId : current.revisionNumber > 1);
  if (beside) log.warn({ documentId: version.documentId, revisionId: current.revisionId }, "a text was saved beside a Smart's draft; the draft's next version replaces it");
  const written = await documentService(tx).upsertIssueDocument({
    issueId: current.issueId, key: current.key, title, format: "markdown", body: version.body ?? "",
    baseRevisionId: current.revisionId, createdByUserId: version.byUserId, createdByAgentId: version.byAgentId, createdByRunId: version.byRunId, lockedDocumentStrategy: "conflict",
    ...("sourceTrust" in more ? { sourceTrust: more.sourceTrust } : {}),
    changeSummary: beside ? `Replaces version ${current.revisionNumber}, which was saved outside the editor.` : more.changeSummary ?? null,
  }, { finishedSmart: versionId });
  await tx.update(smartVersions).set({ revisionId: written.document.latestRevisionId, body: null }).where(eq(smartVersions.id, versionId));
  const { id, key, companyId, format, latestRevisionId, latestRevisionNumber } = written.document;
  // An approval that can't be read must not keep the text from being saved.
  const lapsed = await tx.transaction((inner) => issueThreadInteractionService(inner as unknown as Db)
    .expireStaleRequestConfirmationsForIssueDocument({ id: issueId, companyId }, { id, key, latestRevisionId, latestRevisionNumber }, version.byAgentId ? { agentId: version.byAgentId } : { userId: version.byUserId }))
    .catch((err) => void log.warn({ why: kindOf(err), documentId: id }, "the approvals of a Smart's old text could not end together with it"));
  if (!ofCall) return { ...written, lapsed: lapsed ?? undefined };
  // Together with the text or not at all, whichever way it came in and whoever saves it.
  const entry = { companyId, actorType: version.byAgentId ? "agent" : version.byUserId ? "user" : "system", actorId: version.byAgentId ?? version.byUserId ?? "smarts", agentId: version.byAgentId, runId: version.byRunId, entityType: "issue", entityId: issueId } as const;
  const action = more.restored ? "issue.document_restored" : "issue.document_updated";
  await logActivityAfterCommit(tx, {
    ...entry, action,
    details: {
      key, documentId: id, title, format, revisionNumber: latestRevisionNumber, smart: true,
      ...(more.restored ? { restoredFromRevisionId: more.restored.id, restoredFromRevisionNumber: more.restored.number } : {}),
    },
  });
  for (const { id: interactionId, kind, status, result } of lapsed ?? []) {
    await logActivityAfterCommit(tx, {
      ...entry, action: "issue.thread_interaction_expired",
      details: { identifier: issue?.identifier ?? null, interactionId, interactionKind: kind, interactionStatus: status, source: action, result: result ?? null },
    });
  }
  return { ...written, lapsed: lapsed ?? undefined, logged: true };
}

/**
 * What agents were told is saved, and isn't a revision yet, in the transaction that locks the document. It takes the
 * document's row first, so that the documents' process saves nothing more; once it's locked, there is no new version.
 */
export async function saveWaiting(tx: Db, documentId: string, issueId: string, log: Log): Promise<void> {
  await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("no key update");
  await tx.select({ id: documents.id }).from(documents).where(eq(documents.id, documentId)).for("update");
  const waiting = await tx.select({ id: smartVersions.id }).from(smartVersions).where(and(eq(smartVersions.documentId, documentId), isNull(smartVersions.revisionId), isNotNull(smartVersions.callId))).orderBy(asc(smartVersions.createdAt));
  for (const { id } of waiting) await saveVersion(tx, id, issueId, {}, log);
}
