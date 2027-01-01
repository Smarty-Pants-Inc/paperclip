// Comments on words in a Smart are Paperclip's own comments on documents, which
// agents read and answer like any other.
//
// The words carry their comment's id as a mark in the page. So each finished
// version says where they are now (`marks`), and nobody has to look for them. A
// comment on words that no finished version has yet waits in `smart_comments`:
// an agent couldn't read what it is about. It moves over, under the same ids, once a
// finished version has had them. If they are deleted before that, it stays with people.
import { randomUUID } from "node:crypto";
import { and, asc, desc, eq, inArray, isNotNull, sql } from "drizzle-orm";
import {
  agents, authUsers, documentAnnotationComments, documentAnnotationThreads, documents, issueDocuments, issues, smartComments, smartVersions, type Db, type SmartMarks,
} from "@paperclipai/db";
import {
  createDocumentAnchorSelector, normalizeAnchorText, projectionRangeInMarkdown, projectMarkdownToText,
  type DocumentAnnotationAnchorSelector, type DocumentTextProjection, type SmartComment, type SmartComments, type SmartThread,
} from "@paperclipai/shared";
import { conflict, notFound } from "../errors.js";
import { documentAnnotationService } from "../services/document-annotations.js";

type Annotations = ReturnType<typeof documentAnnotationService>;
type Thread = Awaited<ReturnType<Annotations["createThread"]>>;
type Answer = Awaited<ReturnType<Annotations["addComment"]>>;
type Asked = Awaited<ReturnType<Annotations["setCommentReaction"]>>;
type Status = Awaited<ReturnType<Annotations["updateThread"]>>;
type Author = { userId: string } | { agentId: string; runId: string | null };
/** What was saved, in order, with whose doing it was. */
export type Commented =
  | { is: "thread"; by: Author; thread: Thread }
  | { is: "answer"; by: Author; comment: Answer }
  | { is: "asked"; by: Author; asked: Asked }
  | { is: "status"; by: Author; thread: Status };
/** What the rest of the server does about comments of this task. */
export type CommentsOfTask = {
  /** Does everything that Paperclip does when somebody has commented on a document of this task. */
  follow(issueId: string, key: string, done: Commented[]): Promise<void>;
  /** Says that a comment waits, or that something about it has changed, so that open pages read again. */
  waits(issueId: string, key: string, about: { documentId: string; threadId: string; by: string }): Promise<void>;
  /** Whether this person may still have the task's agent started. */
  mayAsk(issueId: string, userId: string): Promise<boolean>;
};
type Log = { error(o: object, m: string): void };
type Waiting = typeof smartComments.$inferSelect;
type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];

const authorOf = (c: Pick<Waiting, "authorUserId" | "authorAgentId" | "createdByRunId">): Author =>
  c.authorAgentId ? { agentId: c.authorAgentId, runId: c.createdByRunId } : { userId: c.authorUserId! };
const byThread = (rows: Waiting[]) => {
  const threads = new Map<string, Waiting[]>();
  for (const row of rows) threads.set(row.threadId, [...(threads.get(row.threadId) ?? []), row]);
  return threads;
};
/** PostgreSQL takes no NUL character in a text, and a finished version has none (service/markdown.ts). */
const withoutNul = (text: string) => text.replaceAll("\0", "");
const actorOf = (by: Author) => "userId" in by
  ? { actorType: "user" as const, actorId: by.userId, userId: by.userId, agentId: null, runId: null }
  : { actorType: "agent" as const, actorId: by.agentId, userId: null, agentId: by.agentId, runId: by.runId };

/** Pieces of one comment that nothing but a line's end or words written in between keep apart are one stretch. */
function stretches(markdown: string, pieces: [number, number][]): [number, number][] {
  const out: [number, number][] = [];
  for (const [from, to] of pieces) {
    const last = out.at(-1);
    const between = last ? markdown.slice(last[1], from) : "";
    if (last && (!between.includes("\n") || !/[\p{L}\p{N}]/u.test(between))) last[1] = to;
    else out.push([from, to]);
  }
  return out;
}

/** Where a comment's words are, by their marks. Copied together with the words, a mark is there twice: then the place that says what was commented on. */
function placeOf(projection: DocumentTextProjection, pieces: [number, number][] | undefined, quote: string): DocumentAnnotationAnchorSelector | null {
  const ranges = stretches(projection.source, pieces ?? []).flatMap(([from, to]) => projectionRangeInMarkdown(projection, from, to) ?? []);
  const range = ranges.find((r) => normalizeAnchorText(r.text) === normalizeAnchorText(quote)) ?? ranges[0];
  return range ? createDocumentAnchorSelector(projection, range) : null;
}

/**
 * Where words are in the finished text that were just commented on in the draft. Only if there is no doubt: the line they
 * are in is there as it stands in the draft, once, with the words in it once. (The page has seen to it that the draft has
 * that line once, too.) Else the comment waits for the next version, which knows.
 */
function placeInLine(projection: DocumentTextProjection, line: string, quote: string): DocumentAnnotationAnchorSelector | null {
  const wanted = normalizeAnchorText(line), words = normalizeAnchorText(quote);
  const at = wanted.indexOf(words);
  if (!words || at < 0 || wanted.indexOf(words, at + 1) >= 0) return null;
  const found: number[] = [];
  let offset = 0;
  for (const raw of projection.source.split("\n")) {
    const own = projectMarkdownToText(raw);
    const start = own.text.length - wanted.length;
    // A to-do's box stands before its words.
    if (own.text.endsWith(wanted) && (start === 0 || /^\[[ x]\] $/.test(own.text.slice(0, start)))) found.push(offset + own.positions[start + at]!.sourceStart, offset + own.positions[start + at + words.length - 1]!.sourceEnd);
    offset += raw.length + 1;
  }
  const range = found.length === 2 ? projectionRangeInMarkdown(projection, found[0]!, found[1]!) : null;
  return range && range.text === words ? createDocumentAnchorSelector(projection, range) : null;
}

/** The marks of the version that agents read now; null if its text came from elsewhere, or is from before they were noted. */
async function marksNow(db: Pick<Db, "select">, documentId: string): Promise<{ marks: SmartMarks; uptoSeq: bigint } | null> {
  const [row] = await db.select({ marks: smartVersions.marks, uptoSeq: smartVersions.uptoSeq }).from(smartVersions)
    .innerJoin(documents, and(eq(documents.id, smartVersions.documentId), eq(documents.latestRevisionId, smartVersions.revisionId)))
    .where(eq(smartVersions.documentId, documentId)).orderBy(desc(smartVersions.uptoSeq)).limit(1);
  return row?.marks ? { marks: row.marks, uptoSeq: row.uptoSeq } : null;
}

/**
 * Notes in the version that agents read now where the words of a comment are. It was made before the page marked them, and
 * if they are gone by the next one, nothing else says that they ever had a mark: then the comment would be looked for by its
 * words, and go to the same ones in another sentence. False if that version has noted no places at all.
 */
async function noteMark(tx: Pick<Db, "execute">, { documentId, revisionId, threadId, place }: { documentId: string; revisionId: string | null; threadId: string; place: DocumentAnnotationAnchorSelector }): Promise<boolean> {
  const mark: SmartMarks = { [threadId]: [[place.position.markdownStart, place.position.markdownEnd]] };
  const noted = await tx.execute(sql`update ${smartVersions} set marks = marks || ${JSON.stringify(mark)}::jsonb where document_id = ${documentId} and revision_id = ${revisionId} and marks is not null returning id`);
  return [...(noted as unknown as Iterable<unknown>)].length > 0;
}

/** Every comment whose words had a mark in some finished version that agents could read. */
async function everMarked(db: Pick<Db, "execute">, documentId: string): Promise<Set<string>> {
  const rows = await db.execute(sql`select distinct jsonb_object_keys(${smartVersions.marks}) as id from ${smartVersions} where ${smartVersions.documentId} = ${documentId} and ${smartVersions.marks} is not null and ${smartVersions.revisionId} is not null`);
  return new Set([...(rows as unknown as Iterable<{ id: string }>)].map((r) => r.id));
}

/**
 * For the comments that move along with a new version: where the words of each are now, or null if they are gone. A comment
 * without an entry never had a mark, as one that an agent made. It is looked for by its words, as in any document.
 */
export async function knownPlaces(db: Pick<Db, "select" | "execute">, documentId: string, body: string): Promise<Map<string, DocumentAnnotationAnchorSelector | null> | undefined> {
  const now = await marksNow(db, documentId);
  if (!now) return undefined;
  const projection = projectMarkdownToText(body);
  const threads = await db.select({ id: documentAnnotationThreads.id, quote: documentAnnotationThreads.selectedText }).from(documentAnnotationThreads)
    .where(and(eq(documentAnnotationThreads.documentId, documentId), eq(documentAnnotationThreads.status, "open")));
  const marked = await everMarked(db, documentId);
  return new Map(threads.filter((t) => marked.has(t.id)).map((t) => [t.id, placeOf(projection, now.marks[t.id], t.quote)]));
}

export function createSmartComments(db: Db, task: CommentsOfTask, log: Log) {
  /** One at a time for each document: whoever holds this sees no comment half moved. The task first, as whoever answers an approval does. */
  async function hold(tx: Tx, documentId: string) {
    const [at] = await tx.select({ issueId: issueDocuments.issueId, key: issueDocuments.key }).from(issueDocuments).where(eq(issueDocuments.documentId, documentId));
    if (!at) throw notFound("Document not found");
    await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, at.issueId)).for("update");
    const [doc] = await tx.select({ body: documents.latestBody, revisionId: documents.latestRevisionId, revisionNumber: documents.latestRevisionNumber })
      .from(documents).where(eq(documents.id, documentId)).for("update");
    if (!doc) throw notFound("Document not found");
    return { ...at, ...doc };
  }
  type Held = Awaited<ReturnType<typeof hold>>;

  const waitingIn = (tx: Tx, documentId: string, threadId?: string) =>
    tx.select().from(smartComments).where(and(eq(smartComments.documentId, documentId), threadId ? eq(smartComments.threadId, threadId) : undefined))
      .orderBy(asc(smartComments.createdAt), asc(smartComments.id));

  /** Makes a thread that waited one of Paperclip's own. `place`: null if its words are gone; then it keeps them as a quote. */
  async function move(tx: Tx, held: Held, thread: Waiting[], place: DocumentAnnotationAnchorSelector | null): Promise<Commented[]> {
    const { issueId, key } = held;
    const annotations = documentAnnotationService(tx as unknown as Db);
    const [first, ...answers] = [...thread.filter((c) => c.quote !== null), ...thread.filter((c) => c.quote === null)];
    if (!first?.quote || !held.revisionId) return [];
    const done: Commented[] = [];
    const by = authorOf(first);
    const words = { quote: { exact: first.quote, prefix: "", suffix: "" }, position: { normalizedStart: 0, normalizedEnd: first.quote.length, markdownStart: 0, markdownEnd: first.quote.length } };
    done.push({ is: "thread", by, thread: await annotations.createThread(
      issueId, key, { baseRevisionId: held.revisionId, baseRevisionNumber: held.revisionNumber, selector: place ?? words, body: first.body }, actorOf(by),
      { threadId: first.threadId, comment: { id: first.id, createdAt: first.createdAt }, gone: place === null },
    ) });
    for (const c of answers) {
      const by = authorOf(c);
      done.push({ is: "answer", by, comment: await annotations.addComment(issueId, key, c.threadId, { body: c.body }, actorOf(by), { id: c.id, createdAt: c.createdAt }) });
    }
    for (const c of [first, ...answers]) {
      if (!c.askedByUserId || !(await task.mayAsk(issueId, c.askedByUserId))) continue;
      const by = { userId: c.askedByUserId };
      done.push({ is: "asked", by, asked: await annotations.setCommentReaction({ target: { kind: "issue", issueId, key }, threadId: c.threadId, commentId: c.id, reaction: "question", present: true, actor: actorOf(by) }) });
    }
    if (first.resolvedByUserId) {
      const by = { userId: first.resolvedByUserId };
      done.push({ is: "status", by, thread: await annotations.updateThread(issueId, key, first.threadId, { status: "resolved" }, actorOf(by)) });
    }
    await tx.delete(smartComments).where(eq(smartComments.threadId, first.threadId));
    return done;
  }

  /** A thread's turn has come once a finished version has its words, or has had them. Agents get nothing about words that never were in one. */
  async function moveIfDue(tx: Tx, documentId: string, held: Held, projection: DocumentTextProjection, now: Awaited<ReturnType<typeof marksNow>>, thread: Waiting[]) {
    const first = thread.find((c) => c.quote !== null);
    if (!first || !now) return [];
    const place = placeOf(projection, now.marks[first.threadId], first.quote!);
    return place || (await everMarked(tx, documentId)).has(first.threadId) ? move(tx, held, thread, place) : [];
  }

  /** Moves a comment that waits, with everything on it, if its turn has come. */
  async function settle(documentId: string, threadId: string) {
    let held!: Held;
    const done = await db.transaction(async (tx) => {
      held = await hold(tx, documentId);
      const thread = await waitingIn(tx, documentId, threadId);
      return thread.length ? moveIfDue(tx, documentId, held, projectMarkdownToText(held.body), await marksNow(tx, documentId), thread) : [];
    });
    if (done.length) await task.follow(held.issueId, held.key, done);
  }

  /** The thread as it is now: still waiting, or one of Paperclip's own on this document. */
  async function find(tx: Tx, documentId: string, threadId: string): Promise<{ waiting: Waiting[] } | null> {
    const waiting = await waitingIn(tx, documentId, threadId);
    if (waiting.length) return { waiting };
    const [own] = await tx.select({ id: documentAnnotationThreads.id }).from(documentAnnotationThreads)
      .where(and(eq(documentAnnotationThreads.id, threadId), eq(documentAnnotationThreads.documentId, documentId)));
    return own ? { waiting: [] } : null;
  }

  /** Changes a thread wherever it is: `there` while it waits, `here` once it is Paperclip's own. */
  async function change(documentId: string, threadId: string, userId: string, there: (tx: Tx, waiting: Waiting[]) => Promise<unknown>, here: (annotations: Annotations, held: Held) => Promise<Commented>) {
    let held!: Held;
    const done = await db.transaction(async (tx) => {
      held = await hold(tx, documentId);
      const thread = await find(tx, documentId, threadId);
      if (!thread) throw notFound("This comment is no longer there.");
      if (!thread.waiting.length) return here(documentAnnotationService(tx as unknown as Db), held);
      await there(tx, thread.waiting);
      return null;
    });
    if (done) await task.follow(held.issueId, held.key, [done]);
    else await task.waits(held.issueId, held.key, { documentId, threadId, by: userId });
  }

  return {
    /** Moves all comments whose turn has come, in the order they were begun. One that fails doesn't hold up the others. */
    async settleAll() {
      const rows = await db.select({ documentId: smartComments.documentId, threadId: smartComments.threadId }).from(smartComments)
        .where(and(isNotNull(smartComments.quote), sql`exists (select 1 from ${smartVersions} v where v.document_id = ${smartComments.documentId} and v.revision_id is not null and v.marks ? ${smartComments.threadId}::text)`))
        .orderBy(asc(smartComments.createdAt), asc(smartComments.id));
      for (const { documentId, threadId } of rows) await settle(documentId, threadId).catch((err) => log.error({ err, documentId, threadId }, "a comment that waits on a Smart could not be moved"));
    },

    /**
     * Begins a thread on words that carry `threadId` as their mark; the page has saved that mark before it asks. `line`: the
     * whole line they are in, if the draft has it only once. Sent again, because the answer got lost, it changes nothing.
     */
    async begin(documentId: string, input: { threadId: string; quote: string; line: string | null; text: string; userId: string }) {
      const quote = withoutNul(input.quote), line = input.line && withoutNul(input.line), text = withoutNul(input.text);
      let held!: Held;
      const done = await db.transaction(async (tx) => {
        held = await hold(tx, documentId);
        if (await find(tx, documentId, input.threadId)) return null;
        const [taken] = await tx.select({ id: documentAnnotationThreads.id }).from(documentAnnotationThreads).where(eq(documentAnnotationThreads.id, input.threadId));
        if (taken) throw conflict("This comment belongs to another document.");
        const [row] = await tx.insert(smartComments).values({
          id: randomUUID(), documentId, threadId: input.threadId, quote, body: text, authorUserId: input.userId,
          afterSeq: sql`(select coalesce(max(seq), 0) from smart_updates where document_id = ${documentId} and part = 'page')`,
        }).returning();
        const projection = projectMarkdownToText(held.body);
        const moved = await moveIfDue(tx, documentId, held, projection, await marksNow(tx, documentId), [row!]);
        const place = moved.length || !line ? null : placeInLine(projection, line, quote);
        return place && (await noteMark(tx, { documentId, revisionId: held.revisionId, threadId: input.threadId, place })) ? move(tx, held, [row!], place) : moved;
      });
      if (done?.length) await task.follow(held.issueId, held.key, done);
      else if (done) await task.waits(held.issueId, held.key, { documentId, threadId: input.threadId, by: input.userId });
    },

    answer: (documentId: string, threadId: string, text: string, userId: string) => change(documentId, threadId, userId,
      (tx) => tx.insert(smartComments).values({ documentId, threadId, body: withoutNul(text), authorUserId: userId }),
      async (annotations, { issueId, key }) => ({ is: "answer", by: { userId }, comment: await annotations.addComment(issueId, key, threadId, { body: withoutNul(text) }, actorOf({ userId })) })),

    /** The question mark on a comment. It starts the task's agent, as on any document. */
    ask: (documentId: string, threadId: string, commentId: string, userId: string) => change(documentId, threadId, userId,
      async (tx, waiting) => {
        if (!waiting.some((c) => c.id === commentId)) throw notFound("This comment is no longer there.");
        await tx.update(smartComments).set({ askedByUserId: sql`coalesce(${smartComments.askedByUserId}, ${userId})` }).where(eq(smartComments.id, commentId));
      },
      async (annotations, { issueId, key }) => ({
        is: "asked", by: { userId },
        asked: await annotations.setCommentReaction({ target: { kind: "issue", issueId, key }, threadId, commentId, reaction: "question", present: true, actor: actorOf({ userId }) }),
      })),

    resolve: (documentId: string, threadId: string, userId: string) => change(documentId, threadId, userId,
      (tx) => tx.update(smartComments).set({ resolvedByUserId: userId }).where(and(eq(smartComments.threadId, threadId), isNotNull(smartComments.quote))),
      async (annotations, { issueId, key }) => ({ is: "status", by: { userId }, thread: await annotations.updateThread(issueId, key, threadId, { status: "resolved" }, actorOf({ userId })) })),

    /** Every comment of a document, as its page shows them to people. */
    async list(documentId: string): Promise<Pick<SmartComments, "threads" | "resolved">> {
      const [own, comments, waiting, marked, now] = await db.transaction(async (tx) => [
        await tx.select().from(documentAnnotationThreads).where(eq(documentAnnotationThreads.documentId, documentId)).orderBy(asc(documentAnnotationThreads.createdAt), asc(documentAnnotationThreads.id)),
        await tx.select({
          id: documentAnnotationComments.id, threadId: documentAnnotationComments.threadId, body: documentAnnotationComments.body, createdAt: documentAnnotationComments.createdAt,
          authorUserId: documentAnnotationComments.authorUserId, authorAgentId: documentAnnotationComments.authorAgentId,
          asked: sql<boolean>`exists (select 1 from document_annotation_comment_reactions r where r.comment_id = ${documentAnnotationComments.id} and r.reaction = 'question' and r.removed_at is null)`,
        }).from(documentAnnotationComments).innerJoin(documentAnnotationThreads, eq(documentAnnotationThreads.id, documentAnnotationComments.threadId))
          .where(and(eq(documentAnnotationComments.documentId, documentId), eq(documentAnnotationThreads.status, "open")))
          .orderBy(asc(documentAnnotationComments.createdAt), asc(documentAnnotationComments.id)),
        await waitingIn(tx, documentId),
        await everMarked(tx, documentId),
        await marksNow(tx, documentId),
      ] as const, { isolationLevel: "repeatable read" }); // so that a comment that moves just now is there once
      const all = [...comments, ...waiting];
      const people = [...new Set(all.flatMap((c) => c.authorUserId ?? []))], bots = [...new Set(all.flatMap((c) => c.authorAgentId ?? []))];
      const names = new Map([
        ...(people.length ? await db.select({ id: authUsers.id, name: authUsers.name }).from(authUsers).where(inArray(authUsers.id, people)) : []),
        ...(bots.length ? await db.select({ id: agents.id, name: agents.name }).from(agents).where(inArray(agents.id, bots)) : []),
      ].map((p) => [p.id, p.name]));
      const shown = (c: { id: string; body: string; createdAt: Date; authorUserId: string | null; authorAgentId: string | null }, asked: boolean): SmartComment => ({
        id: c.id, text: c.body, at: c.createdAt.toISOString(), asked,
        by: c.authorAgentId ? { id: `agent:${c.authorAgentId}`, name: names.get(c.authorAgentId) ?? "Agent" } : { id: c.authorUserId ?? "", name: names.get(c.authorUserId ?? "") ?? "Someone" },
      });
      const threads: SmartThread[] = own.filter((t) => t.status === "open").map((t) => ({
        id: t.id, quote: t.selectedText, prefix: t.prefixText, suffix: t.suffixText, state: t.anchorState === "orphaned" ? "gone" : "placed", marked: marked.has(t.id),
        comments: comments.filter((c) => c.threadId === t.id).map((c) => shown(c, c.asked)),
      }));
      const resolved = own.filter((t) => t.status !== "open").map((t) => t.id);
      for (const [id, thread] of byThread(waiting)) {
        const first = thread.find((c) => c.quote !== null);
        if (first?.resolvedByUserId) resolved.push(id);
        else threads.push({ id, quote: first?.quote ?? "", prefix: "", suffix: "", state: now && !marked.has(id) && now.uptoSeq >= (first?.afterSeq ?? 0n) ? "dropped" : "waiting", marked: true, comments: thread.map((c) => shown(c, c.askedByUserId !== null)) });
      }
      return { threads, resolved };
    },
  };
}
export type SmartCommentsService = ReturnType<typeof createSmartComments>;
