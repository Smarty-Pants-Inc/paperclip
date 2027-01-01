import { randomUUID } from "node:crypto";
import { and, desc, eq, inArray, isNull, notInArray, or, sql, type SQL } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { companies, documents, issueDocuments, issues, projects, smartDocuments } from "@paperclipai/db";
import {
  ARTIFACT_REVIEW_DOCUMENT_KEY_PREFIX,
  SMARTS_HOME_HARNESS_KIND,
  SYSTEM_ISSUE_DOCUMENT_KEYS,
  type ListSmartsQuery,
  type Smart,
  type SmartsList,
} from "@paperclipai/shared";
import { badRequest, notFound } from "../errors.js";
import {
  createDocumentArtifactSearchResolver,
  escapeLikePattern,
  runWithArtifactSearchPlanCost,
} from "./company-artifact-search.js";
import { issueService } from "./issues.js";
import { lockProjectRootMutation } from "./projects.js";
import { makeSmart } from "../smarts/make.js";

const HOME_TITLE = "Smarts";
const HOME_DESCRIPTION = "This task holds the Smarts that people made here with New on the Smarts page. "
  + "It isn't work for anybody, so it doesn't show among the tasks. Whoever may open this task may open them.";

/** What the app shows for a document without a title, too: its key, as words. */
function displayTitle(title: string | null, key: string) {
  if (title?.trim()) return title;
  const words = key.replace(/[-_]+/g, " ").trim();
  return words.charAt(0).toUpperCase() + words.slice(1);
}

type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
type Cursor = { updatedAt: string; id: string };

function encodeCursor(cursor: Cursor) {
  return Buffer.from(JSON.stringify([cursor.updatedAt, cursor.id]), "utf8").toString("base64url");
}

function decodeCursor(value: string | undefined): Cursor | null {
  if (!value) return null;
  try {
    const [updatedAt, id] = JSON.parse(Buffer.from(value, "base64url").toString("utf8")) as unknown[];
    if (typeof updatedAt === "string" && !Number.isNaN(Date.parse(updatedAt)) && typeof id === "string" && /^[0-9a-f-]{36}$/.test(id)) {
      return { updatedAt, id };
    }
  } catch { /* Refused below. */ }
  throw badRequest("Invalid Smarts cursor");
}

/**
 * Smarts are Paperclip's own documents, listed for one person. Who may see one is only ever the task's own rule: callers
 * pass the read condition of the person asking, and nothing here widens it.
 */
export function smartsService(db: Db, { people }: { people: boolean }) {
  const issuesSvc = issueService(db);

  async function list(
    companyId: string,
    query: Pick<ListSmartsQuery, "q" | "ids" | "limit" | "cursor">,
    readCondition: SQL,
  ): Promise<SmartsList> {
    const cursor = query.ids ? null : decodeCursor(query.cursor);
    const limit = query.ids ? query.ids.length : query.limit;
    const pattern = query.q ? `%${escapeLikePattern(query.q)}%` : null;
    const matches = pattern
      ? await createDocumentArtifactSearchResolver(db, companyId, pattern, { agentAuthoredOnly: false })()
      : undefined;
    // A document without a title shows its key as words, so those are found too.
    const shownKeyMatches = sql`select "named"."document_id" from ${issueDocuments} as "named"
      inner join ${documents} as "untitled" on "untitled"."id" = "named"."document_id"
      where "named"."company_id" = ${companyId} and "untitled"."company_id" = ${companyId}
        and coalesce(btrim("untitled"."title"), '') = '' and btrim(regexp_replace("named"."key", '[-_]+', ' ', 'g')) ilike ${pattern}`;
    const rows = await runWithArtifactSearchPlanCost(db, Boolean(pattern), (execDb) => {
      // Matches first, as one array, then one look-up for each document. As plain joins, PostgreSQL goes through all matches
      // again for every document: with 40,000 documents, a search for "plan" took 14 seconds.
      const place = execDb
        .select({
          documentKey: issueDocuments.key,
          issueId: sql<string>`${issues.id}`.as("place_issue_id"),
          identifier: issues.identifier,
          issueTitle: sql<string>`${issues.title}`.as("place_issue_title"),
          harnessKind: issues.harnessKind,
          projectId: issues.projectId,
        })
        .from(issueDocuments)
        .innerJoin(issues, and(eq(issues.id, issueDocuments.issueId), eq(issues.companyId, issueDocuments.companyId)))
        .where(and(
          eq(issueDocuments.documentId, documents.id),
          eq(issueDocuments.companyId, companyId),
          notInArray(issueDocuments.key, [...SYSTEM_ISSUE_DOCUMENT_KEYS]),
          sql`${issueDocuments.key} not like ${`${ARTIFACT_REVIEW_DOCUMENT_KEY_PREFIX}%`}`,
          isNull(issues.hiddenAt),
          or(isNull(issues.harnessKind), eq(issues.harnessKind, SMARTS_HOME_HARNESS_KIND)),
          readCondition,
        ))
        .limit(1)
        .as("place");
      return execDb
        .select({
          id: documents.id,
          title: documents.title,
          // Where the editor lets nobody in, a Smart opens like any other document: with its last finished version.
          living: people ? sql<boolean>`${smartDocuments.documentId} is not null` : sql<boolean>`false`,
          documentKey: place.documentKey,
          issueId: place.issueId,
          issueIdentifier: place.identifier,
          issueTitle: place.issueTitle,
          harnessKind: place.harnessKind,
          projectId: projects.id,
          projectName: projects.name,
          updatedAt: documents.updatedAt,
          // The driver's dates end at milliseconds; the next page has to start exactly here.
          updatedAtExact: sql<string>`to_char(${documents.updatedAt} at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`,
        })
        .from(documents)
        .innerJoinLateral(place, sql`true`)
        .leftJoin(smartDocuments, eq(smartDocuments.documentId, documents.id))
        .leftJoin(projects, and(eq(projects.id, place.projectId), eq(projects.companyId, companyId)))
        .where(and(
          eq(documents.companyId, companyId),
          query.ids ? inArray(documents.id, query.ids) : undefined,
          matches
            ? sql`${documents.id} = any(array(${execDb.select({ id: issueDocuments.documentId }).from(issueDocuments).where(matches)} union all ${shownKeyMatches}))`
            : undefined,
          // The home's own title and number say nothing about the Smarts in it.
          pattern
            ? or(isNull(place.harnessKind), sql`${documents.title} ILIKE ${pattern}`, sql`${documents.latestBody} ILIKE ${pattern}`)
            : undefined,
          cursor
            ? sql`(${documents.updatedAt}, ${documents.id}) < (${cursor.updatedAt}::timestamptz, ${cursor.id}::uuid)`
            : undefined,
        ))
        .orderBy(desc(documents.updatedAt), desc(documents.id))
        .limit(limit + 1);
    });
    const page = rows.slice(0, limit);
    const last = page.at(-1);
    return {
      smarts: page.map((row): Smart => ({
        id: row.id,
        title: displayTitle(row.title, row.documentKey),
        living: row.living,
        issueId: row.issueId,
        documentKey: row.documentKey,
        task: row.harnessKind === SMARTS_HOME_HARNESS_KIND
          ? null
          : { identifier: row.issueIdentifier ?? row.issueId, title: row.issueTitle },
        project: row.projectId && row.projectName ? { id: row.projectId, name: row.projectName } : null,
        updatedAt: row.updatedAt.toISOString(),
      })),
      nextCursor: rows.length > limit && last ? encodeCursor({ updatedAt: last.updatedAtExact, id: last.id }) : null,
    };
  }

  /**
   * One quiet task for each project, and one for the whole company. It names no person: whoever creates a task may always
   * read it, so the first person to press New would keep every later Smart of a private project after leaving it.
   */
  async function ensureHome(tx: Tx, companyId: string, projectId: string | null, readCondition: SQL): Promise<string> {
    const [existing] = await tx.select({ id: issues.id }).from(issues).where(and(
      eq(issues.companyId, companyId),
      eq(issues.harnessKind, SMARTS_HOME_HARNESS_KIND),
      projectId ? eq(issues.projectId, projectId) : isNull(issues.projectId),
      isNull(issues.hiddenAt),
      readCondition,
    )).orderBy(issues.createdAt, issues.id).limit(1);
    if (existing) return existing.id;
    const home = await issuesSvc.create(companyId, {
      title: HOME_TITLE,
      description: HOME_DESCRIPTION,
      status: "backlog",
      priority: "low",
      projectId,
      harnessKind: SMARTS_HOME_HARNESS_KIND,
      createdByUserId: null,
      createdByAgentId: null,
    }, tx);
    return home.id;
  }

  return {
    list,

    get: async (companyId: string, documentId: string, readCondition: SQL): Promise<Smart | null> =>
      (await list(companyId, { ids: [documentId], limit: 1 }, readCondition)).smarts[0] ?? null,

    /**
     * The caller has checked that this person may open the project. The quiet task and the Smart in it are made as one
     * step under the locks of the company and the project: whoever deletes the project meets both or neither, and two
     * people who press New at the same moment get one quiet task.
     */
    create: async (companyId: string, input: { title: string; projectId: string | null }, userId: string | null, readCondition: SQL) =>
      db.transaction(async (tx) => {
        // The company first, then the project: whoever makes an ordinary task takes them in this order too.
        await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("no key update");
        if (input.projectId && !await lockProjectRootMutation(tx, input.projectId)) throw notFound("Project not found");
        const issueId = await ensureHome(tx, companyId, input.projectId, readCondition);
        const { document } = await makeSmart(tx as unknown as Db, {
          issueId, companyId, title: input.title, key: `smart-${randomUUID()}`, userId });
        return { issueId, document };
      }),
  };
}
