import { and, eq, inArray, sql, type SQL } from "drizzle-orm";
import { decisions, executionWorkspaces, issueApprovals, issueComments, issueDocuments, issues, projects, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { issueReadSqlCondition, projectReadSqlCondition, type AuthorizationActor } from "./authorization.js";

/**
 * Ours. An entry of the activity log can hold words of a task that its reader may not open: the title of a task that another
 * one names or waits for, a branch that is named after a task, a note on a task's approval. They are stored with the entry, so
 * they are taken out when it is read. That it took place, with ids and the task's number, everybody may know (ISSUE-PRIVACY.md).
 *
 * Whether the reader may open a task is the task's own question: `mayOpen` gives issueReadSqlCondition's answer, over `issues`.
 */
type Entry = {
  entityType: string; entityId: string; details: Record<string, unknown> | null;
  /** What the list of agent actions looks up beside an entry about a task (agent-action-audit.ts). */
  entity?: { issue: { id: string; identifier: string | null; title: string | null } | null; comment: unknown; document: unknown };
};

/** An entry about a task, or about a comment or a document in it: its words are the task's, and it can name other tasks. */
const ABOUT_A_TASK: ReadonlySet<string> = new Set(["issue", "issue_comment", "issue_document"]);
/**
 * Entries that name the task somebody worked on, while their words are of something else: an agent, a skill, a project, a routine or a
 * record has its own page and its own rule. Any other kind that names a closed task keeps only ids, numbers and codes, also one
 * that is added later.
 */
const WORDS_OF_THEIR_OWN: ReadonlySet<string> = new Set(["agent", "company_skill", "project", "routine", "record", "record_database", "record_column", "record_view"]);
/** What an entry is about, where that belongs to a task and the entry doesn't always say to which. */
const BELONGS_TO_A_TASK = [
  { entityType: "issue_comment", from: issueComments, id: issueComments.id, task: issueComments.issueId, company: issueComments.companyId },
  { entityType: "issue_document", from: issueDocuments, id: issueDocuments.id, task: issueDocuments.issueId, company: issueDocuments.companyId },
  { entityType: "issue_document", from: issueDocuments, id: issueDocuments.documentId, task: issueDocuments.issueId, company: issueDocuments.companyId },
  { entityType: "approval", from: issueApprovals, id: issueApprovals.approvalId, task: issueApprovals.issueId, company: issueApprovals.companyId },
  { entityType: "decision", from: decisions, id: decisions.id, task: decisions.originIssueId, company: decisions.companyId },
  { entityType: "execution_workspace", from: executionWorkspaces, id: executionWorkspaces.id, task: executionWorkspaces.sourceIssueId, company: executionWorkspaces.companyId },
] as const;

const NAMES_A_TASK = /(?:^|[a-z])(?:issue|task)ids?$/i;
const HOLDS_WORDS = /title|name|label|text|body|snippet|excerpt|summary|quote|note|message|description|key|branch|path|reason|error|warning/i;
const FACT = /^(?:[a-z0-9]+(?:[_.:][a-z0-9]+)*|\d{4}-\d{2}-\d{2}T[\d:.]+Z|[A-Z][A-Z0-9]*-\d+)$/;
/** A list of the fields that somebody changed. It holds the product's own names for them, never what stands in them. */
const LISTS_FIELDS = /^changed(?:Keys|Fields)$/;
const FIELD = /^[a-z][A-Za-z0-9]*$/;
const isObject = (value: unknown): value is Record<string, unknown> => value !== null && typeof value === "object" && !Array.isArray(value);

/**
 * Each id in the details whose answer can change them, and whether the member that holds it says that it is a task's. `linkedOnly`: only what is
 * named with words of its own, as `{ id, … }`.
 */
function namedIds(value: unknown, linkedOnly: boolean, found = new Map<string, boolean>(), member = ""): Map<string, boolean> {
  if (typeof value === "string") {
    if (isUuidLike(value) && !(linkedOnly && member !== "id")) found.set(value.toLowerCase(), found.get(value.toLowerCase()) === true || NAMES_A_TASK.test(member));
  } else if (Array.isArray(value)) for (const entry of value) namedIds(entry, linkedOnly, found, member);
  else if (isObject(value)) for (const [key, entry] of Object.entries(value)) namedIds(entry, linkedOnly, found, key);
  return found;
}

/** The ids, numbers, times, codes and names of fields in these details. Every other text is dropped. */
function factsOf(value: unknown, member = ""): unknown {
  if (typeof value === "string") return isUuidLike(value) || (LISTS_FIELDS.test(member) ? FIELD.test(value) : !HOLDS_WORDS.test(member) && FACT.test(value)) ? value : undefined;
  if (Array.isArray(value)) return value.map(entry => factsOf(entry, member)).filter(entry => entry !== undefined);
  if (!isObject(value)) return value;
  return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, factsOf(entry, key)] as const).filter(([, entry]) => entry !== undefined));
}

/** The same for each task that is named with its words, as `{ id, identifier, title }`. The rest stays as it is, and untouched details stay the same object. */
function withoutLinkedWords<T>(value: T, isClosed: (id: string, isTask: boolean) => boolean): T {
  if (Array.isArray(value)) {
    const shown = value.map(entry => withoutLinkedWords(entry, isClosed));
    return shown.some((entry, index) => entry !== value[index]) ? shown as T : value;
  }
  if (!isObject(value)) return value;
  if (typeof value.id === "string" && isUuidLike(value.id) && isClosed(value.id.toLowerCase(), "identifier" in value)) return factsOf(value) as T;
  const shown = Object.entries(value).map(([key, entry]) => [key, withoutLinkedWords(entry, isClosed)] as const);
  return shown.some(([key, entry]) => entry !== (value as Record<string, unknown>)[key]) ? Object.fromEntries(shown) as T : value;
}

/**
 * These entries as one reader gets them, in their order. An entry that loses nothing stays the same object, and so does the list.
 * One statement for all of them, and no question where they say nothing about a task. A task that is gone opens to nobody.
 */
export async function withoutClosedTaskWords<T extends Entry>(db: Pick<Db, "execute">, companyId: string, mayOpen: () => SQL<boolean> | Promise<SQL<boolean>>, entries: T[]): Promise<T[]> {
  const named = entries.map(({ entityType, details }) => namedIds(details, ABOUT_A_TASK.has(entityType) || WORDS_OF_THEIR_OWN.has(entityType)));
  const ofKind = (entityType: string) => entries.filter(entry => entry.entityType === entityType && (entry.details || entry.entity?.issue)).map(entry => entry.entityId);
  const withWords = (entityType: string) => ofKind(entityType).filter(isUuidLike);
  const ids = [...new Set([...named.flatMap(found => [...found.keys()]), ...withWords("issue")])];
  const uuids = (values: readonly string[]) => sql`${`{${values.join(",")}}`}::uuid[]`;
  const belonging = BELONGS_TO_A_TASK.flatMap(({ entityType, from, id, task, company }) => {
    const asked = withWords(entityType);
    return asked.length === 0 ? [] : [sql`select ${id}, ${task} from ${from} where ${company} = ${companyId}::uuid and ${id} = any(${uuids(asked)})`];
  });
  const isAsked = ids.length > 0 || belonging.length > 0;
  if (!isAsked && [...ABOUT_A_TASK].every(entityType => ofKind(entityType).length === 0)) return entries;
  // An entry can name its task by the number that its caller used. No page finds that task, so there is nobody to ask.
  const rows = (!isAsked ? [] : await db.execute(sql`select asked.place, coalesce(${await mayOpen()}, false) as open
    from (${sql.join([sql`select id, id from unnest(${uuids(ids)}) id`, ...belonging], sql` union all `)}) asked(place, task)
    join ${issues} on ${issues.id} = asked.task and ${issues.companyId} = ${companyId}::uuid`)) as unknown as Array<{ place: string; open: boolean }>;
  const closed = new Set(rows.filter(row => !row.open).map(row => row.place)), onRecord = new Set(rows.map(row => row.place));
  const isClosed = (id: string, isTask: boolean) => closed.has(id) || (isTask && !onRecord.has(id));
  const shown = entries.map((entry, index): T => {
    const { entityType, entityId, details, entity } = entry, isAboutATask = ABOUT_A_TASK.has(entityType);
    if (!details && !entity?.issue) return entry;
    if (isAboutATask && isClosed(entityId.toLowerCase(), true)) return { ...entry, details: null, ...(entity?.issue ? { entity: { issue: { ...entity.issue, title: null }, comment: null, document: null } } : {}) } as T;
    if (!isAboutATask && !WORDS_OF_THEIR_OWN.has(entityType) && (closed.has(entityId.toLowerCase()) || [...named[index]!].some(([id, isTask]) => isClosed(id, isTask)))) return { ...entry, details: details && factsOf(details) } as T;
    const left = withoutLinkedWords(details, isClosed);
    return left === details ? entry : { ...entry, details: left };
  });
  return shown.some((entry, index) => entry !== entries[index]) ? shown : entries;
}

/** Whether these details hold anything but ids. */
const saysMore = (details: Entry["details"]) => Object.values(details ?? {}).some(value => value !== null && !(typeof value === "string" && isUuidLike(value)));

/** An entry about a project that the reader may not open, or that is gone, says that it took place, and nothing of the project. */
async function withoutClosedProjectWords<T extends Entry>(db: Db, actor: AuthorizationActor, companyId: string, entries: T[]): Promise<T[]> {
  const isAsked = (entry: Entry) => entry.entityType === "project" && saysMore(entry.details);
  const ids = [...new Set(entries.filter(isAsked).map(entry => entry.entityId).filter(isUuidLike))];
  if (!entries.some(isAsked)) return entries;
  const open = new Set(ids.length === 0 ? [] : (await db.select({ id: projects.id }).from(projects)
    .where(and(eq(projects.companyId, companyId), inArray(projects.id, ids), await projectReadSqlCondition(db, actor)))).map(row => row.id));
  const shown = entries.map(entry => isAsked(entry) && !open.has(entry.entityId.toLowerCase()) ? { ...entry, details: null } : entry);
  return shown.some((entry, index) => entry !== entries[index]) ? shown : entries;
}

/** Both questions at once: what this reader gets of the words of tasks and projects in these entries. */
export async function withoutClosedWords<T extends Entry>(db: Db, actor: AuthorizationActor, companyId: string, entries: T[]): Promise<T[]> {
  return withoutClosedProjectWords(db, actor, companyId, await withoutClosedTaskWords(db, companyId, () => issueReadSqlCondition(db, actor), entries));
}
