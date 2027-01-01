import { and, eq, or, sql, type SQL } from "drizzle-orm";
import { issues, type Db } from "@paperclipai/db";
import { isUuidLike, normalizeIssueIdentifier } from "@paperclipai/shared";
import { inUuidArray } from "../database-id-filter.js";

type ActivityRow = {
  entityType: string;
  details: unknown;
  entity?: { issue: { id: string } | null };
};

// Use the structure of the reference, not the event name. A bare parentId on
// a folder, for example, names a folder. Only on a task does it name a task.
const taskReference = /(?:Issue|Task)(?:Id|Identifier|Number)?s?$/i;
const taskSummary = /(?:Issue|Task)s?$/i;

function visit(value: unknown, onIssue: boolean, hidden: (id: string) => boolean, key = ""): unknown {
  if (Array.isArray(value)) {
    return value.map(item => visit(item, onIssue, hidden, key)).filter(item => item !== undefined);
  }
  if (typeof value === "string") {
    const reference = taskReference.test(key) || key === "taskKey" || (onIssue && /^(?:parent|requestedParent)Id$/.test(key));
    return reference && hidden(value) ? undefined : value;
  }
  if (!value || typeof value !== "object") return value;
  const fields = value as Record<string, unknown>;
  // Depth adjustments name both parents as { id, identifier } rather than parentId.
  if (taskSummary.test(key) || (onIssue && (key === "requestedParent" || key === "effectiveParent"))) {
    const ref = fields.id ?? fields.identifier;
    if (typeof ref === "string" && hidden(ref)) return undefined;
  }

  let result = fields;
  for (const [name, item] of Object.entries(fields)) {
    const next = visit(item, onIssue, hidden, name);
    if (next === item) continue;
    if (result === fields) result = { ...fields };
    if (next !== undefined) {
      result[name] = next;
      continue;
    }
    delete result[name];
    // sourceIssueId can have either sourceIssueIdentifier or sourceIdentifier.
    const stem = name.replace(/(?:Id|Identifier|Number)$/, "");
    const short = stem.replace(/(?:Issue|Task)$/i, "");
    for (const prefix of [stem, short]) {
      if (!prefix) continue;
      for (const suffix of ["Identifier", "Number", "Title"]) delete result[prefix + suffix];
    }
    // A bare title belongs to the entry (for example a project), not to
    // every issueId beside it. Only a task-number label marks a bare summary.
    if (!onIssue && !short && typeof fields.identifier === "string" && normalizeIssueIdentifier(fields.identifier)) {
      delete result.identifier;
      if (!("issueTitle" in fields || "taskTitle" in fields)) delete result.title;
    }
  }
  return result;
}

/** Share one company-scoped lookup across detail references and audit snippets.
 * A missing task has no readable row. Reuse the feed's actor predicate. */
export async function redactActivityTasks<T extends ActivityRow>(
  db: Db, companyId: string, rows: T[], readCondition: SQL<boolean> | (() => Promise<SQL<boolean>>),
): Promise<T[]> {
  const ids = new Set<string>();
  const identifiers = new Set<string>();
  function collect(ref: string) {
    if (isUuidLike(ref)) ids.add(ref.trim().toLowerCase());
    else if (normalizeIssueIdentifier(ref)) identifiers.add(ref.trim());
    return false;
  }
  for (const row of rows) {
    if (row.entity?.issue) collect(row.entity.issue.id);
    visit(row.details, row.entityType === "issue", collect);
  }
  if (!ids.size && !identifiers.size) return rows;
  const names = [...identifiers].flatMap(name => [name, name.toUpperCase()]);
  const readable = await db.select({ id: issues.id, identifier: issues.identifier }).from(issues).where(and(
    eq(issues.companyId, companyId),
    or(
      ids.size ? inUuidArray(issues.id, [...ids]) : undefined,
      names.length ? sql`${issues.identifier} = any(${sql.param(names)}::text[])` : undefined,
    ),
    typeof readCondition === "function" ? await readCondition() : readCondition,
  ));
  const visibleNames = new Set(readable.map(row => row.identifier?.toUpperCase()));
  for (const row of readable) ids.delete(row.id);
  for (const name of identifiers) if (visibleNames.has(name.toUpperCase())) identifiers.delete(name);
  if (!ids.size && !identifiers.size) return rows;
  const hidden = (ref: string) => ids.has(ref.trim().toLowerCase()) || identifiers.has(ref.trim());
  return rows.map(row => row.entity?.issue && hidden(row.entity.issue.id)
    ? { ...row, details: null, entity: { issue: null, comment: null, document: null } }
    : { ...row, details: visit(row.details, row.entityType === "issue", hidden) });
}
