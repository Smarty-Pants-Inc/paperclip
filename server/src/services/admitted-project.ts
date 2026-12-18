import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, issues, type Db } from "@paperclipai/db";

export const ADMITTED_PROJECT_ID_KEY = "admittedProjectId";

/** Placement follows the live task. Environment and grants follow the project
 * the server admitted, including an explicit null for a task without a project.
 * Only runs from before this field was introduced have an undefined binding. */
export function admittedProjectOf(context: Record<string, unknown>): string | null | undefined {
  if (!Object.hasOwn(context, ADMITTED_PROJECT_ID_KEY)) return undefined;
  const value = context[ADMITTED_PROJECT_ID_KEY];
  return typeof value === "string" && value.trim() ? value : null;
}

// Keep the JSON null until after coalesce: only an absent key uses the legacy project.
const admittedProjectSql = () => sql`${heartbeatRuns.contextSnapshot} -> ${sql.raw(`'${ADMITTED_PROJECT_ID_KEY}'`)}`;
export function runAdmittedProjectIdSql() {
  const project = sql`coalesce(${admittedProjectSql()}, ${heartbeatRuns.contextSnapshot} -> 'projectId')`;
  return sql<string | null>`case when jsonb_typeof(${project}) = 'string' then ${project} #>> '{}' end`;
}

export function runAdmittedNoProjectSql() {
  return sql<boolean>`coalesce((${admittedProjectSql()}) = 'null'::jsonb, false)`;
}

/** Mint a new run's binding from the locked task, never the caller or a previous wake. */
export function admissionSnapshot(context: Record<string, unknown>, projectId: string | null) {
  const { projectId: _previous, ...rest } = context;
  return { ...rest, ...(projectId ? { projectId } : {}), [ADMITTED_PROJECT_ID_KEY]: projectId };
}

/** Recovery and promoted wakes create new runs. Serialize with edits even on
 * the paths that do not already hold the issue admission lock. */
export async function newRunSnapshot(tx: Pick<Db, "select">, companyId: string, issueId: string | null,
  context: Record<string, unknown>) {
  if (!issueId) return context;
  const [task] = await tx.select({ projectId: issues.projectId }).from(issues)
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("share");
  return admissionSnapshot(context, task?.projectId ?? null);
}
