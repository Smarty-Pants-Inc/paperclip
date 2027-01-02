import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { parseObject } from "../adapters/utils.js";

/**
 * Which project a run's budget checks read.
 *
 * A run is charged, held and checked against the project it is prepared in when its provider work starts. Until then
 * it follows its task: a task that moved takes the run with it, whatever project the run's context or a caller names.
 * From the provider handoff on, the run keeps the project its ledger was opened under, wherever its task goes.
 */
type RunBudgetSource = Pick<typeof heartbeatRuns.$inferSelect, "contextSnapshot" | "usageJson" | "resultJson">;

const text = (value: unknown) => typeof value === "string" && value.trim() ? value.trim() : null;

/** The dispatch gate handed this run to its provider. A launch refused after the handoff and parked to be prepared
 * again (configuration supersession) started no provider work. */
export function runProviderWorkHandedOff(run: Pick<RunBudgetSource, "usageJson" | "resultJson">): boolean {
  return Boolean(parseObject(run.usageJson?.budgetDispatch).handedOffAt)
    && parseObject(run.resultJson?.configurationSupersession).state !== "cleanup_pending";
}

/** `task` is the run's task row as it is now; null when the run has none. */
export function runBudgetProjectId(run: RunBudgetSource, task: { projectId: string | null } | null): string | null {
  if (runProviderWorkHandedOff(run) && run.usageJson?.ledgerScope) return text(parseObject(run.usageJson.ledgerScope).projectId);
  return task ? task.projectId : text(run.contextSnapshot?.projectId);
}

/** `runBudgetProjectId` for a query that left-joins the run's task as `issues`. */
export const runBudgetProjectIdSql = sql<string | null>`case
  when ${heartbeatRuns.usageJson} #>> '{budgetDispatch,handedOffAt}' is not null
    and jsonb_typeof(${heartbeatRuns.usageJson}->'ledgerScope') = 'object'
    and ${heartbeatRuns.resultJson} #>> '{configurationSupersession,state}' is distinct from 'cleanup_pending'
    then ${heartbeatRuns.usageJson}->'ledgerScope'->>'projectId'
  when ${issues.id} is not null then ${issues.projectId}::text
  else ${heartbeatRuns.contextSnapshot}->>'projectId' end`;

/** The project a task is in now; undefined when the id names no task of this company. */
export async function readTaskProject(db: Pick<Db, "select">, companyId: string, issueId: string | null) {
  if (!issueId || !isUuidLike(issueId)) return undefined;
  const [task] = await db.select({ projectId: issues.projectId }).from(issues)
    .where(and(eq(issues.id, issueId), eq(issues.companyId, companyId)));
  return task;
}
