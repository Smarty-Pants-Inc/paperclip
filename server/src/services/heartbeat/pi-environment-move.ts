import { and, eq } from "drizzle-orm";
import { heartbeatRuns, nativeHarnessBackups, type Db } from "@paperclipai/db";
import { hasIdleWarmNativeOwnerOfRun } from "../native-runtime/native-session-executor.js";

/**
 * Categories a move to another environment may change while a Pi conversation is
 * kept. The environment itself must be among them. Plain values and secrets of
 * the new environment reach the conversation as a cold resume's launch inputs.
 */
const PI_ENVIRONMENT_MOVE_CATEGORIES = new Set(["environment", "envBindings", "secrets"]);

const record = (value: unknown): Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/**
 * A Pi task session survives a move to another environment of the same driver
 * when the provider state of its last run is saved: a current harness backup
 * of that run, or an idle warm owner of that run in this process, which the next
 * run retires (saving the last turn) before it restores the conversation on the
 * new sandbox. Otherwise the move resets the session as before.
 */
export async function piEnvironmentMoveKeepsSession(db: Db, input: {
  companyId: string;
  agentId: string;
  issueId: string | null;
  lastRunId: string | null;
  changedCategories: readonly string[];
  reasons: readonly string[];
  storedVersionMatches: boolean;
  selectedEnvironmentDriver: string | null;
}): Promise<boolean> {
  if (!input.lastRunId || !input.issueId || !input.storedVersionMatches || input.reasons.length !== 1) return false;
  if (!input.changedCategories.includes("environment")
    || !input.changedCategories.every(category => PI_ENVIRONMENT_MOVE_CATEGORIES.has(category))) return false;
  const [lastRun] = await db.select({ contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, input.lastRunId), eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.agentId, input.agentId)));
  const previousDriver = record(record(lastRun?.contextSnapshot).paperclipEnvironment).driver;
  if (typeof previousDriver !== "string" || previousDriver !== input.selectedEnvironmentDriver) return false;
  if (hasIdleWarmNativeOwnerOfRun({ companyId: input.companyId, agentId: input.agentId, issueId: input.issueId,
    runId: input.lastRunId })) return true;
  const [backup] = await db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups)
    .where(and(eq(nativeHarnessBackups.companyId, input.companyId), eq(nativeHarnessBackups.issueId, input.issueId),
      eq(nativeHarnessBackups.runId, input.lastRunId), eq(nativeHarnessBackups.status, "current"))).limit(1);
  return Boolean(backup);
}
