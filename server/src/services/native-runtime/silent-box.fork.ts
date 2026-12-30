import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, nativeHarnessBackups, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { reusableSandboxBackupState } from "../reusable-sandbox-resume-replacement.js";
import { REPLACE_BEFORE_REUSE_KEY, REPLACE_BEFORE_REUSE_SCHEMA, type ReplaceBeforeReuseMarker } from "./predecessor-retirement.js";

/** Fork: the second start in a row fell because its computer gave no answer. The next one then takes another computer, by the marker
 * that already asks for one, and goes on from the save. Only if that save is the last turn's own: otherwise the newest turn lives in
 * the silent computer alone, and the next start asks there again. Once for one saved turn: another new computer doesn't cure a
 * provider that answers nobody. The replacement itself still checks that the files are saved. */
export async function leaveSilentBox(db: Db, run: { runId: string; companyId: string }, leaseId: string | null | undefined): Promise<void> {
  if (!leaseId) return;
  const held = and(eq(environmentLeases.companyId, run.companyId), eq(environmentLeases.id, leaseId), eq(environmentLeases.heartbeatRunId, run.runId));
  const [row] = await db.select({ lease: environmentLeases, writer: nativeHarnessBackups.runId }).from(environmentLeases)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.runId)))
    .innerJoin(nativeHarnessBackups, and(eq(nativeHarnessBackups.companyId, run.companyId), eq(nativeHarnessBackups.status, "current"),
      sql`${nativeHarnessBackups.runId}::text = ${heartbeatRuns.contextSnapshot}#>>'{preTurnRetrySession,lastRunId}'`))
    .where(and(held, sql`not exists (select 1 from environment_leases earlier where earlier.company_id = ${run.companyId}
      and earlier.issue_id = ${environmentLeases.issueId}
      and earlier.metadata#>>'{replaceBeforeReuse,predecessorRunId}' = ${nativeHarnessBackups.runId}::text)`)).limit(1);
  if (!row || await reusableSandboxBackupState(db, row.lease as Parameters<typeof reusableSandboxBackupState>[1], row.writer) !== "current") return;
  const marker: ReplaceBeforeReuseMarker = { schema: REPLACE_BEFORE_REUSE_SCHEMA, runId: run.runId, predecessorRunId: row.writer,
    recordedAt: new Date().toISOString() };
  await db.update(environmentLeases).set({ metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb)
    || ${JSON.stringify({ [REPLACE_BEFORE_REUSE_KEY]: marker })}::jsonb`, updatedAt: new Date() }).where(held);
  logger.warn({ runId: run.runId, leaseId }, "a computer gave no answer to two starts in a row; the next one goes on from the save in another");
}
