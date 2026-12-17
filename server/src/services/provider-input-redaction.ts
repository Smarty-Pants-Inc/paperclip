import { and, eq, or, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { redactRegisteredSecretValues, registeredSecretValuesForRuns } from "./run-secret-redaction.js";

/**
 * Ours: the masker for a person's input on its way to a provider: a wake's own comments, the messages a run's first turn
 * takes, a goal-comment steer and a question's answers. It masks, as one set and longest first, every value registered for the issue's runs and for the
 * live run, in BOTH registries (paperclipSecretRedactions, and paperclipOutputSecretRedactions: a run's resolved
 * environment secrets). It throws when that cannot be done: no run and no issue, a malformed registry (read strictly, never
 * as empty) or a failed decryption. Callers then send nothing and keep the input on its normal queued path, or fail the
 * preparation of a wake rather than send an unmasked copy.
 */
export async function providerInputRedactor(db: Db, input: {
  companyId: string;
  /** The live run the text goes to, when known. */
  runId?: string | null;
  /** The run's issue, when known; otherwise read from the run. */
  issueId?: string | null;
}): Promise<<T>(value: T) => T> {
  // Every read uses this one connection: a caller inside a transaction passes it, so no second pool connection waits
  // on the locks it holds.
  const executor = db;
  let issueId = input.issueId ?? null;
  if (input.runId) {
    const [run] = await executor.select({ contextSnapshot: heartbeatRuns.contextSnapshot, nativeIssueId: heartbeatRuns.nativeIssueId,
      issueId: heartbeatRuns.issueId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)));
    // A run that is not (or no longer) there leaves the issue's runs; with no issue either, nothing can be masked.
    if (!run && !issueId) throw new Error("provider_input_run_unavailable");
    const context = (run?.contextSnapshot ?? {}) as Record<string, unknown>;
    issueId ??= typeof context.issueId === "string" ? context.issueId
      : typeof context.taskId === "string" ? context.taskId : run?.nativeIssueId ?? run?.issueId ?? null;
  }
  if (!input.runId && !issueId) throw new Error("provider_input_scope_unavailable");
  // The issue's runs as the issue redaction reads them (run-secret-redaction.ts valuesForIssue), and the live run.
  const issueRuns = issueId ? await executor.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId),
    or(eq(heartbeatRuns.issueId, issueId), sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${issueId}`,
      sql`${heartbeatRuns.contextSnapshot} -> 'paperclipIssue' ->> 'id' = ${issueId}`),
  )) : [];
  const byRun = await registeredSecretValuesForRuns(db, input.companyId,
    [...(input.runId ? [input.runId] : []), ...issueRuns.map(row => row.id)]);
  const values = [...new Set([...byRun.values()].flat())].sort((left, right) => right.length - left.length);
  return <T>(value: T): T => redactRegisteredSecretValues(value, values);
}
