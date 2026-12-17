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
  // The issue's runs (as the issue redaction reads them, run-secret-redaction.ts valuesForIssue, plus runs that name the
  // issue only as their native issue or task), and the live run.
  const issueRuns = issueId ? await executor.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId),
    or(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.nativeIssueId, issueId),
      sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${issueId}`, sql`${heartbeatRuns.contextSnapshot} ->> 'taskId' = ${issueId}`,
      sql`${heartbeatRuns.contextSnapshot} -> 'paperclipIssue' ->> 'id' = ${issueId}`),
  )) : [];
  const byRun = await registeredSecretValuesForRuns(db, input.companyId,
    [...(input.runId ? [input.runId] : []), ...issueRuns.map(row => row.id)]);
  const values = [...new Set([...byRun.values()].flat())].sort((left, right) => right.length - left.length);
  return <T>(value: T): T => redactRegisteredSecretValues(value, values);
}

/**
 * The fields of a heartbeat context that reach the provider as a person's or the task's text: the wake (its comment
 * previews), the full wake comment (sent whole to a Pi chat when its preview was clipped), the issue, the case, and the
 * task markdown. Masked with providerInputRedactor in place; a field that is absent stays absent.
 */
export const PROVIDER_CONTEXT_TEXT_KEYS = [
  "paperclipWake", "paperclipWakeComment", "paperclipIssue", "paperclipCase", "paperclipTaskCommunicationGuidance",
  "paperclipTaskMarkdown", "paperclipTaskMarkdownCompact", "paperclipTaskMarkdownAssignment", "paperclipTaskMarkdownAssignmentCompact",
] as const;

export async function maskProviderContext(db: Db, scope: { companyId: string; runId?: string | null; issueId?: string | null },
  context: Record<string, unknown>) {
  const fields = Object.fromEntries(PROVIDER_CONTEXT_TEXT_KEYS.filter(key => context[key] !== undefined && context[key] !== null)
    .map(key => [key, context[key]]));
  if (Object.keys(fields).length === 0) return;
  const masked = (await providerInputRedactor(db, scope))(fields);
  for (const [key, value] of Object.entries(masked)) context[key] = value;
}

/**
 * After the run's environment resolved and its values were registered: mask the provider-bound context again, and the
 * wake copies the task context returned before that (the completion contract's requirements are built from them,
 * runtime-selection.ts). Returns the masked copies.
 */
export async function maskProviderInputAfterEnvironment<Locals extends Record<string, unknown>>(db: Db,
  scope: { companyId: string; runId?: string | null; issueId?: string | null }, context: Record<string, unknown>, locals: Locals) {
  await maskProviderContext(db, scope, context);
  return (await providerInputRedactor(db, scope))(locals);
}
