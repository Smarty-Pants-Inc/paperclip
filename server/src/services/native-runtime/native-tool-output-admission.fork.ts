import { and, eq, inArray } from "drizzle-orm";
import { heartbeatRuns, nativeToolOutputAdmissions as admissions, type Db } from "@paperclipai/db";
import { nativeRunnerCheckpointError, type DurablePrpCheckpoint } from "../../vendor/paperclip-runner/index.js";

type Admission = Readonly<Omit<typeof admissions.$inferInsert, "companyId" | "committedAt">>;
export type AdmissionCheckpoint = DurablePrpCheckpoint & { readonly toolOutputAdmissions?: readonly Admission[] };

/** Append the original input identity inside the fenced checkpoint transaction.
 * A checkpoint reset can repeat an admission, never change or remove it. */
export async function persistToolOutputAdmissions(
  tx: Parameters<Parameters<Db["transaction"]>[0]>[0],
  owner: { companyId: string; issueId: string; runId: string },
  checkpoint: AdmissionCheckpoint,
) {
  const inputs = checkpoint.toolOutputAdmissions;
  if (!inputs?.length) return;
  const { companyId, issueId, runId } = owner;
  const { normalizedSessionId, runnerInstanceId } = checkpoint.recoveryEvidence;
  const mismatch = () => nativeRunnerCheckpointError("native_runner_checkpoint_binding_mismatch");
  const [bound] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.id, runId),
    eq(heartbeatRuns.nativeSessionId, normalizedSessionId), eq(heartbeatRuns.runnerInstanceId, runnerInstanceId),
  ));
  if (!bound || !checkpoint.changedRecords.size) throw mismatch();

  const rows = inputs.map(input => {
    if (input.runId !== runId || input.normalizedSessionId !== normalizedSessionId || input.runnerInstanceId !== runnerInstanceId) {
      throw mismatch();
    }
    const { sourceEventId, callId, operationId, turnId, itemId } = input;
    if (![sourceEventId, callId, operationId, turnId, itemId].every(id => typeof id === "string" && id.length)) throw mismatch();
    return { companyId, runId, normalizedSessionId, runnerInstanceId, sourceEventId, callId, operationId, turnId, itemId,
      inputDigest: input.inputDigest.replace(/^sha256:/, ""), inputEventSha256: input.inputEventSha256.replace(/^sha256:/, "") };
  });
  const inserted = await tx.insert(admissions).values(rows).onConflictDoNothing().returning({ id: admissions.sourceEventId });
  if (inserted.length === rows.length) return;

  const stored = await tx.select().from(admissions).where(and(eq(admissions.companyId, companyId), eq(admissions.runId, runId),
    inArray(admissions.sourceEventId, rows.map(row => row.sourceEventId))));
  const bySource = new Map(stored.map(row => [row.sourceEventId, row]));
  for (const row of rows) {
    const prior = bySource.get(row.sourceEventId);
    if (!prior || Object.entries(row).some(([field, value]) => prior[field as keyof typeof row] !== value)) throw mismatch();
  }
}
