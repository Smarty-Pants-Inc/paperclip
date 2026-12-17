import { and, desc, eq, gt, sql, ne, or, inArray } from "drizzle-orm";
import { activityLog, heartbeatRuns, toolInvocations, type Db } from "@paperclipai/db";
import { getSecretProvider } from "../secrets/provider-registry.js";
import { recoveryRunAncestry } from "./recovery-run-ancestry.js";

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

export const RUNNER_API_COMPLETED_ACTION = "runner.api_completed";
/** Written by middleware/runner-call-outcome.ts when a keyed request arrives, before its route runs. */
export const RUNNER_API_RECEIVED_ACTION = "runner.api_received";

type PathParams = Record<string, string>;

const pathParamsOf = (value: unknown): PathParams | null => {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const params: PathParams = {};
  for (const [name, param] of Object.entries(value)) {
    if (typeof param !== "string") return null;
    params[name] = param;
  }
  return params;
};

const sameTarget = (a: PathParams, b: PathParams) => {
  const names = Object.keys(a).sort();
  const other = Object.keys(b).sort();
  return names.length === other.length && names.every((name, index) => name === other[index] && a[name] === b[name]);
};

/** The target an uncertain receipt was aimed at: its own pathParams, else the pathParams of the source
 * run's runner.api_called row for the same request. Null when neither exists (the whole operation fences). */
async function receiptTarget(db: Db, companyId: string, sourceId: string, receipt: Record<string, unknown>): Promise<PathParams | null> {
  const own = pathParamsOf(receipt.pathParams);
  if (own) return own;
  if (typeof receipt.digest !== "string" || typeof receipt.operationId !== "string") return null;
  const [called] = await db.select({ details: activityLog.details }).from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.runId, sourceId), eq(activityLog.action, "runner.api_called"),
    sql`${activityLog.details}->>'requestFingerprint' = ${receipt.digest}`,
    sql`${activityLog.details}->>'operationId' = ${receipt.operationId}`,
  )).orderBy(desc(activityLog.createdAt)).limit(1);
  return pathParamsOf(record(called?.details).pathParams);
}

/** What the refusal says. The lifting conditions match settleUnknownApiReceipt below. */
function unknownApiOutcome(sourceRunId: string, receipt: Record<string, unknown>, target: PathParams | null, settles: boolean) {
  const operation = String(receipt.operationId);
  const aimed = target ? `${operation} on ${JSON.stringify(target)}` : `${operation} (its target was not recorded)`;
  const lifts = [
    ...(receipt.arrival === "marked" ? ["that run ends with no record that the call reached the server"] : []),
    "the server records the call's result",
    "a board user comments on or changes this task after that run ended",
  ];
  return { ok: false, status: null, error: "api_outcome_unknown", outcome: "unknown", priorRunId: sourceRunId, priorOperationId: operation,
    priorTarget: target,
    guidance: `An earlier call of run ${sourceRunId}, ${aimed}, may already have applied. This refuses the same operation ${target ? "on the same target" : "on every target"}`
      + (settles ? ` until ${lifts.join(", or ")}.` : ".")
      + " Reading the current state does not lift it. Independent work, reads and other operations remain available." };
}

async function settleUnknownApiReceipt(db: Db, input: { companyId: string; issueId: string },
  source: { id: string; finishedAt: Date | null }, callKey: string, receipt: Record<string, unknown>,
): Promise<"fenced" | "superseded" | "rejected" | { status: number }> {
  const [outcome] = await db.select({ details: activityLog.details }).from(activityLog).where(and(
    eq(activityLog.companyId, input.companyId), eq(activityLog.runId, source.id),
    eq(activityLog.action, RUNNER_API_COMPLETED_ACTION), sql`${activityLog.details}->>'callKey' = ${callKey}`,
  )).orderBy(desc(activityLog.createdAt)).limit(1);
  const status = record(outcome?.details).status;
  if (typeof status === "number" && status >= 200 && status < 300) return { status };
  if (typeof status === "number" && status >= 400 && status < 500 && status !== 408) return "rejected";
  if (!source.finishedAt) return "fenced";
  // A marked call is recorded as arrived before its route runs, and a request from a finished run never
  // reaches a route. A finished run with no arrival row therefore did not send the call: not sent, no fence.
  if (receipt.arrival === "marked") {
    const [arrived] = await db.select({ id: activityLog.id }).from(activityLog).where(and(
      eq(activityLog.companyId, input.companyId), eq(activityLog.runId, source.id),
      eq(activityLog.action, RUNNER_API_RECEIVED_ACTION), sql`${activityLog.details}->>'callKey' = ${callKey}`,
    )).limit(1);
    if (!arrived) return "rejected";
  }
  const [human] = await db.select({ id: activityLog.id }).from(activityLog).where(and(
    eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"),
    eq(activityLog.entityId, input.issueId), eq(activityLog.actorType, "user"),
    inArray(activityLog.action, ["issue.updated", "issue.comment_added"]),
    gt(activityLog.createdAt, source.finishedAt),
  )).limit(1);
  return human ? "superseded" : "fenced";
}

/** Generic upstream tools have no common authoritative result-query protocol.
 * Preserve their uncertain mutation fence across recovery. Exact publication
 * protocols can reconcile through their existing owner instead. No transcript
 * assertion or new call/idempotency key clears an old uncertain operation. */
export async function unresolvedRecoveryToolInvocation(db: Db, input: {
  companyId: string; issueId: string; runId: string; connectionId: string;
  toolName: string; risk: string;
}): Promise<string | null> {
  if (input.risk === "read") return null;
  const ancestry = await recoveryRunAncestry({ db, companyId: input.companyId,
    issueId: input.issueId, sourceRunIds: [input.runId] });
  if (!ancestry.some(source => source.id !== input.runId)) return null;
  const [prior] = await db.select({ id: toolInvocations.id }).from(toolInvocations)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, toolInvocations.runId),
      eq(heartbeatRuns.companyId, input.companyId)))
    .where(and(eq(toolInvocations.companyId, input.companyId), eq(toolInvocations.issueId, input.issueId),
      eq(toolInvocations.connectionId, input.connectionId), eq(toolInvocations.toolName, input.toolName),
      ne(toolInvocations.runId, input.runId),
      sql`${toolInvocations.riskLevel} is distinct from 'read'`,
      inArray(toolInvocations.status, ["executing", "failed", "timed_out"]),
      sql`${toolInvocations.startedAt} is not null`,
      sql`${heartbeatRuns.createdAt} < (select created_at from heartbeat_runs
        where id = ${input.runId} and company_id = ${input.companyId})`,
    )).limit(1);
  return prior?.id ?? null;
}

/** Keep the mutation fence across provider/session replacement. Read operations
 * and unrelated operations remain available for authoritative reconciliation. */
export async function priorRecoveryApiReceipt(db: Db, input: {
  companyId: string; issueId: string; runId: string; operationId: string; digest: string;
  /** The call's target. An uncertain receipt fences only a call with the same pathParams; without it, the whole operation. */
  pathParams?: PathParams;
}): Promise<Record<string, unknown> | null> {
  // Start at the current run so persisted automatic retry edges inherit the
  // same protection as a deliberate Retry or explicit continuation receipt.
  const ancestry = new Set((await recoveryRunAncestry({ db, companyId: input.companyId,
    issueId: input.issueId, sourceRunIds: [input.runId] }))
    .map(source => source.id).filter(id => id !== input.runId));
  if (!ancestry.size) return null;
  const sources = await db.select({ id: heartbeatRuns.id, result: heartbeatRuns.resultJson,
    finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId),
    sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text,
      ${heartbeatRuns.contextSnapshot}->>'issueId') = ${input.issueId}`,
    ne(heartbeatRuns.id, input.runId),
    or(inArray(heartbeatRuns.id, [...ancestry]),
      sql`${heartbeatRuns.createdAt} < (select created_at from heartbeat_runs where id = ${input.runId})`)));
  let completed: Record<string, unknown> | null = null;
  for (const source of sources) {
    for (const [callKey, value] of Object.entries(record(source.result?.apiToolReceipts))) {
      const receipt = record(value);
      if (receipt.operationId !== input.operationId) continue;
      const result = receipt.encryptedResult
        ? record(JSON.parse(await getSecretProvider("local_encrypted").resolveVersion({ material: record(receipt.encryptedResult), externalRef: null })))
        : record(receipt.result);
      // An uncertain receipt fences a later call only for the same operation and the same target.
      const fence = async (settles: boolean) => {
        const target = await receiptTarget(db, input.companyId, source.id, receipt);
        if (target && input.pathParams && !sameTarget(target, input.pathParams)) return null;
        return { state: "pending", result: unknownApiOutcome(source.id, receipt, target, settles) };
      };
      if (receipt.state !== "completed" || result.outcome === "unknown" || result.error === "api_outcome_unknown") {
        const settlement = await settleUnknownApiReceipt(db, input, source, callKey, receipt);
        if (settlement === "fenced") {
          const fenced = await fence(true);
          if (fenced) return fenced;
          continue;
        }
        if (typeof settlement === "object" && ancestry.has(source.id) && receipt.digest === input.digest) {
          completed = { digest: receipt.digest, operationId: receipt.operationId, state: "completed",
            result: { ok: true, status: settlement.status, operationId: receipt.operationId, outcome: "applied",
              guidance: "An earlier attempt of this exact call was applied. Read the current state for its result." } };
        }
        continue;
      }
      // A completed HTTP request is not necessarily a completed effect. A
      // definite client rejection may be retried after the user fixes its cause.
      // Preserve the transport owner's uncertainty classification above.
      if (result.ok === false && typeof result.status === "number" &&
          result.status >= 400 && result.status < 500 && result.status !== 408) continue;
      if (result.ok !== true) {
        const fenced = await fence(false);
        if (fenced) return fenced;
        continue;
      }
      // Successful effects belong to their original intent, not every later
      // request on this task. Uncertain effects above retain their wider fence.
      if (ancestry.has(source.id) && receipt.digest === input.digest) completed = receipt;
    }
  }
  return completed;
}
