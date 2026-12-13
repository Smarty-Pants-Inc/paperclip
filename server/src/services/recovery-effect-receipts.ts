import { and, desc, eq, gt, sql, ne, or, inArray } from "drizzle-orm";
import { activityLog, heartbeatRuns, issues, toolInvocations, type Db } from "@paperclipai/db";
import { isUuidLike, issueDocumentKeySchema, normalizeIssueIdentifier } from "@paperclipai/shared";
import { getSecretProvider } from "../secrets/provider-registry.js";
import { recoveryRunAncestry } from "./recovery-run-ancestry.js";

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

export const RUNNER_API_COMPLETED_ACTION = "runner.api_completed";

const UNKNOWN_API_OUTCOME = { ok: false, status: null, error: "api_outcome_unknown", outcome: "unknown",
  guidance: "An earlier attempt of this operation may already have applied. Read the current state, and do not repeat the change if it is already there. Independent work and reads remain available." };

async function settleUnknownApiReceipt(db: Db, input: { companyId: string; issueId: string },
  source: { id: string; finishedAt: Date | null }, callKey: string,
): Promise<"fenced" | "superseded" | "rejected" | { status: number }> {
  const [outcome] = await db.select({ details: activityLog.details }).from(activityLog).where(and(
    eq(activityLog.companyId, input.companyId), eq(activityLog.runId, source.id),
    eq(activityLog.action, RUNNER_API_COMPLETED_ACTION), sql`${activityLog.details}->>'callKey' = ${callKey}`,
  )).orderBy(desc(activityLog.createdAt)).limit(1);
  const status = record(outcome?.details).status;
  if (typeof status === "number" && status >= 200 && status < 300) return { status };
  if (typeof status === "number" && status >= 400 && status < 500 && status !== 408) return "rejected";
  if (!source.finishedAt) return "fenced";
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

/** The route target of a runner API call, as its routes resolve it: issues by
 * id or identifier, document keys normalized, the default company filled in,
 * and any other parameter only as a UUID. Null when any part is unresolvable. */
async function canonicalApiTarget(db: Db, companyId: string, operationId: string,
  pathParams: unknown): Promise<string | null> {
  if (!pathParams || typeof pathParams !== "object" || Array.isArray(pathParams)) return null;
  const path = operationId.slice(operationId.indexOf(" ") + 1);
  const params: Record<string, unknown> = { ...(pathParams as Record<string, unknown>) };
  if (path.includes("{companyId}")) params.companyId ??= companyId;
  const names = [...path.matchAll(/(?:^|\/)([^/{}]*)\/\{([^}]+)\}/g)].map(match => ({ resource: match[1], name: match[2] }));
  if (Object.keys(params).some(name => !names.some(entry => entry.name === name))) return null;
  const target: Record<string, string> = {};
  for (const { resource, name } of names) {
    const raw = params[name];
    if (typeof raw !== "string" || !raw.trim()) return null;
    const value = raw.trim();
    if (resource === "issues") {
      const identifier = isUuidLike(value) ? null : normalizeIssueIdentifier(value);
      if (!identifier && !isUuidLike(value)) return null;
      const [issue] = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId),
        identifier ? eq(issues.identifier, identifier) : eq(issues.id, value.toLowerCase()))).limit(1);
      if (!issue) return null;
      target[name] = issue.id;
    } else if (resource === "documents" && name === "key") {
      const key = issueDocumentKeySchema.safeParse(value.toLowerCase());
      if (!key.success) return null;
      target[name] = key.data;
    } else if (isUuidLike(value)) {
      target[name] = value.toLowerCase();
    } else {
      return null;
    }
  }
  return JSON.stringify(Object.entries(target).sort(([a], [b]) => a.localeCompare(b)));
}

/** The runner's own call record names the target of an uncertain receipt; a
 * receipt reserved before a crash has none. */
async function recordedApiTarget(db: Db, companyId: string, runId: string, operationId: string,
  digest: unknown): Promise<string | null> {
  if (typeof digest !== "string") return null;
  const [called] = await db.select({ details: activityLog.details }).from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.runId, runId), eq(activityLog.action, "runner.api_called"),
    sql`${activityLog.details}->>'operationId' = ${operationId}`,
    sql`${activityLog.details}->>'requestFingerprint' = ${digest}`,
  )).limit(1);
  return called ? canonicalApiTarget(db, companyId, operationId, record(called.details).pathParams) : null;
}

/** Keep the mutation fence across provider/session replacement. Read operations
 * and unrelated operations remain available for authoritative reconciliation. */
export async function priorRecoveryApiReceipt(db: Db, input: {
  companyId: string; issueId: string; runId: string; operationId: string; digest: string;
  pathParams?: Record<string, unknown>;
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
  // An uncertain call from outside the retry's ancestry fences only a call to
  // its own route target. Its arguments are not stored, so a call to the same
  // target stays fenced; a target that cannot be resolved on either side too.
  // Uncertainty inside the ancestry keeps the whole operation fenced.
  let currentTarget: Promise<string | null> | undefined;
  const otherTarget = async (sourceId: string, digest: unknown) => {
    if (ancestry.has(sourceId) || !input.pathParams) return false;
    currentTarget ??= canonicalApiTarget(db, input.companyId, input.operationId, input.pathParams);
    const current = await currentTarget;
    if (!current) return false;
    const prior = await recordedApiTarget(db, input.companyId, sourceId, input.operationId, digest);
    return prior !== null && prior !== current;
  };
  let completed: Record<string, unknown> | null = null;
  for (const source of sources) {
    for (const [callKey, value] of Object.entries(record(source.result?.apiToolReceipts))) {
      const receipt = record(value);
      if (receipt.operationId !== input.operationId) continue;
      const result = receipt.encryptedResult
        ? record(JSON.parse(await getSecretProvider("local_encrypted").resolveVersion({ material: record(receipt.encryptedResult), externalRef: null })))
        : record(receipt.result);
      if (receipt.state !== "completed" || result.outcome === "unknown" || result.error === "api_outcome_unknown") {
        const settlement = await settleUnknownApiReceipt(db, input, source, callKey);
        if (settlement === "fenced") {
          if (await otherTarget(source.id, receipt.digest)) continue;
          return { state: "pending", result: UNKNOWN_API_OUTCOME };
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
        if (await otherTarget(source.id, receipt.digest)) continue;
        return { state: "pending", result: UNKNOWN_API_OUTCOME };
      }
      // Successful effects belong to their original intent, not every later
      // request on this task. Uncertain effects above retain their wider fence.
      if (ancestry.has(source.id) && receipt.digest === input.digest) completed = receipt;
    }
  }
  return completed;
}
