import { and, desc, eq, inArray, isNotNull, ne, sql } from "drizzle-orm";
import { heartbeatRuns as runs, type Db } from "@paperclipai/db";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import { normalizedContentHash } from "@paperclipai/shared/portability-hash";

type Scope = { companyId: string; issueId: string | null; runId: string };
type Ref = { runId: string; sha256: string };
type Message = ExecutionContinuationEnvelope["messages"][number] & { historyRef?: Ref };
type Action = NonNullable<ExecutionContinuationEnvelope["completedActions"]>[number] & { historyRef?: Ref };
type History = { messages?: Message[]; completedActions?: Action[]; resumeDelta?: { messages?: Message[] } };
// A pointer costs roughly 200 bytes; avoid an extra database read on small turns.
const MIN_ITEM = 256;
const MIN_HISTORY = 32 * 1024;
const key = (action: Action) => JSON.stringify([action.runId, action.receiptId, action.operationId]);

// Only reuse a finished native run of this agent on this task. A matching id alone is not enough:
// the text, including the mask applied at admission, must be identical. Never point at a moving
// comment or receipt. Each reference goes straight to the run with the text, not to a chain.
function sameTask(scope: Scope, issueId: string) {
  return and(eq(runs.companyId, scope.companyId), eq(runs.nativeIssueId, issueId),
    eq(runs.agentId, sql`(select agent_id from heartbeat_runs where company_id = ${scope.companyId} and id = ${scope.runId})`),
    ne(runs.id, scope.runId), isNotNull(runs.finishedAt));
}

function reference(runId: string, prior: Message | Action, before: unknown, value: unknown): Ref | undefined {
  const sha256 = normalizedContentHash(value);
  const ref = prior.historyRef ?? { runId, sha256: normalizedContentHash(before) };
  return ref.sha256 === sha256 ? ref : undefined;
}

// Run only on the projected copy. Keep v1, the message metadata, original revision proofs,
// human direction and answers inline: old readers still resume without fetching any references.
export async function shareSavedHistory(db: Db, value: Record<string, unknown> | null, scope: Scope) {
  if (!value || !scope.issueId || value.version !== 1 || value.companyId !== scope.companyId || value.issueId !== scope.issueId) return value;
  const history = value as History;
  if (!Array.isArray(history.messages) || !Array.isArray(history.completedActions)) return value;
  const eligible = (m: Message) => m.authorType === "agent" && !m.bodyTruncated && m.body?.length > MIN_ITEM;
  let size = history.messages.reduce((sum, m) => sum + (eligible(m) ? m.body.length : 0), 0);
  const results = new Set<Action>();
  for (const action of history.completedActions) {
    const length = JSON.stringify(action.result)?.length ?? 0;
    if (length > MIN_ITEM) {
      size += length;
      results.add(action);
    }
  }
  if (size < MIN_HISTORY) return value;
  const [last] = await db.select({ id: runs.id, envelope: sql<History & { companyId: string; issueId: string }>`
    ${runs.contextSnapshot}->'executionContinuation'` }).from(runs).where(sameTask(scope, scope.issueId))
    .orderBy(desc(runs.createdAt), desc(runs.id)).limit(1);
  if (last?.envelope?.companyId !== scope.companyId || last.envelope.issueId !== scope.issueId) return value;
  if (!Array.isArray(last.envelope.messages) || !Array.isArray(last.envelope.completedActions)) return value;
  const oldMessages = new Map(last.envelope.messages.filter(m => m?.authorType === "agent").map(m => [m.id, m]));
  const oldActions = new Map(last.envelope.completedActions.filter(Boolean).map(a => [key(a), a]));
  const message = (m: Message) => {
    const prior = oldMessages.get(m.id);
    if (!prior || !eligible(m)) return m;
    const historyRef = reference(last.id, prior, prior.body, m.body);
    return historyRef ? { ...m, body: "[See saved run]", bodyTruncated: true, historyRef } : m;
  };
  const action = (a: Action) => {
    const prior = oldActions.get(key(a));
    if (!prior || !results.has(a)) return a;
    const historyRef = reference(last.id, prior, prior.result, a.result);
    return historyRef ? { ...a, result: { contentOmitted: true }, historyRef } : a;
  };
  return { ...value, messages: history.messages.map(message), completedActions: history.completedActions.map(action),
    ...(history.resumeDelta?.messages ? { resumeDelta: { ...history.resumeDelta, messages: history.resumeDelta.messages.map(message) } } : {}) };
}

// Called before today's registry projection and review access checks. Fetch only originals, not every
// copy of the index, and never report complete coverage for a missing or different revision.
export async function readSavedHistory(db: Db, value: Record<string, unknown>, scope: Scope): Promise<Record<string, unknown>> {
  const history = value as History;
  const ids = new Set<string>();
  for (const list of [history.messages, history.resumeDelta?.messages, history.completedActions]) {
    if (Array.isArray(list)) for (const row of list) if (row?.historyRef) ids.add(row.historyRef.runId);
  }
  if (!ids.size) return value;
  if (!scope.issueId || value.companyId !== scope.companyId || value.issueId !== scope.issueId) throw new Error("saved_history_scope_changed");
  const sources = await db.select({
    id: runs.id,
    messages: sql<Message[]>`jsonb_path_query_array(${runs.contextSnapshot}, '$.executionContinuation.messages[*] ? (@.authorType == "agent" && !exists(@.historyRef))')`,
    actions: sql<Action[]>`jsonb_path_query_array(${runs.contextSnapshot}, '$.executionContinuation.completedActions[*] ? (!exists(@.historyRef))')`,
  }).from(runs).where(and(sameTask(scope, scope.issueId), inArray(runs.id, [...ids]),
    sql`${runs.contextSnapshot} #>> '{executionContinuation,issueId}' = ${scope.issueId}`,
    sql`${runs.contextSnapshot} #>> '{executionContinuation,companyId}' = ${scope.companyId}`));
  const originals = new Map(sources.map(s => [s.id, {
    messages: new Map(s.messages.map(m => [m.id, m.body])),
    results: new Map(s.actions.map(a => [key(a), a.result])),
  }]));
  const message = (m: Message) => {
    if (!m.historyRef) return m;
    const { historyRef, bodyTruncated: _truncated, ...rest } = m;
    const body = originals.get(historyRef.runId)?.messages.get(m.id);
    if (body === undefined || normalizedContentHash(body) !== historyRef.sha256) throw new Error("saved_message_unavailable");
    return { ...rest, body };
  };
  const action = (a: Action) => {
    if (!a.historyRef) return a;
    const { historyRef, ...rest } = a;
    const result = originals.get(historyRef.runId)?.results.get(key(a));
    if (result === undefined || normalizedContentHash(result) !== historyRef.sha256) throw new Error("saved_action_unavailable");
    return { ...rest, result };
  };
  return { ...value, messages: history.messages?.map(message), completedActions: history.completedActions?.map(action),
    ...(history.resumeDelta?.messages ? { resumeDelta: { ...history.resumeDelta, messages: history.resumeDelta.messages.map(message) } } : {}) };
}
