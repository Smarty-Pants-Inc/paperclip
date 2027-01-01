import { and, desc, eq, inArray, isNotNull, ne, sql } from "drizzle-orm";
import { heartbeatRuns as runs, type Db } from "@paperclipai/db";
import { isUuidLike, type ExecutionContinuationEnvelope } from "@paperclipai/shared";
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

function reference(scope: Scope, lastId: string, ref: Ref | undefined, original: unknown, value: unknown): Ref | undefined {
  const runId = ref ? ref.runId : lastId;
  if (runId === scope.runId || original === undefined || value === undefined) return;
  const sha256 = normalizedContentHash(value);
  if (ref && ref.sha256 !== sha256) return;
  return normalizedContentHash(original) === sha256 ? { runId, sha256 } : undefined;
}

// Run only on the projected copy. Keep v1, the message metadata, original revision proofs,
// human direction and answers inline: old readers still resume without fetching any references.
export async function shareSavedHistory(db: Db, value: Record<string, unknown> | null, scope: Scope) {
  // Deploy the reader everywhere first. Enable writers only after retiring older servers
  // and closing the rollback window: they would count the placeholder as a full read.
  if (process.env.PAPERCLIP_SHARE_SAVED_HISTORY !== "true") return value;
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
  // The last run's digest is not proof that its source still exists. Verify the actual
  // originals in this save. A missing or mismatched item simply stays inline.
  const originals = await loadOriginals(db, last.envelope, scope, scope.issueId);
  const oldMessages = new Map(last.envelope.messages.filter(m => m?.authorType === "agent").map(m => [m.id, m]));
  const oldActions = new Map(last.envelope.completedActions.filter(Boolean).map(a => [key(a), a]));
  const message = (m: Message) => {
    const prior = oldMessages.get(m.id);
    if (!prior || !eligible(m)) return m;
    const ref = prior.historyRef;
    const original = ref ? originals.get(ref.runId)?.messages.get(m.id) : prior.body;
    const historyRef = reference(scope, last.id, ref, original, m.body);
    return historyRef ? { ...m, body: "[See saved run]", bodyTruncated: true, historyRef } : m;
  };
  const action = (a: Action) => {
    const prior = oldActions.get(key(a));
    if (!prior || !results.has(a)) return a;
    const ref = prior.historyRef;
    const original = ref ? originals.get(ref.runId)?.results.get(key(a)) : prior.result;
    const historyRef = reference(scope, last.id, ref, original, a.result);
    return historyRef ? { ...a, result: { contentOmitted: true }, historyRef } : a;
  };
  return { ...value, messages: history.messages.map(message), completedActions: history.completedActions.map(action),
    ...(history.resumeDelta?.messages ? { resumeDelta: { ...history.resumeDelta, messages: history.resumeDelta.messages.map(message) } } : {}) };
}

type Original = { messages: Map<string, string>; results: Map<string, unknown> };

// One scoped read for all named sources. Never follow a chain or read the run being written.
async function loadOriginals(db: Db, history: History, scope: Scope, issueId: string): Promise<Map<string, Original>> {
  const ids = new Set<string>();
  for (const list of [history.messages, history.resumeDelta?.messages, history.completedActions]) {
    if (!Array.isArray(list)) continue;
    for (const row of list) {
      const id = row?.historyRef?.runId;
      if (id && id !== scope.runId && isUuidLike(id)) ids.add(id);
    }
  }
  if (!ids.size) return new Map();
  const sources = await db.select({
    id: runs.id,
    messages: sql<Message[]>`jsonb_path_query_array(${runs.contextSnapshot}, '$.executionContinuation.messages[*] ? (@.authorType == "agent" && !exists(@.historyRef))')`,
    actions: sql<Action[]>`jsonb_path_query_array(${runs.contextSnapshot}, '$.executionContinuation.completedActions[*] ? (!exists(@.historyRef))')`,
  }).from(runs).where(and(sameTask(scope, issueId), inArray(runs.id, [...ids]),
    sql`${runs.contextSnapshot} #>> '{executionContinuation,issueId}' = ${issueId}`,
    sql`${runs.contextSnapshot} #>> '{executionContinuation,companyId}' = ${scope.companyId}`));
  return new Map(sources.map(s => [s.id, {
    messages: new Map(s.messages.map(m => [m.id, m.body])),
    results: new Map(s.actions.filter(Boolean).map(a => [key(a), a.result])),
  }]));
}

// Always read references, even after writes are disabled. Reapply today's registry and review
// checks to the expanded copy; never claim complete coverage for a missing or changed source.
export async function readSavedHistory(db: Db, value: Record<string, unknown>, scope: Scope): Promise<Record<string, unknown>> {
  const history = value as History;
  if (![history.messages, history.resumeDelta?.messages, history.completedActions]
    .some(list => Array.isArray(list) && list.some(row => row?.historyRef))) return value;
  if (!scope.issueId || value.companyId !== scope.companyId || value.issueId !== scope.issueId) throw new Error("saved_history_scope_changed");
  const originals = await loadOriginals(db, history, scope, scope.issueId);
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
