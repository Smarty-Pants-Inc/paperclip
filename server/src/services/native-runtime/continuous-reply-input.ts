import { and, eq, inArray, sql } from "drizzle-orm";
import { chatCompletionDeliveries, chatTaskHandoffs, heartbeatRunEvents, heartbeatRuns, issueComments,
  issueQuestionResponseDeliveries, issueThreadInteractions, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import { logger } from "../../middleware/logger.js";

const inputKeys = ["questionCommentIds", "interactionIds", "interactionDeliveryIds", "completionDeliveryIds", "unresolvedInputIds"] as const;
const acknowledgementKeys = ["queuedSteeringAcknowledgements", "queuedInteractionAcknowledgements",
  "queuedInteractionDeliveryAcknowledgements", "queuedCompletionAcknowledgements", "queuedUnresolvedAcknowledgements"] as const;
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
export type ReplyInputScope = { companyId: string; issueId: string; runId?: string; agentId: string };
type ClassifiedInputs = Record<typeof inputKeys[number], string[]>;
const stringIds = (value: unknown): string[] => Array.isArray(value)
  ? value.filter((id): id is string => typeof id === "string") : [];

/** Old receipts may have mixed kinds in questionCommentIds. Read them, never rewrite them. */
export function continuousReplyInputIds(reply: unknown): string[] {
  const value = parseObject(reply);
  return [...new Set(inputKeys.flatMap(key => stringIds(value[key])))];
}

/** Keep legacy receipts readable while new non-comment ACKs use their own keys. */
export function continuousSteeringAcknowledgements(result: unknown, kinds: "all" | "messages" = "all"): Record<string, unknown> {
  const value = parseObject(result);
  // Deliveries have their own durable retry owners. Never turn them (or
  // unresolved input) into a person's queued-message wake.
  const keys = kinds === "messages" ? acknowledgementKeys.slice(0, 2) : acknowledgementKeys;
  return Object.assign({}, ...keys.map(key => parseObject(value[key])));
}

/** IDs are opaque input, not proof of a comment or interaction. Never look up
 * another task/company's content, and never cast an unverified string to UUID.
 * Four indexed, batched reads; no I/O to a provider or runner. */
export async function classifyContinuousReplyInput(db: Pick<Db, "select">, scope: ReplyInputScope,
  inputIds: readonly string[]): Promise<ClassifiedInputs> {
  const ids = [...new Set(inputIds)];
  const candidates = ids.filter(id => uuid.test(id));
  const kinds = new Map<string, typeof inputKeys[number]>();
  if (candidates.length) {
    const comments = await db.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, scope.issueId), inArray(issueComments.id, candidates)));
    const interactions = await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(
      eq(issueThreadInteractions.companyId, scope.companyId), eq(issueThreadInteractions.issueId, scope.issueId),
      inArray(issueThreadInteractions.id, candidates)));
    const responses = await db.select({ id: issueQuestionResponseDeliveries.id }).from(issueQuestionResponseDeliveries)
      .innerJoin(issueThreadInteractions, and(eq(issueThreadInteractions.id, issueQuestionResponseDeliveries.interactionId),
        eq(issueThreadInteractions.companyId, scope.companyId), eq(issueThreadInteractions.issueId, scope.issueId)))
      .where(and(eq(issueQuestionResponseDeliveries.companyId, scope.companyId), eq(issueQuestionResponseDeliveries.issueId, scope.issueId),
        inArray(issueQuestionResponseDeliveries.id, candidates)));
    const completions = await db.select({ id: chatCompletionDeliveries.id }).from(chatCompletionDeliveries)
      .innerJoin(chatTaskHandoffs, and(eq(chatTaskHandoffs.taskId, chatCompletionDeliveries.taskId),
        eq(chatTaskHandoffs.companyId, scope.companyId), eq(chatTaskHandoffs.conversationId, scope.issueId),
        eq(chatTaskHandoffs.agentId, scope.agentId)))
      .where(and(eq(chatCompletionDeliveries.companyId, scope.companyId), inArray(chatCompletionDeliveries.id, candidates)));
    for (const [rows, kind] of [[comments, "questionCommentIds"], [interactions, "interactionIds"],
      [responses, "interactionDeliveryIds"], [completions, "completionDeliveryIds"]] as const) {
      for (const row of rows) {
        // A collision across entity tables is ambiguous, not a comment.
        const previous = kinds.get(row.id);
        kinds.set(row.id, previous && previous !== kind ? "unresolvedInputIds" : kind);
      }
    }
  }
  const classified: ClassifiedInputs = {
    questionCommentIds: [], interactionIds: [], interactionDeliveryIds: [], completionDeliveryIds: [], unresolvedInputIds: [],
  };
  for (const id of ids) classified[kinds.get(id.toLowerCase()) ?? "unresolvedInputIds"].push(id);
  if (classified.unresolvedInputIds.length) logger.warn({ ...scope,
    // Do not put arbitrary provider-supplied strings into logs.
    unresolvedInputIds: classified.unresolvedInputIds.filter(id => uuid.test(id)),
    unresolvedInputCount: classified.unresolvedInputIds.length,
  }, "continuous reply input could not be resolved in this task; not a question comment");
  return classified;
}

export function selectContinuousReplyInputs(classified: ClassifiedInputs, ids: readonly string[]): ClassifiedInputs {
  const selected = new Set(ids);
  return Object.fromEntries(inputKeys.map(key => [key, classified[key].filter(id => selected.has(id))])) as ClassifiedInputs;
}

/** The PIN first-turn projection verifies comment identity, company, acceptance
 * and edit time, but not the task. PIN board ACKs also retain their generic
 * steering key. Classify both at OUR consuming API boundary, not by rewriting
 * stored rows or changing upstream helpers. Keep the PIN edit-time exclusion. */
export async function projectContinuousInputBookkeeping(db: Pick<Db, "select">,
  scope: Pick<ReplyInputScope, "companyId" | "issueId">,
  runs: readonly { runId: string; agentId: string; firstTurnCommentIds: string[] | null; resultJson?: unknown }[]) {
  const sealed = runs.length ? await db.select({ runId: heartbeatRuns.id,
    commentIds: sql<unknown>`${heartbeatRuns.contextSnapshot} #> '{firstTurnQueuedInput,commentIds}'`,
    interactionIds: sql<unknown>`${heartbeatRuns.contextSnapshot} #> '{firstTurnQueuedInput,interactionIds}'`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, scope.companyId), inArray(heartbeatRuns.id, runs.map(run => run.runId)),
    sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text,
      ${heartbeatRuns.contextSnapshot}->>'issueId') = ${scope.issueId}`,
    sql`${heartbeatRuns.contextSnapshot} #>> '{firstTurnQueuedInput,schema}' = 'paperclip.first-turn-queued-input.v1'`,
    sql`${heartbeatRuns.contextSnapshot} #>> '{firstTurnQueuedInput,runId}' = ${heartbeatRuns.id}::text`,
    sql`${heartbeatRuns.contextSnapshot} #>> '{firstTurnQueuedInput,claimedAt}' is not null`,
    sql`exists (select 1 from ${heartbeatRunEvents} accepted where accepted.company_id = ${scope.companyId}
      and accepted.run_id = ${heartbeatRuns.id} and accepted.event_type in ('turn.accepted', 'turn.started'))`,
  )) : [];
  const sealedByRun = new Map(sealed.map(row => [row.runId, [...stringIds(row.commentIds), ...stringIds(row.interactionIds)]]));
  const groups = new Map<string, typeof runs[number][]>();
  for (const run of runs) {
    const group = groups.get(run.agentId) ?? [];
    group.push(run);
    groups.set(run.agentId, group);
  }
  const projections = new Map<string, { firstTurnCommentIds: string[] | null; firstTurnInteractionIds?: string[];
    firstTurnInteractionDeliveryIds?: string[]; firstTurnCompletionDeliveryIds?: string[]; firstTurnUnresolvedInputIds?: string[];
    acknowledgements: Record<string, Record<string, unknown>> }>();
  for (const [agentId, group] of groups) {
    const classified = await classifyContinuousReplyInput(db, { ...scope, agentId }, group.flatMap(run =>
      [...(run.firstTurnCommentIds ?? []), ...(sealedByRun.get(run.runId) ?? []),
        ...Object.keys(continuousSteeringAcknowledgements(run.resultJson))]));
    const comments = new Set(classified.questionCommentIds);
    const acknowledgementKeyById = new Map(inputKeys.flatMap((key, index) =>
      classified[key].map(id => [id, acknowledgementKeys[index]!] as const)));
    for (const run of group) {
      const own = selectContinuousReplyInputs(classified, [...(run.firstTurnCommentIds ?? []), ...(sealedByRun.get(run.runId) ?? [])]);
      const result = parseObject(run.resultJson), acknowledgements: Record<string, Record<string, unknown>> = {};
      for (const key of acknowledgementKeys) if (Object.hasOwn(result, key)) acknowledgements[key] = {};
      for (const [id, receipt] of Object.entries(continuousSteeringAcknowledgements(result))) {
        const key = acknowledgementKeyById.get(id) ?? "queuedUnresolvedAcknowledgements";
        (acknowledgements[key] ??= {})[id] = receipt;
      }
      projections.set(run.runId, {
        acknowledgements,
        firstTurnCommentIds: run.firstTurnCommentIds?.filter(id => comments.has(id)) ?? null,
        ...(own.interactionIds.length ? { firstTurnInteractionIds: own.interactionIds } : {}),
        ...(own.interactionDeliveryIds.length ? { firstTurnInteractionDeliveryIds: own.interactionDeliveryIds } : {}),
        ...(own.completionDeliveryIds.length ? { firstTurnCompletionDeliveryIds: own.completionDeliveryIds } : {}),
        ...(own.unresolvedInputIds.length ? { firstTurnUnresolvedInputIds: own.unresolvedInputIds } : {}),
      });
    }
  }
  return projections;
}

/** Add only a new receipt. Existing legacy keys/entries are not moved or repaired. */
export async function continuousInputAcknowledgementPatch(db: Pick<Db, "select">, scope: ReplyInputScope,
  result: Record<string, unknown>, id: string, receipt: Record<string, unknown>) {
  const classified = await classifyContinuousReplyInput(db, scope, [id]);
  const index = inputKeys.findIndex(key => classified[key].length > 0);
  const key = acknowledgementKeys[index]!;
  return { [key]: { ...parseObject(result[key]), [id]: receipt } };
}
