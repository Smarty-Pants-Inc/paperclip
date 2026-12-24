import { and, eq, inArray } from "drizzle-orm";
import { issueComments, issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import type { ExecutionContinuationEnvelope, IssueThreadInteraction } from "@paperclipai/shared";
import { normalizedContentHash } from "@paperclipai/shared/portability-hash";
import { publishActivity, type ActivityPublication } from "./activity-log.js";
import { PROVIDER_INPUT_ANSWER_WITHHELD, PROVIDER_INPUT_ID_HOLDS_VALUE, providerInputRedactor, writeUnmaskableAnswerNotice, type ProviderExcerpts } from "./provider-input-redaction.js";
import { carriedAnswerInteractionIds, failRefusedWakeAnswers } from "./question-response-delivery.js";
import { isAssignmentRefusal } from "./project-access-denial.js";

/** The marker a continuation carries in place of answers it leaves out. Fixed text: no id, no value. */
export const WITHHELD_ANSWER_NOTE = "An answer was withheld: one of its question or choice ids holds one of this task's "
  + "secret values, so it cannot be sent. The person was asked to send it as a plain message.";
/** The same marker when the person's notice for a left-out card is not established: it claims nothing about them. */
export const WITHHELD_ANSWER_READ_NOTE = "An answer was withheld: one of its question or choice ids holds one of this task's "
  + "secret values, so it cannot be sent.";

/**
 * Ours: a task's continuation carries every answered card of the task (humanResponses, interactionOutcomes), and a card's
 * question and choice ids are sent as they are, never rewritten. When one of them holds a value registered for the task
 * (provider-input-redaction.ts refuses it), sending the continuation would refuse every later run of the task, forever,
 * whatever the person sends. So the continuation leaves that card's answer out and carries a fixed marker instead, with no
 * id and no value, and the task keeps running. The answers this run was carrying to the agent (its wake deliveries for
 * those cards) were not sent: they fail and the person is told once to send the answer as a plain message. An answer that
 * was sent earlier and whose id holds a value registered since is only left out: it was sent.
 */
export async function withholdUnsendableAnswers(db: Db, continuation: ExecutionContinuationEnvelope | null,
  scope: { companyId: string; issueId: string; runId: string }): Promise<ExecutionContinuationEnvelope | null> {
  if (!continuation || (!continuation.humanResponses?.length && !continuation.interactionOutcomes?.length)) return continuation;
  const mask = await providerInputRedactor(db, scope);
  if (mask.values.length === 0) return continuation;
  // Keep the masked siblings even when no id was refused. Preparation can be saved before native selection.
  const human = continuation.humanResponses && maskEachLeavingOutRefused(mask, continuation.humanResponses, row => row.id);
  const outcomes = maskEachLeavingOutRefused(mask, continuation.interactionOutcomes, row => row.id);
  const kept = { ...continuation, ...(human ? { humanResponses: human.kept } : {}), interactionOutcomes: outcomes.kept };
  const interactionIds = [...new Set([...(human?.left ?? []), ...outcomes.left])];
  if (!interactionIds.length) return kept;
  await failRefusedWakeAnswers(db, { companyId: scope.companyId, runId: scope.runId,
    errorCode: PROVIDER_INPUT_ID_HOLDS_VALUE, interactionIds });
  await tellWithheld(db, { companyId: scope.companyId, issueId: scope.issueId, interactionIds });
  return { ...kept, withheldAnswers: { count: (continuation.withheldAnswers?.count ?? 0) + interactionIds.length,
    note: WITHHELD_ANSWER_NOTE } };
}

/**
 * A checkbox confirmation's wake carries the selected options beside its card (checkboxSelection, issues.ts), outside the
 * continuation; a chat has no continuation, so it is the only copy of the answer the run is sent. A selection with an option
 * whose id holds a registered value is left out of the run's context and wake whole: the rest of it would read as the
 * person's complete answer (or as no choice at all). The run starts without it and is never sent the refused id. The person
 * is told once, through the card's notice (tellWithheld, keyed by the card), on either pass (before the wake is built, and
 * after the environment resolves). It uses the same per-run masking as the rest of the provider input. Returns the wake
 * payload without the selection.
 */
export async function leaveOutRefusedSelection<Payload>(db: Db, scope: { companyId: string; issueId: string; runId: string },
  context: Record<string, unknown>, wakePayload?: Payload): Promise<Payload | undefined> {
  const selection = context.checkboxSelection ?? (wakePayload as { checkboxSelection?: unknown } | undefined)?.checkboxSelection;
  if (!selection || typeof selection !== "object") return wakePayload;
  const mask = await providerInputRedactor(db, scope);
  if (mask.values.length === 0) return wakePayload;
  const refused = (value: unknown) => {
    try {
      mask(value);
      return false;
    } catch (error) {
      if (!(error instanceof Error) || error.message !== PROVIDER_INPUT_ID_HOLDS_VALUE) throw error;
      return true;
    }
  };
  if (!refused({ checkboxSelection: selection })) return wakePayload;
  const interactionId = typeof context.interactionId === "string" ? context.interactionId : null;
  if (interactionId) await tellWithheld(db, { companyId: scope.companyId, issueId: scope.issueId, interactionIds: [interactionId] });
  delete context.checkboxSelection;
  const without = <T>(holder: T): T => holder && typeof holder === "object" && "checkboxSelection" in holder
    ? { ...holder, checkboxSelection: null } : holder;
  if (context.paperclipWake) context.paperclipWake = without(context.paperclipWake);
  return without(wakePayload);
}

/**
 * Revision evidence for stored text: the digest of the stored (unmasked) value's canonical JSON. A masked projection keeps
 * it beside the masked text, so a reader that must tell whether the stored text changed (a delivered snapshot, a receipt,
 * a log line) compares digests and never holds or binds the text itself.
 */
export function storedRevisionSha256(value: unknown) {
  return normalizedContentHash(value ?? null);
}

/** A masked projection of a list of stored items: the kept items masked, the ids of those left out, and per kept item the
 * digest of its stored revision (storedRevisionSha256 of `revisionOf(item)`, the whole item by default). */
export type MaskedItems<T> = { kept: T[]; left: string[]; revisions: Record<string, string> };

/**
 * Ours: the one masked projection of stored answer text that an agent is returned or a record keeps (a run's saved
 * continuation, a card an agent reads or resolves, a question's metadata). It masks with the values registered for every
 * run of the task and the reading run, both registries (providerInputRedactor), not only one run's tool registry. An item
 * whose question or choice ids hold a registered value is left out whole (its id is returned): masking would rewrite an
 * id. Each kept item carries the digest of its stored revision, kept apart from the masked text.
 */
export async function maskedProjection(db: Db, scope: { companyId: string; issueId: string | null; runId: string | null; providerExcerpts?: ProviderExcerpts }) {
  const mask = await providerInputRedactor(db, scope);
  const active = mask.values.length > 0;
  return {
    /** Whether anything is registered for the scope: with nothing registered, the stored text is returned as it is. */
    active,
    // Private cache binding only: never retain the values themselves between context pages.
    get registryRevision() { return storedRevisionSha256([...mask.values].sort()); },
    /** One value masked whole (it throws PROVIDER_INPUT_ID_HOLDS_VALUE when an id holds a registered value). */
    value: <V>(value: V): V => active ? mask(value) : value,
    /** Each item masked on its own; one whose ids hold a registered value is left out. */
    items: <T extends Record<string, unknown>>(items: readonly T[], idOf: (item: T) => string,
      revisionOf: (item: T) => unknown = item => item): MaskedItems<T> => {
      const { kept, left } = active ? maskEachLeavingOutRefused(mask, [...items], idOf) : { kept: [...items], left: [] as string[] };
      const leftIds = new Set(left);
      const revisions: Record<string, string> = {};
      for (const item of items) if (!leftIds.has(idOf(item))) revisions[idOf(item)] = storedRevisionSha256(revisionOf(item));
      return { kept, left, revisions };
    },
  };
}

/** Each item masked on its own with `mask`: one whose ids hold a registered value is left out (its id is returned). */
function maskEachLeavingOutRefused<T extends Record<string, unknown>>(mask: <V>(value: V) => V, items: T[], idOf: (item: T) => string) {
  const kept: T[] = [], left: string[] = [];
  for (const item of items) {
    try {
      kept.push(mask(item));
    } catch (error) {
      if (!(error instanceof Error) || error.message !== PROVIDER_INPUT_ID_HOLDS_VALUE) throw error;
      left.push(idOf(item));
    }
  }
  return { kept, left };
}

/**
 * Ours: a run's saved continuation as an agent reads it back (its task-context tool, the full view). It is masked like the
 * provider input. Every card whose question or choice id holds a registered value is left out, and the marker counts it.
 * The saved continuation keeps the stored text, as the stored answers do; only what an agent is returned is projected.
 */
export async function agentVisibleContinuation(db: Db, continuation: Record<string, unknown>,
  scope: { companyId: string; issueId: string; runId: string }): Promise<Record<string, unknown>> {
  const mask = await providerInputRedactor(db, scope);
  if (mask.values.length === 0) return continuation;
  const entries = (value: unknown) => Array.isArray(value)
    ? maskEachLeavingOutRefused(mask, value as Array<Record<string, unknown>>, item => String(item.id)) : null;
  const human = entries(continuation.humanResponses), outcomes = entries(continuation.interactionOutcomes);
  // One answered card is both a human response and an outcome (same id): it is one answer left out, counted once.
  const left = [...new Set([...(human?.left ?? []), ...(outcomes?.left ?? [])])];
  const { humanResponses: _human, interactionOutcomes: _outcomes, [STORED_REVISIONS_KEY]: _revisions, ...rest } = continuation;
  const prior = continuation.withheldAnswers as { count?: number; note?: unknown } | undefined;
  // A card left out only now (its value was registered after the run's continuation was saved) gets the person's one notice
  // here; the marker says they were asked only once every left-out card's notice is there.
  if (left.length) await tellWithheld(db, { companyId: scope.companyId, issueId: scope.issueId, interactionIds: left });
  const told = left.length === 0 || await everyWithheldNoticeWritten(db, { ...scope, interactionIds: left });
  const note = told && (!prior?.count || prior.note === WITHHELD_ANSWER_NOTE) ? WITHHELD_ANSWER_NOTE : WITHHELD_ANSWER_READ_NOTE;
  return { ...mask(rest), ...(human ? { humanResponses: human.kept } : {}), ...(outcomes ? { interactionOutcomes: outcomes.kept } : {}),
    ...(left.length ? { withheldAnswers: { count: (prior?.count ?? 0) + left.length, note } } : {}) };
}

/** Whether the person's notice (writeUnmaskableAnswerNotice, keyed by the card) exists for every one of these cards. */
async function everyWithheldNoticeWritten(db: Db, input: { companyId: string; issueId: string; interactionIds: string[] }) {
  const keys = input.interactionIds.map(id => `unmaskable-answer:${id}`);
  const written = await db.select({ key: issueComments.clientRequestId }).from(issueComments).where(and(
    eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId), inArray(issueComments.clientRequestId, keys)));
  const found = new Set(written.map(row => row.key));
  return keys.every(key => found.has(key));
}

/** Where a stored continuation keeps the revision evidence of the text its masked projection rewrote. */
export const STORED_REVISIONS_KEY = "storedRevisions";

/**
 * Ours: a run's continuation as the run's record keeps it (its context snapshot) and as a run read returns it: the masked
 * projection (maskedProjection: the task's runs and the reading run, both registries), never the stored answers and
 * messages as they are. A card whose ids hold a registered value is left out whole. The digest of each message's stored
 * body is kept apart (STORED_REVISIONS_KEY), so a later run that compares what this one delivered (execution-continuation.ts)
 * still tells an unchanged message from a changed one without the text. A failed projection must abort the write, not
 * replace the last good snapshot with null.
 */
function projectContinuation(projection: Awaited<ReturnType<typeof maskedProjection>>, continuation: unknown) {
  if (continuation == null) return null;
  if (typeof continuation !== "object" || Array.isArray(continuation)) throw new Error("invalid_execution_continuation");
  const envelope = continuation as Record<string, unknown>;
  const list = (value: unknown) => Array.isArray(value) ? value as Array<Record<string, unknown>> : null;
  const messages = list(envelope.messages), human = list(envelope.humanResponses), outcomes = list(envelope.interactionOutcomes);
  const projectedMessages = messages && projection.items(messages, item => String(item.id), item => item.body);
  const projectedHuman = human && projection.items(human, item => String(item.id));
  const projectedOutcomes = outcomes && projection.items(outcomes, item => String(item.id));
  const { messages: _m, humanResponses: _h, interactionOutcomes: _o, [STORED_REVISIONS_KEY]: _r, ...rest } = envelope;
  return { ...projection.value(rest), ...(projectedMessages ? { messages: projectedMessages.kept } : {}),
    ...(projectedHuman ? { humanResponses: projectedHuman.kept } : {}),
    ...(projectedOutcomes ? { interactionOutcomes: projectedOutcomes.kept } : {}),
    [STORED_REVISIONS_KEY]: { messages: projectedMessages?.revisions ?? {} } };
}

type RunScope = { companyId: string; issueId: string | null; runId: string; providerExcerpts?: ProviderExcerpts };

export async function storedContinuationProjection(db: Db, continuation: unknown, scope: RunScope) {
  return continuation == null ? null : projectContinuation(await maskedProjection(db, scope), continuation);
}

function record(value: unknown) {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : null;
}

/** Project a fresh copy for each whole-context write. The live envelope still owns the original message revisions. */
export async function preparedContextSnapshot(db: Db, context: Record<string, unknown>, scope: RunScope) {
  let wake = record(context.paperclipWake);
  const action = record(record(wake?.blockerStall)?.recoveryAction);
  if (action?.ownerType === "agent" && isAssignmentRefusal(action.cause)) {
    // Origin readers may not read the refused task. Keep its two IDs in
    // context.blockerStall, not a second copy of the live maker instruction.
    wake = { ...wake, blockerStall: null };
    context = { ...context, paperclipWake: wake };
  }
  if (!context.executionContinuation && !wake?.executionContinuation) return context;
  const projection = await maskedProjection(db, scope);
  // Fork: the wake carries the run's own envelope a second time, for the prompt. The row keeps that envelope once.
  if (wake && context.executionContinuation) {
    const { executionContinuation: _saved, ...rest } = wake;
    wake = rest;
  }
  return { ...context,
    ...(context.executionContinuation ? { executionContinuation: projectContinuation(projection, context.executionContinuation) } : {}),
    ...(wake ? { paperclipWake: projection.value(wake) } : {}),
  };
}

/** Recheck all served copies against registrations made since admission. Never rewrite the runner's recovery input. */
export async function withStoredContinuationProjection<T extends { companyId: string; id: string; contextSnapshot?: unknown;
  runnerProfileJson?: unknown; nativeIssueId?: string | null; issueId?: string | null }>(db: Db, run: T): Promise<T> {
  const context = record(run.contextSnapshot), profile = record(run.runnerProfileJson);
  if (!context?.executionContinuation && !context?.paperclipWake && !profile?.nativeExecutionInput) return run;
  const issueId = run.nativeIssueId ?? run.issueId ?? (typeof context?.issueId === "string" ? context.issueId : null);
  const projection = await maskedProjection(db, { companyId: run.companyId, issueId, runId: run.id });
  // A late registration can cover a protocol id. Omit that served copy rather than rewriting an id or returning it raw.
  const served = (value: unknown) => {
    try { return projection.value(value); }
    catch (error) {
      if (error instanceof Error && error.message === PROVIDER_INPUT_ID_HOLDS_VALUE) return null;
      throw error;
    }
  };
  return { ...run,
    ...(context ? { contextSnapshot: { ...context,
      ...(context.executionContinuation ? { executionContinuation: projectContinuation(projection, context.executionContinuation) } : {}),
      ...(context.paperclipWake ? { paperclipWake: served(context.paperclipWake) } : {}),
    } } : {}),
    ...(profile?.nativeExecutionInput ? { runnerProfileJson: { ...profile, nativeExecutionInput: served(profile.nativeExecutionInput) } } : {}),
  };
}

/**
 * The answers a run takes as interaction responses (runtime-selection.ts), each masked on its own. One whose question or
 * choice id holds a registered value is left out, as the continuation leaves it out, and its siblings are sent, so the
 * run that carries it starts. The answers this run was carrying to the agent for those cards fail, and the person is told
 * once (the same notice as the continuation's).
 */
export async function sendableInteractionResponses<T extends { interactionId: string }>(db: Db, mask: <V>(value: V) => V,
  responses: T[], scope: { companyId: string; issueId: string; runId: string }): Promise<T[]> {
  const { kept, left } = maskEachLeavingOutRefused(mask, responses as unknown as Array<T & Record<string, unknown>>,
    response => response.interactionId);
  if (left.length > 0) {
    await failRefusedWakeAnswers(db, { companyId: scope.companyId, runId: scope.runId, errorCode: PROVIDER_INPUT_ID_HOLDS_VALUE,
      interactionIds: left });
    await tellWithheld(db, { companyId: scope.companyId, issueId: scope.issueId, interactionIds: left });
  }
  return kept;
}

/**
 * A direct adapter's prompt leaves out an answer whose question or choice id holds a registered value
 * (native-interaction-bridge.ts). The answer this run was carrying to the agent for that card fails, and the person is told
 * once. A task's continuation has told them already (the notice is keyed by the card, so it is not written twice); a chat's
 * run carries no task continuation, so without this the answer would be dropped with no word.
 */
export async function withholdLegacyAnswer(db: Db, scope: { companyId: string; issueId: string; runId: string; interactionId: string }) {
  await failRefusedWakeAnswers(db, { companyId: scope.companyId, runId: scope.runId, errorCode: PROVIDER_INPUT_ID_HOLDS_VALUE,
    interactionIds: [scope.interactionId] });
  await tellWithheld(db, { companyId: scope.companyId, issueId: scope.issueId, interactionIds: [scope.interactionId] });
}

/** The fields of a card that the server itself writes: none of them comes from the card's text or payload. */
type ServerCardFields = Pick<IssueThreadInteraction, "id" | "companyId" | "issueId" | "kind" | "status" | "createdByAgentId"
  | "createdByUserId" | "resolvedByAgentId" | "resolvedByUserId" | "createdAt" | "updatedAt" | "resolvedAt" | "dismissedAt">;

/** What an agent reads where a withheld card stood. It is not a read card or answer. */
export type WithheldCard = ServerCardFields & { withheld: true; withheldReason: typeof PROVIDER_INPUT_ID_HOLDS_VALUE };

export function isWithheldCard(card: object): card is WithheldCard {
  return "withheld" in card;
}

/**
 * What an agent reads of a task's cards (GET /issues/:id/interactions): each card masked with the values registered for
 * the task's runs and the reading run, as its provider input is. A card whose question or choice id holds one of them is
 * replaced, in its place, by a placeholder (WithheldCard), so an agent never reads back an id the provider input refused
 * to send, and can still tell a withheld card from one that never existed.
 */
export async function agentVisibleInteractions<T extends ServerCardFields>(db: Db, interactions: T[],
  scope: { companyId: string; issueId: string; runId: string | null }): Promise<Array<T | WithheldCard>> {
  if (interactions.length === 0) return interactions;
  const mask = await providerInputRedactor(db, scope);
  if (mask.values.length === 0) return interactions;
  return interactions.map(card => maskEachLeavingOutRefused(mask, [card as T & Record<string, unknown>], item => item.id).kept[0]
    ?? withheldCard(mask, card));
}

/** The server's own fields of a withheld card, named one by one: nothing else of the card is ever copied. */
function withheldCard(mask: <V>(value: V) => V, card: ServerCardFields): WithheldCard {
  // The id of a person or agent can itself be what holds the value: it is not repeated then.
  const actor = (key: "createdByAgentId" | "createdByUserId" | "resolvedByAgentId" | "resolvedByUserId") =>
    maskEachLeavingOutRefused(mask, [{ [key]: card[key] ?? null }], () => key).kept[0]?.[key] ?? null;
  return { id: card.id, companyId: card.companyId, issueId: card.issueId, kind: card.kind, status: card.status,
    createdByAgentId: actor("createdByAgentId"), createdByUserId: actor("createdByUserId"),
    resolvedByAgentId: actor("resolvedByAgentId"), resolvedByUserId: actor("resolvedByUserId"),
    createdAt: card.createdAt, updatedAt: card.updatedAt, resolvedAt: card.resolvedAt ?? null,
    dismissedAt: card.dismissedAt ?? null, withheld: true, withheldReason: PROVIDER_INPUT_ID_HOLDS_VALUE };
}

/**
 * A run whose selection refused what it would send, for an id that holds a registered value: of the answers it carried,
 * fail only those whose own card is refused (its question and choice ids, its saved answer, masked alone). A refusal no
 * carried card accounts for fails none: those answers stay owed to the run that sends them.
 */
export async function failRefusedCarriedAnswers(db: Db, input: { companyId: string; runId: string }) {
  const carried = await carriedAnswerInteractionIds(db, input);
  if (carried.length === 0) return 0;
  const cards = await db.select({ id: issueThreadInteractions.id, payload: issueThreadInteractions.payload, result: issueThreadInteractions.result })
    .from(issueThreadInteractions).where(and(eq(issueThreadInteractions.companyId, input.companyId), inArray(issueThreadInteractions.id, carried)));
  const mask = await providerInputRedactor(db, { companyId: input.companyId, runId: input.runId });
  const { left } = maskEachLeavingOutRefused(mask, cards as Array<(typeof cards)[number] & Record<string, unknown>>, card => card.id);
  if (left.length === 0) return 0;
  return failRefusedWakeAnswers(db, { companyId: input.companyId, runId: input.runId, errorCode: PROVIDER_INPUT_ID_HOLDS_VALUE,
    interactionIds: left });
}

/**
 * The person is told once about each card whose answer is left out, whatever carried it: a delivery this run failed has
 * its notice already, and one that no delivery of this run accounts for (an answer queued to another run, or one sent
 * before its value was registered) gets it here, in neutral words, since it may have been sent before. The notice is
 * keyed by the card, so it is written once.
 */
async function tellWithheld(db: Db, input: { companyId: string; issueId: string; interactionIds: string[] }) {
  if (input.interactionIds.length === 0) return;
  const publications: ActivityPublication[] = [];
  await db.transaction(async (tx) => {
    await tx.select({ id: issues.id }).from(issues)
      .where(and(eq(issues.id, input.issueId), eq(issues.companyId, input.companyId))).for("update");
    for (const interactionId of input.interactionIds) {
      await writeUnmaskableAnswerNotice(tx as unknown as Db, { companyId: input.companyId, issueId: input.issueId, interactionId,
        reason: PROVIDER_INPUT_ANSWER_WITHHELD }, publications);
    }
  });
  for (const publication of publications) publishActivity(publication);
}

/**
 * The task's queue as an agent reads it (GET /issues/:id/queued-comments): a queued answer is a comment whose body holds
 * its card whole. For an agent, an entry whose card's ids hold a value registered for the task's runs or the reading run
 * (both registries) is left out, and every other entry is masked with those values.
 */
export async function agentVisibleQueue<Q extends { entries: readonly object[] }>(db: Db,
  queue: Q, scope: { companyId: string; issueId: string; runId: string | null }): Promise<Q> {
  const entries = queue.entries as unknown as Array<Record<string, unknown> & { source?: unknown }>;
  if (entries.length === 0) return queue;
  const mask = await providerInputRedactor(db, scope);
  if (mask.values.length === 0) return queue;
  const cardOf = (entry: { source?: unknown }) => {
    const source = entry.source as { kind?: unknown; interactionId?: unknown } | null | undefined;
    return source?.kind === "interaction" && typeof source.interactionId === "string" ? source.interactionId : null;
  };
  const cardIds = entries.flatMap(entry => cardOf(entry) ?? []);
  const cards = cardIds.length === 0 ? [] : await db.select({ id: issueThreadInteractions.id, payload: issueThreadInteractions.payload,
    result: issueThreadInteractions.result }).from(issueThreadInteractions)
    .where(and(eq(issueThreadInteractions.companyId, scope.companyId), inArray(issueThreadInteractions.id, cardIds)));
  const refused = new Set(maskEachLeavingOutRefused(mask, cards as Array<(typeof cards)[number] & Record<string, unknown>>, card => card.id).left);
  const listed = entries.filter(entry => !refused.has(cardOf(entry) ?? ""));
  const { kept } = maskEachLeavingOutRefused(mask, listed, entry => String(cardOf(entry) ?? ""));
  return { ...queue, entries: kept } as unknown as Q;
}

/**
 * After the run's environment resolved and its values were registered (heartbeat.ts): an answer whose id holds a value
 * this run's environment resolved to is left out now too, as the task context leaves out one whose value was registered
 * before, rather than the masking that follows refusing the whole run. The continuation, its copy in the run's context
 * and the wake payload's copy (in the context and returned) all carry the kept continuation and its marker; the answers
 * this run was carrying for those cards fail, and the person is told once.
 */
export async function withholdAfterEnvironment<Payload>(db: Db, scope: { companyId: string; issueId: string; runId: string },
  input: { continuation: ExecutionContinuationEnvelope | null; context: Record<string, unknown>; wakePayload: Payload }) {
  // A checkbox selection whose option ids hold a value this environment resolved to is left out too.
  const wakePayload = await leaveOutRefusedSelection(db, scope, input.context, input.wakePayload) as Payload;
  const kept = await withholdUnsendableAnswers(db, input.continuation, scope);
  if (!kept || kept === input.continuation) return { continuation: input.continuation, wakePayload };
  const carrying = <T>(holder: T): T => holder && typeof holder === "object" && "executionContinuation" in holder
    ? { ...holder, executionContinuation: kept } : holder;
  if (input.context.executionContinuation) input.context.executionContinuation = kept;
  if (input.context.paperclipWake) input.context.paperclipWake = carrying(input.context.paperclipWake);
  return { continuation: kept, wakePayload: carrying(wakePayload) };
}
