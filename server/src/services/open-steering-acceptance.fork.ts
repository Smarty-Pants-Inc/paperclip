import { and, desc, eq, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints, runIdentityContexts, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { createLocalEncryptedCipher } from "../secrets/local-encrypted-provider.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import { decryptNativeRunnerCheckpointParts, loadNativeRunnerCheckpointHeader } from "./native-runtime/native-runner-checkpoint.js";
import { automaticSteeringSends } from "./native-runtime/native-steering-delivery.js";
import { answerCustody } from "./question-response-delivery.js";
import { acceptSteeredIdentity, isSamePlace, isStillCallersPlace, lockIdentityTask, onRecordAsSent, placedByCaller, placeVersion, rejectSteeredIdentity, runOwner,
  storedSteeringAcknowledgement, type ReservedPlace, type RunIdentityContext } from "./run-identity.js";

/**
 * Fork: a steered message is confirmed by the process that sent it. When that process loses the run, nobody confirms the
 * message any more: the run's next owner settles it from the run's journal. The journal holds each command before it is
 * sent, and its answer.
 */
type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
type Binding = { companyId: string; issueId: string; runId: string; agentId: string };
/** `gone`: it isn't in the journal, and the journal has thrown commands out. It keeps the latest 500, and every answer to a tool is one. */
type Steer = { state: "not_sent" | "waiting" | "refused" | "unknown" | "gone" } | { state: "accepted"; turnId: string };

/** How long the next owner asks a Runner it has attached. The Runner itself waits 30 s for the model. */
const RUNNER_ANSWER_MS = 60_000;
const JOURNAL_READ_COMMANDS = 16;

/** What the Runner says when it has sent the model nothing. */
const NEVER_SENT = new Set(["Codex has no active provider turn", "Codex steering text is empty or oversized", "Codex request id exhausted"]
  .map(message => `Codex turn steer failed: ${message}`).concat("turn.steer payload.text is required", "turn.steer named a stale or inactive turn",
    "turn.steer violates its bounded contract", "turn.steer correlationId is invalid", "Codex provider session is closed",
    "Codex provider has not been prepared", "Codex provider session requires explicit reconciliation and a fresh session",
    "Codex does not expose queued follow-up through turn.steer", "ACPX provider is not prepared",
    "ACPX turn control failed: ACPX turn control violates its bounded contract", "ACPX turn control failed: ACPX turn control was not negotiated"));
/** The model's own answer to the message, an error. When no answer came, or the stream closed, the Runner's text goes on in another way. */
const PROVIDER_REFUSED = /^Codex turn steer failed: Codex turn\/steer failed: (\{.*)$/s;
/** Pi's own words, whole, for a message that it has not taken: those without the marker are from before it had one. */
const PI_NOT_TAKEN = new Set(["Pi steering refers to a stale or inactive turn", "Pi steering refused: a person's Stop is ending this turn",
  "Pi steering raced the turn end; not delivered", "Pi thread is not open", "Pi steering accepts text input only"]);

function piRefused(answer: string): boolean {
  let message: unknown;
  try { message = (JSON.parse(answer) as { message?: unknown }).message; } catch { return false; }
  return typeof message === "string" && (message.startsWith("pi_steer_not_delivered") || PI_NOT_TAKEN.has(message));
}

/**
 * Whether the error proves that the model doesn't have the message. The Runner writes the same code when the message went out and
 * only the answer to it didn't come: then the words can be in the turn. Pi answers with an error in that case too, and says of a
 * message that it has not taken it.
 */
export function provesNotTaken(provider: string | null, detail: { code?: unknown; message?: unknown } | null | undefined): boolean {
  if (detail?.code !== "command_execution_failed" || typeof detail.message !== "string") return false;
  const answer = PROVIDER_REFUSED.exec(detail.message)?.[1];
  return NEVER_SENT.has(detail.message) || answer !== undefined && (provider !== "pi_rpc" || piRefused(answer));
}

/** Read after the commands: what is thrown out meanwhile shows here, in the same write. */
async function journalIsWhole(db: Db, binding: Binding): Promise<boolean> {
  const header = await loadNativeRunnerCheckpointHeader(db, binding).catch(() => null);
  if (header === null) return false;
  const { state } = JSON.parse(header) as { state?: { compactedThroughControllerSeq?: number } };
  return state !== undefined && !state.compactedThroughControllerSeq;
}

async function journaledSteer(db: Db, { binding, messageId, provider }: OpenAcceptance): Promise<Steer> {
  const ofRun = and(eq(nativeRunnerCheckpoints.companyId, binding.companyId), eq(nativeRunnerCheckpoints.issueId, binding.issueId),
    eq(nativeRunnerCheckpoints.runId, binding.runId));
  const seq = sql<number>`substring(${nativeRunnerCheckpoints.part} from 9)::bigint`;
  let before: number | null = null, found = false;
  // Newest first: at most one message waits, and it was sent last.
  for (;;) {
    const rows: Array<{ part: string; material: Record<string, unknown>; seq: number }> = await db
      .select({ part: nativeRunnerCheckpoints.part, material: nativeRunnerCheckpoints.material, seq }).from(nativeRunnerCheckpoints)
      .where(and(ofRun, sql`${nativeRunnerCheckpoints.part} ~ '^command:[0-9]+$'`, before === null ? undefined : sql`${seq} < ${before}`))
      .orderBy(desc(seq)).limit(JOURNAL_READ_COMMANDS);
    if (!rows.length) return { state: !found ? "unknown" : await journalIsWhole(db, binding) ? "not_sent" : "gone" };
    found = true;
    const parts = await decryptNativeRunnerCheckpointParts(createLocalEncryptedCipher("read"), binding, rows);
    for (const row of rows) {
      const command = JSON.parse(parts.get(row.part)!) as { type?: string; status?: string; payload?: Record<string, unknown>;
        result?: { result?: { code?: unknown; message?: unknown } | null } | null };
      if (command.type !== "turn.steer" || command.payload?.correlationId !== messageId) continue;
      if (command.status === "completed" && typeof command.payload.providerTurnId === "string")
        return { state: "accepted", turnId: command.payload.providerTurnId };
      if (command.status === "failed" && provesNotTaken(provider, command.result?.result)) return { state: "refused" };
      return { state: command.status === "pending" ? "waiting" : "unknown" };
    }
    before = Number(rows.at(-1)!.seq);
  }
}

type OpenAcceptance = { binding: Binding; sessionId: string | null; context: RunIdentityContext; messageId: string; provider: string | null; mark: LeftOpen };
export type LeftOpen = ReservedPlace & { id: string };

/** The run's open acceptance; with `left`, only that one. */
async function openAcceptance(db: Db, runId: string, left?: LeftOpen): Promise<OpenAcceptance | null> {
  const [row] = await db.select({ context: runIdentityContexts, agentId: heartbeatRuns.agentId, issueId: heartbeatRuns.nativeIssueId, sessionId: heartbeatRuns.nativeSessionId, version: placeVersion, owner: runOwner,
    provider: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{nativeExecutionInput,provider,kind}'` })
    .from(runIdentityContexts).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, runIdentityContexts.runId),
      eq(heartbeatRuns.companyId, runIdentityContexts.companyId)))
    .leftJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
    .where(and(eq(runIdentityContexts.runId, runId), eq(runIdentityContexts.status, "pending"), eq(heartbeatRuns.status, "running"),
      left ? eq(runIdentityContexts.id, left.id) : undefined)).limit(1);
  if (!row?.context.messageId || !row.issueId || left && left.version !== row.version || await storedSteeringAcknowledgement(db, row.context)) return null;
  return { binding: { companyId: row.context.companyId, runId, agentId: row.agentId, issueId: row.issueId }, sessionId: row.sessionId, context: row.context,
    messageId: row.context.messageId, provider: row.provider, mark: { id: row.context.id, version: row.version, owner: row.owner } };
}

/**
 * Writes the outcome of `open` under the locks of its task and run, if it is still what was read: the same reservation, on a run that
 * works on, has the task and has the same owner. Whatever came after it belongs to somebody else.
 */
async function settle(db: Db, { binding, context, mark }: OpenAcceptance, write: (tx: Tx) => Promise<unknown>): Promise<boolean> {
  return db.transaction(async tx => {
    const [task] = await tx.select({ run: issues.executionRunId }).from(issues).where(and(eq(issues.id, binding.issueId),
      eq(issues.companyId, binding.companyId))).for("no key update");
    const [run] = await tx.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, binding.runId),
      eq(heartbeatRuns.companyId, binding.companyId))).for("no key update");
    if (task?.run !== binding.runId || run?.status !== "running") return false;
    if (!await isSamePlace(tx, context, mark)) return false;
    await write(tx);
    return true;
  });
}

/**
 * Whoever ends the message's place also gives back, in the same step, the person's stopped answers that it carried: its sender leaves them
 * alone once the place is no longer its own. A refusal in the journal holds for every send of the message in this run. The Runner takes it once.
 */
async function endPlace(tx: Tx, { binding, context, messageId }: OpenAcceptance) {
  await rejectSteeredIdentity(tx, context);
  await answerCustody.refuseSteer(tx, binding, binding.runId, messageId);
}

/** The Runner has the message. The receipt is the one its sender would have written: whoever reads it settles the queue. The run's log checks each event against its contract. */
async function confirm(db: Db, open: OpenAcceptance, turnId: string) {
  const { binding, sessionId, context, messageId } = open;
  if (!await settle(db, open, async () => undefined)) return false;
  const sourceInstanceId = `steering-settlement:${context.id}`;
  const event = { schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed", runId: binding.runId, normalizedSessionId: sessionId, turnId,
    itemId: `${turnId}:steer:${messageId}`, sourceKind: "control_plane", sourceInstanceId, sourceEventId: context.id, sourceSeq: 1,
    emittedAt: new Date().toISOString(), priority: 0,
    payload: { kind: "steering_acknowledgement", text: "Steering acknowledged for the active turn.", status: "acknowledged" } };
  const [written] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, binding.companyId), eq(heartbeatRunEvents.runId, binding.runId), eq(heartbeatRunEvents.sourceInstanceId, sourceInstanceId))).limit(1);
  if (!written) await appendHeartbeatRunEvent(db, { companyId: binding.companyId, runId: binding.runId, agentId: binding.agentId,
    eventType: event.eventType, stream: "system", level: "info", payload: { prpEvent: event },
    nativeSource: { sourceInstanceId, sourceEventId: event.sourceEventId, sourceSeq: 1, protocolSchemaVersion: 1, canonicalPayload: event } });
  return settle(db, open, tx => acceptSteeredIdentity(tx, context));
}

/**
 * What the sender wrote down about its attempt, as it stood before the journal was read. `gone`: another process made it, and that
 * process has lost the run. `routed`: the message was handed to the run's owner, whose worker still sends it.
 */
type Attempt = { sends: string[]; reservations: Map<string, unknown>; gone: boolean; routed: boolean };

async function attemptOf(db: Db, { binding, messageId }: OpenAcceptance): Promise<Attempt> {
  const { localSteeringOwnerId } = await import("../modules/wake-queue/index.js");
  const reservation = sql<Record<string, unknown>>`${agentWakeupRequests.payload}->'queuedSteeringReservations'->${messageId}::text`;
  const wakes = await db.select({ id: agentWakeupRequests.id, reservation }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, binding.companyId), eq(agentWakeupRequests.agentId, binding.agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${binding.issueId}`,
    sql`${reservation}->>'targetRunId' = ${binding.runId}`));
  const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.companyId, binding.companyId)));
  const sends = automaticSteeringSends(run?.result).filter(send => send.commentId === messageId && send.state === "pending");
  const commands = run?.result?.nativeSteeringCommands;
  const senders = [...sends.map(send => send.ownerBootId !== currentControllerBootId()), ...wakes.map(wake => wake.reservation.ownerId !== localSteeringOwnerId)];
  return { sends: sends.map(send => send.attemptId), reservations: new Map(wakes.map(wake => [wake.id, wake.reservation])),
    gone: senders.length > 0 && senders.every(Boolean),
    routed: Array.isArray(commands) && commands.some(command => command?.state === "pending" && command.input?.commentId === messageId) };
}

/** The message was never sent: it is an ordinary saved message again, and the run stays with its person. Only this attempt is taken back. */
async function giveBack(db: Db, open: OpenAcceptance, attempt: Attempt) {
  const { binding, messageId } = open;
  return settle(db, open, async tx => {
    const ofRun = and(eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.companyId, binding.companyId));
    const reservation = sql`${agentWakeupRequests.payload}->'queuedSteeringReservations'->${messageId}::text`;
    for (const [id, saved] of attempt.reservations) await tx.update(agentWakeupRequests).set({ updatedAt: new Date(),
      payload: sql`${agentWakeupRequests.payload} #- array['queuedSteeringReservations', ${messageId}::text]` }).where(and(eq(agentWakeupRequests.id, id),
      eq(agentWakeupRequests.companyId, binding.companyId), sql`${reservation} = ${JSON.stringify(saved)}::jsonb`));
    const [run] = await tx.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(ofRun);
    const sends = automaticSteeringSends(run?.result), taken = (send: (typeof sends)[number]) => send.state === "pending" && attempt.sends.includes(send.attemptId);
    if (sends.some(taken)) await tx.update(heartbeatRuns).set({ resultJson: { ...run!.result,
      automaticSteeringSends: sends.map(send => taken(send) ? { ...send, state: "rejected" as const } : send) } }).where(ofRun);
    await endPlace(tx, open);
  });
}

/**
 * Settles what the journal decides. True: only the Runner can say it, or nobody, or the message has a sender that can still send it.
 */
async function settleFromJournal(db: Db, open: OpenAcceptance, beforeStart = false): Promise<boolean> {
  const attempt = await attemptOf(db, open);
  const steer = await journaledSteer(db, open);
  if (steer.state === "waiting" || steer.state === "unknown" || steer.state === "gone") return true;
  if (steer.state === "not_sent" && (attempt.routed || !attempt.gone)) {
    // A routed Steer keeps its place, and this server's worker sends it again once the run is attached. It takes only answers that are held.
    if (beforeStart && attempt.routed) await settle(db, open, tx => answerCustody.refuseSteer(tx, open.binding, open.binding.runId, open.messageId));
    return true;
  }
  const settled = steer.state === "accepted" ? await confirm(db, open, steer.turnId)
    : steer.state === "not_sent" ? await giveBack(db, open, attempt)
      // The record of the send stays: this turn is not asked twice, and the message is delivered after this run.
      : await settle(db, open, tx => endPlace(tx, open));
  if (settled) logger.info({ runId: open.binding.runId, messageId: open.messageId, outcome: steer.state },
    "settled a steered message that the run's earlier owner left unconfirmed");
  return false;
}

/** The sender is here, and could not tell from the error whether the message was taken. True: the journal proves that it was not. */
export async function settleFailedAcceptance(db: Db, runId: string): Promise<boolean> {
  const open = await openAcceptance(db, runId);
  if (!open || (await journaledSteer(db, open)).state !== "refused") return false;
  if (!await settle(db, open, tx => endPlace(tx, open))) return false;
  logger.info({ runId, messageId: open.messageId }, "a steered message ended with an error of the Runner; the run stays with its person");
  return true;
}

/**
 * A call that has reserved the message's place ends before it has sent anything, and gives the place back. A place that was there before
 * the call is not its own: the same message can be on its way, or in the turn, by another call or an earlier owner. Then only the journal
 * says that it is not. `sent`: what is on record as being sent can be this call's own, and that has failed.
 */
export async function giveUpPlace(db: Db, context: RunIdentityContext, sent = false): Promise<void> {
  const { companyId, runId, messageId } = context;
  let found: LeftOpen | undefined;
  if (!placedByCaller(context)) {
    const open = await openAcceptance(db, runId);
    if (open?.context.id !== context.id) return;
    found = open.mark;
    const { state } = await journaledSteer(db, open);
    if (state === "refused") await settle(db, open, tx => endPlace(tx, open));
    if (state !== "not_sent") return;
  }
  await db.transaction(async tx => {
    await lockIdentityTask(tx, companyId, runId);
    const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId))).for("no key update");
    if (!run || !messageId || await onRecordAsSent(tx, run, messageId, sent ? undefined : context.id)) return;
    // A routed Steer: the owner's worker marks it before it sends.
    const commands = run.resultJson?.nativeSteeringCommands;
    if (Array.isArray(commands) && commands.some(command => command?.state === "pending" && command.reserved === true
      && command.input?.commentId === messageId)) return;
    // Also when the run has gone to the next owner meanwhile: that one can't end the place of a call it doesn't know.
    if (!await (found ? isSamePlace(tx, context, found, true) : isStillCallersPlace(tx, context, true))) return;
    await rejectSteeredIdentity(tx, context);
  });
}

/**
 * A call's own send has failed for certain. It ends the reservation that this call made, and no other: the run can have gone to the next
 * owner, which found the message unsent and sent it itself. Without a send, or when the message had its place before, the journal is asked.
 */
export async function rejectOwnPlace(db: Db, context: RunIdentityContext, sent: boolean): Promise<void> {
  if (!sent || !placedByCaller(context)) return giveUpPlace(db, context, sent);
  await db.transaction(async tx => {
    await lockIdentityTask(tx, context.companyId, context.runId);
    await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, context.runId),
      eq(heartbeatRuns.companyId, context.companyId))).for("no key update");
    if (await isStillCallersPlace(tx, context)) await rejectSteeredIdentity(tx, context);
  });
}

/** For a place that was there before: its message can have been sent, and the journal no longer has it. It isn't sent into the same turn again. */
export async function sentBeforeAndForgotten(db: Db, context: RunIdentityContext): Promise<boolean> {
  const open = await openAcceptance(db, context.runId);
  return open?.context.id === context.id && (await journaledSteer(db, open)).state === "gone";
}

/**
 * Before the next owner prepares the run. Returns the acceptance that is still open: only the Runner can say more about it. A message
 * of which nobody can say whether the model has it stays open for as long as the run goes on: the model can act on it, so
 * nothing is done in the name of the person before it. It is delivered again after this run.
 */
export async function settleAcceptanceLeftOpen(db: Db, runId: string): Promise<LeftOpen | null> {
  const open = await openAcceptance(db, runId);
  return open && await settleFromJournal(db, open, true) ? open.mark : null;
}

/**
 * After the next owner attached the run's session: an unanswered command was sent to the Runner again, which answers it once.
 * `leftOpen` is the acceptance of the earlier owner. One that is reserved from now on, of the same message too, has its own sender.
 */
export async function awaitAcceptanceLeftOpen(db: Db, binding: Binding, leftOpen: LeftOpen | null, waitMs = RUNNER_ANSWER_MS): Promise<void> {
  for (const end = Date.now() + waitMs; leftOpen;) {
    const open = await openAcceptance(db, binding.runId, leftOpen);
    if (!open || !await settleFromJournal(db, open)) break;
    if (Date.now() >= end) {
      logger.warn({ runId: binding.runId, messageId: open.messageId }, "a steered message stays unconfirmed after its run changed owners");
      break;
    }
    await new Promise(resolve => setTimeout(resolve, 250));
  }
  // A receipt that was there before the session was: the queue takes it only from an attached one, and no later run gets the message again.
  const { reconsiderQueuedCommentSteering } = await import("../modules/wake-queue/index.js");
  await reconsiderQueuedCommentSteering(db, binding);
}
