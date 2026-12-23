import { and, desc, eq, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issues, nativeRunnerCheckpoints, runIdentityContexts, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { createLocalEncryptedCipher } from "../secrets/local-encrypted-provider.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import { decryptNativeRunnerCheckpointParts } from "./native-runtime/native-runner-checkpoint.js";
import { automaticSteeringSends } from "./native-runtime/native-steering-delivery.js";
import { reconcileSteeredIdentity, rejectSteeredIdentity, storedSteeringAcknowledgement, type RunIdentityContext } from "./run-identity.js";

/**
 * Fork: a steered message is confirmed by the process that sent it. When that process loses the run, nobody confirms the
 * message any more: the run's next owner settles it from the run's journal. The journal holds each command before it is
 * sent, and its answer.
 */
type Binding = { companyId: string; issueId: string; runId: string; agentId: string };
type Steer = { state: "not_sent" | "waiting" | "refused" | "unknown" } | { state: "accepted"; turnId: string };

/** How long the next owner asks a Runner it has attached. The Runner itself waits 30 s for the model. */
const RUNNER_ANSWER_MS = 60_000;
const JOURNAL_READ_COMMANDS = 16;

/** What the Runner says when it has sent the model nothing. */
const NEVER_SENT = new Set(["Codex has no active provider turn", "Codex steering text is empty or oversized", "Codex request id exhausted"]
  .map(message => `Codex turn steer failed: ${message}`).concat("turn.steer payload.text is required", "turn.steer named a stale or inactive turn",
    "turn.steer violates its bounded contract", "turn.steer correlationId is invalid"));
/** The model's own answer to the message, an error. When no answer came, or the stream closed, the Runner's text goes on in another way. */
const PROVIDER_REFUSED = /^Codex turn steer failed: Codex turn\/steer failed: \{/;

/**
 * Whether the error proves that the model doesn't have the message. The Runner writes the same code when the message went out and
 * only the answer to it didn't come: then the words can be in the turn. Pi answers with an error in that case too, and names a
 * message that it has not delivered.
 */
export function provesNotTaken(provider: string | null, detail: { code?: unknown; message?: unknown } | null | undefined): boolean {
  if (detail?.code !== "command_execution_failed" || typeof detail.message !== "string") return false;
  return NEVER_SENT.has(detail.message) || PROVIDER_REFUSED.test(detail.message) && (provider !== "pi_rpc" || detail.message.includes("pi_steer_not_delivered"));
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
    if (!rows.length) return { state: found ? "not_sent" : "unknown" };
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

type OpenAcceptance = { binding: Binding; context: RunIdentityContext; messageId: string; provider: string | null };

/** The run's open acceptance; with `id`, only that one. */
async function openAcceptance(db: Db, runId: string, id?: string): Promise<OpenAcceptance | null> {
  const [row] = await db.select({ context: runIdentityContexts, agentId: heartbeatRuns.agentId, issueId: heartbeatRuns.nativeIssueId,
    provider: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{nativeExecutionInput,provider,kind}'` })
    .from(runIdentityContexts).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, runIdentityContexts.runId),
      eq(heartbeatRuns.companyId, runIdentityContexts.companyId)))
    .where(and(eq(runIdentityContexts.runId, runId), eq(runIdentityContexts.status, "pending"), eq(heartbeatRuns.status, "running"),
      id ? eq(runIdentityContexts.id, id) : undefined)).limit(1);
  if (!row?.context.messageId || !row.issueId || await storedSteeringAcknowledgement(db, row.context)) return null;
  return { binding: { companyId: row.context.companyId, runId, agentId: row.agentId, issueId: row.issueId }, context: row.context,
    messageId: row.context.messageId, provider: row.provider };
}

/** The Runner has the message. The receipt is the one its sender would have written: whoever reads it settles the queue. */
async function confirm(db: Db, { binding, context, messageId }: OpenAcceptance, turnId: string) {
  const sourceInstanceId = `steering-settlement:${context.id}`;
  const event = { schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed", runId: binding.runId, turnId,
    itemId: `${turnId}:steer:${messageId}`, sourceKind: "controller", sourceInstanceId, sourceEventId: context.id, sourceSeq: 1,
    emittedAt: new Date().toISOString(), priority: 0,
    payload: { kind: "steering_acknowledgement", text: "Steering acknowledged for the active turn.", status: "acknowledged" } };
  const [written] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, binding.companyId), eq(heartbeatRunEvents.runId, binding.runId), eq(heartbeatRunEvents.sourceInstanceId, sourceInstanceId))).limit(1);
  if (!written) await appendHeartbeatRunEvent(db, { companyId: binding.companyId, runId: binding.runId, agentId: binding.agentId,
    eventType: event.eventType, stream: "system", level: "info", payload: { prpEvent: event },
    nativeSource: { sourceInstanceId, sourceEventId: event.sourceEventId, sourceSeq: 1, protocolSchemaVersion: 1, canonicalPayload: event } });
  await reconcileSteeredIdentity(db, context);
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
async function giveBack(db: Db, { binding, context, messageId }: OpenAcceptance, attempt: Attempt) {
  await db.transaction(async tx => {
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, binding.issueId), eq(issues.companyId, binding.companyId)))
      .for("no key update");
    const ofRun = and(eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.companyId, binding.companyId));
    const reservation = sql`${agentWakeupRequests.payload}->'queuedSteeringReservations'->${messageId}::text`;
    for (const [id, saved] of attempt.reservations) await tx.update(agentWakeupRequests).set({ updatedAt: new Date(),
      payload: sql`${agentWakeupRequests.payload} #- array['queuedSteeringReservations', ${messageId}::text]` }).where(and(eq(agentWakeupRequests.id, id),
      eq(agentWakeupRequests.companyId, binding.companyId), sql`${reservation} = ${JSON.stringify(saved)}::jsonb`));
    const [run] = await tx.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(ofRun).for("no key update");
    const sends = automaticSteeringSends(run?.result), taken = (send: (typeof sends)[number]) => send.state === "pending" && attempt.sends.includes(send.attemptId);
    if (sends.some(taken)) await tx.update(heartbeatRuns).set({ resultJson: { ...run!.result,
      automaticSteeringSends: sends.map(send => taken(send) ? { ...send, state: "rejected" as const } : send) } }).where(ofRun);
    await rejectSteeredIdentity(tx, context);
  });
}

/**
 * Settles what the journal decides. True: only the Runner can say it, or nobody, or the message has a sender that can still send it.
 * `last`: a sender that is here has had its time.
 */
async function settleFromJournal(db: Db, open: OpenAcceptance, last = false): Promise<boolean> {
  const attempt = await attemptOf(db, open);
  const steer = await journaledSteer(db, open);
  if (steer.state === "waiting" || steer.state === "unknown") return true;
  if (steer.state === "not_sent" && (attempt.routed || !attempt.gone && !last)) return true;
  if (steer.state === "accepted") await confirm(db, open, steer.turnId);
  else if (steer.state === "not_sent") await giveBack(db, open, attempt);
  // The record of the send stays: this turn is not asked twice, and the message is delivered after this run.
  else await rejectSteeredIdentity(db, open.context);
  logger.info({ runId: open.binding.runId, messageId: open.messageId, outcome: steer.state },
    "settled a steered message that the run's earlier owner left unconfirmed");
  return false;
}

/** The sender is here, and could not tell from the error whether the message was taken. True: the journal proves that it was not. */
export async function settleFailedAcceptance(db: Db, runId: string): Promise<boolean> {
  const open = await openAcceptance(db, runId);
  if (!open || (await journaledSteer(db, open)).state !== "refused") return false;
  await rejectSteeredIdentity(db, open.context);
  logger.info({ runId, messageId: open.messageId }, "a steered message ended with an error of the Runner; the run stays with its person");
  return true;
}

/**
 * Before the next owner prepares the run. Returns the acceptance that is still open: only the Runner can say more about it. A message
 * of which nobody can say whether the model has it stays open for as long as the run goes on: the model can act on it, so
 * nothing is done in the name of the person before it. It is delivered again after this run.
 */
export async function settleAcceptanceLeftOpen(db: Db, runId: string): Promise<string | null> {
  const open = await openAcceptance(db, runId);
  return open && await settleFromJournal(db, open) ? open.context.id : null;
}

/**
 * After the next owner attached the run's session: an unanswered command was sent to the Runner again, which answers it once.
 * `leftOpen` is the acceptance of the earlier owner. One that is reserved from now on has its own sender.
 */
export async function awaitAcceptanceLeftOpen(db: Db, binding: Binding, leftOpen: string | null, waitMs = RUNNER_ANSWER_MS): Promise<void> {
  for (const end = Date.now() + waitMs; leftOpen;) {
    const open = await openAcceptance(db, binding.runId, leftOpen);
    const last = Date.now() >= end;
    if (!open || !await settleFromJournal(db, open, last)) break;
    if (last) {
      logger.warn({ runId: binding.runId, messageId: open.messageId }, "a steered message stays unconfirmed after its run changed owners");
      break;
    }
    await new Promise(resolve => setTimeout(resolve, 250));
  }
  // A receipt that was there before the session was: the queue takes it only from an attached one, and no later run gets the message again.
  const { reconsiderQueuedCommentSteering } = await import("../modules/wake-queue/index.js");
  await reconsiderQueuedCommentSteering(db, binding);
}
