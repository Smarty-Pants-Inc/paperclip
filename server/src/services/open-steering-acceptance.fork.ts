import { and, desc, eq, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issues, nativeRunnerCheckpoints, runIdentityContexts, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { createLocalEncryptedCipher } from "../secrets/local-encrypted-provider.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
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

/** How long the next owner asks a Runner it has attached, before the message counts as not confirmed. */
const RUNNER_ANSWER_MS = 30_000;
const JOURNAL_READ_COMMANDS = 16;

async function journaledSteer(db: Db, binding: Binding, messageId: string): Promise<Steer> {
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
        result?: { result?: { code?: unknown } | null } | null };
      if (command.type !== "turn.steer" || command.payload?.correlationId !== messageId) continue;
      if (command.status === "completed" && typeof command.payload.providerTurnId === "string")
        return { state: "accepted", turnId: command.payload.providerTurnId };
      if (command.status === "failed" && command.result?.result?.code !== "execution_indeterminate") return { state: "refused" };
      return { state: command.status === "pending" ? "waiting" : "unknown" };
    }
    before = Number(rows.at(-1)!.seq);
  }
}

async function openAcceptance(db: Db, runId: string): Promise<{ binding: Binding; context: RunIdentityContext; messageId: string } | null> {
  const [row] = await db.select({ context: runIdentityContexts, agentId: heartbeatRuns.agentId, issueId: heartbeatRuns.nativeIssueId })
    .from(runIdentityContexts).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, runIdentityContexts.runId),
      eq(heartbeatRuns.companyId, runIdentityContexts.companyId)))
    .where(and(eq(runIdentityContexts.runId, runId), eq(runIdentityContexts.status, "pending"), eq(heartbeatRuns.status, "running"))).limit(1);
  if (!row?.context.messageId || !row.issueId || await storedSteeringAcknowledgement(db, row.context)) return null;
  return { binding: { companyId: row.context.companyId, runId, agentId: row.agentId, issueId: row.issueId }, context: row.context,
    messageId: row.context.messageId };
}

/** The Runner has the message. The receipt is the one its sender would have written: whoever reads it settles the queue. */
async function confirm(db: Db, { binding, context, messageId }: NonNullable<Awaited<ReturnType<typeof openAcceptance>>>, turnId: string) {
  const sourceInstanceId = `steering-settlement:${context.id}`;
  const event = { schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed", runId: binding.runId, turnId,
    itemId: `${turnId}:steer:${messageId}`, sourceKind: "controller", sourceInstanceId, sourceEventId: context.id, sourceSeq: 1,
    emittedAt: new Date().toISOString(), priority: 0,
    payload: { kind: "steering_acknowledgement", text: "Steering acknowledged for the active turn.", status: "acknowledged" } };
  const [written] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.runId, binding.runId), eq(heartbeatRunEvents.sourceInstanceId, sourceInstanceId))).limit(1);
  if (!written) await appendHeartbeatRunEvent(db, { companyId: binding.companyId, runId: binding.runId, agentId: binding.agentId,
    eventType: event.eventType, stream: "system", level: "info", payload: { prpEvent: event },
    nativeSource: { sourceInstanceId, sourceEventId: event.sourceEventId, sourceSeq: 1, protocolSchemaVersion: 1, canonicalPayload: event } });
  await reconcileSteeredIdentity(db, context);
}

/** The message was never sent: it is an ordinary saved message again, and the run stays with its person. */
async function giveBack(db: Db, { binding, context, messageId }: NonNullable<Awaited<ReturnType<typeof openAcceptance>>>) {
  await db.transaction(async tx => {
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, binding.issueId), eq(issues.companyId, binding.companyId)))
      .for("no key update");
    const reservation = sql`${agentWakeupRequests.payload}->'queuedSteeringReservations'->${messageId}::text`;
    const wakes = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, binding.companyId), eq(agentWakeupRequests.agentId, binding.agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${binding.issueId}`,
      sql`${reservation}->>'targetRunId' = ${binding.runId}`)).for("update");
    const [run] = await tx.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, binding.runId),
      eq(heartbeatRuns.companyId, binding.companyId))).for("no key update");
    for (const wake of wakes) await tx.update(agentWakeupRequests).set({ updatedAt: new Date(),
      payload: sql`${agentWakeupRequests.payload} #- array['queuedSteeringReservations', ${messageId}::text]` }).where(eq(agentWakeupRequests.id, wake.id));
    const sends = automaticSteeringSends(run?.result);
    if (sends.some(send => send.commentId === messageId && send.state === "pending")) await tx.update(heartbeatRuns).set({ resultJson: { ...run!.result,
      automaticSteeringSends: sends.map(send => send.commentId === messageId && send.state === "pending" ? { ...send, state: "rejected" as const } : send) } })
      .where(eq(heartbeatRuns.id, binding.runId));
    await rejectSteeredIdentity(tx, context);
  });
}

/** Settles what the journal decides. True: only the Runner can say it. */
async function settleFromJournal(db: Db, open: NonNullable<Awaited<ReturnType<typeof openAcceptance>>>): Promise<boolean> {
  const steer = await journaledSteer(db, open.binding, open.messageId);
  if (steer.state === "waiting" || steer.state === "unknown") return true;
  if (steer.state === "accepted") await confirm(db, open, steer.turnId);
  else if (steer.state === "not_sent") await giveBack(db, open);
  // The record of the send stays: this turn is not asked twice, and the message is delivered after this run.
  else await rejectSteeredIdentity(db, open.context);
  logger.info({ runId: open.binding.runId, messageId: open.messageId, outcome: steer.state },
    "settled a steered message that the run's earlier owner left unconfirmed");
  return false;
}

/** Nobody can say whether the Runner has the message. It counts as not taken, as a refused one does. */
async function leaveUnconfirmed(db: Db, open: NonNullable<Awaited<ReturnType<typeof openAcceptance>>>) {
  await rejectSteeredIdentity(db, open.context);
  logger.warn({ runId: open.binding.runId, messageId: open.messageId }, "a steered message stayed unconfirmed after its run changed owners");
}

/** The sender is here, and could not tell from the Runner's error whether the message was taken. The error stands in the journal, so no
 * other answer comes. True: the message counts as not taken. */
export async function settleFailedAcceptance(db: Db, runId: string): Promise<boolean> {
  const open = await openAcceptance(db, runId);
  if (!open || (await journaledSteer(db, open.binding, open.messageId)).state !== "refused") return false;
  await rejectSteeredIdentity(db, open.context);
  logger.info({ runId, messageId: open.messageId }, "a steered message ended with an error of the Runner; the run stays with its person");
  return true;
}

/** Before the next owner prepares the run. `runnerLives`: the run is attached to the Runner that may have the message. */
export async function settleAcceptanceLeftOpen(db: Db, runId: string, runnerLives: boolean): Promise<void> {
  const open = await openAcceptance(db, runId);
  if (open && await settleFromJournal(db, open) && !runnerLives) await leaveUnconfirmed(db, open);
}

/** After the next owner attached the run's session: an unanswered command was sent to the Runner again, which answers it once. */
export async function awaitAcceptanceLeftOpen(db: Db, binding: Binding, waitMs = RUNNER_ANSWER_MS): Promise<void> {
  for (const end = Date.now() + waitMs; ;) {
    const open = await openAcceptance(db, binding.runId);
    if (!open || !await settleFromJournal(db, open)) break;
    if (Date.now() >= end) { await leaveUnconfirmed(db, open); break; }
    await new Promise(resolve => setTimeout(resolve, 250));
  }
  // A receipt that was there before the session was: the queue takes it only from an attached one, and no later run gets the message again.
  const { reconsiderQueuedCommentSteering } = await import("../modules/wake-queue/index.js");
  await reconsiderQueuedCommentSteering(db, binding);
}
