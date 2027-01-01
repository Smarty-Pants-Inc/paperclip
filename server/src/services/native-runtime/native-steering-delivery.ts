import { createHash, randomUUID } from "node:crypto";
import { and, desc, eq, gt, inArray, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, issueComments, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { conflict, forbidden } from "../../errors.js";
import type { SteerQueuedCommentInput } from "../../modules/wake-queue/index.js";
import type { AuthorizationActor } from "../authorization.js";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "../delivery-work-notifications.js";
import { activeNativeExecutionRunIds } from "./native-active-runs.js";
import { lockNativeCommandOwner, nativeCommandOwnerLive, notifyNativeCommand, readActiveNativeTurn, subscribeNativeCommandOwnerAttachment,
  waitForNativeCommandAck, type NativeCommandOwner } from "./native-command-delivery.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { storedSteeringAcknowledgement } from "../run-identity.js";

type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
export type SteeringAuthority = { userId: string; source?: AuthorizationActor["source"]; keyId?: string | null };
export type NativeSteeringCommand = {
  attemptId?: string;
  reserved?: boolean;
  /** Only an opening named by every copy that could have been accepted. */
  combinedOpeningId?: string;
  input: SteerQueuedCommentInput;
  authority: SteeringAuthority;
  messageDigest: string;
  turnId: string;
  state: "pending" | "acknowledged" | "denied" | "rejected";
};
const topic = DELIVERY_QUEUES.nativeSteering;
const commands = (result: Record<string, unknown> | null | undefined): NativeSteeringCommand[] =>
  Array.isArray(result?.nativeSteeringCommands) ? result.nativeSteeringCommands : [];
const runScope = ({ issue, targetRunId }: SteerQueuedCommentInput) =>
  and(eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.id, targetRunId));
const sameCommand = (saved: NativeSteeringCommand, input: SteerQueuedCommentInput) =>
  saved.input.queueId === input.queueId && saved.input.commentId === input.commentId;

/** An automatic steer recorded before its send by the run's owner (boot and generation) for the turn it
 * targets (written only by the sending process, never by the owner's steering worker). Pending until its
 * receipt, its refusal, or the end of the run. */
export type AutomaticSteeringSend = { attemptId: string; queueId: string; commentId: string; combinedOpeningId?: string; ownerBootId: string;
  ownerGeneration: number; turnId: string; state: "pending" | "acknowledged" | "rejected"; recordedAt: string };
export const automaticSteeringSends = (result: Record<string, unknown> | null | undefined): AutomaticSteeringSend[] =>
  Array.isArray(result?.automaticSteeringSends) ? result.automaticSteeringSends : [];
export const pendingAutomaticSteeringSend = (result: Record<string, unknown> | null | undefined, queueId: string, commentId: string) =>
  automaticSteeringSends(result).find(send => send.state === "pending" && send.queueId === queueId && send.commentId === commentId);
/** A routed command of this queue entry that the owner's worker will still send or settle. */
export const pendingRoutedSteering = (result: Record<string, unknown> | null | undefined, queueId: string, commentId: string) =>
  commands(result).some(command => command.state === "pending" && command.input.queueId === queueId && command.input.commentId === commentId);

/** A receipt for a queue entry settles every automatic send of that entry still pending: the message is
 * in the session and its queue entry is consumed. Without such a send the run's result is unchanged. */
export function settleAutomaticSteeringSends(result: Record<string, unknown>, queueId: string, commentId: string) {
  if (!pendingAutomaticSteeringSend(result, queueId, commentId)) return result;
  return { ...result, automaticSteeringSends: automaticSteeringSends(result).map(send => send.state === "pending"
    && send.queueId === queueId && send.commentId === commentId ? { ...send, state: "acknowledged" as const } : send) };
}

/** One reservation for both senders. An automatic send of this entry whose outcome is unknown is never
 * sent again by the routed Steer; only the receiver's stored acknowledgement may settle it, and then
 * the owner's worker reads that acknowledgement and sends nothing. True: leave the entry alone. */
async function automaticSendInFlight(tx: Pick<Db, "select">, result: Record<string, unknown> | null | undefined, input: SteerQueuedCommentInput) {
  return Boolean(pendingAutomaticSteeringSend(result, input.queueId, input.commentId)) && !await storedSteeringAcknowledgement(tx,
    { companyId: input.issue.companyId, runId: input.targetRunId, messageId: input.commentId });
}

/** This process as the run's owner: its boot on the run's coordinator row, at that row's generation.
 * A hint only: each owner transaction locks that row for this boot and generation first, and checks its
 * lease by the database clock after its last wait (lockNativeSteeringOwner, assertNativeSteeringOwnerLive). */
export async function readNativeSteeringOwner(db: Pick<Db, "select">,
  input: Pick<SteerQueuedCommentInput, "issue" | "targetRunId">): Promise<NativeCommandOwner | null> {
  const { bootId } = await currentNativeControllerIdentity();
  const [row] = await db.select({ generation: nativeRunFinalizations.controllerGeneration }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.runId, input.targetRunId), eq(nativeRunFinalizations.companyId, input.issue.companyId),
    eq(nativeRunFinalizations.controllerBootId, bootId)));
  return row ? { bootId, generation: row.generation } : null;
}

export function nativeSteeringReserved(result: Record<string, unknown> | null | undefined, queueId: string, commentId: string,
  wakePayload?: Record<string, unknown> | null) {
  const isReserved = (reservations: unknown) => {
    const reservation = typeof reservations === "object" && reservations !== null && !Array.isArray(reservations)
      ? (reservations as Record<string, unknown>)[commentId] : null;
    return typeof reservation === "object" && reservation !== null && !Array.isArray(reservation)
      && (reservation as Record<string, unknown>).queueId === queueId;
  };
  return commands(result).some(command => command.state === "pending" && command.reserved === true
    && command.input.queueId === queueId && command.input.commentId === commentId)
    || automaticSteeringSends(result).some(send => send.state === "pending" && send.queueId === queueId && send.commentId === commentId)
    || isReserved(result?.queuedSteeringReservations) || isReserved(wakePayload?.queuedSteeringReservations);
}

/**
 * Fork: somebody has stopped or paused the turn before the receipt of a message that was sent into it was settled. That turn answers
 * nobody any more, so the message goes on waiting for a run of its own. What the person who pressed Stop had typed in Paperclip goes back
 * to their input box; a message that came from outside under their account doesn't (person-stop-before-turn.ts), and waits like the others.
 * The caller holds the issue and the wake.
 */
export async function waitsAfterStop(tx: Pick<Tx, "select">, { companyId, runId, commentId }: { companyId: string; runId: string; commentId: string }) {
  const [run] = await tx.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId))).for("no key update");
  const stop = run?.result?.personStop as { userId?: unknown } | undefined;
  if (run?.result?.pauseTurnStop || run?.result?.treeHoldTurnStop) return true;
  if (!stop) return false;
  const [comment] = await tx.select({ author: issueComments.authorUserId, outside: sql<string | null>`${issueComments.metadata}->>'sourceChannel'` }).from(issueComments)
    .where(and(eq(issueComments.id, commentId), eq(issueComments.companyId, companyId)));
  return comment !== undefined && (comment.author !== stop.userId || Boolean(comment.outside));
}

/** The owner's send claim: the caller already holds the coordinator (lockNativeSteeringOwner). */
export async function reserveNativeSteering(tx: Tx, command: NativeSteeringCommand, owner: NativeCommandOwner,
  nextOpeningId: string | undefined, localReservation?: { combinedOpeningId?: string }) {
  const scope = runScope(command.input);
  const [run] = await tx.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(and(scope, eq(heartbeatRuns.status, "running"))).for("no key update");
  const saved = commands(run?.result);
  const current = pendingNativeSteeringAttempt(run?.result, command);
  if (!current) return false;
  const { input } = command;
  const automatic = pendingAutomaticSteeringSend(run.result, input.queueId, input.commentId);
  const receipt = await storedSteeringAcknowledgement(tx, {
    companyId: input.issue.companyId, runId: input.targetRunId, messageId: input.commentId,
  }, command.turnId);
  if (automatic && (!receipt || automatic.turnId !== command.turnId)) return false;

  // A stored yes is for the earlier send, even if a different sender reserved it.
  const previous = current.reserved ? current : automatic ?? localReservation;
  let combinedOpeningId = previous?.combinedOpeningId;
  if (!receipt) {
    // A retry can send again. Keep a name only if every possible copy agrees, including old reservations.
    if (!previous) combinedOpeningId = nextOpeningId;
    else if (combinedOpeningId !== nextOpeningId) combinedOpeningId = undefined;
  }
  await assertNativeSteeringOwnerLive(tx, input, owner);
  if (!current.reserved || current.combinedOpeningId !== combinedOpeningId) {
    await tx.update(heartbeatRuns).set({ resultJson: { ...run.result,
      nativeSteeringCommands: saved.map(item => item === current ? { ...item, reserved: true, combinedOpeningId } : item) } }).where(scope);
  }
  return true;
}

export const steeringMessageDigest = (message: string) => createHash("sha256").update(message).digest("hex");

export async function readRemoteSteeringDisposition(db: Pick<Db, "select">, companyId: string, runId: string) {
  if (!await readActiveNativeTurn(db, companyId, runId)) return "temporarily_unavailable";
  const [run] = await db.select({ providerKind: sql<string | null>`${heartbeatRuns.runnerProfileJson}->'nativeExecutionInput'->'provider'->>'kind'` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
  if (run?.providerKind === "codex") return "available";
  const payload = sql`${heartbeatRunEvents.payload}->'prpEvent'->'payload'`;
  const supportsSteering = sql<boolean | null>`case
    when ${heartbeatRunEvents.eventType} = 'session.capabilities.updated'
      then (${payload}->'turnControls'->>'steering')::boolean
    else (${payload}->'providerDescriptor'->'turnControls'->>'steering')::boolean end`;
  const [session] = await db.select({ supportsSteering }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
    inArray(heartbeatRunEvents.eventType, ["session.started", "session.resumed", "session.capabilities.updated"]),
    sql`(${heartbeatRunEvents.eventType} <> 'session.capabilities.updated' or ${payload}->'turnControls' is not null)`,
  )).orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  if (session?.supportsSteering == null) return run?.providerKind === "pi_rpc" ? "available" : "temporarily_unavailable";
  return session.supportsSteering ? "available" : "unsupported";
}

export async function enqueueNativeSteering(tx: Tx, input: SteerQueuedCommentInput, authority: SteeringAuthority, readMessage: () => Promise<string>) {
  const scope = runScope(input);
  const [run] = await tx.select({ result: heartbeatRuns.resultJson, status: heartbeatRuns.status,
    mode: heartbeatRuns.runtimeMode,
  }).from(heartbeatRuns).where(scope).for("no key update");
  const existing = commands(run?.result);
  const prior = existing.findLast(command => sameCommand(command, input));
  const repeated = prior && prior.input.revision === input.revision && prior.authority.userId === authority.userId
    && prior.authority.source === authority.source && prior.authority.keyId === authority.keyId;
  // A turn the provider refused may since have been replaced; only that same turn replays its refusal.
  const activeTurn = repeated && prior.state === "rejected"
    ? await readActiveNativeTurn(tx, input.issue.companyId, input.targetRunId) : undefined;
  if (prior && (prior.state === "pending" || prior.state === "acknowledged"
    || (repeated && (prior.state !== "rejected" || prior.turnId === activeTurn)))) {
    await notifyNativeCommand(tx, topic, input.targetRunId);
    return prior.attemptId;
  }
  if (run?.status !== "running" || run.mode !== "native") throw conflict("The queued message targets a stale run");
  // A Stop pressed for this run takes no new steer; replays above keep their answer.
  if ((run.result as { personStop?: unknown } | null)?.personStop) throw conflict("This run is being stopped; the message is answered after it stops");
  if (await automaticSendInFlight(tx, run.result, input)) {
    throw conflict("The queued message is already being dispatched", { code: "queued_comment_already_dispatching" });
  }
  const message = await readMessage();
  const turnId = await readActiveNativeTurn(tx, input.issue.companyId, input.targetRunId);
  if (!turnId) throw conflict("The target turn is not active.", { code: "steering_temporarily_unavailable", retryable: true });
  const command: NativeSteeringCommand = { input, authority, attemptId: randomUUID(), messageDigest: steeringMessageDigest(message), turnId, state: "pending" };
  await notifyNativeCommand(tx, topic, input.targetRunId);
  await tx.update(heartbeatRuns).set({ resultJson: { ...run.result, nativeSteeringCommands: [...existing, command] } }).where(scope);
  return command.attemptId;
}

export async function waitForNativeSteering(db: Db, input: SteerQueuedCommentInput, attemptId: string | undefined, timeoutMs = 20_000) {
  return waitForNativeCommandAck(db, topic, input.targetRunId, timeoutMs, () =>
    conflict("Steering is recorded; the native session has not acknowledged it yet.",
      { code: "native_steer_pending", runId: input.targetRunId }), async () => {
    const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(runScope(input));
    const command = commands(run?.result).find(saved => sameCommand(saved, input) && saved.attemptId === attemptId);
    if (command?.state === "acknowledged") return command.turnId;
    if (command?.state === "denied") throw forbidden("You no longer have access to steer this run.");
    if (!command || command.state === "rejected") throw conflict("Steering could not be delivered to the target turn. Your message is still queued.");
  });
}

export async function acknowledgeNativeSteering(tx: Tx, result: Record<string, unknown>, command: NativeSteeringCommand): Promise<Record<string, unknown>> {
  await notifyNativeCommand(tx, topic, command.input.targetRunId);
  return { ...result, nativeSteeringCommands: commands(result).map(saved => sameCommand(saved, command.input) && saved.attemptId === command.attemptId
    ? { ...saved, state: "acknowledged" } : saved) };
}

const liveOwner = (bootId: string) => and(eq(nativeRunFinalizations.controllerBootId, bootId),
  gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`));
const ownerChanged = () => new Error("native_steering_owner_changed");
const ownerTarget = (input: SteerQueuedCommentInput, owner: NativeCommandOwner) =>
  ({ companyId: input.issue.companyId, runId: input.targetRunId, owner });

/** First in every owner write on a steer (claim, outcome, receipt), before the issue
 * and run locks. A refusal leaves the command pending for the run's current owner,
 * which reads any stored provider receipt before it would send again. */
export async function lockNativeSteeringOwner(tx: Pick<Db, "select">, input: SteerQueuedCommentInput, owner: NativeCommandOwner) {
  if (!await lockNativeCommandOwner(tx, ownerTarget(input, owner))) throw ownerChanged();
}

/** The send needs this process's live execution of the run; the database decides ownership. */
export function assertNativeSteeringSession(input: SteerQueuedCommentInput) {
  if (!activeNativeExecutionRunIds.has(input.targetRunId)) throw ownerChanged();
}

export const pendingNativeSteeringAttempt = (result: Record<string, unknown> | null | undefined, command: NativeSteeringCommand) =>
  commands(result).find(saved => sameCommand(saved, command.input) && saved.attemptId === command.attemptId && saved.state === "pending");

/** After the last lock, directly before the write. */
export async function assertNativeSteeringOwnerLive(tx: Pick<Db, "select">, input: SteerQueuedCommentInput, owner: NativeCommandOwner) {
  if (!await nativeCommandOwnerLive(tx, ownerTarget(input, owner))) throw ownerChanged();
}

export async function notifyNativeSteeringOwner(db: Db, runId: string) {
  await db.transaction(tx => notifyNativeCommand(tx, topic, runId));
}

export type NativeSteeringLiveRun = { companyId: string; issueId: string; agentId: string };

export function registerNativeSteeringDelivery(db: Db, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  deliver: (command: NativeSteeringCommand, owner: NativeCommandOwner) => Promise<Exclude<NativeSteeringCommand["state"], "pending">>,
  options: { reconsiderLiveRuns?: (runs: NativeSteeringLiveRun[], signal: AbortSignal) => Promise<void> } = {}) {
  const worker = coordinator.register(topic, {
    retryMs: 1000, runDuringDrain: true,
    async run(signal) {
      const ids = [...activeNativeExecutionRunIds];
      if (!ids.length) return;
      const { bootId } = await currentNativeControllerIdentity();
      const rows = await db.select({ result: heartbeatRuns.resultJson, generation: nativeRunFinalizations.controllerGeneration }).from(heartbeatRuns)
        .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
          eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId))).where(and(
          inArray(heartbeatRuns.id, ids), liveOwner(bootId),
          sql`${heartbeatRuns.resultJson}->'nativeSteeringCommands' @> '[{"state":"pending"}]'::jsonb`,
        ));
      const deliveries = await Promise.allSettled(rows.map(async row => {
        const owner = { bootId, generation: row.generation };
        for (const command of commands(row.result)) {
          signal.throwIfAborted();
          if (command.state !== "pending") continue;
          if (!activeNativeExecutionRunIds.has(command.input.targetRunId)) break;
          const state = await deliver(command, owner);
          await db.transaction(async tx => {
            await lockNativeSteeringOwner(tx, command.input, owner);
            const scope = runScope(command.input);
            const [run] = await tx.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(scope).for("no key update");
            const saved = commands(run?.result);
            const current = saved.find(item => sameCommand(item, command.input) && item.attemptId === command.attemptId);
            if (!current || current.state !== "pending") return;
            await assertNativeSteeringOwnerLive(tx, command.input, owner);
            await notifyNativeCommand(tx, topic, command.input.targetRunId);
            await tx.update(heartbeatRuns).set({ resultJson: { ...run?.result, nativeSteeringCommands: saved.map(item =>
              item === current ? { ...item, state } : item) } }).where(scope);
          });
        }
      }));
      const failures = deliveries.filter(result => result.status === "rejected");
      if (failures.length) throw new AggregateError(failures.map(result => result.reason), "Native steering delivery is pending");
    },
    hasPending: async () => false,
  });
  const reconsider = options.reconsiderLiveRuns;
  const automatic = reconsider && coordinator.register(DELIVERY_QUEUES.nativeAutomaticSteering, {
    retryMs: 1000, runDuringDrain: true,
    async run(signal) {
      const ids = [...activeNativeExecutionRunIds];
      if (!ids.length) return;
      const { bootId } = await currentNativeControllerIdentity();
      const live = await db.select({ companyId: heartbeatRuns.companyId, issueId: heartbeatRuns.nativeIssueId,
        agentId: heartbeatRuns.agentId }).from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(
        eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
        .where(and(inArray(heartbeatRuns.id, ids), liveOwner(bootId), eq(heartbeatRuns.status, "running")));
      signal.throwIfAborted();
      await reconsider(live.flatMap(run => run.issueId ? [{ companyId: run.companyId, issueId: run.issueId,
        agentId: run.agentId }] : []), signal);
    },
    hasPending: async () => false,
  });
  const unsubscribeWake = automatic && subscribeDeliveryWork(db, topic, automatic.wake);
  const unsubscribeAttachment = subscribeNativeCommandOwnerAttachment(() => { worker.wake(); automatic?.wake(); });
  return {
    ready: Promise.all([worker.ready, automatic?.ready]),
    async stop() {
      unsubscribeWake?.();
      unsubscribeAttachment?.();
      await Promise.all([worker.stop(), automatic?.stop()]);
    },
  };
}
