import { createHash, randomUUID } from "node:crypto";
import { and, desc, eq, gt, inArray, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { conflict, forbidden } from "../../errors.js";
import type { SteerQueuedCommentInput } from "../../modules/wake-queue/index.js";
import type { AuthorizationActor } from "../authorization.js";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { activeNativeExecutionRunIds } from "./native-active-runs.js";
import { notifyNativeCommand, subscribeNativeCommandOwnerAttachment, waitForNativeCommandAck } from "./native-command-delivery.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";

type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
export type SteeringAuthority = { userId: string; source?: AuthorizationActor["source"]; keyId?: string | null };
export type NativeSteeringCommand = {
  attemptId?: string;
  reserved?: boolean;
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

export function nativeSteeringReserved(result: Record<string, unknown> | null | undefined, queueId: string, commentId: string) {
  return commands(result).some(command => command.state === "pending" && command.reserved === true
    && command.input.queueId === queueId && command.input.commentId === commentId);
}

export async function reserveNativeSteering(tx: Tx, command: NativeSteeringCommand) {
  const scope = runScope(command.input);
  const [run] = await tx.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(and(scope, eq(heartbeatRuns.status, "running"))).for("no key update");
  const saved = commands(run?.result);
  const current = saved.find(item => sameCommand(item, command.input) && item.attemptId === command.attemptId);
  if (!current || current.state !== "pending") return false;
  if (!current.reserved) await tx.update(heartbeatRuns).set({ resultJson: { ...run.result,
    nativeSteeringCommands: saved.map(item => item === current ? { ...item, reserved: true } : item) } }).where(scope);
  return true;
}

export const steeringMessageDigest = (message: string) => createHash("sha256").update(message).digest("hex");

async function readActiveSteeringTurn(db: Pick<Db, "select">, companyId: string, runId: string) {
  const activeEvents = ["turn.started", "turn.accepted"];
  const [event] = await db.select({ type: heartbeatRunEvents.eventType,
    turnId: sql<string | null>`${heartbeatRunEvents.payload}->'prpEvent'->>'turnId'`,
  }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
    inArray(heartbeatRunEvents.eventType, [...activeEvents, "turn.completed", "turn.failed", "turn.cancelled", "turn.interrupted"]),
    sql`${heartbeatRunEvents.payload}->'prpEvent'->>'turnId' is not null`,
  )).orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  return event && activeEvents.includes(event.type) ? event.turnId : null;
}

export async function readRemoteSteeringDisposition(db: Pick<Db, "select">, companyId: string, runId: string) {
  if (!await readActiveSteeringTurn(db, companyId, runId)) return "temporarily_unavailable";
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
  if (session?.supportsSteering == null) return "temporarily_unavailable";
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
    ? await readActiveSteeringTurn(tx, input.issue.companyId, input.targetRunId) : undefined;
  if (prior && (prior.state === "pending" || prior.state === "acknowledged"
    || (repeated && (prior.state !== "rejected" || prior.turnId === activeTurn)))) {
    await notifyNativeCommand(tx, topic, input.targetRunId);
    return prior.attemptId;
  }
  if (run?.status !== "running" || run.mode !== "native") throw conflict("The queued message targets a stale run");
  const message = await readMessage();
  const turnId = await readActiveSteeringTurn(tx, input.issue.companyId, input.targetRunId);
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

export async function assertNativeSteeringOwner(db: Pick<Db, "select">, input: SteerQueuedCommentInput) {
  const { bootId } = await currentNativeControllerIdentity();
  const [owned] = await db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, input.issue.companyId), eq(nativeRunFinalizations.runId, input.targetRunId), liveOwner(bootId),
  ));
  if (!owned || !activeNativeExecutionRunIds.has(input.targetRunId)) throw new Error("native_steering_owner_changed");
}

export function registerNativeSteeringDelivery(db: Db, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  deliver: (command: NativeSteeringCommand) => Promise<Exclude<NativeSteeringCommand["state"], "pending">>) {
  const worker = coordinator.register(topic, {
    retryMs: 1000, runDuringDrain: true,
    async run(signal) {
      const ids = [...activeNativeExecutionRunIds];
      if (!ids.length) return;
      const { bootId } = await currentNativeControllerIdentity();
      const rows = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns)
        .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
          eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId))).where(and(
          inArray(heartbeatRuns.id, ids), liveOwner(bootId),
          sql`${heartbeatRuns.resultJson}->'nativeSteeringCommands' @> '[{"state":"pending"}]'::jsonb`,
        ));
      const deliveries = await Promise.allSettled(rows.map(async row => {
        for (const command of commands(row.result)) {
          signal.throwIfAborted();
          if (command.state !== "pending") continue;
          if (!activeNativeExecutionRunIds.has(command.input.targetRunId)) break;
          const state = await deliver(command);
          await db.transaction(async tx => {
            const scope = runScope(command.input);
            const [run] = await tx.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(scope).for("no key update");
            const saved = commands(run?.result);
            const current = saved.find(item => sameCommand(item, command.input) && item.attemptId === command.attemptId);
            if (!current || current.state !== "pending") return;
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
  const unsubscribe = subscribeNativeCommandOwnerAttachment(worker.wake);
  return { ready: worker.ready, async stop() { unsubscribe?.(); await worker.stop(); } };
}
