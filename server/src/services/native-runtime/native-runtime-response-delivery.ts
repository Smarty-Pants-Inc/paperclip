import { createHash, createHmac, randomUUID } from "node:crypto";
import { and, eq, gt, inArray, isNull, or, sql } from "drizzle-orm";
import { boardApiKeys, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { HarnessRuntimeRequestResolutionError, type HarnessRuntimeRequestResolution } from "../../vendor/paperclip-runner/index.js";
import { createLocalEncryptedCipher, deriveLocalEncryptedInstanceSecretsForReading } from "../../secrets/local-encrypted-provider.js";
import type { StoredSecretVersionMaterial } from "../../secrets/types.js";
import { accessService } from "../access.js";
import { isCurrentCloudOwnerInstanceAdmin, loadCurrentCloudOwnerAuthority } from "../cloud-tenant-authority.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { loadConfig } from "../../config.js";
import { conflict } from "../../errors.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { lockNativeCommandOwner, nativeCommandOwnerLive, notifyNativeCommand, subscribeNativeCommandOwnerAttachment,
  type NativeCommandOwner, type NativeCommandOwnerTarget } from "./native-command-delivery.js";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { activeNativeExecutionRunIds, subscribeActiveNativeExecutions } from "./native-active-runs.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { assertNativeRuntimeRequestResolverAuthorized, NativeRuntimeRequestResolutionAuthorizationError,
  readPendingNativeRuntimeRequest, type NativeRuntimeRequestResolver, type PendingNativeRuntimeRequest } from "./runtime-request-resolution-authority.js";

type ResponseCommand = {
  commandId: string;
  boardKeyId?: string | null;
  /** Cross-process only: how the submitter signed in (never a secret). */
  source?: string;
  denialReason?: "native_runtime_response_credential_unknown";
  request: PendingNativeRuntimeRequest;
  actor: NativeRuntimeRequestResolver;
  localImplicit: boolean;
  /** Cross-process commands keep the answer sealed until the owner settles them, then drop it. */
  resolution?: HarnessRuntimeRequestResolution;
  sealedResolution?: StoredSecretVersionMaterial;
  /** Cross-process only: the controller generation that claimed the send. */
  sentBy?: NativeCommandOwner;
  fingerprint: string;
  state: "pending" | "queued" | "obsolete" | "denied" | "rejected";
};
function commands(result: Record<string, unknown> | null): Record<string, ResponseCommand> {
  const value = result?.nativeRuntimeResponses;
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, ResponseCommand> : {};
}
const requestKey = (id: string) => createHash("sha256").update(id).digest("hex");
// Run readers see the command; a keyed digest keeps replays comparable without revealing the answer.
// Fork: the first is stored. An answer stored before a change of the master key is recognised by one of the others.
const sealedFingerprints = (value: string) => deriveLocalEncryptedInstanceSecretsForReading("native-runtime-response-fingerprint")
  .map(secret => createHmac("sha256", secret).update(value).digest("hex"));
/** The provider checks an answer against its own question before sending it. */
const providerRejected = (error: unknown) => error instanceof HarnessRuntimeRequestResolutionError
  || (error instanceof Error && (error as { code?: unknown }).code === "invalid_resolution");

/** The run owns these commands just as it owns Stop intent. HTTP admission is
 * durable; the controller lease and canonical request lifecycle own dispatch. */
export async function enqueueNativeRuntimeResponse(db: Db, input: {
  request: PendingNativeRuntimeRequest;
  actor: NativeRuntimeRequestResolver;
  localImplicit: boolean;
  resolution: HarnessRuntimeRequestResolution;
}, boardKeyId?: string | null, source?: string) {
  const crossProcess = crossProcessWorkEnabled();
  assertNativeRuntimeRequestResolverAuthorized(input.request, input.actor);
  const key = requestKey(input.request.requestId);
  const submitted = JSON.stringify({ request: input.request, userId: input.actor.userId, resolution: input.resolution });
  const fingerprints = crossProcess ? sealedFingerprints(submitted) : [submitted];
  const fingerprint = fingerprints[0]!;
  const sealedResolution = crossProcess ? createLocalEncryptedCipher("write").encrypt(JSON.stringify(input.resolution)) : undefined;
  return db.transaction(async tx => {
    await notifyNativeCommand(tx, DELIVERY_QUEUES.nativeRuntimeResponses, input.request.runId);
    const [run] = await tx.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.id, input.request.runId), eq(heartbeatRuns.companyId, input.request.companyId),
    )).for("update").limit(1);
    if (!run || run.runtimeMode !== "native" || run.status !== "running") throw conflict("This runner session is no longer accepting runtime responses.");
    const existing = commands(run.resultJson);
    const prior = existing[key];
    // The owner refused or the provider rejected it before sending: a new admission may answer again.
    if (prior && !(crossProcess && (prior.state === "denied" || prior.state === "rejected"))) {
      if (!fingerprints.includes(prior.fingerprint)) throw conflict("A different response was already submitted for this runtime request.");
      if (prior.state === "denied" || prior.state === "obsolete") throw conflict("This runtime request is no longer actionable.");
      return { commandId: prior.commandId };
    }
    const pending = await readPendingNativeRuntimeRequest(tx as unknown as Db, input.request);
    if (!pending || pending.turnId !== input.request.turnId || pending.requestKind !== input.request.requestKind) {
      throw conflict("This runtime request is stale or is no longer pending.");
    }
    assertNativeRuntimeRequestResolverAuthorized(pending, input.actor);
    const command: ResponseCommand = { ...input, request: pending, commandId: `native-runtime-response:${randomUUID()}`, fingerprint, state: "pending" };
    if (boardKeyId !== undefined) command.boardKeyId = boardKeyId;
    if (sealedResolution) {
      delete command.resolution;
      command.sealedResolution = sealedResolution;
      if (source !== undefined) command.source = source;
    }
    await tx.update(heartbeatRuns).set({ resultJson: { ...run.resultJson, nativeRuntimeResponses: { ...existing, [key]: command } },
      updatedAt: new Date() }).where(eq(heartbeatRuns.id, run.id));
    return { commandId: command.commandId };
  });
}

/** Recheck access at consumption, including revocation during controller
 * replacement. Only the configured local-trusted operator bypasses membership. */
async function authorize(db: Db, command: ResponseCommand) {
  const pending = await readPendingNativeRuntimeRequest(db, command.request);
  if (!pending || pending.turnId !== command.request.turnId || pending.requestKind !== command.request.requestKind) {
    throw new RuntimeResponseObsoleteError();
  }
  const access = accessService(db);
  const local = command.localImplicit && loadConfig().deploymentMode === "local_trusted";
  let adminAllowed = true;
  if (crossProcessWorkEnabled() && command.boardKeyId != null) {
    const [key] = await db.select({ companyId: boardApiKeys.companyId, profile: boardApiKeys.lockedProfile, scopes: boardApiKeys.scopes })
      .from(boardApiKeys).where(and(eq(boardApiKeys.id, command.boardKeyId), eq(boardApiKeys.userId, command.actor.userId),
        isNull(boardApiKeys.revokedAt), or(isNull(boardApiKeys.expiresAt), gt(boardApiKeys.expiresAt, sql`clock_timestamp()`)),
        or(isNull(boardApiKeys.companyId), eq(boardApiKeys.companyId, pending.companyId))));
    if (!key || Array.isArray(key.scopes?.channels) || (key.scopes?.actions && !key.scopes.actions.some(action => action.trim() === "*"))) {
      throw new NativeRuntimeRequestResolutionAuthorizationError("native_runtime_request_resolver_denied");
    }
    adminAllowed = command.actor.isInstanceAdmin && !key.companyId && !key.profile && !key.scopes;
  }
  // A Cloud stack owner's elevation is never a stored role: recheck the current owner policy.
  const cloudOwner = crossProcessWorkEnabled() && command.source === "cloud_tenant";
  const admin = local || (adminAllowed && (cloudOwner
    ? command.actor.isInstanceAdmin && await isCurrentCloudOwnerInstanceAdmin(db, command.actor.userId,
      await loadCurrentCloudOwnerAuthority(command.actor.userId))
    : await access.isInstanceAdmin(command.actor.userId)));
  if (!local) {
    const membership = await access.getMembership(command.request.companyId, "user", command.actor.userId);
    if (membership?.status !== "active" || (!admin && membership.membershipRole === "viewer")) {
      throw new NativeRuntimeRequestResolutionAuthorizationError("native_runtime_request_resolver_denied");
    }
  }
  assertNativeRuntimeRequestResolverAuthorized(pending, { ...command.actor, isInstanceAdmin: admin });
  return { pending, actor: { ...command.actor, isInstanceAdmin: admin } };
}
class RuntimeResponseObsoleteError extends Error {}
class RuntimeResponseCredentialUnknownError extends Error {}
class RuntimeResponseOwnerChangedError extends Error {}

/** The send claim, after the last credential check and directly before the provider
 * call: the still-pending command records which controller generation sends it. */
async function claimNativeRuntimeResponse(db: Db, key: string, command: ResponseCommand, target: NativeCommandOwnerTarget) {
  const claimed = await db.transaction(async tx => {
    if (!await lockNativeCommandOwner(tx, target)) return false;
    const [run] = await tx.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, target.runId)).for("update").limit(1);
    const saved = commands(run?.result ?? null);
    if (saved[key]?.commandId !== command.commandId || saved[key]?.state !== "pending") return false;
    if (!await nativeCommandOwnerLive(tx, target)) return false;
    await tx.update(heartbeatRuns).set({ resultJson: { ...run?.result, nativeRuntimeResponses: {
      ...saved, [key]: { ...saved[key], sentBy: target.owner } } }, updatedAt: new Date() }).where(eq(heartbeatRuns.id, target.runId));
    return true;
  });
  if (!claimed) throw new RuntimeResponseOwnerChangedError("native_runtime_response_owner_changed");
}

export function registerNativeRuntimeResponseDelivery(db: Db, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>) {
  const worker = coordinator.register(DELIVERY_QUEUES.nativeRuntimeResponses, {
    retryMs: 1000, runDuringDrain: true,
    async run(signal) {
      const ids = [...activeNativeExecutionRunIds];
      if (!ids.length) return;
      const crossProcess = crossProcessWorkEnabled();
      const retries: unknown[] = [];
      const identity = await currentNativeControllerIdentity();
      const owned = and(
        inArray(heartbeatRuns.id, ids), eq(nativeRunFinalizations.controllerBootId, identity.bootId),
        gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`),
        sql`${heartbeatRuns.resultJson} ? 'nativeRuntimeResponses'`,
      );
      // Cross-process settlement rechecks the generation that dispatched.
      const rows: { id: string; result: (typeof heartbeatRuns.$inferSelect)["resultJson"]; generation?: number }[] = crossProcess
        ? await db.select({ id: heartbeatRuns.id, result: heartbeatRuns.resultJson, generation: nativeRunFinalizations.controllerGeneration })
          .from(heartbeatRuns).innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id)).where(owned)
        : await db.select({ id: heartbeatRuns.id, result: heartbeatRuns.resultJson }).from(heartbeatRuns)
          .innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id)).where(owned);
      for (const row of rows) for (const [key, command] of Object.entries(commands(row.result))) {
        signal.throwIfAborted();
        if (command.state !== "pending" || !activeNativeExecutionRunIds.has(row.id)) continue;
        let state: ResponseCommand["state"] = "queued";
        let denialReason: ResponseCommand["denialReason"];
        const owner = { companyId: command.request.companyId, runId: row.id, owner: { bootId: identity.bootId, generation: row.generation ?? -1 } };
        const claimSend = async () => { if (crossProcess) await claimNativeRuntimeResponse(db, key, command, owner); };
        try {
          if (crossProcess && command.boardKeyId === undefined) throw new RuntimeResponseCredentialUnknownError();
          const resolution: HarnessRuntimeRequestResolution = crossProcess && command.sealedResolution
            ? JSON.parse(createLocalEncryptedCipher("read").decrypt(command.sealedResolution)) : command.resolution!;
          const { resolveNativeRuntimeRequest, NativeRuntimeRequestResolutionError } = await import("./native-session-executor.js");
          try {
            await resolveNativeRuntimeRequest({ runId: row.id, requestId: command.request.requestId,
              turnId: command.request.turnId, resolution, commandId: command.commandId,
              authorizeBeforeDispatch: async () => { await authorize(db, command); await claimSend(); } });
          } catch (error) {
            if (error instanceof NativeRuntimeRequestResolutionError && error.code === "runtime_request_stale_turn") {
              throw new RuntimeResponseObsoleteError();
            }
            if (!(error instanceof NativeRuntimeRequestResolutionError)
              || !["native_session_not_active", "runtime_request_resolution_unsupported"].includes(error.code)) throw error;
            const { pending, actor } = await authorize(db, command);
            await claimSend();
            const { queueRunnerPrpRuntimeRequestResolution } = await import("../../realtime/runner-prp-ws.js");
            queueRunnerPrpRuntimeRequestResolution({ companyId: pending.companyId, runId: row.id,
              pendingRequest: pending, actor, resolution, commandId: command.commandId });
          }
        } catch (error) {
          if (error instanceof RuntimeResponseCredentialUnknownError) {
            state = "denied";
            denialReason = "native_runtime_response_credential_unknown";
          } else if (error instanceof RuntimeResponseObsoleteError) state = "obsolete";
          else if (error instanceof NativeRuntimeRequestResolutionAuthorizationError) state = "denied";
          else if (crossProcess && providerRejected(error)) state = "rejected";
          // Retry this command later without holding back the answers after it.
          else if (crossProcess) { retries.push(error); continue; }
          else throw error; // The concrete pending command remains retryable.
        }
        const settled = await db.transaction(async tx => {
          // A late outcome after this controller lost the run stays pending for the current owner.
          if (crossProcess && !await lockNativeCommandOwner(tx, owner)) return false;
          const [current] = await tx.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns)
            .where(eq(heartbeatRuns.id, row.id)).for("update").limit(1);
          const saved = commands(current?.result ?? null);
          if (saved[key]?.commandId !== command.commandId || saved[key]?.state !== "pending") return;
          if (crossProcess && !await nativeCommandOwnerLive(tx, owner)) return false;
          await tx.update(heartbeatRuns).set({ resultJson: { ...current.result, nativeRuntimeResponses: {
            ...saved, [key]: { ...saved[key], state, ...(denialReason && { denialReason }), ...(crossProcess ? { sealedResolution: undefined } : {}) },
          } }, updatedAt: new Date() }).where(eq(heartbeatRuns.id, row.id));
        });
        if (settled === false) retries.push(new Error("native_runtime_response_owner_changed"));
      }
      if (retries.length) throw new AggregateError(retries, "Native runtime response delivery is pending");
    },
    hasPending: async () => false,
  });
  const unsubscribe = subscribeActiveNativeExecutions(worker.wake);
  const unsubscribeAttachment = subscribeNativeCommandOwnerAttachment(worker.wake);
  return { ready: worker.ready, async stop() { unsubscribe(); unsubscribeAttachment?.(); await worker.stop(); } };
}
