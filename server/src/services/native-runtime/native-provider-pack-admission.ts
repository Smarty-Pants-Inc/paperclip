import { and, eq, gt, isNull, sql } from "drizzle-orm";
import { createHash } from "node:crypto";
import { heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { NativeSession } from "../../vendor/paperclip-runner/index.js";
import { canonicalProviderPackJson, type ProviderPackIdentity } from "./remote-provider-pack-verification.js";
import { providerPackProxy, type ProviderPackProxy } from "./provider-pack-compatibility.js";
import { PI_PACK_ADMISSION_SCHEMA, STOCK_PACK_ADMISSION_SCHEMA, verifiedProviderPackAdmissionReceipt } from "./remote-provider-pack.js";
// Fork (pi_rpc): the driver a run used is recorded beside its admission.
import { savedPiPackDriver, type PiPackDriver, type PiPackPredecessor } from "./pi-pack-successor.fork.js";
import { assertNativeRunnerCheckpointOwner } from "./native-runner-checkpoint.js";
import { isTransientLockContention, postgresErrorCode } from "../transient-lock-contention.js";

type Selection = {
  admittedRunId: string;
  predecessor?: PiPackPredecessor;
  /** Fork (pi_rpc): the driver this session's provider runs. */
  driver?: PiPackDriver;
  companyId: string;
  agentId: string;
  sessionId: string;
  runnerInstanceId: string;
  environmentLeaseId: string;
  providerPackDigest: string;
  proxy: ProviderPackProxy;
  sourceRevision: string;
};

// Fork (pi_rpc): the driver is its own profile field, never part of the closed receipt.
export type NativeProviderPackAdmission = Omit<Selection, "admittedRunId" | "environmentLeaseId" | "proxy" | "predecessor" | "driver"> & ProviderPackProxy & {
  schema: typeof PI_PACK_ADMISSION_SCHEMA | typeof STOCK_PACK_ADMISSION_SCHEMA;
  stage: "session_admitted";
  authority: "core_verified_selection";
  runId: string;
  runnerEnvironmentLeaseId: string;
  inheritedFromRunId?: string;
};

const admitted = new WeakMap<NativeSession, Readonly<Selection>>();
const digest = /^sha256:[a-f0-9]{64}$/;
type NativeRunIdentity = ReturnType<NativeSession["identity"]>;

export type NativeProviderPackAdmissionRefusal = "session_identity_unavailable" | "session_identity_differs"
  | "source_state_pending" | "source_state_unknown" | "source_state_missing" | "receipt_missing"
  | "runner_instance_differs" | "environment_lease_differs" | "receipt_invalid";

// Fork (pi_rpc): `driver` is the source run's recorded driver.
export type NativeProviderPackAdmissionSource ={ runId: string; receipt: unknown; state: unknown; artifacts?: unknown; driver?: unknown };

export function nativeProviderPackAdmissionPending(admissionEpoch: string) {
  return { schema: "paperclip.native-provider-pack-admission-state.v1" as const, state: "pending" as const, admissionEpoch };
}

/** Called under the executor's claim lock, before provider admission. */
export function prepareNativeProviderPackAdmission(runId: string, profile: Record<string, unknown> | null | undefined, admissionEpoch: string) {
  const receipt = profile?.nativeProviderPackAdmission;
  let state = profile?.nativeProviderPackAdmissionState;
  const saved = profile?.nativeProviderPackAdmissionRecovery as Record<string, unknown> | null | undefined;
  const receiptDigest = receipt && typeof receipt === "object" && !Array.isArray(receipt)
    ? `sha256:${createHash("sha256").update(canonicalProviderPackJson(receipt)).digest("hex")}` : null;
  // A pending claim has not selected a different pack. It can carry forward
  // the exact verified proof that the previous claim captured under its lock.
  // Unknown state means selection was refused and must never regain that proof.
  if (admissionState(state, "pending")
    && saved?.schema === "paperclip.native-provider-pack-admission-recovery.v1"
    && Object.keys(saved).sort().join(",") === "receiptDigest,runId,schema,state"
    && saved.runId === runId && receiptDigest !== null && saved.receiptDigest === receiptDigest
    && verifiedState(saved.state)) state = saved.state;
  const recovery = receiptDigest !== null && verifiedState(state)
    ? { schema: "paperclip.native-provider-pack-admission-recovery.v1", runId, receiptDigest, state } : null;
  return {
    source: { runId, receipt, state, artifacts: profile?.nativeProviderArtifacts,
      driver: profile?.nativeProviderPackDriver }, // Fork (pi_rpc)
    patch: { nativeProviderPackAdmissionState: nativeProviderPackAdmissionPending(admissionEpoch),
      nativeProviderPackAdmissionRecovery: recovery },
  };
}

function verifiedState(value: unknown): boolean {
  return admissionState(value, "verified");
}

function admissionState(value: unknown, expected: "pending" | "verified"): boolean {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const state = value as Record<string, unknown>;
  return Object.keys(state).sort().join(",") === "admissionEpoch,schema,state"
    && state.schema === "paperclip.native-provider-pack-admission-state.v1" && state.state === expected
    && typeof state.admissionEpoch === "string" && /^[a-f0-9-]{36}$/.test(state.admissionEpoch);
}

function rememberSelection(session: NativeSession, selected: Selection): boolean {
  const prior = admitted.get(session);
  if (prior && canonicalProviderPackJson(prior) === canonicalProviderPackJson({ ...selected, admittedRunId: prior.admittedRunId })) return true;
  admitted.set(session, Object.freeze(selected));
  return true;
}

export function rememberAdmittedNativeProviderPack(session: NativeSession, input: {
  identity: NativeRunIdentity;
  runnerInstanceId: string;
  environmentLeaseId: string;
  manifest: ProviderPackIdentity;
  predecessor?: PiPackPredecessor;
  /** Fork (pi_rpc): the driver of the attachment runnerd accepted. */
  driver?: PiPackDriver;
}): boolean {
  const unavailable = () => { admitted.delete(session); return false; };
  if (typeof session.identity !== "function") return unavailable();
  const actual = session.identity();
  if (canonicalProviderPackJson(actual) !== canonicalProviderPackJson(input.identity)) return unavailable();
  const proxy = providerPackProxy(input.manifest.payload);
  const revision = input.manifest.payload.runnerSourceRevision;
  if (!digest.test(input.manifest.digest)
    || input.manifest.digest !== `sha256:${createHash("sha256").update(canonicalProviderPackJson(input.manifest.payload)).digest("hex")}`
    || !proxy || !/^[a-f0-9]{40}$/.test(revision)
    || !input.runnerInstanceId || !input.environmentLeaseId) return unavailable();
  const selected: Selection = {
    admittedRunId: actual.runId,
    companyId: actual.companyId, agentId: actual.agentId, sessionId: actual.sessionId,
    runnerInstanceId: input.runnerInstanceId, environmentLeaseId: input.environmentLeaseId,
    providerPackDigest: input.manifest.digest, proxy, sourceRevision: revision,
    ...(input.predecessor ? { predecessor: input.predecessor } : {}),
    ...(input.driver ? { driver: input.driver } : {}), // Fork (pi_rpc)
  };
  return rememberSelection(session, selected);
}

export async function rememberRecoveredNativeProviderPack(db: Db, session: NativeSession, input: {
  identity: NativeRunIdentity;
  sourceRunId: string;
  runnerInstanceId: string;
  environmentLeaseId: string;
  source?: NativeProviderPackAdmissionSource;
  /** Diagnostics only: names the check that refused the saved admission. */
  onRefused?: (reason: NativeProviderPackAdmissionRefusal) => void | Promise<void>;
}): Promise<boolean> {
  admitted.delete(session);
  const refuse = async (reason: NativeProviderPackAdmissionRefusal) => {
    try { await input.onRefused?.(reason); } catch { /* diagnostics never change admission */ }
    return false;
  };
  if (typeof session.identity !== "function") return refuse("session_identity_unavailable");
  if (canonicalProviderPackJson(session.identity()) !== canonicalProviderPackJson(input.identity)) return refuse("session_identity_differs");
  const source = input.source?.runId === input.sourceRunId ? input.source : (await db.select({
    receipt: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'nativeProviderPackAdmission'`,
    state: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'nativeProviderPackAdmissionState'`,
    driver: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'nativeProviderPackDriver'`, // Fork (pi_rpc)
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.sourceRunId), eq(heartbeatRuns.companyId, input.identity.companyId),
    eq(heartbeatRuns.agentId, input.identity.agentId), eq(heartbeatRuns.runtimeMode, "native"))).limit(1))[0];
  if (!verifiedState(source?.state)) {
    const state = source?.state && typeof source.state === "object" ? (source.state as Record<string, unknown>).state : undefined;
    return refuse(state === "pending" ? "source_state_pending" : state === "unknown" ? "source_state_unknown" : "source_state_missing");
  }
  const value = source?.receipt;
  if (!value || typeof value !== "object" || Array.isArray(value)) return refuse("receipt_missing");
  const receipt = value as Record<string, unknown>;
  if (receipt.runnerInstanceId !== input.runnerInstanceId) return refuse("runner_instance_differs");
  if (receipt.runnerEnvironmentLeaseId !== input.environmentLeaseId) return refuse("environment_lease_differs");
  const verified = verifiedProviderPackAdmissionReceipt({ ...input.identity, runId: input.sourceRunId,
    runnerInstanceId: input.runnerInstanceId, environmentLeaseId: input.environmentLeaseId, receipt, state: source?.state });
  if (!verified) return refuse("receipt_invalid");
  const { providerPackDigest, sourceRevision, ...proxy } = verified;
  // Fork (pi_rpc): an adopted provider keeps the driver its source run recorded.
  const driver = savedPiPackDriver(source?.driver);
  return rememberSelection(session, { admittedRunId: String(receipt.inheritedFromRunId ?? receipt.runId),
    companyId: input.identity.companyId, agentId: input.identity.agentId, sessionId: input.identity.sessionId,
    runnerInstanceId: input.runnerInstanceId, environmentLeaseId: input.environmentLeaseId,
    providerPackDigest, proxy, sourceRevision, ...(driver ? { driver } : {}) });
}

export function admittedNativeProviderPack(session: NativeSession, identity: NativeRunIdentity): NativeProviderPackAdmission | null {
  const selected = admitted.get(session);
  if (!selected) return null;
  const actual = session.identity();
  if (canonicalProviderPackJson(actual) !== canonicalProviderPackJson(identity)
    || actual.companyId !== selected.companyId || actual.agentId !== selected.agentId || actual.sessionId !== selected.sessionId) return null;
  // Fork (pi_rpc): the driver stays out of the receipt.
  const { admittedRunId, environmentLeaseId, proxy, predecessor: _link, driver: _driver, sourceRevision, ...identityFields } = selected;
  const schema = "piProxySha256" in proxy ? PI_PACK_ADMISSION_SCHEMA : STOCK_PACK_ADMISSION_SCHEMA;
  return { schema, stage: "session_admitted", authority: "core_verified_selection",
    ...identityFields, ...proxy, sourceRevision, runId: actual.runId, runnerEnvironmentLeaseId: environmentLeaseId,
    ...(admittedRunId === actual.runId ? {} : { inheritedFromRunId: admittedRunId }) };
}

type AdmissionInput = {
  session: NativeSession;
  identity: NativeRunIdentity;
  admissionEpoch: string;
  claim: { leaseOwner: string; attempt: number; controllerGeneration: number; controllerBootId: string };
  waitForClaim?: boolean;
};

/** Attempts of one admission write while its claim is contended. */
export const NATIVE_PROVIDER_PACK_ADMISSION_ATTEMPTS = 5;

export const nativeProviderPackAdmissionFailureCode = postgresErrorCode;

/**
 * Saves the session's verified provider-pack admission on its run row. A run
 * that waits for its claim retries a contended write: the runner's durable
 * checkpoint writes hold the same coordinator row, and on a loaded database one
 * can outlast a single lock wait. Each attempt is a new transaction that
 * re-proves the claim, the run and the admission epoch, so a retry never
 * admits anything the first attempt would have refused. Only contention is
 * retried; a stale claim still returns false and other errors still throw.
 */
export async function recordNativeProviderPackAdmission(db: Db, input: AdmissionInput): Promise<boolean> {
  // Pi has no OpenCode artifact capture to request a fenced wait. Its own
  // checkpoint can still hold the coordinator when session admission arrives.
  const selection = admitted.get(input.session);
  if (!input.waitForClaim && selection && "piProxySha256" in selection.proxy) {
    input = { ...input, waitForClaim: true };
  }
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await recordNativeProviderPackAdmissionOnce(db, input);
    } catch (error) {
      if (!input.waitForClaim || attempt >= NATIVE_PROVIDER_PACK_ADMISSION_ATTEMPTS
        || !isTransientLockContention(error)) throw error;
      await new Promise(resolve => setTimeout(resolve, 100 * attempt));
    }
  }
}

async function recordNativeProviderPackAdmissionOnce(db: Db, input: AdmissionInput): Promise<boolean> {
  const receipt = admittedNativeProviderPack(input.session, input.identity);
  return db.transaction(async tx => {
    // Bounds every lock wait below, including the run-row lock. A run-event
    // append holds that row FOR UPDATE for milliseconds; NOWAIT there lost the
    // admission and then failed the run as admission_unverified.
    await tx.execute(sql`select set_config('lock_timeout', '1000ms', true)`);
    if (input.waitForClaim) {
      await assertNativeRunnerCheckpointOwner(tx, { companyId: input.identity.companyId,
        issueId: input.identity.issueId, runId: input.identity.runId, authorityRunId: input.identity.runId,
        bootId: input.claim.controllerBootId, leaseOwner: input.claim.leaseOwner,
        generation: input.claim.controllerGeneration }, false);
    }
    const [owner] = await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.runId, input.identity.runId), eq(nativeRunFinalizations.companyId, input.identity.companyId),
      eq(nativeRunFinalizations.issueId, input.identity.issueId), eq(nativeRunFinalizations.leaseOwner, input.claim.leaseOwner),
      eq(nativeRunFinalizations.attempt, input.claim.attempt), eq(nativeRunFinalizations.controllerGeneration, input.claim.controllerGeneration),
      eq(nativeRunFinalizations.controllerBootId, input.claim.controllerBootId), gt(nativeRunFinalizations.leaseExpiresAt, sql`now()`),
      eq(nativeRunFinalizations.phase, "observed"), isNull(nativeRunFinalizations.resultId),
    )).for("update", { noWait: true }).limit(1);
    if (!owner) return false;
    const [run] = await tx.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.id, input.identity.runId), eq(heartbeatRuns.companyId, input.identity.companyId),
      eq(heartbeatRuns.agentId, input.identity.agentId), eq(heartbeatRuns.nativeIssueId, input.identity.issueId),
      eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.status, "running"),
    )).for("update").limit(1);
    if (!run) return false;
    const current = run.profile?.nativeProviderPackAdmissionState as Record<string, unknown> | undefined;
    if (current?.schema !== "paperclip.native-provider-pack-admission-state.v1" || current.admissionEpoch !== input.admissionEpoch
      || !["pending", "verified", "unknown"].includes(String(current.state))) return false;
    if (current.state === "unknown") return false;
    const previous = run.profile?.nativeProviderPackAdmission;
    // Keep the closed receipt schema readable by older controllers. Only the new
    // admission writes the link, never a later inherited turn or a recovery.
    const selection = admitted.get(input.session);
    const link = selection?.admittedRunId === input.identity.runId ? selection.predecessor : undefined;
    const savedLink = run.profile?.nativeProviderPackAdmissionPredecessor;
    if (link && (!receipt || link.runId === receipt.runId || link.successorDigest !== receipt.providerPackDigest ||
        (previous != null && canonicalProviderPackJson(savedLink) !== canonicalProviderPackJson(link)))) return false;
    const unchanged = previous != null && receipt != null
      && canonicalProviderPackJson({ ...(previous as Record<string, unknown>), inheritedFromRunId: null })
        === canonicalProviderPackJson({ ...receipt, inheritedFromRunId: null });
    if (savedLink != null && !unchanged) return false;
    const superseded = previous != null && !unchanged && receipt != null && current.state === "pending"
      && receipt.inheritedFromRunId === undefined && run.profile?.nativeProviderArtifacts == null;
    const verified = receipt != null && (previous == null ? current.state === "pending" : unchanged || superseded);
    // Fork (pi_rpc): the receipt names the pack; this one field names the driver that ran, and whether it is that pack's own.
    // Without an attachment to read it from, an earlier value says nothing about this launch and goes.
    const driver = selection?.driver ?? null;
    const driverChanged = selection != null && canonicalProviderPackJson(run.profile?.nativeProviderPackDriver ?? null) !== canonicalProviderPackJson(driver);
    if (verified && current.state === "verified" && !driverChanged) return true;
    const patch = { ...(verified && (previous == null || superseded) ? { nativeProviderPackAdmission: receipt } : {}),
      ...(verified && previous == null && link ? { nativeProviderPackAdmissionPredecessor: link } : {}),
      ...(verified && driverChanged ? { nativeProviderPackDriver: driver } : {}),
      ...(run.profile?.nativeProviderPackAdmissionRecovery != null ? { nativeProviderPackAdmissionRecovery: null } : {}),
      nativeProviderPackAdmissionState: { ...nativeProviderPackAdmissionPending(input.admissionEpoch), state: verified ? "verified" : "unknown" } };
    const saved = await tx.update(heartbeatRuns).set({
      runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${JSON.stringify(patch)}::jsonb`,
      updatedAt: new Date(),
    }).where(and(eq(heartbeatRuns.id, input.identity.runId), eq(heartbeatRuns.companyId, input.identity.companyId),
      eq(heartbeatRuns.agentId, input.identity.agentId), eq(heartbeatRuns.nativeIssueId, input.identity.issueId),
      eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.status, "running"),
    )).returning({ id: heartbeatRuns.id });
    return verified && saved.length === 1;
  });
}
