import { and, eq, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { parseNativeExecutionInput } from "@paperclipai/paperclip-runner";
import type { PreviousProviderSession } from "./previous-provider-session.js";
import { transcriptCopiesAllowed } from "./transcript-copy-policy.js";

export const PREVIOUS_SESSION_PIN_SCHEMA = "paperclip.previous-provider-session-pin.v1";
type Descriptor = Omit<PreviousProviderSession, "execution" | "pinRunId">;
export type PreviousSessionPin = {
  schema: typeof PREVIOUS_SESSION_PIN_SCHEMA; status: "capturing" | "pinned" | "unavailable" | "empty" | "released";
  captureId: string; capturedAt: string; descriptor?: Descriptor; refusalCode?: string;
  sha256?: string; byteSize?: number; savedAt?: string; turns?: number; providerSessionId?: string;
  scopeDigest?: string; manifestSha256?: string; manifest?: Record<string, unknown>;
  location?: { kind: "link" } | { kind: "durable"; backupId: string };
};
const object = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
export function readPreviousSessionPin(value: unknown): PreviousSessionPin | null {
  const pin = object(value);
  if (pin.schema !== PREVIOUS_SESSION_PIN_SCHEMA || typeof pin.captureId !== "string" || typeof pin.capturedAt !== "string") return null;
  try {
    if ([pin.descriptorJson, pin.manifestJson].some(value => value != null && (typeof value !== "string" || value.length > 128 * 1024))) return null;
    return { ...pin, providerSessionId: pin.previousProviderId,
      ...(pin.descriptorJson ? { descriptor: JSON.parse(String(pin.descriptorJson)) } : {}),
      ...(pin.manifestJson ? { manifest: JSON.parse(String(pin.manifestJson)) } : {}) } as PreviousSessionPin;
  } catch { return null; }
}
function serializePin(pin: PreviousSessionPin) {
  const { descriptor, manifest, providerSessionId, ...metadata } = pin;
  // The immutable generic heartbeat_run_session_lineage projection treats any
  // nested session/run identity as WRITER evidence. Custody is not a writer.
  // Keep evidence as bounded metadata strings, and expand the original manifest
  // explicitly in the reader's source-lineage closure instead of indexing the
  // asking run as a new author. No transcript/prompt is encoded here.
  return { ...metadata, previousProviderId: providerSessionId,
    ...(descriptor ? { descriptorJson: JSON.stringify(descriptor) } : {}),
    ...(manifest ? { manifestJson: JSON.stringify(manifest) } : {}) };
}
async function restoreDescriptor(db: Db, pin: PreviousSessionPin, runId: string): Promise<PreviousProviderSession | null> {
  const source = pin.descriptor;
  if (!source) return null;
  const [authority] = await db.select({ id: issues.id }).from(issues).innerJoin(heartbeatRuns, and(
    eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, source.companyId), eq(heartbeatRuns.agentId, source.agentId),
    sql`${heartbeatRuns.responsibleUserId} is not distinct from ${source.responsibleUserId}`,
  )).where(and(eq(issues.id, source.issueId), eq(issues.companyId, source.companyId), eq(issues.assigneeAgentId, source.agentId),
    eq(issues.conversationSessionGeneration, source.generation), sql`${issues.responsibleUserId} is not distinct from ${source.taskResponsibleUserId}`,
    sql`${issues.conversationUserId} is not distinct from ${source.conversationUserId}`)).limit(1);
  if (!authority) return null;
  const [old] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, source.sourceRunId), eq(heartbeatRuns.companyId, source.companyId), eq(heartbeatRuns.agentId, source.agentId))).limit(1);
  let execution: PreviousProviderSession["execution"] = null;
  try { execution = parseNativeExecutionInput(old?.profile?.nativeExecutionInput); } catch { /* named unavailable below */ }
  return { ...source, execution, pinRunId: runId,
    ...(!execution ? { unavailableReason: "previous_session_saved_input_incompatible" } :
      pin.status !== "pinned" ? { unavailableReason: pin.refusalCode ?? "previous_session_first_capture_receipt_missing" } : {}) };
}

/** Reserve FIRST before touching saved bytes. Pending/unknown receipts NEVER
 * recapture, including workspace retry, parallel preparation and process restart.
 * Only metadata goes on the run; never the old execution input/prompt or bytes. */
export async function capturePinnedPreviousProviderSession(input: {
  db: Db; companyId: string; issueId: string; agentId: string; currentRunId: string;
  captureDescriptor: () => Promise<PreviousProviderSession | null>;
}): Promise<PreviousProviderSession | null> {
  const { randomUUID } = await import("node:crypto"), captureId = randomUUID();
  const reservation = await input.db.transaction(async tx => {
    const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.currentRunId),
      eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId))).for("update");
    if (!run) return null;
    if (Object.hasOwn(run.runnerProfileJson ?? {}, "previousProviderSessionPin")) {
      return { first: false, pin: readPreviousSessionPin(run.runnerProfileJson?.previousProviderSessionPin) };
    }
    const [event] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRunEvents.runId, input.currentRunId))).limit(1);
    const late = Boolean(run.nativeSessionId || run.runnerInstanceId || run.processPid || run.runnerProfileJson?.nativeExecutionInput || event);
    const pin: PreviousSessionPin = { schema: PREVIOUS_SESSION_PIN_SCHEMA, status: late ? "unavailable" : "capturing", captureId,
      capturedAt: new Date().toISOString(), ...(late ? { refusalCode: "previous_session_first_capture_receipt_missing" } : {}) };
    await tx.update(heartbeatRuns).set({ runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) ||
      ${JSON.stringify({ previousProviderSessionPin: serializePin(pin) })}::jsonb` }).where(eq(heartbeatRuns.id, input.currentRunId));
    return { first: !late, pin };
  });
  if (!reservation) return null;
  if (!reservation.first) {
    if (reservation.pin?.descriptor) return restoreDescriptor(input.db, reservation.pin, input.currentRunId);
    // Recover only the descriptor for an explicit unavailable packet. Never a
    // byte read/link/current lookup, even if a pending capture crashed earlier.
    const source = await input.captureDescriptor();
    return source ? { ...source, pinRunId: input.currentRunId, unavailableReason: "previous_session_first_capture_receipt_missing" } : null;
  }
  const source = await input.captureDescriptor();
  let pin: PreviousSessionPin = reservation.pin!;
  if (source) {
    const { execution: _execution, pinRunId: _pinRunId, ...descriptor } = source;
    pin = { ...pin, descriptor };
    // Persist descriptor before a link or download can happen. A crash leaves
    // a scoped pending receipt and the immutable first source, not a new capture.
    await savePin(input.db, input.companyId, input.currentRunId, captureId, pin);
    try {
      if (!await transcriptCopiesAllowed(input.db, source)) pin = { ...pin, status: "unavailable", refusalCode: "previous_session_owner_has_not_allowed_handover" };
      else if (source.unavailableReason) pin = { ...pin, status: "unavailable", refusalCode: source.unavailableReason };
      else {
        const { pinPreviousProviderSessionSave } = await import("./previous-provider-session-save.js");
        const saved = await pinPreviousProviderSessionSave({ db: input.db, source, runId: input.currentRunId });
        pin = saved ? { ...pin, ...saved, status: "pinned" } : { ...pin, status: "unavailable", refusalCode: "previous_session_verified_save_unavailable" };
      }
    } catch { pin = { ...pin, status: "unavailable", refusalCode: "previous_session_pin_unavailable" }; }
  } else pin = { ...pin, status: "empty" };
  const captured = pin;
  pin = await savePin(input.db, input.companyId, input.currentRunId, captureId, pin);
  if (source && captured.status === "pinned" && captured.location?.kind === "link" && pin.status !== "pinned") {
    // A policy change after link creation but before the receipt leaves no pin.
    // This path belongs only to this run's first capture, never a shared carrier.
    const { previousSessionPinPath } = await import("./previous-provider-session-save.js");
    const { unlink } = await import("node:fs/promises");
    await unlink(previousSessionPinPath(source, input.currentRunId, captured.sha256!));
  }
  return restoreDescriptor(input.db, pin, input.currentRunId);
}
async function savePin(db: Db, companyId: string, runId: string, captureId: string, pin: PreviousSessionPin) {
  return db.transaction(async tx => {
    if (pin.status === "pinned" && (!pin.descriptor || !await transcriptCopiesAllowed(tx as unknown as Db, pin.descriptor, true))) {
      pin = { schema: pin.schema, captureId: pin.captureId, capturedAt: pin.capturedAt, descriptor: pin.descriptor,
        status: "unavailable", refusalCode: "previous_session_owner_has_not_allowed_handover" };
    }
    await tx.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb),
      '{previousProviderSessionPin}', ${JSON.stringify(serializePin(pin))}::jsonb)` }).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.runnerProfileJson}#>>'{previousProviderSessionPin,captureId}' = ${captureId}`));
    return pin;
  });
}

/** No-replacement success proves the conversation is alive. Replacement,
 * refusal, interrupted delivery and last-copy cases retain the scoped inode.
 * No custody is created or forbidden by this feature. */
export async function releaseUnusedPreviousSessionPin(db: Db, companyId: string, runId: string) {
  const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId))).limit(1);
  const pin = readPreviousSessionPin(run?.runnerProfileJson?.previousProviderSessionPin);
  if (!run || !pin?.descriptor || pin.status !== "pinned" || pin.location?.kind !== "link" ||
      run.status !== "succeeded" || run.sessionIdAfter !== pin.providerSessionId || run.resultJson?.previousProviderSessionNotice != null) return;
  const source = await restoreDescriptor(db, pin, runId);
  if (!source?.execution) return;
  const { previousSessionPinPath } = await import("./previous-provider-session-save.js");
  const { unlink } = await import("node:fs/promises");
  await unlink(previousSessionPinPath(source, runId, pin.sha256!)).catch((error: NodeJS.ErrnoException) => { if (error.code !== "ENOENT") throw error; });
  await savePin(db, companyId, runId, pin.captureId, { ...pin, status: "released" });
}
