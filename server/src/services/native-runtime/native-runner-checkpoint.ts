import { readNativeCheckpointRetirement } from "./native-runner-checkpoint-retirement.js";
import { NATIVE_PREPARATION_FENCING_VERSION } from "./native-active-runs.js";
import { hasDatabaseRequestFence } from "@paperclipai/db/request-fence";
import { DATABASE_WORK_CHANNEL, withDatabaseWorkStatement } from "@paperclipai/db/work-signals";
import { liveRunRecoveryHints, notifyLiveRunRecovery } from "../live-run-recovery-notifications.js";
import { createHash } from "node:crypto";
import { promisify } from "node:util";
import { deflateRaw, inflateRaw, inflateRawSync } from "node:zlib";
import { and, eq, exists, gt, isNotNull, isNull, lte, inArray, notExists, or, sql, type SQL } from "drizzle-orm";
import { checkpointDb, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints, nativeRunResults, primeDatabaseWorkTransactionId, type Db } from "@paperclipai/db";
import { inspectDurablePrpCheckpointHeader, inspectUnauthenticatedBootstrapCheckpoint, inspectUnauthenticatedContinuationCheckpoint, inspectUnclaimedBootstrapCheckpoint, decodeDurablePrpCheckpoint, nativeRunnerCheckpointError, type DurablePrpCheckpoint, type DurablePrpControlPlane, type DurableRecoveryIdentity, type NativeRunnerCheckpointErrorCode } from "../../vendor/paperclip-runner/index.js";
import { copyLocalEncryptedCipherKey, createLocalEncryptedCipher, deriveLocalEncryptedInstanceSecret } from "../../secrets/local-encrypted-provider.js";
import {
  CHECKPOINT_CRYPTO_WORKER_LIMIT,
  decryptCheckpointPartsOffThread,
  encryptCheckpointPartsOffThread,
} from "./native-runner-checkpoint-crypto-pool.js";
import { legacyControllerBootId } from "../legacy-controller-lease.js";
import { assertNativeSourceCheckpointConsumer, lockSourceRecoveryCoordinators } from "./native-source-recovery-ownership.js";
import { runnerdStateAttachedWithoutTurn, runnerdStateHasNoProviderTurn, runnerdStateIsIncompleteBootstrap } from "./native-bootstrap-proof.js";
import { NATIVE_AGENT_DIRECTORY_BUSY_WAIT, NATIVE_RESUME_PREPARATION_FAILED, NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";
import { NATIVE_SESSION_PROVIDER_EVENT_TYPES } from "./native-session-provider-events.js";
import { OWN_PROCESS_START_EVENT_TYPES } from "../native-process-start-events.js";
import { currentSameRunResumeClaim } from "./same-run-resume-disposition.js";
import { measureNativeCloseWait } from "./native-close-timing.js";

type Binding = { companyId: string; issueId: string; runId: string };
export { nativeRunnerCheckpointError, type NativeRunnerCheckpointErrorCode };
export const NATIVE_CHECKPOINT_HEADER_INSPECTION_MAX_BYTES = 1024 * 1024;
export const NATIVE_CHECKPOINT_INSPECTION_TOTAL_MAX_BYTES = 8 * 1024 * 1024;
export type NativeRunnerCheckpointOwner = Binding & { bootId: string; leaseOwner: string; generation: number; authorityRunId: string };
export type NativeRunnerCheckpointFenceOwner = Omit<NativeRunnerCheckpointOwner, "leaseOwner"> & { leaseOwner: string | null };

const CHECKPOINT_DEFLATE_MAGIC = Buffer.from([0x50, 0x43, 0x5a, 0x01]);
const MIN_CHECKPOINT_DEFLATE_BYTES = 128;
const MAX_CHECKPOINT_PART_PLAINTEXT_BYTES = 32 * 1024 * 1024;
const CHECKPOINT_COMPRESS_CONCURRENCY = 4;
const CHECKPOINT_DECOMPRESS_CONCURRENCY = 8;
const CHECKPOINT_WORKER_MAX_PARTS_PER_BATCH = 16;
const CHECKPOINT_WORKER_MAX_CHARS_PER_BATCH = 2 * 1024 * 1024;
const deflateRawAsync = promisify(deflateRaw);
const inflateRawAsync = promisify(inflateRaw);

function partitionCheckpointWork<T>(items: readonly T[], sizeOf: (item: T) => number): T[][] {
  if (items.length <= 1) return items.length === 1 ? [[items[0]!]] : [];
  const maxParts = Math.min(
    CHECKPOINT_WORKER_MAX_PARTS_PER_BATCH,
    Math.max(1, Math.ceil(items.length / CHECKPOINT_CRYPTO_WORKER_LIMIT)),
  );
  const batches: T[][] = [];
  let current: T[] = [];
  let currentChars = 0;
  for (const item of items) {
    const itemChars = sizeOf(item);
    if (
      current.length > 0
      && (current.length >= maxParts || currentChars + itemChars > CHECKPOINT_WORKER_MAX_CHARS_PER_BATCH)
    ) {
      batches.push(current);
      current = [];
      currentChars = 0;
    }
    current.push(item);
    currentChars += itemChars;
  }
  if (current.length > 0) batches.push(current);
  return batches;
}

function hasDeflateMagic(raw: Buffer): boolean {
  return raw.length > CHECKPOINT_DEFLATE_MAGIC.length
    && raw[0] === CHECKPOINT_DEFLATE_MAGIC[0]
    && raw[1] === CHECKPOINT_DEFLATE_MAGIC[1]
    && raw[2] === CHECKPOINT_DEFLATE_MAGIC[2]
    && raw[3] === CHECKPOINT_DEFLATE_MAGIC[3];
}

async function mapWithConcurrency<T, R>(
  items: readonly T[],
  concurrency: number,
  worker: (item: T, index: number) => Promise<R>,
): Promise<R[]> {
  if (items.length === 0) return [];
  const results = new Array<R>(items.length);
  let cursor = 0;
  const laneCount = Math.min(Math.max(1, concurrency), items.length);
  await Promise.all(Array.from({ length: laneCount }, async () => {
    while (cursor < items.length) {
      const index = cursor;
      cursor += 1;
      results[index] = await worker(items[index]!, index);
    }
  }));
  return results;
}

async function encodeCheckpointEnvelopeBytes(envelopeJson: string): Promise<Buffer> {
  const plain = Buffer.from(envelopeJson, "utf8");
  if (plain.length < MIN_CHECKPOINT_DEFLATE_BYTES) return plain;
  const deflated = await deflateRawAsync(plain);
  if (deflated.length + CHECKPOINT_DEFLATE_MAGIC.length >= plain.length) return plain;
  return Buffer.concat([CHECKPOINT_DEFLATE_MAGIC, deflated]);
}

async function decodeCheckpointEnvelopeBytes(raw: Buffer): Promise<string> {
  if (hasDeflateMagic(raw)) {
    const inflated = await inflateRawAsync(raw.subarray(CHECKPOINT_DEFLATE_MAGIC.length), {
      maxOutputLength: MAX_CHECKPOINT_PART_PLAINTEXT_BYTES,
    });
    return inflated.toString("utf8");
  }
  return raw.toString("utf8");
}

function decodeCheckpointHeaderEnvelopeBytesSync(raw: Buffer): string {
  if (hasDeflateMagic(raw)) {
    return inflateRawSync(raw.subarray(CHECKPOINT_DEFLATE_MAGIC.length), {
      maxOutputLength: 2 * NATIVE_CHECKPOINT_HEADER_INSPECTION_MAX_BYTES,
    }).toString("utf8");
  }
  return raw.toString("utf8");
}

function validateDecryptedEnvelope(binding: Binding, part: string, envelopeJson: string): string {
  const envelope = JSON.parse(envelopeJson);
  if (envelope.companyId !== binding.companyId || envelope.issueId !== binding.issueId
    || envelope.runId !== binding.runId || envelope.part !== part || typeof envelope.contents !== "string") {
    throw nativeRunnerCheckpointError("native_runner_checkpoint_binding_mismatch");
  }
  return envelope.contents;
}

export async function encryptNativeRunnerCheckpointParts(binding: Binding, records: ReadonlyMap<string, string>) {
  if (!records.size) return [];
  const cipher = createLocalEncryptedCipher("write");
  const key = copyLocalEncryptedCipherKey(cipher);
  const entries = [...records];
  if (key) {
    const batches = partitionCheckpointWork(
      entries.map(([part, contents]) => ({ part, contents })),
      item => item.contents.length,
    );
    try {
      const results = await mapWithConcurrency(
        batches,
        CHECKPOINT_CRYPTO_WORKER_LIMIT,
        parts => encryptCheckpointPartsOffThread({
          key,
          binding,
          parts,
          minDeflateBytes: MIN_CHECKPOINT_DEFLATE_BYTES,
        }),
      );
      return results.flat();
    } finally {
      key.fill(0);
    }
  }
  return mapWithConcurrency(entries, CHECKPOINT_COMPRESS_CONCURRENCY, async ([part, contents]) => {
    const encoded = await encodeCheckpointEnvelopeBytes(
      JSON.stringify({ companyId: binding.companyId, issueId: binding.issueId, runId: binding.runId, part, contents }),
    );
    return {
      companyId: binding.companyId,
      issueId: binding.issueId,
      runId: binding.runId,
      part,
      material: cipher.encryptBytes(encoded),
    };
  });
}

function encryptParts(binding: Binding, records: ReadonlyMap<string, string>) {
  return encryptNativeRunnerCheckpointParts(binding, records);
}

export async function insertMigratedNativeRunnerCheckpoint(tx: CheckpointTransaction, binding: Binding, checkpoint: DurablePrpCheckpoint) {
  if (checkpoint.runId !== binding.runId) throw nativeRunnerCheckpointError("native_runner_checkpoint_binding_mismatch");
  let batch: Awaited<ReturnType<typeof encryptParts>> = [];
  let batchBytes = 0;
  for (const part of await encryptParts(binding, checkpoint.records)) {
    const bytes = Buffer.byteLength(JSON.stringify(part));
    if (batch.length && (batch.length >= 64 || batchBytes + bytes > 512 * 1024)) {
      await tx.insert(nativeRunnerCheckpoints).values(batch);
      batch = [];
      batchBytes = 0;
    }
    batch.push(part);
    batchBytes += bytes;
  }
  if (batch.length) await tx.insert(nativeRunnerCheckpoints).values(batch);
}

export async function decryptNativeRunnerCheckpointPart(
  cipher: ReturnType<typeof createLocalEncryptedCipher>,
  binding: Binding,
  part: string,
  material: Record<string, unknown>,
): Promise<string> {
  const key = copyLocalEncryptedCipherKey(cipher);
  if (key) {
    let job: ReturnType<typeof decryptCheckpointPartsOffThread>;
    try {
      job = decryptCheckpointPartsOffThread({
        key,
        binding,
        parts: [{ part, material }],
        maxOutputLength: MAX_CHECKPOINT_PART_PLAINTEXT_BYTES,
      });
    } finally {
      key.fill(0);
    }
    const [entry] = await job;
    return entry![1];
  }
  const envelopeJson = await decodeCheckpointEnvelopeBytes(cipher.decryptBytes(material));
  return validateDecryptedEnvelope(binding, part, envelopeJson);
}

export async function decryptNativeRunnerCheckpointParts(
  cipher: ReturnType<typeof createLocalEncryptedCipher>,
  binding: Binding,
  rows: ReadonlyArray<{ readonly part: string; readonly material: Record<string, unknown> }>,
): Promise<Map<string, string>> {
  if (rows.length === 0) return new Map();
  const key = copyLocalEncryptedCipherKey(cipher);
  if (key) {
    const batches = partitionCheckpointWork(
      rows,
      row => (typeof row.material?.ciphertext === "string" ? row.material.ciphertext.length : 0),
    );
    try {
      const results = await mapWithConcurrency(
        batches,
        CHECKPOINT_CRYPTO_WORKER_LIMIT,
        parts => decryptCheckpointPartsOffThread({
          key,
          binding,
          parts,
          maxOutputLength: MAX_CHECKPOINT_PART_PLAINTEXT_BYTES,
        }),
      );
      return new Map(results.flat());
    } finally {
      key.fill(0);
    }
  }
  const entries = await mapWithConcurrency(rows, CHECKPOINT_DECOMPRESS_CONCURRENCY, async row => [
    row.part,
    await decryptNativeRunnerCheckpointPart(cipher, binding, row.part, row.material),
  ] as const);
  return new Map(entries);
}

function decryptHeaderPartSync(
  cipher: ReturnType<typeof createLocalEncryptedCipher>,
  binding: Binding,
  material: Record<string, unknown>,
): string {
  const envelopeJson = decodeCheckpointHeaderEnvelopeBytesSync(cipher.decryptBytes(material));
  return validateDecryptedEnvelope(binding, "header", envelopeJson);
}

type CheckpointTransaction = Parameters<Parameters<Db["transaction"]>[0]>[0];

/** A dependent run-lock query can consume this CTE to preserve coordinator-first
 * lock order without adding a second database round trip. */
export function nativeRunnerCheckpointOwnerLock(tx: CheckpointTransaction, owner: NativeRunnerCheckpointFenceOwner) {
  return tx.$with("checkpoint_owner").as(tx.select({
    leaseOwner: nativeRunFinalizations.leaseOwner,
    leaseExpiresAt: nativeRunFinalizations.leaseExpiresAt,
    resultId: nativeRunFinalizations.resultId,
    phase: nativeRunFinalizations.phase,
  }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, owner.companyId), eq(nativeRunFinalizations.issueId, owner.issueId),
    eq(nativeRunFinalizations.runId, owner.authorityRunId), eq(nativeRunFinalizations.controllerBootId, owner.bootId),
    eq(nativeRunFinalizations.controllerGeneration, owner.generation))).for("update"));
}

/** Locks the coordinator before callers lock a run. A caller that subsequently
 * waits for another lock must recheck the fence before writing. */
export async function lockNativeRunnerCheckpointOwner(
  tx: CheckpointTransaction, owner: NativeRunnerCheckpointFenceOwner,
) {
  return measureNativeCloseWait("warm_close.checkpoint.row_lock", {
    lock: "native_run_finalizations", operation: "checkpoint_owner",
  }, async () => {
    // A locking CTE acquires ownership before the outer projection samples
    // wall time. Sampling in the locking SELECT can precede its lock wait.
    // Keep both steps in one statement without another database round trip.
    const locked = nativeRunnerCheckpointOwnerLock(tx, owner);
    const [row] = await tx.with(locked).select({ leaseOwner: locked.leaseOwner,
      leaseExpiresAt: locked.leaseExpiresAt, resultId: locked.resultId, phase: locked.phase, now: sql<Date>`clock_timestamp()`,
      xid: sql<string>`pg_current_xact_id()::text` }).from(locked);
    if (!row) throw nativeRunnerCheckpointError("native_runner_checkpoint_owner_lost");
    const { xid, ...owned } = row;
    primeDatabaseWorkTransactionId(tx, xid);
    return owned;
  });
}

export async function validateNativeRunnerCheckpointOwner(
  tx: CheckpointTransaction, owner: NativeRunnerCheckpointFenceOwner,
  owned: Omit<Awaited<ReturnType<typeof lockNativeRunnerCheckpointOwner>>, "phase">, newWork: boolean,
): Promise<void> {
  const current = owned;
  const activeOwner = owner.leaseOwner !== null && current.leaseOwner === owner.leaseOwner
    && current.leaseExpiresAt !== null && current.leaseExpiresAt > new Date(owned.now);
  if (!activeOwner) {
    const [, [task]] = await Promise.all([
      assertNativeSourceCheckpointConsumer(tx, owner),
      tx.select({
        executionRunId: issues.executionRunId,
        successorRunId: nativeRunFinalizations.runId,
      })
        .from(issues)
        .leftJoin(nativeRunFinalizations, and(
          eq(nativeRunFinalizations.runId, issues.executionRunId),
          eq(nativeRunFinalizations.companyId, owner.companyId),
          eq(nativeRunFinalizations.issueId, owner.issueId),
          eq(nativeRunFinalizations.controllerBootId, owner.bootId),
          gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`),
        ))
        .where(and(eq(issues.companyId, owner.companyId), eq(issues.id, owner.issueId))),
    ]);
    const successor = task?.executionRunId && task.executionRunId !== owner.runId && task.successorRunId
      ? { runId: task.successorRunId }
      : undefined;
    const [preparingSuccessor] = !successor && task?.executionRunId && task.executionRunId !== owner.runId
      ? await tx.select({ runId: heartbeatRuns.id }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.id, task.executionRunId), eq(heartbeatRuns.companyId, owner.companyId),
          eq(heartbeatRuns.issueId, owner.issueId), eq(heartbeatRuns.runtimeMode, "legacy"),
          eq(heartbeatRuns.status, "running"), eq(heartbeatRuns.executionStage, "preparing"),
          eq(heartbeatRuns.controllerBootId, legacyControllerBootId),
          gt(heartbeatRuns.controllerLeaseExpiresAt, sql`clock_timestamp()`),
          notExists(tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
            .where(eq(nativeRunFinalizations.runId, heartbeatRuns.id))))) : [];
    const [waitingSuccessor] = !successor && !preparingSuccessor && task?.executionRunId && task.executionRunId !== owner.runId
      ? await tx.select({ runId: heartbeatRuns.id }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.id, task.executionRunId), eq(heartbeatRuns.companyId, owner.companyId),
          eq(heartbeatRuns.issueId, owner.issueId), inArray(heartbeatRuns.status, ["queued", "scheduled_retry"]),
          notExists(tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
            .where(eq(nativeRunFinalizations.runId, heartbeatRuns.id))))) : [];
    const [unstartedSuccessor] = !successor && !preparingSuccessor && !waitingSuccessor && task?.executionRunId && task.executionRunId !== owner.runId
      ? await unstartedSuccessorOfOwner(tx, owner, task.executionRunId) : [];
    // Fork: that run was stopped before it did anything with this session. The Stop may have taken it off its task since the task
    // was read, and another run can be named there now: that one is judged as any successor is.
    if (unstartedSuccessor?.status === "cancelled") {
      const [now] = await tx.select({ executionRunId: issues.executionRunId }).from(issues)
        .where(and(eq(issues.companyId, owner.companyId), eq(issues.id, owner.issueId)));
      if (now?.executionRunId && now.executionRunId !== task!.executionRunId) return validateNativeRunnerCheckpointOwner(tx, owner, owned, newWork);
    }
    // Fork: a newer start of the task that runs another conversation writes nothing of this one, and its own save has a place
    // of its own. The settled owner's last turn may still be saved while that start is at work, or when it is over. Not beside a
    // start that no server holds: anybody can still take it up.
    const [otherConversation] = !successor && !preparingSuccessor && !waitingSuccessor && !unstartedSuccessor && !newWork
      && task?.executionRunId && task.executionRunId !== owner.runId
      ? await tx.select({ runId: heartbeatRuns.id }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.id, task.executionRunId), eq(heartbeatRuns.companyId, owner.companyId),
          eq(heartbeatRuns.nativeIssueId, owner.issueId),
          or(isNotNull(heartbeatRuns.finishedAt), exists(tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
            eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, owner.companyId),
            isNotNull(nativeRunFinalizations.leaseOwner), gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`))))),
          sql`${heartbeatRuns.nativeSessionId} <> (select source.native_session_id from heartbeat_runs source
            where source.id = ${owner.runId} and source.company_id = ${owner.companyId})`)) : [];
    // A follow-up that carried a settled predecessor's provider session (admission rebinds that checkpoint to it) and
    // then failed before the Runner did anything for it holds exactly the predecessor's saved state. Its warm owner's
    // close must still be able to save it: otherwise that owner can never be retired and every later run on the
    // sandbox fails 'could not be retired' (#22613: the refused warm start's run was terminal, without a result).
    const carriedOnly = !current.resultId && !newWork && (owned as { phase?: unknown }).phase === "terminal_failure"
      && !await runnerOriginatedWork(tx, owner);
    if ((!current.resultId && !carriedOnly) || newWork || !task
      || (task.executionRunId && task.executionRunId !== owner.runId && !successor && !preparingSuccessor && !waitingSuccessor && !unstartedSuccessor && !otherConversation)) {
      throw nativeRunnerCheckpointError("native_runner_checkpoint_owner_lost");
    }
  }
}

/** Anything the Runner itself sent for this run, or a result: then the run's checkpoint is no longer only carried state. */
async function runnerOriginatedWork(tx: CheckpointTransaction, owner: NativeRunnerCheckpointFenceOwner): Promise<boolean> {
  const [event] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, owner.companyId), eq(heartbeatRunEvents.runId, owner.runId),
    or(isNotNull(heartbeatRunEvents.sourceEventId), inArray(heartbeatRunEvents.eventType, ["adapter.invoke", "tool.execution.started"])))).limit(1);
  if (event) return true;
  const [result] = await tx.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, owner.companyId), eq(nativeRunResults.runId, owner.runId))).limit(1);
  return result !== undefined;
}

class SuccessorCoordinatorCreated extends Error {}

async function lockSuccessorRows(tx: CheckpointTransaction, owner: NativeRunnerCheckpointFenceOwner, successorRunId: string) {
  const coordinatorRow = (db: CheckpointTransaction) => db.select({
    controllerBootId: nativeRunFinalizations.controllerBootId,
    controllerGeneration: nativeRunFinalizations.controllerGeneration,
    recoveryHistory: nativeRunFinalizations.recoveryHistory,
  }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.runId, successorRunId), eq(nativeRunFinalizations.companyId, owner.companyId)));
  for (let pass = 0; ; pass++) {
    try {
      return await tx.transaction(async locking => {
        const [coordinator] = await measureNativeCloseWait("warm_close.checkpoint.row_lock", {
          lock: "native_run_finalizations", operation: "successor_coordinator", pass,
        }, () => coordinatorRow(locking).for("share"));
        const [run] = await measureNativeCloseWait("warm_close.checkpoint.row_lock", {
          lock: "heartbeat_runs", operation: "successor_run", pass,
        }, () => locking.select({ runId: heartbeatRuns.id }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.id, successorRunId), eq(heartbeatRuns.companyId, owner.companyId))).for("share"));
        if (run && !coordinator && pass < 2 && (await measureNativeCloseWait("warm_close.checkpoint.row_lock", {
          lock: "native_run_finalizations", operation: "successor_coordinator_recheck", pass,
        }, () => coordinatorRow(locking))).length) throw new SuccessorCoordinatorCreated();
        return { coordinator, run };
      });
    } catch (error) {
      if (!(error instanceof SuccessorCoordinatorCreated)) throw error;
    }
  }
}

async function unstartedSuccessorOfOwner(tx: CheckpointTransaction, owner: NativeRunnerCheckpointFenceOwner, successorRunId: string) {
  const { coordinator, run } = await lockSuccessorRows(tx, owner, successorRunId);
  if (!run) return [];
  // Restart recovery can observe the live claimant without replacing it. Look through
  // only those observations, never through a later ownership decision.
  const claim = coordinator?.controllerBootId ? currentSameRunResumeClaim(coordinator) : null;
  const history = coordinator?.recoveryHistory ?? [];
  const claimIndex = history.findLastIndex(entry => entry?.disposition !== "awaiting_evidence");
  const claimWait = sql`${nativeRunFinalizations.recoveryHistory}->${claimIndex}::int->'evidence'->'waitingForOwner'`;
  // Fork: a waiting run names the conversation's last run that succeeded. After a turn that failed or was stopped that is an earlier
  // run than the one that holds the session here. The wait is for the same conversation on the same controller, so it is this owner's.
  const namesEarlierRunOfConversation = (waiting: SQL) => sql`exists (select 1 from heartbeat_runs named
    join heartbeat_runs source on source.company_id = named.company_id and source.agent_id = named.agent_id
      and source.native_issue_id = named.native_issue_id and source.native_session_id = named.native_session_id
    where named.id::text = ${waiting}->>'runId' and named.company_id = ${owner.companyId} and source.id = ${owner.runId}
      and coalesce(named.started_at, named.created_at) <= coalesce(source.started_at, source.created_at))`;
  const namesOwner = (waiting: SQL) => sql`(${waiting}->>'controllerBootId' = ${owner.bootId}
    and (${waiting}->>'runId' = ${owner.runId} or ${namesEarlierRunOfConversation(waiting)}))`;
  const waitsOnlyForOwner = (waiting: SQL) => sql`(coalesce(${waiting}, 'null'::jsonb) = 'null'::jsonb or ${namesOwner(waiting)})`;
  const noProcess = and(isNull(heartbeatRuns.processPid), isNull(heartbeatRuns.processGroupId), isNull(heartbeatRuns.processStartedAt));
  const preparing = and(isNull(nativeRunFinalizations.runId), eq(heartbeatRuns.runtimeMode, "legacy"),
    eq(heartbeatRuns.issueId, owner.issueId), eq(heartbeatRuns.executionStage, "preparing"), isNotNull(heartbeatRuns.controllerBootId),
    gt(heartbeatRuns.controllerLeaseExpiresAt, sql`clock_timestamp()`), noProcess);
  // A same-run retry past its first provider attempt that did no provider work of its own carries this owner's session
  // untouched; unleased and waiting on exactly this owner (its run and boot), it is this owner's successor too.
  const untouchedRetryPastFirstAttempt = and(sql`${nativeRunFinalizations.attempt} > 0`,
    eq(nativeRunFinalizations.phase, "retryable_failure"), isNull(nativeRunFinalizations.leaseOwner),
    inArray(nativeRunFinalizations.failureCode, [NATIVE_RESUME_PREPARATION_FAILED, NATIVE_AGENT_DIRECTORY_BUSY_WAIT]),
    namesOwner(sql`${nativeRunFinalizations.failureDetail}->'waitingForOwner'`),
    notExists(tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, owner.companyId), eq(heartbeatRunEvents.runId, successorRunId),
      inArray(heartbeatRunEvents.eventType, [...NATIVE_SESSION_PROVIDER_EVENT_TYPES])))));
  const ofThisConversation = and(eq(nativeRunFinalizations.companyId, owner.companyId), eq(nativeRunFinalizations.issueId, owner.issueId),
    isNull(nativeRunFinalizations.resultId), eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.nativeIssueId, owner.issueId),
    sql`${heartbeatRuns.nativeSessionId} = (select source.native_session_id from heartbeat_runs source
      where source.id = ${owner.runId} and source.company_id = ${owner.companyId})`,
    or(noProcess, sql`${heartbeatRuns.runnerProfileJson}->>'inheritedProcessIdentityRunId' = ${owner.runId}`));
  const admitted = and(ofThisConversation, or(eq(nativeRunFinalizations.attempt, 0), untouchedRetryPastFirstAttempt),
    or(
      and(eq(nativeRunFinalizations.phase, "observed"), isNull(nativeRunFinalizations.leaseOwner),
        isNull(nativeRunFinalizations.leaseExpiresAt), isNull(nativeRunFinalizations.failureCode),
        sql`jsonb_array_length(${nativeRunFinalizations.recoveryHistory}) = 0`),
      and(eq(nativeRunFinalizations.phase, "retryable_failure"),
        eq(nativeRunFinalizations.failureCode, NATIVE_RETAINED_OWNER_WAIT), isNull(nativeRunFinalizations.leaseOwner),
        waitsOnlyForOwner(sql`${nativeRunFinalizations.failureDetail}->'waitingForOwner'`)),
      // A same-run retry handed back after its preparation failed, or deferred by a busy agent directory, before
      // provider work: it has not started either.
      and(eq(nativeRunFinalizations.phase, "retryable_failure"),
        inArray(nativeRunFinalizations.failureCode, [NATIVE_RESUME_PREPARATION_FAILED, NATIVE_AGENT_DIRECTORY_BUSY_WAIT]),
        isNull(nativeRunFinalizations.leaseOwner),
        waitsOnlyForOwner(sql`${nativeRunFinalizations.failureDetail}->'waitingForOwner'`)),
      untouchedRetryPastFirstAttempt,
      claim && history[claimIndex] === claim ? and(
        eq(nativeRunFinalizations.phase, "observed"), isNotNull(nativeRunFinalizations.leaseOwner),
        gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`),
        // A claim behind an observation must explicitly name this owner.
        claimIndex === history.length - 1 ? waitsOnlyForOwner(claimWait) : namesOwner(claimWait),
      ) : undefined,
    ));
  // Fork: a Stop can end the successor while this save waits for its row. One that was still preparing, or was in its first attempt
  // at this conversation, and that dispatched no turn, opened no session, saved nothing and has no process, never took this owner's
  // session. It never will either, because a turn is only dispatched for a run that is at work: the state is still this owner's to save.
  const stopped = and(eq(heartbeatRuns.status, "cancelled"), sql`${heartbeatRuns.resultJson}->'firstTurnDispatchCommitted' is null`,
    coordinator ? and(ofThisConversation, eq(nativeRunFinalizations.attempt, 0))
      : and(isNull(nativeRunFinalizations.runId), eq(heartbeatRuns.runtimeMode, "legacy"), eq(heartbeatRuns.issueId, owner.issueId), noProcess),
    notExists(tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, owner.companyId), eq(heartbeatRunEvents.runId, successorRunId),
      inArray(heartbeatRunEvents.eventType, [...NATIVE_SESSION_PROVIDER_EVENT_TYPES])))));
  return tx.select({ runId: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns)
    .leftJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id)).where(and(
      eq(heartbeatRuns.id, successorRunId), eq(heartbeatRuns.companyId, owner.companyId),
      notExists(tx.select({ runId: nativeRunnerCheckpoints.runId }).from(nativeRunnerCheckpoints).where(and(
        eq(nativeRunnerCheckpoints.companyId, owner.companyId), eq(nativeRunnerCheckpoints.runId, successorRunId)))),
      notExists(tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, owner.companyId), eq(heartbeatRunEvents.runId, successorRunId),
        isNull(heartbeatRunEvents.sourceEventId), inArray(heartbeatRunEvents.eventType, [...OWN_PROCESS_START_EVENT_TYPES])))),
      or(stopped, and(eq(heartbeatRuns.status, "running"), coordinator ? admitted : preparing)),
    ));
}

export async function assertNativeRunnerCheckpointOwner(tx: CheckpointTransaction, owner: NativeRunnerCheckpointOwner, newWork: boolean) {
  const locked = await lockNativeRunnerCheckpointOwner(tx, owner);
  await validateNativeRunnerCheckpointOwner(tx, owner, locked, newWork);
}

// Fork: a routine save changes neither the boot nor the generation, so it locks the coordinator
// FOR NO KEY UPDATE. That still waits for a takeover or renewal and keeps saves in order, but
// not for an owned event append of the same run, which only pins the row FOR KEY SHARE.
const checkpointSaveSql = (delivery: boolean) => `
  with locked_owner as (
    select lease_expires_at from native_run_finalizations
    where company_id = $1::uuid and issue_id = $2::uuid and run_id = $3::uuid and controller_boot_id = $4::text
      and controller_generation = $5::integer and lease_owner = $6::text${delivery ? " and pg_backend_pid()::text = $9::text" : ""}
    for no key update
  ), owner as (
    select 1 from locked_owner where lease_expires_at > clock_timestamp()
  ), written as (
    insert into "native_runner_checkpoints" (company_id, issue_id, run_id, part, material)
    select $1::uuid, $2::uuid, $7::uuid, part.value ->> 'part', part.value -> 'material'
    from owner cross join jsonb_array_elements($8::jsonb) as part(value)
    on conflict (run_id, part) do update set material = excluded.material, updated_at = now()
    returning 1
  )
  select (select count(*)::int from owner) as owned, (select count(*)::int from written) as written`;

const ROUTINE_CHECKPOINT_SAVE_SQL = checkpointSaveSql(false);
// Only delivery changes moved off the header path. Keep their scoped recovery
// hints in the same commit, and never notify for a rejected owner or an event save.
const DELIVERY_CHECKPOINT_SAVE_SQL = checkpointSaveSql(true) + `,
    pg_backend_pid()::text <> $9::text as backend_mismatch`;
const NOTIFY_DELIVERY_CHECKPOINT_SAVE_SQL = DELIVERY_CHECKPOINT_SAVE_SQL + `,
    (select count(*) from (
      select pg_notify($10::text, payload)
      from jsonb_array_elements_text($11::jsonb) as notification(payload)
      where exists (select from written)
    ) sent) as notified`;

export function nativeRunnerCheckpointWriter(db: Db, owner: NativeRunnerCheckpointOwner) {
  const persistenceDb = checkpointDb(db);
  let previousWork = new Set<string>();
  let leaseExpiredOrSettled = false;
  let deliveryNeedsTransaction = false;
  return async (checkpoint: DurablePrpCheckpoint): Promise<void> => {
    if (checkpoint.runId !== owner.runId) throw nativeRunnerCheckpointError("native_runner_checkpoint_binding_mismatch");
    const changed = await encryptParts(owner, checkpoint.changedRecords);
    const hasNewWork = checkpoint.workCommandIds.some(id => !previousWork.has(id));
    // A request fence wraps standalone queries in a transaction. Use the
    // normal XID-bearing writer there, not the autocommit delivery fence.
    if (!leaseExpiredOrSettled && (!checkpoint.deliveryChanged || (!deliveryNeedsTransaction && !hasDatabaseRequestFence()))
      && changed.length > 0 && !checkpoint.reset && checkpoint.removedRecords.length === 0
      && !checkpoint.changedRecords.has("header") && !checkpoint.predecessor && owner.runId === owner.authorityRunId) {
      const args = [owner.companyId, owner.issueId, owner.authorityRunId, owner.bootId, String(owner.generation),
        owner.leaseOwner, owner.runId, JSON.stringify(changed.map(part => ({ part: part.part, material: part.material })))];
      type Saved = { owned: number; written: number; backend_mismatch?: boolean }[];
      // Bind against the original physical backend. A prepared-statement
      // retry could move the write to another query with a different PID.
      const save = (payloads: string[], backendPid: { toString(): string }) => persistenceDb.$client.unsafe<Saved>(
        payloads.length ? NOTIFY_DELIVERY_CHECKPOINT_SAVE_SQL : DELIVERY_CHECKPOINT_SAVE_SQL,
        payloads.length ? [...args, backendPid, DATABASE_WORK_CHANNEL, JSON.stringify(payloads)] : [...args, backendPid],
        { prepare: false });
      const [saved] = await measureNativeCloseWait("warm_close.checkpoint.row_lock", {
        lock: "native_run_finalizations", operation: "routine_checkpoint_save",
      }, () => checkpoint.deliveryChanged
        ? withDatabaseWorkStatement(persistenceDb, liveRunRecoveryHints({ companyId: owner.companyId, runId: owner.runId }), save)
        : persistenceDb.$client.unsafe<Saved>(ROUTINE_CHECKPOINT_SAVE_SQL, args));
      if (saved?.owned === 1 && saved.written === changed.length) {
        previousWork = new Set(checkpoint.workCommandIds);
        return;
      }
      // A pooler can mask the backend PID without changing ownership.
      // Only delivery needs that identity. Recheck the lease under lock below.
      if (checkpoint.deliveryChanged && saved?.backend_mismatch) deliveryNeedsTransaction = true;
      else leaseExpiredOrSettled = true;
    }
    await persistenceDb.transaction(async tx => {
      if (owner.runId !== owner.authorityRunId) {
        await measureNativeCloseWait("warm_close.checkpoint.row_lock", {
          lock: "native_run_finalizations", operation: "source_recovery_coordinators",
        }, () => lockSourceRecoveryCoordinators(tx, owner.companyId, [owner.runId, owner.authorityRunId]));
        await assertNativeSourceCheckpointConsumer(tx, owner, checkpoint);
      }
      const locked = await lockNativeRunnerCheckpointOwner(tx, owner);
      const activeOwner = owner.leaseOwner !== null && locked.leaseOwner === owner.leaseOwner
        && locked.leaseExpiresAt !== null && locked.leaseExpiresAt > new Date(locked.now);
      if (!activeOwner) leaseExpiredOrSettled = true;
      let notifiedRecovery = false;
      const notifyRecoveryOnce = async () => {
        if (notifiedRecovery) return;
        notifiedRecovery = true;
        await notifyLiveRunRecovery(tx, { companyId: owner.companyId, runId: owner.runId });
      };
      const canUsePostLockFastSave = changed.length > 0 && !checkpoint.reset && checkpoint.removedRecords.length === 0
        && !checkpoint.predecessor && owner.runId === owner.authorityRunId;
      if (canUsePostLockFastSave && activeOwner) {
        await notifyRecoveryOnce();
        const payload = JSON.stringify(changed.map(part => ({ part: part.part, material: part.material })));
        const written = await tx.execute<{ written: number }>(sql`
          insert into "native_runner_checkpoints" (company_id, issue_id, run_id, part, material)
          select ${owner.companyId}::uuid, ${owner.issueId}::uuid, ${owner.runId}::uuid,
            part.value ->> 'part', part.value -> 'material'
          from jsonb_array_elements(${payload}::jsonb) as part(value)
          on conflict (run_id, part) do update
            set material = excluded.material, updated_at = now()
            where coalesce("native_runner_checkpoints".material->>'schema', '') not like 'paperclip.native-runner-checkpoint-retirement.%'
          returning 1 as written`);
        if (written.length === changed.length) return;
        const [header] = await tx.select({ material: nativeRunnerCheckpoints.material }).from(nativeRunnerCheckpoints).where(and(
          eq(nativeRunnerCheckpoints.companyId, owner.companyId), eq(nativeRunnerCheckpoints.runId, owner.runId),
          eq(nativeRunnerCheckpoints.part, "header"))).limit(1);
        if (header && readNativeCheckpointRetirement(header.material, owner)) throw nativeRunnerCheckpointError("native_runner_checkpoint_retired");
        throw nativeRunnerCheckpointError("native_runner_checkpoint_retired");
      }
      if (activeOwner && checkpoint.reset && changed.length > 0 && owner.runId === owner.authorityRunId) {
        await notifyRecoveryOnce();
        const payload = JSON.stringify(changed.map(part => ({ part: part.part, material: part.material })));
        const predecessorGuard = checkpoint.predecessor
          ? sql`and exists (
              select 1 from heartbeat_runs prior
              where prior.id = ${checkpoint.predecessor.runId}::uuid
                and prior.company_id = ${owner.companyId}::uuid
                and prior.native_issue_id = ${owner.issueId}::uuid
                and prior.native_session_id = ${checkpoint.predecessor.normalizedSessionId}::uuid
            )`
          : sql``;
        const written = await tx.execute<{ written: number }>(sql`
          insert into "native_runner_checkpoints" (company_id, issue_id, run_id, part, material)
          select ${owner.companyId}::uuid, ${owner.issueId}::uuid, ${owner.runId}::uuid,
            part.value ->> 'part', part.value -> 'material'
          from jsonb_array_elements(${payload}::jsonb) as part(value)
          where not exists (
            select 1 from "native_runner_checkpoints" existing
            where existing.company_id = ${owner.companyId}::uuid and existing.run_id = ${owner.runId}::uuid
          )
          ${predecessorGuard}
          returning 1 as written`);
        if (written.length === changed.length) return;
      }
      if (canUsePostLockFastSave && !activeOwner && !hasNewWork && locked.resultId !== null) {
        await notifyRecoveryOnce();
        const payload = JSON.stringify(changed.map(part => ({ part: part.part, material: part.material })));
        const [saved] = await tx.execute<{ admitted: number; written: number }>(sql`
          with admitted as (
            select 1
            where not exists (
              select 1 from environment_leases el
              where el.company_id = ${owner.companyId}::uuid and el.heartbeat_run_id = ${owner.runId}::uuid
                and el.metadata->'portableTaskSuccessor' is not null
            )
            and exists (
              select 1 from issues i
              where i.company_id = ${owner.companyId}::uuid and i.id = ${owner.issueId}::uuid
                and (
                  i.execution_run_id is null
                  or i.execution_run_id = ${owner.runId}::uuid
                  or exists (
                    select 1 from native_run_finalizations s
                    where s.run_id = i.execution_run_id and s.company_id = ${owner.companyId}::uuid
                      and s.issue_id = ${owner.issueId}::uuid and s.controller_boot_id = ${owner.bootId}::text
                      and s.lease_expires_at > clock_timestamp()
                  )
                )
            )
          ), written as (
            insert into "native_runner_checkpoints" (company_id, issue_id, run_id, part, material)
            select ${owner.companyId}::uuid, ${owner.issueId}::uuid, ${owner.runId}::uuid,
              part.value ->> 'part', part.value -> 'material'
            from admitted cross join jsonb_array_elements(${payload}::jsonb) as part(value)
            on conflict (run_id, part) do update
              set material = excluded.material, updated_at = now()
              where coalesce("native_runner_checkpoints".material->>'schema', '') not like 'paperclip.native-runner-checkpoint-retirement.%'
            returning 1
          )
          select (select count(*)::int from admitted) as admitted, (select count(*)::int from written) as written`);
        if (saved?.admitted === 1) {
          if (saved.written === changed.length) return;
          const [header] = await tx.select({ material: nativeRunnerCheckpoints.material }).from(nativeRunnerCheckpoints).where(and(
            eq(nativeRunnerCheckpoints.companyId, owner.companyId), eq(nativeRunnerCheckpoints.runId, owner.runId),
            eq(nativeRunnerCheckpoints.part, "header"))).limit(1);
          if (header && readNativeCheckpointRetirement(header.material, owner)) throw nativeRunnerCheckpointError("native_runner_checkpoint_retired");
          throw nativeRunnerCheckpointError("native_runner_checkpoint_retired");
        }
      }
      await validateNativeRunnerCheckpointOwner(tx, owner, locked, hasNewWork);
      if (checkpoint.reset || checkpoint.changedRecords.has("header") || checkpoint.removedRecords.includes("header")) {
        const [header] = await measureNativeCloseWait("warm_close.checkpoint.row_lock", {
          lock: "native_runner_checkpoints", operation: "checkpoint_header",
        }, () => tx.select({ material: nativeRunnerCheckpoints.material }).from(nativeRunnerCheckpoints).where(and(
          eq(nativeRunnerCheckpoints.companyId, owner.companyId), eq(nativeRunnerCheckpoints.runId, owner.runId),
          eq(nativeRunnerCheckpoints.part, "header"))).for("share").limit(1));
        if (header && readNativeCheckpointRetirement(header.material, owner)) throw nativeRunnerCheckpointError("native_runner_checkpoint_retired");
      }
      if (checkpoint.predecessor) {
        const [prior] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.id, checkpoint.predecessor.runId), eq(heartbeatRuns.companyId, owner.companyId),
          eq(heartbeatRuns.nativeIssueId, owner.issueId),
          eq(heartbeatRuns.nativeSessionId, checkpoint.predecessor.normalizedSessionId)));
        if (!prior) throw nativeRunnerCheckpointError("native_runner_checkpoint_binding_mismatch");
      }
      await notifyRecoveryOnce();
      if (checkpoint.reset) await tx.delete(nativeRunnerCheckpoints).where(and(
        eq(nativeRunnerCheckpoints.companyId, owner.companyId), eq(nativeRunnerCheckpoints.runId, owner.runId)));
      else if (checkpoint.removedRecords.length) await tx.delete(nativeRunnerCheckpoints).where(and(
        eq(nativeRunnerCheckpoints.companyId, owner.companyId), eq(nativeRunnerCheckpoints.runId, owner.runId),
        inArray(nativeRunnerCheckpoints.part, [...checkpoint.removedRecords])));
      if (changed.length) await tx.insert(nativeRunnerCheckpoints).values(changed)
        .onConflictDoUpdate({ target: [nativeRunnerCheckpoints.runId, nativeRunnerCheckpoints.part],
          set: { material: sql`excluded.material`, updatedAt: sql`now()` } });
    });
    previousWork = new Set(checkpoint.workCommandIds);
  };
}

const authorities = new WeakMap<DurablePrpControlPlane, Map<string, { fence: string; owner: NativeRunnerCheckpointOwner;
  write: ReturnType<typeof nativeRunnerCheckpointWriter> }>>();

/** The exact owner this authority's journal writer was registered under for a run. */
export function registeredNativeRunnerCheckpointOwner(authority: DurablePrpControlPlane, runId: string): NativeRunnerCheckpointOwner | null {
  return authorities.get(authority)?.get(runId)?.owner ?? null;
}

export function nativeRunnerCheckpointPersistence(db: Db, bootId: string, authorityRunId: string | (() => string),
  detach: (runIds: readonly string[], leaseOwner?: string) => Promise<unknown>) {
  return { db, bootId, authorityRunId, onFailure: async (runId: string, leaseOwner: string) => {
    try { await detach([runId], leaseOwner); }
    finally {
      // End only a live lease. Setting a lapsed one to the current time would
      // move its expiry past a restart claim's earlier time sample.
      await db.update(nativeRunFinalizations).set({ leaseExpiresAt: sql`clock_timestamp()` })
        .where(and(eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.controllerBootId, bootId), eq(nativeRunFinalizations.leaseOwner, leaseOwner),
          isNull(nativeRunFinalizations.resultId), gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`)));
    }
  } };
}

/** Attachment identity owns the stored records; current business authority owns
 * the write lease. They differ when a completed warm session is recovered. */
export function nativeRunnerCheckpointRegistration(input: Omit<Parameters<typeof registerNativeRunnerCheckpoint>[0], "authority">) {
  return (authority: DurablePrpControlPlane, identity?: { runId: string }) => registerNativeRunnerCheckpoint({
    ...input, authority, binding: { ...input.binding, runId: identity?.runId ?? input.binding.runId },
  });
}

export async function registerNativeRunnerCheckpoint(input: {
  db: Db; binding: Binding; bootId: string; authority: DurablePrpControlPlane;
  authorityRunId?: string | (() => string);
  onFailure?: (runId: string, leaseOwner: string) => Promise<void>;
}): Promise<void> {
  const authorityRunId = typeof input.authorityRunId === "function"
    ? input.authorityRunId() : input.authorityRunId ?? input.binding.runId;
  const [owner] = await input.db.select().from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, input.binding.companyId),
    eq(nativeRunFinalizations.issueId, input.binding.issueId),
    eq(nativeRunFinalizations.runId, authorityRunId),
    eq(nativeRunFinalizations.controllerBootId, input.bootId),
    gt(nativeRunFinalizations.leaseExpiresAt, sql`now()`)));
  if (!owner?.leaseOwner) throw nativeRunnerCheckpointError("native_runner_checkpoint_owner_lost");
  let writers = authorities.get(input.authority);
  if (!writers) {
    writers = new Map();
    const boundWriters = writers;
    input.authority.setCheckpointPersistence(async snapshot => {
      const writer = boundWriters.get(snapshot.runId);
      if (!writer) throw nativeRunnerCheckpointError("native_runner_checkpoint_owner_lost");
      await writer.write(snapshot);
    }, {
      // The control plane keeps an acknowledged tool answer as a digest in memory and rewrites the whole record from here.
      loadRecord: async (runId, part) => {
        const writer = boundWriters.get(runId);
        if (!writer) throw new Error("native_runner_checkpoint_owner_lost");
        return loadNativeRunnerCheckpointPart(input.db, { companyId: writer.owner.companyId, issueId: writer.owner.issueId, runId }, part);
      },
    });
    authorities.set(input.authority, writers);
  }
  const fence = JSON.stringify([authorityRunId, input.bootId, owner.controllerGeneration, owner.leaseOwner]);
  if (writers.get(input.binding.runId)?.fence !== fence) {
    const writerOwner = {
      ...input.binding, authorityRunId, bootId: input.bootId, generation: owner.controllerGeneration, leaseOwner: owner.leaseOwner,
    };
    const write = nativeRunnerCheckpointWriter(input.db, writerOwner);
    writers.set(input.binding.runId, { fence, owner: writerOwner, write: async checkpoint => {
      try { await write(checkpoint); }
      catch (error) {
        void input.onFailure?.(authorityRunId, owner.leaseOwner!).catch(() => undefined);
        throw error;
      }
    } });
  }
  await input.authority.flushCheckpoint();
}

/** One stored record of a run's checkpoint, decrypted; null when the run holds none under that part. */
export async function loadNativeRunnerCheckpointPart(db: Pick<Db, "select">, binding: Binding, part: string): Promise<string | null> {
  const [row] = await db.select({ material: nativeRunnerCheckpoints.material }).from(nativeRunnerCheckpoints).where(and(
    eq(nativeRunnerCheckpoints.companyId, binding.companyId), eq(nativeRunnerCheckpoints.issueId, binding.issueId),
    eq(nativeRunnerCheckpoints.runId, binding.runId), eq(nativeRunnerCheckpoints.part, part))).limit(1);
  if (!row) return null;
  return decryptNativeRunnerCheckpointPart(createLocalEncryptedCipher("read"), binding, part, row.material);
}

/** Exact-run bounded metadata read; never loads command/event payload records. */
export async function loadNativeRunnerCheckpointHeader(db: Pick<Db, "select">, binding: Binding): Promise<string | null> {
  const [row] = await db.select({ material: nativeRunnerCheckpoints.material }).from(nativeRunnerCheckpoints).where(and(
    eq(nativeRunnerCheckpoints.companyId, binding.companyId), eq(nativeRunnerCheckpoints.issueId, binding.issueId),
    eq(nativeRunnerCheckpoints.runId, binding.runId), eq(nativeRunnerCheckpoints.part, "header"))).limit(1);
  if (!row) return null;
  if (readNativeCheckpointRetirement(row.material, binding)) throw nativeRunnerCheckpointError("native_runner_checkpoint_retired");
  try { return await decryptNativeRunnerCheckpointPart(createLocalEncryptedCipher("read"), binding, "header", row.material); }
  catch { return null; }
}

export async function loadNativeRunnerCheckpoint(db: Pick<Db, "select">, binding: Binding): Promise<DurablePrpCheckpoint | null> {
  const rows = await db.select().from(nativeRunnerCheckpoints).where(and(
    eq(nativeRunnerCheckpoints.companyId, binding.companyId), eq(nativeRunnerCheckpoints.issueId, binding.issueId),
    eq(nativeRunnerCheckpoints.runId, binding.runId)));
  if (!rows.length) return null;
  const header = rows.find(row => row.part === "header");
  if (header && readNativeCheckpointRetirement(header.material, binding)) throw nativeRunnerCheckpointError("native_runner_checkpoint_retired");
  const cipher = createLocalEncryptedCipher("read");
  const parts = await decryptNativeRunnerCheckpointParts(cipher, binding, rows);
  const checkpoint = decodeDurablePrpCheckpoint(parts);
  if (checkpoint.runId !== binding.runId) throw nativeRunnerCheckpointError("native_runner_checkpoint_binding_mismatch");
  return checkpoint;
}

export async function loadNativeUnclaimedBootstrapCheckpoint(
  db: Pick<Db, "select">, binding: Binding, identity: DurableRecoveryIdentity,
) {
  try {
    if (binding.runId !== identity.runId) return null;
    const rows = await db.select().from(nativeRunnerCheckpoints).where(and(
      eq(nativeRunnerCheckpoints.companyId, binding.companyId), eq(nativeRunnerCheckpoints.issueId, binding.issueId),
      eq(nativeRunnerCheckpoints.runId, binding.runId))).limit(6);
    const expectedRows = 4 + (rows.some(row => row.part === "run-attach-template") ? 1 : 0);
    if (rows.length !== expectedRows || rows.reduce((bytes, row) => bytes + Buffer.byteLength(JSON.stringify(row.material)), 0)
      > 2 * NATIVE_CHECKPOINT_INSPECTION_TOTAL_MAX_BYTES) return null;
    const cipher = createLocalEncryptedCipher("read");
    const records = await decryptNativeRunnerCheckpointParts(cipher, binding, rows);
    return inspectUnclaimedBootstrapCheckpoint(records, identity);
  } catch { return null; }
}

export async function nativeRunnerNeverAuthenticated(
  db: Pick<Db, "select">, binding: Binding,
  identity: Pick<DurableRecoveryIdentity, "runId" | "normalizedSessionId" | "runnerInstanceId">,
  options: "prepare" | "attach" | { allowContinuationRotation?: boolean } = "prepare",
): Promise<boolean> {
  const opening = typeof options === "string" ? options : "prepare";
  const allowContinuationRotation = typeof options === "object" && options.allowContinuationRotation === true;
  try {
    if (binding.runId !== identity.runId) return false;
    const rows = await db.select().from(nativeRunnerCheckpoints).where(and(
      eq(nativeRunnerCheckpoints.companyId, binding.companyId), eq(nativeRunnerCheckpoints.issueId, binding.issueId),
      eq(nativeRunnerCheckpoints.runId, binding.runId))).limit(MAX_BOOTSTRAP_CHECKPOINT_COMMANDS + 4);
    const extraParts = rows.some(row => row.part === "run-attach-template") ? 1 : 0;
    const minRows = (allowContinuationRotation ? 2 : opening === "attach" ? 3 : 4) + extraParts;
    if (rows.length < minRows || rows.length > MAX_BOOTSTRAP_CHECKPOINT_COMMANDS + 2 + extraParts
      || rows.reduce((bytes, row) => bytes + Buffer.byteLength(JSON.stringify(row.material)), 0)
        > 2 * NATIVE_CHECKPOINT_INSPECTION_TOTAL_MAX_BYTES) return false;
    const cipher = createLocalEncryptedCipher("read");
    const records = await decryptNativeRunnerCheckpointParts(cipher, binding, rows);
    return inspectUnauthenticatedBootstrapCheckpoint(records, identity, opening)
      || (allowContinuationRotation && inspectUnauthenticatedContinuationCheckpoint(records, identity));
  } catch { return false; }
}

const BOOTSTRAP_CHECKPOINT_PARTS = new Set(["header", "cursor", "run-attach-template"]);
const MAX_BOOTSTRAP_CHECKPOINT_COMMANDS = 8;
/** Session-open events are few; a longer journal is never a bootstrap. */
const MAX_BOOTSTRAP_CHECKPOINT_EVENTS = 16;

export type NativeRemoteBootstrapProof = "bootstrap_incomplete" | "session_opened_without_turn";

/**
 * A remote runner's controller state lives only in this checkpoint, and every
 * command is written here before the controller sends it. Once the previous
 * controller's lease has expired, the checkpoint is therefore a complete record
 * of what reached the sandbox runner. Returns which proof holds:
 * `bootstrap_incomplete` when it holds only run.prepare and an unfinished
 * session.open with no committed or acknowledged event, or
 * `session_opened_without_turn` when session.open completed and every committed
 * event is a session-open event. Either way no provider turn can exist. The
 * sandbox runner journal is not on this host; the proof uses the controller
 * record alone, as for a local root whose runner never journaled.
 */
export async function nativeRunnerCheckpointRemoteBootstrapProof(
  db: Pick<Db, "select">, binding: Binding, expected: { runnerInstanceId: string; normalizedSessionId: string },
): Promise<NativeRemoteBootstrapProof | null> {
  const evidence = await nativeRunnerCheckpointRemoteBootstrapEvidence(db, binding, expected.normalizedSessionId);
  return evidence?.runnerInstanceId === expected.runnerInstanceId ? evidence.proof : null;
}

/**
 * The same proof, with the runner instance the checkpoint names. A caller that
 * must hold the proof across a new controller's registration reads it first.
 */
export async function nativeRunnerCheckpointRemoteBootstrapEvidence(
  db: Pick<Db, "select">, binding: Binding, normalizedSessionId: string,
): Promise<{ proof: NativeRemoteBootstrapProof; runnerInstanceId: string } | null> {
  const saved = await readBootstrapControllerState(db, binding, normalizedSessionId);
  if (!saved) return null;
  if (runnerdStateIsIncompleteBootstrap(saved.state)) return { proof: "bootstrap_incomplete", runnerInstanceId: saved.runnerInstanceId };
  return runnerdStateHasNoProviderTurn(saved.state)
    ? { proof: "session_opened_without_turn", runnerInstanceId: saved.runnerInstanceId } : null;
}

/** Fork: the journal of a run whose Runner opened the saved session and then got no order but to end. */
export async function nativeRunnerAttachedWithoutTurn(
  db: Pick<Db, "select">, binding: Binding, expected: { runnerInstanceId: string; normalizedSessionId: string },
): Promise<boolean> {
  const saved = await readBootstrapControllerState(db, binding, expected.normalizedSessionId);
  return saved !== null && saved.runnerInstanceId === expected.runnerInstanceId && runnerdStateAttachedWithoutTurn(saved.state);
}

export async function nativeRunnerCheckpointNeverOpened(
  db: Pick<Db, "select">, binding: Binding, expected: { runnerInstanceId: string; normalizedSessionId: string },
): Promise<boolean> {
  const saved = await readBootstrapControllerState(db, binding, expected.normalizedSessionId);
  const deliveries = saved?.state.commandDeliveryCounts;
  return saved !== null && (saved.state.commands as unknown[]).length === 2
    && typeof deliveries === "object" && deliveries !== null && Object.keys(deliveries).length === 0
    && await nativeRunnerNeverAuthenticated(db, binding, { runId: binding.runId, ...expected });
}

async function readBootstrapControllerState(
  db: Pick<Db, "select">, binding: Binding, normalizedSessionId: string,
): Promise<{ state: Record<string, unknown>; runnerInstanceId: string } | null> {
  try {
    const limit = BOOTSTRAP_CHECKPOINT_PARTS.size + MAX_BOOTSTRAP_CHECKPOINT_COMMANDS + MAX_BOOTSTRAP_CHECKPOINT_EVENTS;
    const parts = await db.select({ part: nativeRunnerCheckpoints.part }).from(nativeRunnerCheckpoints).where(and(
      eq(nativeRunnerCheckpoints.companyId, binding.companyId), eq(nativeRunnerCheckpoints.issueId, binding.issueId),
      eq(nativeRunnerCheckpoints.runId, binding.runId))).limit(limit + 1);
    const eventParts = parts.map(row => row.part).filter(part => /^event:\d+$/.test(part));
    const commandParts = parts.map(row => row.part).filter(part => /^command:\d+$/.test(part));
    if (!parts.length || parts.length > limit || eventParts.length > MAX_BOOTSTRAP_CHECKPOINT_EVENTS
      || commandParts.length > MAX_BOOTSTRAP_CHECKPOINT_COMMANDS
      || parts.some(row => !BOOTSTRAP_CHECKPOINT_PARTS.has(row.part) && !/^(?:event|command):\d+$/.test(row.part))) return null;
    const checkpoint = await loadNativeRunnerCheckpoint(db, binding);
    if (!checkpoint || checkpoint.predecessor !== null
      || checkpoint.recoveryEvidence.normalizedSessionId !== normalizedSessionId) return null;
    const runnerInstanceId = checkpoint.recoveryEvidence.runnerInstanceId;
    // The decoder above validated these canonical v2 records. Rebuild the
    // controller state in memory without writing files under recovery locks.
    const read = (part: string) => {
      const value = checkpoint.records.get(part);
      return value === undefined ? undefined : JSON.parse(value) as Record<string, unknown>;
    };
    const header = read("header");
    const cursor = read("cursor");
    const attachTemplate = read("run-attach-template");
    if (header?.schema !== "paperclip.runner.controller-checkpoint.v2" || !cursor
      || cursor.commandCount !== commandParts.length) return null;
    const state: Record<string, unknown> = {
      ...(header.state as Record<string, unknown>),
      ...(attachTemplate !== undefined ? { runAttachTemplate: attachTemplate } : {}),
      ackedSourceSeq: cursor.ackedSourceSeq,
      replayDeliveries: cursor.replayDeliveries,
      commands: commandParts.map(part => Number(part.slice("command:".length))).sort((a, b) => a - b)
        .map(seq => read(`command:${seq}`)),
      committedEvents: eventParts.map(part => Number(part.slice("event:".length))).sort((a, b) => a - b)
        .map(seq => read(`event:${seq}`)),
    };
    if ((state.identity as { runId?: unknown } | undefined)?.runId !== binding.runId) return null;
    return { state, runnerInstanceId };
  } catch {
    return null;
  }
}

export async function restoreNativeRunnerCheckpoint(db: Db, binding: Binding, root: string, normalizedSessionId?: string) {
  const checkpoint = await loadNativeRunnerCheckpoint(db, binding);
  if (!checkpoint) return null;
  if (normalizedSessionId !== undefined && checkpoint.recoveryEvidence.normalizedSessionId !== normalizedSessionId) {
    throw nativeRunnerCheckpointError("native_runner_checkpoint_binding_mismatch");
  }
  checkpoint.restoreSessionDirectory(root);
  return checkpoint;
}

export async function hasNativeRunnerCheckpoint(db: Pick<Db, "select">, binding: Binding): Promise<boolean> {
  const [row] = await db.select({ runId: nativeRunnerCheckpoints.runId }).from(nativeRunnerCheckpoints).where(and(
    eq(nativeRunnerCheckpoints.companyId, binding.companyId), eq(nativeRunnerCheckpoints.issueId, binding.issueId),
    eq(nativeRunnerCheckpoints.runId, binding.runId))).limit(1);
  return row !== undefined;
}

/** Recovery history dispositions of a restart claim that took a run over. */
const NATIVE_RESTART_CLAIM_DISPOSITIONS = ["reattach_existing_runner", "reattach_remote_runner",
  "resume_dead_runner", "bootstrap_incomplete"] as const;

export async function listExpiredNativeRunnerAuthorities(db: Db, now: Date, runIds: string[]): Promise<string[]> {
  if (!runIds.length) return [];
  // The caller supplies the finite expired active-run inventory. Return all of
  // it: a blocked owner's unchanged row must not starve later recoverable runs.
  const rows = await db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
    .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, nativeRunFinalizations.runId))
    .where(and(inArray(nativeRunFinalizations.runId, runIds),
      eq(heartbeatRuns.status, "running"), eq(nativeRunFinalizations.phase, "observed"),
      isNull(nativeRunFinalizations.resultId),
      or(isNull(nativeRunFinalizations.leaseExpiresAt), lte(nativeRunFinalizations.leaseExpiresAt, now)),
      or(exists(db.select({ runId: nativeRunnerCheckpoints.runId }).from(nativeRunnerCheckpoints).where(and(
        eq(nativeRunnerCheckpoints.runId, nativeRunFinalizations.runId),
        eq(nativeRunnerCheckpoints.issueId, nativeRunFinalizations.issueId),
        eq(nativeRunnerCheckpoints.companyId, nativeRunFinalizations.companyId)))),
        and(sql`${heartbeatRuns.runnerProfileJson}->'nativePreparationFencingVersion' = ${JSON.stringify(NATIVE_PREPARATION_FENCING_VERSION)}::jsonb`,
          isNull(heartbeatRuns.processPid), isNull(heartbeatRuns.processGroupId), isNull(heartbeatRuns.processStartedAt)),
        // A graceful shutdown handed this run to the next controller. That
        // handoff exists before any checkpoint (for example, a run stopped
        // just after its claim), and a follow-up may carry its predecessor's
        // Runner identity. Without it nothing but a later server boot would
        // look at the run again. The restart claim still proves the takeover.
        // It stays eligible through ownership waits (the departing server may
        // still be alive at the first look) until a claim follows the handoff.
        and(inArray(nativeRunFinalizations.recoveryState, ["awaiting_runner_reattach", "awaiting_evidence"]),
          sql`exists (select 1 from jsonb_array_elements(coalesce(${nativeRunFinalizations.recoveryHistory}, '[]'::jsonb))
            with ordinality as handoff(item, ordinal)
            where handoff.item ->> 'disposition' = 'restart_suspended'
              and not exists (select 1 from jsonb_array_elements(${nativeRunFinalizations.recoveryHistory})
                with ordinality as later(item, ordinal)
                where later.ordinal > handoff.ordinal and later.item ->> 'disposition' in (${sql.join(
                  NATIVE_RESTART_CLAIM_DISPOSITIONS.map(disposition => sql`${disposition}`), sql`, `)})))`))));
  return rows.map(row => row.runId);
}

/** Only a header that decrypted has a repeatable answer: a key or material failure may not recur. */
function inspectUpgradeHeaderMaterial(binding: Binding, material: Record<string, unknown>) {
  let contents: string;
  try { contents = decryptHeaderPartSync(createLocalEncryptedCipher("read"), binding, material); }
  catch { return { decrypted: false as const, identity: null }; }
  return { decrypted: true as const, identity: inspectDurablePrpCheckpointHeader(contents) };
}

/** Inspect only the bounded encrypted header. Protocol interpretation stays in Runner. */
export function inspectNativeRunnerUpgradeHeader(binding: Binding, material: Record<string, unknown>) {
  return inspectUpgradeHeaderMaterial(binding, material).identity;
}

/** The only header fields that rollout evidence compares, and that a memo keeps. */
export type NativeRunnerUpgradeHeaderIdentity = Pick<DurableRecoveryIdentity,
  "runId" | "runnerInstanceId" | "normalizedSessionId" | "environmentLeaseId">;
const upgradeHeaderIdentity = (identity: DurableRecoveryIdentity | null): NativeRunnerUpgradeHeaderIdentity | null => identity && {
  runId: identity.runId, runnerInstanceId: identity.runnerInstanceId,
  normalizedSessionId: identity.normalizedSessionId, environmentLeaseId: identity.environmentLeaseId };

/** One read of header evidence. `known` is a JSON object from binding to the row
 * revision this read answers without the material. Call `finish` after a completed read. */
export type NativeRunnerUpgradeHeaderRead = {
  readonly known: string;
  inspect(binding: Binding, revision: string, material: Record<string, unknown> | null): NativeRunnerUpgradeHeaderIdentity | null;
  finish(): void;
};

/** PostgreSQL writes a new row version, with a new xmin or ctid, for every change to
 * a row, so an unchanged revision means unchanged material. The write time and stored
 * size are included so that no single field carries that guarantee. */
export function nativeRunnerCheckpointRevisionSql(checkpoint: SQL) {
  return sql`${checkpoint}.xmin::text || ':' || ${checkpoint}.ctid::text
    || ':' || (extract(epoch from ${checkpoint}.updated_at) * 1000000)::bigint::text
    || ':' || pg_column_size(${checkpoint}.material)::text`;
}

/** `material` must already be null for a row the reader will not inspect. The statement
 * that reads a run sends its header's material only for a revision the read does not know. */
export function nativeRunnerUpgradeHeaderSql(read: Pick<NativeRunnerUpgradeHeaderRead, "known">,
  row: { companyId: SQL; issueId: SQL; runId: SQL; revision: SQL; material: SQL }) {
  return {
    join: sql`left join jsonb_each_text(${read.known}::jsonb) as known_header(binding, revision)
      on known_header.binding = ${row.companyId}::text || '/' || ${row.issueId}::text || '/' || ${row.runId}::text`,
    revision: sql`case when ${row.material} is not null then ${row.revision} end`,
    material: sql`case when ${row.revision} is distinct from known_header.revision then ${row.material} end`,
  };
}

/** A read that remembers nothing: every inspected header is sent and decrypted. */
export function directNativeRunnerUpgradeHeaderRead(): NativeRunnerUpgradeHeaderRead {
  return { known: "{}", finish() {},
    inspect: (binding, _revision, material) => material ? upgradeHeaderIdentity(inspectNativeRunnerUpgradeHeader(binding, material)) : null };
}

/** A digest of a value derived from the secrets key for this purpose alone. It opens nothing. */
function upgradeHeaderKeyIdentity(): string | null {
  try {
    return createHash("sha256").update(deriveLocalEncryptedInstanceSecret("native-runner-upgrade-header-memo",
      process.env, { allowCreate: false })).digest("hex");
  } catch { return null; }
}

/** Remembers the answer for a header that decrypted, so an unchanged header is not
 * sent or decrypted again. An answer is reused only for the same binding, row revision
 * and secrets key; a header that did not decrypt is read and tried on every read.
 * An entry holds four identifiers, entries are bounded in number and bytes, and a
 * read forgets every header it did not inspect, such as that of a run that ended. */
export function createNativeRunnerUpgradeHeaderMemo(limits: { maxEntries?: number; maxBytes?: number } = {}) {
  const maxEntries = limits.maxEntries ?? 1_200, maxBytes = limits.maxBytes ?? 1024 * 1024;
  type Answer = { revision: string; identity: NativeRunnerUpgradeHeaderIdentity | null };
  const entries = new Map<string, Answer & { keyIdentity: string; bytes: number }>();
  let bytes = 0;
  const forget = (key: string) => {
    const entry = entries.get(key);
    if (entry && entries.delete(key)) bytes -= entry.bytes;
  };
  return {
    get size() { return entries.size; },
    get bytes() { return bytes; },
    read(): NativeRunnerUpgradeHeaderRead {
      let keyIdentity = entries.size ? upgradeHeaderKeyIdentity() : undefined;
      const usable = new Map([...entries].filter(([, entry]) => entry.keyIdentity === keyIdentity));
      const reused = new Set<string>(), decrypted = new Map<string, Answer>();
      let keyChanged = false;
      // A direct read loads the key for each header, after the query. An answer from memory
      // is as conservative only if the key is loaded and unchanged when the answer is used.
      const sameKey = () => {
        const now = upgradeHeaderKeyIdentity();
        if (keyIdentity === undefined) keyIdentity = now;
        const same = now !== null && now === keyIdentity;
        if (!same) keyChanged = true;
        return same;
      };
      return {
        known: JSON.stringify(Object.fromEntries([...usable].map(([key, entry]) => [key, entry.revision]))),
        inspect(binding, revision, material) {
          const key = `${binding.companyId}/${binding.issueId}/${binding.runId}`;
          if (!material) {
            // The query withholds material only for a revision this read offered.
            const entry = usable.get(key);
            if (entry?.revision !== revision || !sameKey()) return null;
            reused.add(key);
            return entry.identity;
          }
          const before = sameKey();
          const result = inspectUpgradeHeaderMaterial(binding, material);
          const identity = upgradeHeaderIdentity(result.identity);
          if (result.decrypted && before && sameKey()) decrypted.set(key, { revision, identity });
          else decrypted.delete(key);
          return identity;
        },
        finish() {
          // A read that saw the key missing or changed keeps and remembers nothing.
          const current = keyChanged || !keyIdentity ? null : keyIdentity;
          for (const [key, entry] of entries) {
            if (!reused.has(key) || entry.keyIdentity !== current) forget(key);
          }
          for (const [key, answer] of current ? decrypted : []) {
            const size = 2 * (key.length + answer.revision.length + current!.length
              + Object.values(answer.identity ?? {}).reduce((sum, value) => sum + value.length, 0));
            forget(key);
            entries.set(key, { ...answer, keyIdentity: current!, bytes: size });
            bytes += size;
          }
          for (const key of entries.keys()) {
            if (entries.size <= maxEntries && bytes <= maxBytes) break;
            forget(key);
          }
        },
      };
    },
  };
}
