import { randomUUID } from "node:crypto";
import { notifyLiveRunRecovery } from "./live-run-recovery-notifications.js";
import { notifyAttentionRetentionWork } from "./retention-work-notifications.js";
import { readNativeEventEvidenceOutcome } from "./native-runtime/evidence-classifier.js";
import { notifyNativeStatusReassessment } from "./native-status-reassessment-notifications.js";
import { isNativeResponseEvidence, notifyNativeResponsePresentation } from "./native-response-presentation-notifications.js";
import { isSafeNativeChatProgressEventType } from "./safe-native-chat-progress.js";
import { chatNativeProgressCommitNotification, notifyChatNativeProgress, publishChatNativeProgressSettled } from "./chat-native-progress-notifications.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import { and, eq, getTableColumns, is, sql, type SQL } from "drizzle-orm";
import { PgDialect, PgTransaction } from "drizzle-orm/pg-core";
import type { Db } from "@paperclipai/db";
import { heartbeatRunEvents, heartbeatRuns, primeDatabaseWorkTransactionId } from "@paperclipai/db";
import { DATABASE_WORK_CHANNEL } from "@paperclipai/db/work-signals";
import { nativeSha256 } from "./native-runtime/canonical.js";
import { isUniqueViolation } from "../db-errors.js";
import { trackRunIntake } from "./run-intake-stall-watch.js";
import { retryTransientLockContention } from "./transient-lock-contention.js";
import { ownerBootHeldSql, runAttemptOwner } from "./run-attempt-owner.js";
import { runActivityTouch, runActivityTouchSql } from "./run-activity-clock.js";

export const RETRY_EXHAUSTION_MESSAGE_PREFIX = "Bounded retry exhausted";

export interface AppendHeartbeatRunEventInput {
  companyId: string;
  runId: string;
  agentId: string;
  eventType: string;
  stream?: string | null;
  level?: string | null;
  color?: string | null;
  message?: string | null;
  payload?: Record<string, unknown> | null;
  /** Reuse an existing exhaustion receipt, including receipts from older builds. */
  retryExhaustion?: {
    retryReason: string;
    scheduledRetryAttempt: number;
    maxAttempts: number;
  };
  nativeSource?: {
    sourceInstanceId: string;
    sourceEventId: string;
    sourceSeq: number;
    protocolSchemaVersion: number;
    canonicalPayload: Record<string, unknown>;
  };
  /**
   * The runtime admits a runner turn before dispatch. Its canonical PRP
   * `turn.accepted` event adopts that admission row, keeping its sequence and
   * admission time, instead of creating a later second admission.
   */
  adoptTurnDispatchAdmission?: true;
  /**
   * Run columns to change in the same UPDATE that reserves the sequence. A
   * second UPDATE of a run row this transaction already changed makes
   * PostgreSQL re-check every foreign key on heartbeat_runs (KEY SHARE on the
   * agent, issue, predecessor run, ...), so it can wait behind, or deadlock
   * with, an unrelated transaction that holds one of those rows FOR UPDATE.
   */
  runUpdate?: HeartbeatRunEventRunUpdate;
  /**
   * Checks that the writer may still write to the run. It runs before the
   * first statement and again before the commit, or after an append that
   * commits in its one statement. When it throws before the commit, the event
   * and its sequence roll back; after it, the append stays and the caller gets
   * the error instead of the receipt. A writer passes its check here instead of
   * wrapping the append in a transaction of its own.
   */
  assertWritable?: () => void;
  /**
   * Cross-process work, a remote run: the controller writing its events. A native source event then
   * commits only while the run's coordinator still names this boot and generation; a takeover
   * rewrites both. The append pins that identity FOR KEY SHARE, so a takeover either waits for
   * the append or commits first and refuses it. A refused append writes nothing and fails
   * with native_session_lease_lost.
   */
  owner?: RunEventOwner;
}

/** A null boot: the coordinator named no boot when the writer read it, and must still name none. */
export type RunEventOwner = { authorityRunId: string; bootId: string | null; generation: number };

// A renewal can change the deadline under KEY SHARE. Boot and generation are not key
// columns: every writer that changes either must first lock the coordinator FOR UPDATE.
function ownerHeldSql({ owner, companyId }: AppendHeartbeatRunEventInput): SQL {
  return owner ? sql` and exists (select 1 from native_run_finalizations owner_row
    where owner_row.run_id = ${owner.authorityRunId}::uuid and owner_row.company_id = ${companyId}::uuid
      and ${ownerBootHeldSql(owner.bootId)}
      and owner_row.controller_generation = ${owner.generation}::integer for key share)` : sql.empty();
}

/** An owned append the run's coordinator refused: another controller holds the run. */
export class RunEventOwnerLostError extends Error {
  constructor() { super("native_session_lease_lost"); }
}

/** A guarded append matched no row. With the run's binding intact, the coordinator no longer names this writer. */
async function ownerLost(tx: Db, input: AppendHeartbeatRunEventInput): Promise<never> {
  const [run] = await tx.execute(sql`select 1 from heartbeat_runs
    where id = ${input.runId} and company_id = ${input.companyId} and agent_id = ${input.agentId}`);
  throw run ? new RunEventOwnerLostError() : new Error("heartbeat_run_event_binding_mismatch");
}

type NativeSourceEventInput = AppendHeartbeatRunEventInput & Required<Pick<AppendHeartbeatRunEventInput, "nativeSource">>;
type RunEventWakes = { recovery: boolean; reassessment: boolean; progress: boolean; response: boolean; retention: boolean };

export type HeartbeatRunEventRunUpdate = Partial<Pick<typeof heartbeatRuns.$inferInsert,
  "legacyProcessSettlement" | "processPid" | "processGroupId" | "processHostHash" | "processStartedAt" | "contextSnapshot">>;

export interface AppendHeartbeatRunEventResult {
  row: typeof heartbeatRunEvents.$inferSelect;
  disposition: "committed" | "duplicate";
  highestContiguousSourceSeq: number;
}

export const NATIVE_TURN_DISPATCH_ADMISSION_KEY = "paperclipTurnDispatchAdmission";

/** Persist a turn's admission before its prompt is released to the provider. */
export async function insertNativeTurnDispatchAdmission(
  db: Db,
  input: { companyId: string; runId: string; agentId: string; turnId: string },
): Promise<{ admissionId: string; rowId: number; createdAt: Date }> {
  const admissionId = randomUUID();
  const admittedAt = new Date();
  const persisted = await appendHeartbeatRunEvent(db, {
    companyId: input.companyId,
    runId: input.runId,
    agentId: input.agentId,
    eventType: "turn.accepted",
    stream: "system",
    level: "info",
    payload: {
      [NATIVE_TURN_DISPATCH_ADMISSION_KEY]: {
        version: 1,
        admissionId,
        runId: input.runId,
        turnId: input.turnId,
        admittedAt: admittedAt.toISOString(),
      },
    },
  });
  return { admissionId, rowId: Number(persisted.row.id), createdAt: persisted.row.createdAt };
}

/** Remove an admission marker that never reached provider acceptance. */
export async function abandonNativeTurnDispatchAdmission(
  db: Db,
  input: { companyId: string; runId: string; agentId: string; admissionId: string },
): Promise<void> {
  await db.delete(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, input.companyId),
    eq(heartbeatRunEvents.runId, input.runId),
    eq(heartbeatRunEvents.agentId, input.agentId),
    eq(heartbeatRunEvents.eventType, "turn.accepted"),
    sql`${heartbeatRunEvents.sourceEventId} is null`,
    sql`${heartbeatRunEvents.payload} -> ${NATIVE_TURN_DISPATCH_ADMISSION_KEY} ->> 'admissionId' = ${input.admissionId}`,
  ));
}

export class HeartbeatRunEventConflictError extends Error {
  readonly code = "native_event_replay_conflict" as const;
  constructor() {
    super("native_event_replay_conflict");
    this.name = "HeartbeatRunEventConflictError";
  }
}

/**
 * Atomically reserve the next event sequence on the run row. Both native PRP
 * ingestion and legacy/direct-adapter writers use this allocator so the
 * database uniqueness invariant cannot turn a concurrent log/cancel/recovery
 * race into a failed run.
 */
export async function allocateHeartbeatRunEventSeq(
  db: Db,
  runId: string,
  runUpdate: HeartbeatRunEventRunUpdate = {},
): Promise<number> {
  return trackRunIntake(runId, "write", "event_sequence", () => reserveRunEventSeq(db, runId, runUpdate));
}

async function reserveRunEventSeq(
  db: Db,
  runId: string,
  runUpdate: HeartbeatRunEventRunUpdate,
): Promise<number> {
  const [updated] = await db
    .update(heartbeatRuns)
    .set({
      ...runUpdate,
      nextEventSeq: sql`${heartbeatRuns.nextEventSeq} + 1`,
      updatedAt: new Date(),
    })
    .where(eq(heartbeatRuns.id, runId))
    .returning({ nextEventSeq: heartbeatRuns.nextEventSeq });
  if (!updated) throw new Error("heartbeat_run_event_binding_mismatch");
  return Number(updated.nextEventSeq) - 1;
}

function runEventWakes(input: AppendHeartbeatRunEventInput): RunEventWakes {
  return {
    // Terminal proof may arrive after controller retirement and a quiet Stop
    // check. Register the scoped wake before writing it, in the same transaction.
    recovery: ["native.process_start_requested", "native.process_identity_recorded", "native.local_process_stopped"].includes(input.eventType)
      || Boolean(input.nativeSource && ["turn.completed", "turn.failed", "turn.cancelled", "turn.interrupted"].includes(input.eventType)),
    reassessment: readNativeEventEvidenceOutcome(input.payload?.prpEvent) !== null,
    progress: isSafeNativeChatProgressEventType(input.eventType),
    response: isNativeResponseEvidence(input.eventType, input.payload?.prpEvent),
    retention: input.eventType === "lifecycle" && Boolean(input.message?.startsWith(RETRY_EXHAUSTION_MESSAGE_PREFIX)),
  };
}

/** A write made inside an attempt that claimed the run carries that attempt's owner. */
function withAttemptOwner(input: AppendHeartbeatRunEventInput): AppendHeartbeatRunEventInput {
  const owner = input.owner ? undefined : runAttemptOwner(input.runId);
  return owner ? { ...input, owner } : input;
}

export async function appendHeartbeatRunEvent(
  db: Db,
  input: AppendHeartbeatRunEventInput,
): Promise<AppendHeartbeatRunEventResult> {
  input = withAttemptOwner(input);
  return trackRunIntake(input.runId, "write", input.eventType,
    () => retryRunEventAppend(db, () => appendRunEvent(db, input)));
}

function isRetryableRunEventError(error: unknown): boolean {
  const seen = new Set<object>();
  while (typeof error === "object" && error !== null && !seen.has(error)) {
    seen.add(error);
    const failure = error as { code?: unknown; cause?: unknown };
    if (failure.code === "40P01" || failure.code === "40001") return true;
    error = failure.cause;
  }
  return false;
}

async function retryRunEventAppend<T>(db: Db, append: () => Promise<T>): Promise<T> {
  // A deadlock/serialization failure aborts the whole transaction. Re-enter
  // append only after its own transaction rolled back (or autocommit failed).
  // A caller-owned transaction must instead retry at its outer boundary.
  if (is(db, PgTransaction)) return append();
  return retryTransientLockContention(append, 4, {
    shouldRetry: isRetryableRunEventError,
    backoffMs: () => 20 + Math.floor(Math.random() * 61),
  });
}

async function appendRunEvent(
  db: Db,
  input: AppendHeartbeatRunEventInput,
): Promise<AppendHeartbeatRunEventResult> {
  // Deduplicated receipts return without allocating, so they cannot carry run changes.
  if (input.runUpdate && (input.nativeSource || input.retryExhaustion)) throw new Error("heartbeat_run_event_run_update_unsupported");
  const wakes = runEventWakes(input);
  if (!input.runUpdate && !input.nativeSource && !input.retryExhaustion && !input.assertWritable && !Object.values(wakes).some(Boolean)) {
    const [appended] = await db.execute<Record<string, unknown>>(sql`
      with allocated_run_event as (
        update heartbeat_runs
        set next_event_seq = next_event_seq + 1,
            updated_at = ${runActivityTouch(new Date())}
        where id = ${input.runId} and company_id = ${input.companyId} and agent_id = ${input.agentId}${ownerHeldSql(input)}
        returning company_id, id as run_id, agent_id, next_event_seq - 1 as seq
      )
      insert into heartbeat_run_events
        (company_id, run_id, agent_id, seq, event_type, stream, level, color, message, payload)
      select company_id, run_id, agent_id, seq,
        ${input.eventType}, ${input.stream ?? null}, ${input.level ?? null},
        ${input.color ?? null}, ${input.message ?? null},
        ${sql.param(input.payload ?? null, heartbeatRunEvents.payload)}
      from allocated_run_event
      returning *
    `);
    if (!appended && input.owner) await ownerLost(db, input);
    if (!appended) throw new Error("heartbeat_run_event_binding_mismatch");
    return { row: decodeRunEventRow(appended), disposition: "committed", highestContiguousSourceSeq: 0 };
  }
  const progressOnly = wakes.progress && !wakes.recovery && !wakes.reassessment && !wakes.response && !wakes.retention;
  if (input.nativeSource && !input.runUpdate && !input.retryExhaustion && !input.adoptTurnDispatchAdmission
    && (progressOnly || !Object.values(wakes).some(Boolean)) && !is(db, PgTransaction)) {
    input.assertWritable?.();
    const receipts = await appendNewNativeSourceEvents(db, [input as NativeSourceEventInput], progressOnly);
    if (receipts) {
      input.assertWritable?.();
      return receipts[0]!;
    }
  }
  return db.transaction(async (tx) => {
    input.assertWritable?.();
    const receipt = input.nativeSource
      ? await appendNativeSourceEvent(tx as unknown as Db, input as NativeSourceEventInput, wakes)
      : await appendLockedEvent(tx as unknown as Db, input, wakes);
    input.assertWritable?.();
    return receipt;
  });
}

/**
 * Appends ordinary non-waking events of one run in one statement, preserving
 * each event's existing payload and sequence. Special writers keep the single
 * append path. Also appends native source events of one run and one source in the
 * given order, and returns one receipt per event. A stream that continues its
 * source's stored cursor with new events takes one statement for the whole
 * batch. Any other batch (a replay, a gap, an event that registers a wake, a
 * run without a cursor, or a run another writer changed meanwhile) appends its
 * events one by one in one transaction, with the checks of a single append.
 */
export async function appendHeartbeatRunEventBatch(
  db: Db,
  inputs: readonly AppendHeartbeatRunEventInput[],
  assertWritable?: () => void,
): Promise<AppendHeartbeatRunEventResult[]> {
  inputs = inputs.map(withAttemptOwner);
  const first = inputs[0];
  if (!first) return [];
  return trackRunIntake(first.runId, "write", `${first.eventType} x${inputs.length}`,
    () => retryRunEventAppend(db, () => appendRunEventBatch(db, inputs, assertWritable)));
}

async function appendRunEventBatch(
  db: Db,
  inputs: readonly AppendHeartbeatRunEventInput[],
  assertWritable?: () => void,
): Promise<AppendHeartbeatRunEventResult[]> {
  const first = inputs[0]!;
  const source = first.nativeSource;
  if (!source) {
    if (inputs.some(input => input.nativeSource || input.runUpdate || input.retryExhaustion || input.assertWritable
      || input.companyId !== first.companyId || input.runId !== first.runId || input.agentId !== first.agentId
      || input.owner !== first.owner
      || Object.values(runEventWakes(input)).some(Boolean))) throw new Error("heartbeat_run_event_batch_unsupported");
    assertWritable?.();
    const rows = JSON.stringify(inputs.map(input => ({
      eventType: input.eventType, stream: input.stream ?? null, level: input.level ?? null, color: input.color ?? null,
      message: input.message ?? null, payload: input.payload ? heartbeatRunEvents.payload.mapToDriverValue(input.payload) : null,
    })));
    const inserted = await db.execute<Record<string, unknown>>(sql`
      with allocated_run_events as (
        update heartbeat_runs
        set next_event_seq = next_event_seq + ${inputs.length}::integer,
            updated_at = ${runActivityTouch(new Date())}
        where id = ${first.runId} and company_id = ${first.companyId} and agent_id = ${first.agentId}${ownerHeldSql(first)}
        returning company_id, id as run_id, agent_id, next_event_seq - ${inputs.length}::integer as first_seq
      )
      insert into heartbeat_run_events
        (company_id, run_id, agent_id, seq, event_type, stream, level, color, message, payload)
      select allocated.company_id, allocated.run_id, allocated.agent_id, allocated.first_seq + event.ordinal - 1,
        event.value ->> 'eventType', event.value ->> 'stream', event.value ->> 'level', event.value ->> 'color',
        event.value ->> 'message', (event.value ->> 'payload')::jsonb
      from allocated_run_events allocated cross join jsonb_array_elements(${rows}::jsonb) with ordinality as event(value, ordinal)
      order by event.ordinal
      returning *
    `);
    if (inserted.length === 0 && first.owner) await ownerLost(db, first);
    if (inserted.length !== inputs.length) throw new Error("heartbeat_run_event_binding_mismatch");
    assertWritable?.();
    return inserted.map(decodeRunEventRow).sort((a, b) => a.seq - b.seq)
      .map(row => ({ row, disposition: "committed" as const, highestContiguousSourceSeq: 0 }));
  }
  if (inputs.some(input => !input.nativeSource || input.runUpdate || input.retryExhaustion
    || input.companyId !== first.companyId || input.runId !== first.runId || input.agentId !== first.agentId
    || input.nativeSource.sourceInstanceId !== source.sourceInstanceId
    || input.owner !== first.owner)) {
    throw new Error("heartbeat_run_event_batch_unsupported");
  }
  if (inputs.length === 1) return [await appendRunEvent(db, assertWritable ? { ...first, assertWritable } : first)];
  const wakes = inputs.map(runEventWakes);
  if (!wakes.some(wake => Object.values(wake).some(Boolean)) && !is(db, PgTransaction)) {
    assertWritable?.();
    const receipts = await appendNewNativeSourceEvents(db, inputs as NativeSourceEventInput[]);
    if (receipts) return finish(receipts);
  }
  return db.transaction(async (transaction) => {
    const tx = transaction as unknown as Db;
    assertWritable?.();
    const appendOneByOne = async () => {
      const receipts: AppendHeartbeatRunEventResult[] = [];
      for (const [index, input] of inputs.entries()) {
        receipts.push(await appendNativeSourceEvent(tx, input as NativeSourceEventInput, wakes[index]!));
      }
      return receipts;
    };
    if (wakes.some(wake => Object.values(wake).some(Boolean))) return finish(await appendOneByOne());
    const [run] = await tx.execute<{ company_id: string; agent_id: string; source_cursor: string | number | null }>(
      sql`select "company_id", "agent_id", ("native_source_cursors" ->> ${source.sourceInstanceId})::bigint as "source_cursor"
        from "heartbeat_runs" where "id" = ${first.runId}${ownerHeldSql(first)} for no key update`);
    if (!run && first.owner) await ownerLost(tx, first);
    if (!run || run.company_id !== first.companyId || run.agent_id !== first.agentId) {
      throw new Error("heartbeat_run_event_binding_mismatch");
    }
    const cursor = run.source_cursor === null || run.source_cursor === undefined ? null : Number(run.source_cursor);
    const continuesCursor = cursor !== null && inputs.every((input, index) => input.nativeSource!.sourceSeq === cursor + index + 1);
    if (!continuesCursor) return finish(await appendOneByOne());
    const eventIds = JSON.stringify(inputs.map(input => input.nativeSource!.sourceEventId));
    const [replayed] = await tx.execute<{ replayed: boolean }>(sql`select exists (
      select 1 from heartbeat_run_events where run_id = ${first.runId} and (
        source_event_id = any(array(select jsonb_array_elements_text(${eventIds}::jsonb)))
        or (source_instance_id = ${source.sourceInstanceId} and source_seq > ${cursor}::bigint))) as replayed`);
    if (replayed?.replayed) return finish(await appendOneByOne());
    const rows = JSON.stringify(inputs.map(input => ({
      eventType: input.eventType, stream: input.stream ?? null, level: input.level ?? null, color: input.color ?? null,
      message: input.message ?? null,
      payload: input.payload ? heartbeatRunEvents.payload.mapToDriverValue(input.payload) : null,
      sourceEventId: input.nativeSource!.sourceEventId, sourceSeq: input.nativeSource!.sourceSeq,
      sourcePayloadSha256: nativeSha256(input.nativeSource!.canonicalPayload),
      protocolSchemaVersion: input.nativeSource!.protocolSchemaVersion,
    })));
    const lastSeq = cursor + inputs.length;
    const inserted = await tx.execute<Record<string, unknown>>(sql`
      with allocated as (
        update heartbeat_runs
        set next_event_seq = next_event_seq + ${inputs.length}::integer,
            updated_at = ${runActivityTouch(new Date())},
            native_source_cursors = jsonb_set(coalesce(native_source_cursors, '{}'::jsonb),
              array[${source.sourceInstanceId}::text], to_jsonb(${lastSeq}::bigint))
        where id = ${first.runId}
        returning next_event_seq - ${inputs.length}::integer as first_seq
      )
      insert into heartbeat_run_events
        (company_id, run_id, agent_id, seq, event_type, stream, level, color, message, payload,
          source_instance_id, source_event_id, source_seq, source_payload_sha256, protocol_schema_version)
      select ${first.companyId}::uuid, ${first.runId}::uuid, ${first.agentId}::uuid, allocated.first_seq + event.ordinal - 1,
        event.value ->> 'eventType', event.value ->> 'stream', event.value ->> 'level', event.value ->> 'color',
        event.value ->> 'message', (event.value ->> 'payload')::jsonb,
        ${source.sourceInstanceId}::text, event.value ->> 'sourceEventId', (event.value ->> 'sourceSeq')::bigint,
        event.value ->> 'sourcePayloadSha256', (event.value ->> 'protocolSchemaVersion')::integer
      from allocated cross join jsonb_array_elements(${rows}::jsonb) with ordinality as event(value, ordinal)
      order by event.ordinal
      returning *
    `);
    if (inserted.length !== inputs.length) throw new Error("heartbeat_run_event_not_persisted");
    const bySourceSeq = new Map(inserted.map(raw => [Number(raw.source_seq), decodeRunEventRow(raw)]));
    return finish(inputs.map(input => ({
      row: bySourceSeq.get(input.nativeSource!.sourceSeq)!,
      disposition: "committed" as const,
      highestContiguousSourceSeq: input.nativeSource!.sourceSeq,
    })));
  });

  function finish(receipts: AppendHeartbeatRunEventResult[]) {
    assertWritable?.();
    return receipts;
  }
}

const APPEND_NEW_NATIVE_SOURCE_EVENTS_SQL = `
  with snapshot_run as (
    select next_event_seq from heartbeat_runs where id = $1::uuid
  ), allocated as (
    update heartbeat_runs
    set next_event_seq = next_event_seq + $6::integer,
        updated_at = ${runActivityTouchSql("$7::timestamptz")},
        native_source_cursors = jsonb_set(coalesce(native_source_cursors, '{}'::jsonb),
          array[$4::text], to_jsonb($5::bigint + $6::integer - 1))
    where id = $1::uuid and company_id = $2::uuid and agent_id = $3::uuid
      and coalesce((native_source_cursors ->> $4::text)::bigint, 0) = $5::bigint - 1
      and next_event_seq = (select next_event_seq from snapshot_run)
      and not exists (select 1 from heartbeat_run_events where run_id = $1::uuid and (
        source_event_id = any(array(select jsonb_array_elements_text($8::jsonb)))
        or (source_instance_id = $4::text and source_seq >= $5::bigint)))
    returning next_event_seq - $6::integer as first_seq
  )
  insert into heartbeat_run_events
    (company_id, run_id, agent_id, seq, event_type, stream, level, color, message, payload,
      source_instance_id, source_event_id, source_seq, source_payload_sha256, protocol_schema_version)
  select $2::uuid, $1::uuid, $3::uuid, allocated.first_seq + event.ordinal - 1,
    event.value ->> 'eventType', event.value ->> 'stream', event.value ->> 'level', event.value ->> 'color',
    event.value ->> 'message', (event.value ->> 'payload')::jsonb,
    $4::text, event.value ->> 'sourceEventId', $5::bigint - 1 + event.ordinal,
    event.value ->> 'sourcePayloadSha256', (event.value ->> 'protocolSchemaVersion')::integer
  from allocated cross join jsonb_array_elements($9::jsonb) with ordinality as event(value, ordinal)
  order by event.ordinal
  returning *`;

const BOUND_RUN_ISSUE_ID_SQL = (() => {
  const rendered = new PgDialect().sqlToQuery(boundRunIssueIdSql());
  if (rendered.params.length > 0) throw new Error("bound_run_issue_id_sql_has_parameters");
  return rendered.sql;
})();

const APPEND_NEW_NATIVE_SOURCE_EVENTS_WITH_PROGRESS_SQL = `
  with snapshot_run as (
    select next_event_seq from heartbeat_runs where id = $1::uuid
  ), allocated as (
    update heartbeat_runs
    set next_event_seq = next_event_seq + $6::integer,
        updated_at = ${runActivityTouchSql("$7::timestamptz")},
        native_source_cursors = jsonb_set(coalesce(native_source_cursors, '{}'::jsonb),
          array[$4::text], to_jsonb($5::bigint + $6::integer - 1))
    where id = $1::uuid and company_id = $2::uuid and agent_id = $3::uuid
      and coalesce((native_source_cursors ->> $4::text)::bigint, 0) = $5::bigint - 1
      and next_event_seq = (select next_event_seq from snapshot_run)
      and not exists (select 1 from heartbeat_run_events where run_id = $1::uuid and (
        source_event_id = any(array(select jsonb_array_elements_text($8::jsonb)))
        or (source_instance_id = $4::text and source_seq >= $5::bigint)))
    returning next_event_seq - $6::integer as first_seq, runtime_mode as wake_runtime_mode,
      ${BOUND_RUN_ISSUE_ID_SQL} as wake_issue_id
  ), inserted as (
    insert into heartbeat_run_events
      (company_id, run_id, agent_id, seq, event_type, stream, level, color, message, payload,
        source_instance_id, source_event_id, source_seq, source_payload_sha256, protocol_schema_version)
    select $2::uuid, $1::uuid, $3::uuid, allocated.first_seq + event.ordinal - 1,
      event.value ->> 'eventType', event.value ->> 'stream', event.value ->> 'level', event.value ->> 'color',
      event.value ->> 'message', (event.value ->> 'payload')::jsonb,
      $4::text, event.value ->> 'sourceEventId', $5::bigint - 1 + event.ordinal,
      event.value ->> 'sourcePayloadSha256', (event.value ->> 'protocolSchemaVersion')::integer
    from allocated cross join jsonb_array_elements($9::jsonb) with ordinality as event(value, ordinal)
    order by event.ordinal
    returning *
  ), notified as (
    select pg_notify($11::text, $10::text) from allocated
    where $10::text is not null and allocated.wake_runtime_mode = 'native' and allocated.wake_issue_id is not null
  )
  select inserted.*, allocated.wake_runtime_mode, allocated.wake_issue_id, (select count(*) from notified) as wake_notified
  from inserted cross join allocated`;

/** The same statement, whose allocation also requires `owner` (see AppendHeartbeatRunEventInput.owner). */
function withOwnerHeld(statement: string, firstParameter: number): string {
  const anchor = "\n    returning next_event_seq - $6::integer as first_seq";
  if (statement.split(anchor).length !== 2) throw new Error("run_event_owner_anchor_missing");
  const [run, boot, generation] = [0, 1, 2].map(index => `$${firstParameter + index}`);
  return statement.replace(anchor, `
      and exists (select 1 from native_run_finalizations owner_row where owner_row.run_id = ${run}::uuid
        and owner_row.company_id = $2::uuid and owner_row.controller_boot_id = ${boot}::text
        and owner_row.controller_generation = ${generation}::integer for key share)${anchor}`);
}
const APPEND_NEW_NATIVE_SOURCE_EVENTS_OWNED_SQL = withOwnerHeld(APPEND_NEW_NATIVE_SOURCE_EVENTS_SQL, 10);
const APPEND_NEW_NATIVE_SOURCE_EVENTS_WITH_PROGRESS_OWNED_SQL = withOwnerHeld(APPEND_NEW_NATIVE_SOURCE_EVENTS_WITH_PROGRESS_SQL, 12);

async function appendNewNativeSourceEvents(
  db: Db,
  inputs: readonly NativeSourceEventInput[],
  progressWake = false,
): Promise<AppendHeartbeatRunEventResult[] | null> {
  const first = inputs[0]!;
  const source = first.nativeSource;
  const firstSeq = source.sourceSeq;
  if (typeof db.$client?.unsafe !== "function" || firstSeq < 1
    || inputs.some((input, index) => input.nativeSource.sourceSeq !== firstSeq + index)) return null;
  const eventIds = JSON.stringify(inputs.map(input => input.nativeSource.sourceEventId));
  const rows = JSON.stringify(inputs.map(input => ({
    eventType: input.eventType, stream: input.stream ?? null, level: input.level ?? null, color: input.color ?? null,
    message: input.message ?? null,
    payload: input.payload ? heartbeatRunEvents.payload.mapToDriverValue(input.payload) : null,
    sourceEventId: input.nativeSource.sourceEventId,
    sourcePayloadSha256: nativeSha256(input.nativeSource.canonicalPayload),
    protocolSchemaVersion: input.nativeSource.protocolSchemaVersion,
  })));
  const parameters = [first.runId, first.companyId, first.agentId, source.sourceInstanceId, String(firstSeq), String(inputs.length),
    new Date().toISOString(), eventIds, rows];
  // An owned statement that matches no row returns null; the transaction path then finds out why.
  const owner = first.owner ? [first.owner.authorityRunId, first.owner.bootId, String(first.owner.generation)] : [];
  let inserted: Record<string, unknown>[];
  try {
    inserted = progressWake
      ? await db.$client.unsafe<Record<string, unknown>[]>(first.owner ? APPEND_NEW_NATIVE_SOURCE_EVENTS_WITH_PROGRESS_OWNED_SQL
        : APPEND_NEW_NATIVE_SOURCE_EVENTS_WITH_PROGRESS_SQL, [...parameters, chatNativeProgressCommitNotification(db), DATABASE_WORK_CHANNEL,
        ...owner])
      : await db.$client.unsafe<Record<string, unknown>[]>(first.owner ? APPEND_NEW_NATIVE_SOURCE_EVENTS_OWNED_SQL
        : APPEND_NEW_NATIVE_SOURCE_EVENTS_SQL, [...parameters, ...owner]);
  } catch (error) {
    if (isUniqueViolation(error)) return null;
    throw error;
  }
  if (inserted.length === 0) return null;
  if (inserted.length !== inputs.length) throw new Error("heartbeat_run_event_not_persisted");
  const woken = inserted[0]!;
  if (progressWake && woken.wake_runtime_mode === "native" && typeof woken.wake_issue_id === "string") {
    publishChatNativeProgressSettled(db, { companyId: first.companyId, issueId: woken.wake_issue_id });
  }
  const bySourceSeq = new Map(inserted.map(raw => [Number(raw.source_seq), decodeRunEventRow(raw)]));
  return inputs.map(input => ({
    row: bySourceSeq.get(input.nativeSource.sourceSeq)!,
    disposition: "committed" as const,
    highestContiguousSourceSeq: input.nativeSource.sourceSeq,
  }));
}

const runEventColumns = Object.entries(getTableColumns(heartbeatRunEvents));

/**
 * Decodes a `returning *` row the way a Drizzle select of the table does. The
 * statements of an event stream are fixed SQL text: building the same
 * statement through the query builder for every event costs more CPU and
 * garbage than running it.
 */
function decodeRunEventRow(raw: Record<string, unknown>): typeof heartbeatRunEvents.$inferSelect {
  const row: Record<string, unknown> = {};
  for (const [key, column] of runEventColumns) {
    const value = raw[column.name];
    row[key] = value === null || value === undefined ? null : column.mapFromDriverValue(value);
  }
  return row as typeof heartbeatRunEvents.$inferSelect;
}

/**
 * A native source event: one lock read, then one statement that finds a
 * replayed event or reserves the sequence and inserts, and reads how much of
 * the source is retained. A statement that waits for the run lock keeps the
 * snapshot it took before waiting, so it would not see an event the lock
 * holder had just committed.
 */
async function appendNativeSourceEvent(
  tx: Db,
  input: NativeSourceEventInput,
  wakes: RunEventWakes,
): Promise<AppendHeartbeatRunEventResult> {
  const source = input.nativeSource;
  // Appenders, Stop, recovery and deletion still serialize on this row.
  // The append never changes key columns, so it must not block foreign
  // key checks (FOR KEY SHARE) of child rows, such as controller
  // checkpoints, that are written for the same run while events stream.
  // Only progress needs the task binding. Other native/recovery events
  // must not read a potentially large context snapshot to append a log.
  const replayed = sql`run_id = ${input.runId} and (source_event_id = ${source.sourceEventId}
    or (source_instance_id = ${source.sourceInstanceId} and source_seq = ${source.sourceSeq}))`;
  const probes = wakes.reassessment || wakes.progress || wakes.response || wakes.retention;
  const columns = sql`"company_id", "agent_id", ("native_source_cursors" ->> ${source.sourceInstanceId})::bigint as "source_cursor"${
    wakes.progress || wakes.response || wakes.reassessment ? sql`, "runtime_mode"` : sql.empty()}${
    wakes.progress ? sql`, ${boundRunIssueIdSql()} as "issue_id"` : sql.empty()}${
    Object.values(wakes).some(Boolean) ? sql`, pg_current_xact_id()::text as "xid"` : sql.empty()}`;
  const [run] = await tx.execute<{ company_id: string; agent_id: string; source_cursor: string | number | null;
    runtime_mode?: string | null; issue_id?: string | null; xid?: string; probe_current?: boolean; replay_found?: boolean }>(probes
    ? sql`with "snapshot_run" as (select "next_event_seq" from "heartbeat_runs" where "id" = ${input.runId}),
        "locked_run" as (select ${columns}, "next_event_seq" from "heartbeat_runs" where "id" = ${input.runId}${ownerHeldSql(input)} for no key update)
      select "locked_run".*, "locked_run"."next_event_seq" = (select "next_event_seq" from "snapshot_run") as "probe_current",
        exists (select 1 from heartbeat_run_events where ${replayed}) as "replay_found"
      from "locked_run"`
    : sql`select ${columns} from "heartbeat_runs" where "id" = ${input.runId}${ownerHeldSql(input)} for no key update`);
  if (!run && input.owner) await ownerLost(tx, input);
  if (!run || run.company_id !== input.companyId || run.agent_id !== input.agentId) {
    throw new Error("heartbeat_run_event_binding_mismatch");
  }
  if (run.xid) primeDatabaseWorkTransactionId(tx, run.xid);
  const knownNew = run.probe_current === true && run.replay_found === false;
  const sourceHash = nativeSha256(source.canonicalPayload);
  // The stored cursor says the run holds every event of this source up to it.
  // A writer that keeps no cursor can store events past it, so every event
  // finds where the source's stored run of consecutive events ends, starting
  // from the cursor (from 0 without one), and a new event moves the cursor there.
  const storedCursor = run.source_cursor === null || run.source_cursor === undefined ? null : Number(run.source_cursor);
  if (input.adoptTurnDispatchAdmission && !Object.values(wakes).some(Boolean)) {
    const [existingAdmissionEvent] = await tx.execute<Record<string, unknown>>(
      sql`select 1 as found from ${heartbeatRunEvents} where ${replayed} limit 1`,
    );
    if (!existingAdmissionEvent) {
      const [marker] = await tx.execute<Record<string, unknown>>(sql`
        select * from ${heartbeatRunEvents}
        where run_id = ${input.runId} and event_type = 'turn.accepted'
          and source_event_id is null
          and payload -> ${NATIVE_TURN_DISPATCH_ADMISSION_KEY} is not null
        order by id desc limit 1 for update
      `);
      if (marker) {
        const [updated] = await tx.execute<Record<string, unknown>>(sql`
          update ${heartbeatRunEvents}
          set stream = ${input.stream ?? null}::text,
              level = ${input.level ?? null}::text,
              color = ${input.color ?? null}::text,
              message = ${input.message ?? null}::text,
              payload = ${sql.param(input.payload ?? null, heartbeatRunEvents.payload)}::jsonb,
              source_instance_id = ${source.sourceInstanceId}::text,
              source_event_id = ${source.sourceEventId}::text,
              source_seq = ${source.sourceSeq}::bigint,
              source_payload_sha256 = ${sourceHash}::text,
              protocol_schema_version = ${source.protocolSchemaVersion}::integer
          where id = ${Number(marker.id)} and run_id = ${input.runId}
          returning *
        `);
        if (!updated) throw new Error("heartbeat_run_event_not_persisted");
        const lowerBound = storedCursor ?? 0;
        const [contiguous] = await tx.execute<{ contiguous_end: string | number | null }>(sql`
          select ${storedThrough(input.runId, source.sourceInstanceId, lowerBound + 1)} as contiguous_end
        `);
        const contiguousEnd = Number(contiguous?.contiguous_end ?? 0);
        await tx.execute(sql`
          update heartbeat_runs
          set updated_at = ${runActivityTouch(new Date())},
              native_source_cursors = case when ${contiguousEnd} >= 1
                then jsonb_set(coalesce(native_source_cursors, '{}'::jsonb),
                  array[${source.sourceInstanceId}::text], to_jsonb(${contiguousEnd}::bigint))
                else native_source_cursors end
          where id = ${input.runId}
        `);
        await tx.execute(sql`
          delete from ${heartbeatRunEvents}
          where run_id = ${input.runId} and id <> ${Number(marker.id)} and event_type = 'turn.accepted'
            and source_event_id is null and payload -> ${NATIVE_TURN_DISPATCH_ADMISSION_KEY} is not null
        `);
        return {
          row: decodeRunEventRow(updated),
          disposition: "committed" as const,
          highestContiguousSourceSeq: contiguousEnd,
        };
      }
    }
  }
  if (wakes.recovery) await notifyLiveRunRecovery(tx, input);

  const native = run.runtime_mode === "native";
  const reassessment = wakes.reassessment && native, progress = wakes.progress && native && run.issue_id;
  const response = wakes.response && native;
  if (reassessment || progress || response || wakes.retention) {
    // A wake is registered before the write it announces, and a replayed
    // event registers none. So these events look for their replay first.
    // A replay also reads where the stored events end, in the same statement.
    const [existing] = knownNew ? []
      : await tx.execute<Record<string, unknown>>(sql`select existing.*,
          ${storedThrough(input.runId, source.sourceInstanceId, (storedCursor ?? 0) + 1)} as contiguous_end
        from (select * from heartbeat_run_events where ${replayed} limit 1) existing`);
    if (existing) {
      const row = decodeRunEventRow(existing);
      if (row.sourcePayloadSha256 !== sourceHash) throw new HeartbeatRunEventConflictError();
      return { row, disposition: "duplicate", highestContiguousSourceSeq: Number(existing.contiguous_end) };
    }
    if (reassessment) await notifyNativeStatusReassessment(tx, { companyId: run.company_id, runId: input.runId });
    if (progress) await notifyChatNativeProgress(tx, { companyId: run.company_id, issueId: progress });
    if (response) await notifyNativeResponsePresentation(tx, { companyId: run.company_id, runId: input.runId });
    if (wakes.retention) await notifyAttentionRetentionWork(tx, { companyId: input.companyId, sourceKind: "failed_run" });
  }

  // `existing` and `contiguous` read the snapshot from before this statement's
  // own insert. A replayed event reserves no sequence and inserts nothing.
  // This statement starts after the lock read returned, so its snapshot holds
  // every event another writer committed before it released the run.
  // Where the stored events end, from the cursor: one index probe when the
  // event after the cursor is missing (a gap, or a source whose first event
  // is not stored), and one walk over the events that follow it when it is
  // stored. A new event just past the stored end extends it, and with it the
  // stored events that follow.
  const lowerBound = storedCursor ?? 0;
  const storedEnd = storedThrough(input.runId, source.sourceInstanceId, lowerBound + 1);
  const cursorKey = sql`array[${source.sourceInstanceId}::text]`;
  const [result] = await tx.execute<Record<string, unknown>>(sql`
    with existing as (
      select * from ${heartbeatRunEvents} where ${replayed} limit 1
    ), stored as materialized (
      select ${storedEnd} as stored_end
    ), contiguous as (
      select case when stored.stored_end + 1 = ${source.sourceSeq}::bigint and not exists (select 1 from existing)
        then ${storedThrough(input.runId, source.sourceInstanceId, source.sourceSeq + 1)}
        else stored.stored_end end as contiguous_end
      from stored
    ), allocated as (
      update heartbeat_runs
      set next_event_seq = next_event_seq + 1,
          updated_at = ${wakes.recovery || wakes.reassessment || wakes.response || wakes.retention
            ? sql`${sql.param(new Date(), heartbeatRuns.updatedAt)}::timestamptz` : runActivityTouch(new Date())},
          native_source_cursors = case when contiguous.contiguous_end >= 1
            then jsonb_set(coalesce(native_source_cursors, '{}'::jsonb), ${cursorKey}, to_jsonb(contiguous.contiguous_end))
            else native_source_cursors end
      from contiguous
      where id = ${input.runId} and not exists (select 1 from existing)
      returning next_event_seq - 1 as seq
    ), appended as (
      insert into heartbeat_run_events
        (company_id, run_id, agent_id, seq, event_type, stream, level, color, message, payload,
          source_instance_id, source_event_id, source_seq, source_payload_sha256, protocol_schema_version)
      select ${input.companyId}::uuid, ${input.runId}::uuid, ${input.agentId}::uuid, seq,
        ${input.eventType}::text, ${input.stream ?? null}::text, ${input.level ?? null}::text,
        ${input.color ?? null}::text, ${input.message ?? null}::text,
        ${sql.param(input.payload ?? null, heartbeatRunEvents.payload)}::jsonb,
        ${source.sourceInstanceId}::text, ${source.sourceEventId}::text, ${source.sourceSeq}::bigint,
        ${sourceHash}::text, ${source.protocolSchemaVersion}::integer
      from allocated
      returning *
    )
    select true as appended, event.*, contiguous.contiguous_end from appended event cross join contiguous
    union all
    select false as appended, event.*, contiguous.contiguous_end from existing event cross join contiguous
  `);
  if (!result) throw new Error("heartbeat_run_event_not_persisted");
  const row = decodeRunEventRow(result);
  const appended = result.appended === true;
  if (!appended && row.sourcePayloadSha256 !== sourceHash) throw new HeartbeatRunEventConflictError();
  return { row, disposition: appended ? "committed" : "duplicate", highestContiguousSourceSeq: Number(result.contiguous_end) };
}

/** Every other event that needs the run lock: receipts, run changes and wakes. */
async function appendLockedEvent(
  tx: Db,
  input: AppendHeartbeatRunEventInput,
  wakes: RunEventWakes,
): Promise<AppendHeartbeatRunEventResult> {
  const run = await tx
    .select({ companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
      // Only progress needs the task binding. Other native/recovery events
      // must not read a potentially large context snapshot to append a log.
      ...(wakes.progress || wakes.response || wakes.reassessment ? { runtimeMode: heartbeatRuns.runtimeMode } : {}),
      ...(wakes.progress ? { issueId: boundRunIssueIdSql() } : {}) })
    .from(heartbeatRuns)
    .where(input.owner ? sql`${heartbeatRuns.id} = ${input.runId}${ownerHeldSql(input)}` : eq(heartbeatRuns.id, input.runId))
    // Appenders, Stop, recovery and deletion still serialize on this row.
    // The append never changes key columns, so it must not block foreign
    // key checks (FOR KEY SHARE) of child rows, such as controller
    // checkpoints, that are written for the same run while events stream.
    .for("no key update")
    .limit(1)
    .then((rows) => rows[0] ?? null);
  if (!run && input.owner) await ownerLost(tx, input);
  if (!run || run.companyId !== input.companyId || run.agentId !== input.agentId) {
    throw new Error("heartbeat_run_event_binding_mismatch");
  }

  if (wakes.recovery) await notifyLiveRunRecovery(tx, input);

  if (input.retryExhaustion) {
    // The run lock also serializes concurrent recovery checks across server
    // instances. Reusing the receipt must not allocate a sequence or publish
    // another live event on each scheduler tick.
    const existing = await tx
      .select()
      .from(heartbeatRunEvents)
      .where(and(
        eq(heartbeatRunEvents.companyId, input.companyId),
        eq(heartbeatRunEvents.runId, input.runId),
        eq(heartbeatRunEvents.agentId, input.agentId),
        eq(heartbeatRunEvents.eventType, "lifecycle"),
        sql`${heartbeatRunEvents.message} like ${`${RETRY_EXHAUSTION_MESSAGE_PREFIX}%`}`,
        sql`${heartbeatRunEvents.payload} @> ${JSON.stringify(input.retryExhaustion)}::jsonb`,
      ))
      .limit(1)
      .then((rows) => rows[0] ?? null);
    if (existing) {
      return {
        row: existing,
        disposition: "duplicate" as const,
        highestContiguousSourceSeq: 0,
      };
    }
  }

  if (wakes.reassessment && run.runtimeMode === "native") {
    await notifyNativeStatusReassessment(tx, { companyId: run.companyId, runId: input.runId });
  }
  if (wakes.progress && run.runtimeMode === "native" && run.issueId) {
    await notifyChatNativeProgress(tx, { companyId: run.companyId, issueId: run.issueId });
  }
  if (wakes.response && run.runtimeMode === "native") {
    await notifyNativeResponsePresentation(tx, { companyId: run.companyId, runId: input.runId });
  }
  if (wakes.retention) await notifyAttentionRetentionWork(tx, { companyId: input.companyId, sourceKind: "failed_run" });
  const seq = await reserveRunEventSeq(tx, input.runId, input.runUpdate ?? {});
  const [row] = await tx.insert(heartbeatRunEvents).values({
    companyId: input.companyId,
    runId: input.runId,
    agentId: input.agentId,
    seq,
    eventType: input.eventType,
    stream: input.stream ?? null,
    level: input.level ?? null,
    color: input.color ?? null,
    message: input.message ?? null,
    payload: input.payload ?? null,
  }).returning();
  if (!row) throw new Error("heartbeat_run_event_not_persisted");
  return { row, disposition: "committed" as const, highestContiguousSourceSeq: 0 };
}

/**
 * The last source sequence of the run of consecutive stored events of one
 * source that starts at `first`, or `first - 1` when `first` is not stored.
 * One index probe, then one ordered pass over that run of events only.
 */
function storedThrough(runId: string, sourceInstanceId: string, first: number): SQL {
  const scope = sql`run_id = ${runId} and source_instance_id = ${sourceInstanceId}`;
  return sql`(case when exists (select 1 from heartbeat_run_events where ${scope} and source_seq = ${first}::bigint)
    then (select block.source_seq from (
        select source_seq, lead(source_seq) over (order by source_seq) as next_seq
        from heartbeat_run_events where ${scope} and source_seq >= ${first}::bigint) block
      where block.next_seq is distinct from block.source_seq + 1 order by block.source_seq limit 1)
    else ${first}::bigint - 1 end)`;
}
