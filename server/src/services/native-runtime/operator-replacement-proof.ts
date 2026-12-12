import { and, eq, sql, type SQL } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import type { NativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";

/** Only execution finalization can install this receipt, on both the ended
 * follower and its source lease, in the transaction closing the recovery hold.
 * The failed run and its own checkpoint remain intact, never a resume source. */
export type ReplacementNoTurn = {
  schema: "paperclip.operator-replacement-no-turn.v1";
  requestId: string;
  runId: string;
  sourceRunId: string;
  sourceLeaseId: string;
  sourceCheckpointDigest: string;
  manifestSha256: string;
  journalDigest: string;
  recoveryEventsDigest: string;
};

// Drizzle intentionally unqualifies interpolated columns in single-table
// projections. Keep correlated outer references explicit in nested SELECTs.
export const replacementNoTurn = sql`heartbeat_runs.runner_profile_json->'operatorReplacementNoTurn'`;

// Compare the complete saved checkpoint, including its identity and cursor. Use
// the DB representation for both capture and recheck (no JS timestamp rounding).
export function replacementCheckpointDigest(profile: SQL) {
  return sql<string>`encode(sha256(convert_to((${profile}->'sessionCheckpoint')::text, 'UTF8')), 'hex')`;
}

/** The owner checks the recovery-only suffix against the controller journal
 * before sealing. Fingerprint actual rows, not a max sequence or an event-name
 * allowlist: a late insert, changed payload or missing row invalidates the proof.
 * Only the ended provisional run is read, never the conversation's full log. */
function recoveryEventsDigest() {
  return sql<string>`(select encode(sha256(convert_to(coalesce(string_agg(
    encode(sha256(convert_to(jsonb_build_array(e.id, e.run_id, e.agent_id, e.seq, e.event_type,
      e.source_instance_id, e.source_event_id, e.source_seq, e.source_payload_sha256, e.payload,
      e.message, extract(epoch from e.created_at))::text, 'UTF8')), 'hex'), '' order by e.seq), ''), 'UTF8')), 'hex')
    from heartbeat_run_events e where e.company_id = heartbeat_runs.company_id and e.run_id = heartbeat_runs.id
    and (e.event_type like 'session.%' or e.event_type like 'provider.%' or e.event_type like 'harness.%'
      or e.event_type ~ '^(turn|item|tool|semantic_tool|run[.]result)[.]'))`;
}

/** Read under the terminal owner fence together with the no-dispatch, journal,
 * stop and workspace proofs. A digest alone never authorizes settlement. */
export async function replacementRecoveryEventsDigest(db: Pick<Db, "select">, companyId: string, runId: string) {
  const [row] = await db.select({ digest: recoveryEventsDigest() }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId),
    sql`${heartbeatRuns.status} in ('failed','cancelled')`, noTurnOrResult()));
  return row?.digest ?? null;
}

export function noTurnOrResult() {
  return sql`not exists (select 1 from heartbeat_run_events work where work.company_id = heartbeat_runs.company_id
    and work.run_id = heartbeat_runs.id and work.event_type ~ '^(turn|item|tool|semantic_tool|run[.]result)[.]')
    and not exists (select 1 from native_run_results result where result.company_id = heartbeat_runs.company_id
      and result.run_id = heartbeat_runs.id)`;
}

/** Shared by the bounded resume selector and both backup-currentness checks.
 * NULL/malformed evidence must count as work, never disappear through SQL NOT.
 * Only rows from the exact sealed follower may be discounted. */
export function settledReplacementWithoutTurn(backup?: { sourceLeaseId: string; stamp: NativeHarnessBackupStamp }): SQL<boolean> {
  const proof = replacementNoTurn;
  const sourceProfile = sql`predecessor.runner_profile_json`;
  return sql<boolean>`case when ${proof}->>'schema' = 'paperclip.operator-replacement-no-turn.v1' then coalesce((
    heartbeat_runs.status in ('failed','cancelled') and heartbeat_runs.driver_kind = 'pi_rpc'
    and ${proof}->>'runId' = heartbeat_runs.id::text and ${proof}->>'journalDigest' is not null
    and exists (select 1 from environment_leases source_lease join heartbeat_runs predecessor
      on predecessor.company_id = source_lease.company_id and predecessor.id = source_lease.heartbeat_run_id
      where source_lease.company_id = heartbeat_runs.company_id and source_lease.id::text = ${proof}->>'sourceLeaseId'
        and source_lease.issue_id = heartbeat_runs.native_issue_id
        and source_lease.operator_replacement->>'phase' = 'blocked'
        and source_lease.operator_replacement->>'requestId' = ${proof}->>'requestId'
        and source_lease.operator_replacement->>'recoveryRunId' is null
        and source_lease.operator_replacement->'noTurn' = ${proof}
        and source_lease.operator_replacement->>'sourceRunId' = predecessor.id::text
        and source_lease.operator_replacement->>'runId' = heartbeat_runs.id::text
        and source_lease.operator_replacement->>'sourceProviderLeaseId' = source_lease.provider_lease_id
        and source_lease.operator_replacement->>'sourceCheckpointDigest' = ${proof}->>'sourceCheckpointDigest'
        and source_lease.operator_replacement->'backup' = source_lease.metadata->'nativeHarnessBackup'
        and source_lease.metadata#>>'{nativeHarnessBackup,manifestSha256}' = ${proof}->>'manifestSha256'
        and source_lease.metadata#>>'{nativeHarnessBackup,authorizedProviderLeaseId}' = source_lease.provider_lease_id
        and source_lease.metadata#>>'{nativeHarnessBackup,normalizedSessionId}' = predecessor.native_session_id::text
        and source_lease.metadata#>>'{nativeHarnessBackup,runnerInstanceId}' = predecessor.runner_instance_id::text
        and predecessor.runner_profile_json#>>'{sessionCheckpoint,providerSessionId}' = source_lease.operator_replacement->>'providerSessionId'
        ${backup ? sql`and source_lease.id = ${backup.sourceLeaseId}
          and source_lease.metadata->'nativeHarnessBackup' = ${JSON.stringify(backup.stamp)}::jsonb` : sql``}
        and predecessor.id::text = ${proof}->>'sourceRunId' and predecessor.status = 'succeeded'
        and predecessor.native_issue_id = heartbeat_runs.native_issue_id and predecessor.agent_id = heartbeat_runs.agent_id
        and predecessor.native_session_id = heartbeat_runs.native_session_id and predecessor.driver_kind = 'pi_rpc'
        and ${replacementCheckpointDigest(sourceProfile)} = ${proof}->>'sourceCheckpointDigest')
    and ${noTurnOrResult()} and ${recoveryEventsDigest()} = ${proof}->>'recoveryEventsDigest'
  ), false) else false end`;
}
