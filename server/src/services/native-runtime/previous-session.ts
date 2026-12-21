import { and, desc, eq, inArray, sql } from "drizzle-orm";
import { nativeHarnessBackups, heartbeatRuns, issues, issueComments, runIdentityContexts, type Db } from "@paperclipai/db";
import { witnessedConversation } from "../heartbeat/session-continuity.js";
import { resolveCoreTrustPreset } from "../trust-preset-resolver.js";

export type SessionCaller = { companyId: string; agentId: string; issueId: string; runId: string };

const MAX_BACKUP_BYTES = 256 * 1024 * 1024;
const reasons = {
  no_native: "there is no native session record",
  no_backup: "there is no sealed backup",
  provider_unknown: "the provider session ID is unknown",
  backup_too_large: "the backup exceeds the 256 MiB read limit",
  different_person: "the history belongs to a different person",
  unsupported_format: "its saved format is not supported",
  not_yours: "this run does not have access to that history",
  verify_failed: "the backup failed verification",
  storage_unavailable: "storage is unavailable or the read timed out",
  invalid_history: "the saved messages have an invalid format",
  read_unavailable: "the server could not complete the required checks",
};

export function previousSessionRefusal(reason: keyof typeof reasons) {
  const code = reason === "different_person" ? "not_yours" : reason === "no_native" ? "no_backup" : reason;
  return { outcome: "failed", code, message: `Your previous session exists but cannot be opened because ${reasons[reason]}.` } as const;
}

/** The handoff checks metadata only. The tool repeats the selection and verifies
 * the object on demand. Neither path tries another backup after a refusal. */
export async function previousSession(db: Db, caller: SessionCaller) {
  const prior = await previousConversation(db, caller);
  if (!prior) return null;
  const denied = (reason: keyof typeof reasons) => ({ ids: prior.ids, refusal: previousSessionRefusal(reason) });
  if (!prior.nativeId) return denied("no_native");
  if (!prior.allowed) return denied(prior.differentPerson ? "different_person" : "not_yours");
  // The reader opens Pi sessions only. Another driver's valid backup is not a failed one.
  if (!prior.pi) return denied("unsupported_format");
  if (!prior.providerId) return denied("provider_unknown");
  const [backup] = await db.select({
    id: nativeHarnessBackups.id, byteSize: sql<unknown>`${nativeHarnessBackups.reference}->'byteSize'`,
  }).from(nativeHarnessBackups).where(and(
    eq(nativeHarnessBackups.companyId, caller.companyId), eq(nativeHarnessBackups.issueId, caller.issueId),
    inArray(nativeHarnessBackups.runId, prior.ids), inArray(nativeHarnessBackups.status, ["current", "superseded"]),
  )).orderBy(desc(nativeHarnessBackups.createdAt), desc(nativeHarnessBackups.id)).limit(1);
  if (!backup) return denied("no_backup");
  if (typeof backup.byteSize !== "number" || !Number.isSafeInteger(backup.byteSize) || backup.byteSize <= 0) return denied("verify_failed");
  if (backup.byteSize > MAX_BACKUP_BYTES) return denied("backup_too_large");
  return { ids: prior.ids, nativeId: prior.nativeId, providerId: prior.providerId, backupId: backup.id,
    byteSize: backup.byteSize, refusal: null };
}

/** Use the admission, not the clock at tool call time or the detached continuity write.
 * A queued run can start after a newer one finished. Missing generations predate the first reset. */
async function previousConversation(db: Db, caller: SessionCaller) {
  const { companyId, agentId, issueId, runId } = caller;
  const [current] = await db.execute<{
    generation: number; person: string | null; boundary: string | null; cutoff: string;
  }>(sql`
    select i.conversation_session_generation generation, r.responsible_user_id person,
      b.created_at boundary, coalesce(r.started_at,r.created_at) cutoff
    from ${heartbeatRuns} r join ${issues} i on i.company_id = r.company_id and i.id = r.native_issue_id
    left join ${issueComments} b on b.company_id = i.company_id and b.issue_id = i.id and b.id = i.conversation_boundary_comment_id
    where r.company_id = ${companyId} and r.agent_id = ${agentId} and r.id = ${runId}
      and i.id = ${issueId} and i.assignee_agent_id = r.agent_id and r.issue_id = i.id
      and (i.conversation_agent_id is null or i.conversation_agent_id = r.agent_id)
      and (i.conversation_boundary_comment_id is null or b.id is not null)
      and coalesce(r.context_snapshot->>'conversationSessionGeneration','0') = i.conversation_session_generation::text`);
  if (!current) return null;
  const earlier = sql`r.id <> ${runId} and r.created_at < ${current.cutoff}::timestamptz
    and (${current.boundary}::timestamptz is null or r.created_at > ${current.boundary}::timestamptz)
    and coalesce(r.context_snapshot->>'conversationSessionGeneration','0') = ${String(current.generation)}`;
  const prior = await witnessedConversation(db, sql`
    select id, company_id, native_session_id, runner_profile_json, context_snapshot,
      issue_id, native_issue_id, session_id_after, created_at
    from ${heartbeatRuns} r where r.company_id = ${companyId} and r.issue_id = ${issueId}
      and r.agent_id = ${agentId} and ${earlier}
    order by created_at desc, id desc limit 64`, issueId, undefined);
  if (!prior) return null;
  const selected = { ids: [prior.id], allowed: false, differentPerson: false, pi: false, providerId: prior.providerId, nativeId: prior.nativeSessionId };
  if (!prior.nativeSessionId) return selected;

  // A backup is cumulative. Check the entire native lineage (including steers),
  // not just the last turn. Never skip a denied session for an older one.
  const rows = await db.execute<{ id: string; allowed: boolean; same_person: boolean; pi: boolean; policy: unknown }>(sql`
    select r.id, r.context_snapshot->'executionPolicy' policy,
      -- Runtime selection records the driver that ran each turn. Check the earlier
      -- conversation's own driver, never the caller's.
      coalesce(r.driver_kind = 'pi_rpc', false) pi,
      (r.agent_id = ${agentId} and r.issue_id = ${issueId} and r.native_issue_id = ${issueId}
       and coalesce(nullif(r.context_snapshot->>'taskKey',''), nullif(r.context_snapshot->>'taskId',''),
         nullif(r.context_snapshot->>'issueId',''), r.issue_id::text) = ${issueId}
       and (${prior.providerId}::text is null or nullif(r.runner_profile_json#>>'{sessionCheckpoint,providerSessionId}','') is null
         or r.runner_profile_json#>>'{sessionCheckpoint,providerSessionId}' = ${prior.providerId})
       and ${earlier} and nullif(r.result_json->>'contentDeletedAt','') is null) allowed,
      (r.responsible_user_id is not distinct from ${current.person}::text
       and not exists (select 1 from ${runIdentityContexts} x where x.company_id = r.company_id and x.run_id = r.id
         and x.responsible_user_id is distinct from ${current.person}::text)) same_person
    from ${heartbeatRuns} r where r.company_id = ${companyId} and r.native_session_id = ${prior.nativeSessionId}
    order by r.created_at desc, r.id desc`);
  selected.differentPerson = rows.some(row => !row.same_person);
  selected.pi = rows.every(row => row.pi);
  if (!selected.differentPerson && rows.some(row => row.id === prior.id) && rows.every(row => row.allowed &&
    resolveCoreTrustPreset({ companyId, run: { companyId, executionPolicy: row.policy } }).kind === "standard")) {
    selected.ids = rows.map(row => row.id);
    selected.allowed = true;
  }
  return selected;
}
