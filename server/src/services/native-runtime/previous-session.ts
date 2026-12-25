import { and, desc, eq, inArray, sql, type SQL } from "drizzle-orm";
import { nativeHarnessBackups, heartbeatRuns, issues, issueComments, runIdentityContexts, type Db } from "@paperclipai/db";
import type { AuthorizationActor } from "../authorization.js";
import { witnessedConversation } from "../heartbeat/session-continuity.js";
import { resolveCoreTrustPreset } from "../trust-preset-resolver.js";
import { nativeRunKeyScope } from "./native-skill-test-scope.js";
import { readableRuns } from "./trace-search-tool.js";

export type SessionCaller = { companyId: string; agentId: string; issueId: string; runId: string };

const MAX_BACKUP_BYTES = 256 * 1024 * 1024;
const reasons = {
  no_native: "there is no native session record",
  no_backup: "there is no sealed backup",
  provider_unknown: "the provider session ID is unknown",
  backup_too_large: "the backup exceeds the 256 MiB read limit",
  unsupported_format: "its saved format is not supported",
  verify_failed: "the backup failed verification",
  storage_unavailable: "storage is unavailable or the read timed out",
  invalid_history: "the saved messages have an invalid format",
  read_unavailable: "the server could not complete the required checks",
};

export function previousSessionRefusal(reason: keyof typeof reasons | "not_yours") {
  if (reason === "not_yours") return { outcome: "failed", code: reason,
    message: "No previous session is available to this run. Continue from the task's current state." } as const;
  const code = reason === "no_native" ? "no_backup" : reason;
  return { outcome: "failed", code, message: `Your previous session exists but cannot be opened because ${reasons[reason]}.` } as const;
}

/** The handoff checks metadata only. The tool repeats the selection and verifies
 * the object on demand. Neither path tries another backup after a refusal. */
export async function previousSession(db: Db, caller: SessionCaller) {
  const prior = await previousConversation(db, caller);
  if (!prior) return null;
  // IDs also trigger the saved offer. Only an authorized history can have a
  // more specific explanation (including the absence of a native record).
  if (!prior.allowed) return { ids: [], refusal: previousSessionRefusal("not_yours") };
  const unavailable = (reason: keyof typeof reasons) => ({ ids: prior.ids, refusal: previousSessionRefusal(reason) });
  if (!prior.nativeId) return unavailable("no_native");
  // The reader opens Pi sessions only. Another driver's valid backup is not a failed one.
  if (!prior.pi) return unavailable("unsupported_format");
  if (!prior.providerId) return unavailable("provider_unknown");
  const [backup] = await db.select({
    id: nativeHarnessBackups.id, byteSize: sql<unknown>`${nativeHarnessBackups.reference}->'byteSize'`,
  }).from(nativeHarnessBackups).where(and(
    eq(nativeHarnessBackups.companyId, caller.companyId), eq(nativeHarnessBackups.issueId, caller.issueId),
    inArray(nativeHarnessBackups.runId, prior.ids), inArray(nativeHarnessBackups.status, ["current", "superseded"]),
  )).orderBy(desc(nativeHarnessBackups.createdAt), desc(nativeHarnessBackups.id)).limit(1);
  if (!backup) return unavailable("no_backup");
  if (typeof backup.byteSize !== "number" || !Number.isSafeInteger(backup.byteSize) || backup.byteSize <= 0) return unavailable("verify_failed");
  if (backup.byteSize > MAX_BACKUP_BYTES) return unavailable("backup_too_large");
  return { ids: prior.ids, nativeId: prior.nativeId, providerId: prior.providerId, backupId: backup.id,
    byteSize: backup.byteSize, refusal: null };
}

/** A person other than this one wrote a message that started run `r`. */
const startedByAnother = (person: SQL) => sql`exists (select 1
  from jsonb_array_elements_text(case when jsonb_typeof(r.context_snapshot->'wakeCommentIds') = 'array' then r.context_snapshot->'wakeCommentIds' else '[]'::jsonb end
    || jsonb_build_array(r.context_snapshot->>'wakeCommentId', r.context_snapshot->>'commentId')) started(id)
  join ${issueComments} m on m.company_id = r.company_id
    and m.id = case when started.id ~* '^[0-9a-f]{8}-([0-9a-f]{4}-){3}[0-9a-f]{12}$' then started.id::uuid end
  where m.author_agent_id is null and m.author_user_id is not null and m.author_user_id is distinct from ${person})`;

/** Run `r` acted for this person alone. Its identities are read as the conversation-keep rule reads them (readLastRun): each accepted
 * steer, the active one, and the one it opened with, which is the last that is no steer. An identity that the run took over from
 * the run before it, until its own message replaced it, does not count. The person whose secrets it was launched with does. */
const actedOnlyFor = (person: SQL) => sql`(r.responsible_user_id is not distinct from ${person}
  and (jsonb_typeof(r.context_snapshot->'paperclipSecretIdentity') is distinct from 'object'
    or r.context_snapshot#>>'{paperclipSecretIdentity,responsibleUserId}' is not distinct from ${person})
  and not exists (select 1 from ${runIdentityContexts} x where x.company_id = r.company_id and x.run_id = r.id
    and ((x.cause = 'steering' and x.status = 'accepted') or x.id = r.active_identity_context_id
      or x.revision = (select max(opening.revision) from ${runIdentityContexts} opening
        where opening.company_id = r.company_id and opening.run_id = r.id and opening.cause <> 'steering'))
    and x.responsible_user_id is distinct from ${person})
  and not ${startedByAnother(person)})`;

/** Use the admission, not the clock at tool call time or the detached continuity write.
 * A queued run can start after a newer one finished. Missing generations predate the first reset. */
async function previousConversation(db: Db, caller: SessionCaller) {
  const { companyId, agentId, issueId, runId } = caller;
  const [current] = await db.execute<{
    generation: number; person: string | null; boundary: string | null; cutoff: string;
    same_person: boolean; work_mode: string; scope: unknown;
  }>(sql`
    select i.conversation_session_generation generation, r.responsible_user_id person,
      b.created_at boundary, coalesce(r.started_at,r.created_at) cutoff,
      ${actedOnlyFor(sql`r.responsible_user_id`)} same_person, i.work_mode,
      jsonb_build_object('paperclipAgentJwtScope', r.context_snapshot->'paperclipAgentJwtScope',
        'paperclipSkillTest', r.context_snapshot->'paperclipSkillTest',
        'paperclipIssue', jsonb_build_object('workMode', r.context_snapshot#>'{paperclipIssue,workMode}')) scope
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
  // The active person can change back after somebody else steered this run.
  if (!current.same_person) return { allowed: false } as const;
  // Native backups are cumulative: check the entire lineage, including steers.
  // A legacy witness has only its own issue-bound row, not a native issue ID.
  const lineage = prior.nativeSessionId
    ? sql`r.native_session_id = ${prior.nativeSessionId}`
    : sql`r.id = ${prior.id} and r.native_session_id is null`;
  const rows = await db.execute<{ id: string; allowed: boolean; same_person: boolean; pi: boolean; policy: unknown }>(sql`
    select r.id, r.context_snapshot->'executionPolicy' policy,
      -- Runtime selection records the driver that ran each turn. Check the earlier
      -- conversation's own driver, never the caller's.
      coalesce(r.driver_kind = 'pi_rpc', false) pi,
      (r.agent_id = ${agentId} and r.issue_id = ${issueId}
       and (r.native_issue_id = ${issueId} or (r.native_session_id is null and r.native_issue_id is null))
       and coalesce(nullif(r.context_snapshot->>'taskKey',''), nullif(r.context_snapshot->>'taskId',''),
         nullif(r.context_snapshot->>'issueId',''), r.issue_id::text) = ${issueId}
       and (${prior.providerId}::text is null or nullif(r.runner_profile_json#>>'{sessionCheckpoint,providerSessionId}','') is null
         or r.runner_profile_json#>>'{sessionCheckpoint,providerSessionId}' = ${prior.providerId})
       and ${earlier} and nullif(r.result_json->>'contentDeletedAt','') is null) allowed,
      ${actedOnlyFor(sql`${current.person}::text`)} same_person
    from ${heartbeatRuns} r where r.company_id = ${companyId} and ${lineage}
    order by r.created_at desc, r.id desc`);
  if (!rows.some(row => row.id === prior.id) || !rows.every(row => row.same_person && row.allowed &&
    resolveCoreTrustPreset({ companyId, run: { companyId, executionPolicy: row.policy } }).kind === "standard")) {
    return { allowed: false } as const;
  }
  const ids = rows.map(row => row.id);
  // The run that asks must be able to read them too. This is the reader's own question (previous-session-tool.ts), so no run is
  // named that the reader would then refuse.
  const actor: AuthorizationActor = { type: "agent", agentId, companyId, runId, source: "agent_jwt", onBehalfOfUserId: current.person,
    keyScope: nativeRunKeyScope({ contextSnapshot: current.scope, issueId, workMode: current.work_mode }) };
  if ((await readableRuns(db, actor, companyId, ids)).size !== ids.length) return { allowed: false } as const;
  return { allowed: true, ids, pi: rows.every(row => row.pi),
    providerId: prior.providerId, nativeId: prior.nativeSessionId } as const;
}
