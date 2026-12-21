import { sql } from "drizzle-orm";
import { heartbeatRuns, issues, issueComments, runIdentityContexts, type Db } from "@paperclipai/db";
import { witnessedConversation } from "../heartbeat/session-continuity.js";
import { resolveCoreTrustPreset } from "../trust-preset-resolver.js";

export type SessionCaller = { companyId: string; agentId: string; issueId: string; runId: string };

/** Use the admission, not the clock at tool call time or the detached continuity write.
 * A queued run can start after a newer one finished. Missing generations predate the first reset. */
export async function previousSession(db: Db, caller: SessionCaller) {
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
  const selected = { ids: [prior.id], allowed: false, providerId: prior.providerId, nativeId: prior.nativeSessionId };
  if (!prior.nativeSessionId) return selected;

  // A backup is cumulative. Check the entire native lineage (including steers),
  // not just the last turn. Never skip a denied session for an older one.
  const rows = await db.execute<{ id: string; allowed: boolean; policy: unknown }>(sql`
    select r.id, r.context_snapshot->'executionPolicy' policy,
      (r.agent_id = ${agentId} and r.issue_id = ${issueId} and r.native_issue_id = ${issueId}
       and coalesce(nullif(r.context_snapshot->>'taskKey',''), nullif(r.context_snapshot->>'taskId',''),
         nullif(r.context_snapshot->>'issueId',''), r.issue_id::text) = ${issueId}
       and (${prior.providerId}::text is null or nullif(r.runner_profile_json#>>'{sessionCheckpoint,providerSessionId}','') is null
         or r.runner_profile_json#>>'{sessionCheckpoint,providerSessionId}' = ${prior.providerId})
       and ${earlier} and nullif(r.result_json->>'contentDeletedAt','') is null
       and r.responsible_user_id is not distinct from ${current.person}::text
       and not exists (select 1 from ${runIdentityContexts} x where x.company_id = r.company_id and x.run_id = r.id
         and x.responsible_user_id is distinct from ${current.person}::text)) allowed
    from ${heartbeatRuns} r where r.company_id = ${companyId} and r.native_session_id = ${prior.nativeSessionId}
    order by r.created_at desc, r.id desc`);
  if (rows.some(row => row.id === prior.id) && rows.every(row => row.allowed &&
    resolveCoreTrustPreset({ companyId, run: { companyId, executionPolicy: row.policy } }).kind === "standard")) {
    selected.ids = rows.map(row => row.id);
    selected.allowed = true;
  }
  return selected;
}
