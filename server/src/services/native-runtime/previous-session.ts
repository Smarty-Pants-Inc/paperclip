import { and, desc, eq, inArray, ne, sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests, approvals, decisions, nativeHarnessBackups, heartbeatRuns, issues, issueComments, issueThreadInteractions, runIdentityContexts, type Db } from "@paperclipai/db";
import { textAsUuid } from "../../database-id-filter.js";
import { conversationIdentityPredicate } from "../heartbeat/conversation-keep-rule.fork.js";
import { answeredByAskedProvider, sameModelProvider } from "../heartbeat/model-route.fork.js";
import { witnessedConversation } from "../heartbeat/session-continuity.js";
import { resolveCoreTrustPreset } from "../trust-preset-resolver.js";
import { lastDeliveredTurnAt, lastWorkedAt } from "./native-run-order.fork.js";
import { nativeRunKeyScope } from "./native-skill-test-scope.js";
import { readableRuns } from "./trace-search-tool.js";

export type SessionCaller = { companyId: string; agentId: string; issueId: string; runId: string };

const MAX_BACKUP_BYTES = 256 * 1024 * 1024;
/** The size that MAX_BACKUP_BYTES counts for a copy, from the copy's own row. The handoff and the reader both ask here. */
export function countedBackupBytes(reference: Record<string, unknown>): unknown {
  return reference.byteSize;
}

const reasons = {
  no_native: "there is no native session record",
  no_backup: "there is no sealed backup",
  provider_unknown: "the provider session ID is unknown",
  backup_too_large: "the backup exceeds the 256 MiB read limit",
  unsupported_format: "its saved format is not supported",
  verify_failed: "the backup failed verification",
  storage_unavailable: "storage is unavailable or the read timed out",
  invalid_history: "the saved messages have an invalid format",
};
/** In the reader's answer only, never in a first input: that stays in the conversation, and another person can go on in it. */
export const LAST_TURN_NOT_IN_COPY = "The last turn of this session is not in this copy. The task's history has what was kept of it.";

export function previousSessionRefusal(reason: keyof typeof reasons | "not_yours" | "read_unavailable") {
  if (reason === "not_yours") return { outcome: "failed", code: reason,
    message: "No previous session is available to this run. Continue from the task's current state." } as const;
  // The checks can be what failed, so this must not say whether there is a session.
  if (reason === "read_unavailable") return { outcome: "failed", code: reason,
    message: "The server cannot check this now; call this tool again in a minute." } as const;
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
  const [backup] = await db.select({ id: nativeHarnessBackups.id, reference: nativeHarnessBackups.reference }).from(nativeHarnessBackups).where(and(
    eq(nativeHarnessBackups.companyId, caller.companyId), eq(nativeHarnessBackups.issueId, caller.issueId),
    inArray(nativeHarnessBackups.runId, prior.ids), inArray(nativeHarnessBackups.status, ["current", "superseded"]),
  )).orderBy(desc(nativeHarnessBackups.createdAt), desc(nativeHarnessBackups.id)).limit(1);
  if (!backup) return unavailable("no_backup");
  const byteSize = countedBackupBytes(backup.reference);
  if (typeof byteSize !== "number" || !Number.isSafeInteger(byteSize) || byteSize <= 0) return unavailable("verify_failed");
  if (byteSize > MAX_BACKUP_BYTES) return unavailable("backup_too_large");
  return { ids: prior.ids, nativeId: prior.nativeId, providerId: prior.providerId, backupId: backup.id,
    byteSize, refusal: null };
}

/** Whether a run of this conversation had a turn after the work of the run whose copy is read. This order of runs also decides which save is the
 * current one. A run that only waited, or never opened its provider, delivered no turn, so nothing of it is missing. */
export async function newestTurnIsMissing(db: Db, { companyId, ids, savedRunId }: { companyId: string; ids: string[]; savedRunId: string }) {
  const saved = sql`(select coalesce(${lastWorkedAt(sql.raw("own"))}, '-infinity'::timestamptz) from ${heartbeatRuns} own
    where own.company_id = ${companyId}::uuid and own.id = ${savedRunId}::uuid)`;
  const [later] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, ids), ne(heartbeatRuns.id, savedRunId),
    // A run that ended before then had no later turn, so its events need not be read.
    sql`coalesce(${heartbeatRuns.finishedAt}, 'infinity'::timestamptz) > ${saved}`,
    sql`${lastDeliveredTurnAt()} > ${saved}`)).limit(1);
  return later !== undefined;
}

/** The run, launch identity, steering history, starting messages, answered cards and whoever asked for a wake must all agree. */
function onlyParticipant(person: SQL) {
  const starts = sql`jsonb_build_array(r.context_snapshot->>'commentId', r.context_snapshot->>'wakeCommentId')
    || case when jsonb_typeof(r.context_snapshot->'wakeCommentIds') = 'array'
            then r.context_snapshot->'wakeCommentIds' else '[]'::jsonb end`;
  // The cards whose answer, skip or dismissal started the run, and every card whose answer its first input brought.
  const cards = sql`jsonb_build_array(r.context_snapshot->>'interactionId', r.context_snapshot->>'dismissedInteractionId')
    || case when jsonb_typeof(r.context_snapshot->'interactionIds') = 'array'
            then r.context_snapshot->'interactionIds' else '[]'::jsonb end
    || coalesce(jsonb_path_query_array(r.runner_profile_json, '$.nativeExecutionInput.interactionResponses[*].interactionId'), '[]'::jsonb)`;
  // These two words stand where no person did it: a review that expired, for example.
  const nobody = sql`('board', 'local-board')`;
  return sql`not exists (
    -- The server's own next try has a wake of its own that names nobody. Whoever asked for the try before it asked for this one too.
    with recursive tries(id, before) as (
      select r.id, r.retry_of_run_id
      union
      select earlier.id, earlier.retry_of_run_id from tries join ${heartbeatRuns} earlier
        on earlier.company_id = r.company_id and earlier.id = tries.before
    )
    select 1 from (
      select r.responsible_user_id
      union all
      select r.context_snapshot #>> '{paperclipSecretIdentity,responsibleUserId}'
        where jsonb_typeof(r.context_snapshot->'paperclipSecretIdentity') = 'object'
      union all
      select context.responsible_user_id from ${runIdentityContexts} context
        where context.company_id = r.company_id and context.run_id = r.id
          -- A message that was sent into the turn can be in it, also when nobody confirmed it or the place that it had was given up.
          and (${conversationIdentityPredicate(sql`r.active_identity_context_id`)} or context.cause = 'steering')
      union all
      select message.author_user_id
      from jsonb_array_elements_text(${starts}) wake(id)
      join ${issueComments} message on message.company_id = r.company_id
        and message.id = ${textAsUuid(sql`lower(wake.id)`)}
      where message.author_agent_id is null and message.author_user_id is not null
      union all
      -- An approval, a mark on a remark in a document, or a button: whatever it was, somebody asked for this turn.
      select asked.requested_by_actor_id from tries join ${agentWakeupRequests} asked
        on asked.company_id = r.company_id and asked.run_id = tries.id
      where asked.requested_by_actor_type = 'user' and asked.requested_by_actor_id not in ${nobody}
      union all
      -- A wake that went into one that was waiting already can leave no request of its own. The turn's context still names these two.
      select nullif(r.context_snapshot->>'annotationReactionUserId', '')
        where nullif(r.context_snapshot->>'annotationReactionUserId', '') is not null
      union all
      select approval.decided_by_user_id from ${approvals} approval
      where approval.company_id = r.company_id and approval.id = ${textAsUuid(sql`lower(r.context_snapshot->>'approvalId')`)}
        and approval.decided_by_user_id not in ${nobody}
      union all
      -- A decision that stands alone wakes without an asker, and only the wake names it.
      select decision.decided_by_user_id from tries join ${agentWakeupRequests} asked
        on asked.company_id = r.company_id and asked.run_id = tries.id
      join ${decisions} decision on decision.company_id = r.company_id and decision.id = ${textAsUuid(sql`lower(asked.payload->>'decisionId')`)}
      where decision.decided_by_user_id is not null
      union all
      -- Two lookups, by the cards' own keys and by the task: one condition for both would read every card of the company for each run.
      select answer.person from (
        select true brought, card.* from jsonb_array_elements_text(${cards}) named(id)
        join ${issueThreadInteractions} card on card.company_id = r.company_id and card.id = ${textAsUuid(sql`lower(named.id)`)}
        union all
        -- A turn at work can also get the answer to its own card. That leaves nothing on the run.
        select false, card.* from ${issueThreadInteractions} card
        where card.company_id = r.company_id and card.issue_id = r.issue_id and card.source_run_id = r.id
        union all
        -- The start that an answer had asked for can fail. The next turn is then the first with that answer in its history, and names it nowhere.
        select true, card.* from ${issueThreadInteractions} card
        where card.company_id = r.company_id and card.issue_id = r.issue_id and card.status in ('answered', 'accepted', 'rejected')
          and card.resolved_by_user_id is distinct from ${person} and exists (
            select 1 from ${heartbeatRuns} fell where fell.company_id = r.company_id and fell.issue_id = r.issue_id and fell.agent_id = r.agent_id
              and fell.created_at < r.created_at and fell.status in ('failed', 'timed_out', 'interrupted', 'cancelled')
              and fell.context_snapshot->>'interactionId' = card.id::text
              and not exists (select 1 from ${heartbeatRuns} worked where worked.company_id = r.company_id and worked.issue_id = r.issue_id
                and worked.agent_id = r.agent_id and worked.created_at > fell.created_at and worked.created_at < r.created_at and worked.status = 'succeeded'))
      ) card
      -- A list of verdicts names a person for each item, also while other items are open.
      cross join lateral (select card.resolved_by_user_id, card.resolved_at union all select card.dismissed_by_user_id, card.dismissed_at
        union all select item->>'resolvedByUserId', case when item->>'resolvedAt' ~ '^\\d{4}(-\\d\\d){2}T\\d\\d(:\\d\\d){2}(\\.\\d+)?Z$'
          then (item->>'resolvedAt')::timestamptz end from jsonb_path_query(card.result, '$.items[*]') item) answer(person, at)
      -- An answer without a time counts as one that came while the turn was at work.
      where answer.person is not null
        and (card.brought or coalesce(answer.at, '-infinity'::timestamptz) < coalesce(r.finished_at, 'infinity'::timestamptz))
    ) participant(person)
    where participant.person is distinct from ${person}
  )`;
}

/** The AI account and the model that a run's own record names. The connection's `provider` field is no proof: one kind of connection serves
 * several providers. */
const accountAndModel = sql`r.context_snapshot#>>'{aiConnection,sessionIdentity}' account,
  r.runner_profile_json#>>'{nativeExecutionInput,provider,model}' model, r.runner_profile_json#>>'{providerResponseModel,name}' answered`;
type AccountAndModel = { account: string | null; model: string | null; answered: string | null };

/** One login and one provider. What a record does not name counts as another one. A gateway can also answer with another provider's model:
 * where either run's record names the model that answered, it has to be one of the asked model's provider. */
function sameAccountAndProvider(earlier: AccountAndModel, current: AccountAndModel): boolean {
  if (!current.account || !current.model || earlier.account !== current.account || !earlier.model
    || !sameModelProvider(earlier.model, current.model)) return false;
  return [earlier, current].every(run => !run.answered || answeredByAskedProvider(run.model!, run.answered));
}

/** Use the admission, not the clock at tool call time or the detached continuity write.
 * A queued run can start after a newer one finished. Missing generations predate the first reset. */
async function previousConversation(db: Db, caller: SessionCaller) {
  const { companyId, agentId, issueId, runId } = caller;
  const [current] = await db.execute<{
    generation: number; person: string | null; boundary: string | null; cutoff: string;
    same_person: boolean; work_mode: string;
    jwt_scope: unknown; skill_test: unknown; saved_mode: string | null;
  } & AccountAndModel>(sql`
    select i.conversation_session_generation generation, r.responsible_user_id person,
      b.created_at boundary, coalesce(r.started_at,r.created_at) cutoff,
      ${onlyParticipant(sql`r.responsible_user_id`)} same_person, i.work_mode,
      r.context_snapshot->'paperclipAgentJwtScope' jwt_scope,
      r.context_snapshot->'paperclipSkillTest' skill_test,
      r.context_snapshot#>>'{paperclipIssue,workMode}' saved_mode, ${accountAndModel}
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
  const rows = await db.execute<{ id: string; allowed: boolean; same_person: boolean; pi: boolean; policy: unknown } & AccountAndModel>(sql`
    select r.id, r.context_snapshot->'executionPolicy' policy, ${accountAndModel},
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
      ${onlyParticipant(sql`${current.person}::text`)} same_person
    from ${heartbeatRuns} r where r.company_id = ${companyId} and ${lineage}
    order by r.created_at desc, r.id desc`);
  if (!rows.some(row => row.id === prior.id) || !rows.every(row => row.same_person && row.allowed &&
    // Pi histories are cumulative: a later turn's text holds what every earlier account and provider was given.
    sameAccountAndProvider(row, current) &&
    resolveCoreTrustPreset({ companyId, run: { companyId, executionPolicy: row.policy } }).kind === "standard")) {
    return { allowed: false } as const;
  }
  const ids = rows.map(row => row.id);
  const keyScope = nativeRunKeyScope({
    issueId,
    workMode: current.work_mode,
    contextSnapshot: {
      paperclipAgentJwtScope: current.jwt_scope,
      paperclipSkillTest: current.skill_test,
      paperclipIssue: { workMode: current.saved_mode },
    },
  });
  const readable = await readableRuns(db, {
    type: "agent", source: "agent_jwt", companyId, agentId, runId, keyScope,
    onBehalfOfUserId: current.person,
  }, companyId, ids);
  if (!ids.every(id => readable.has(id))) return { allowed: false } as const;
  return { allowed: true, ids, pi: rows.every(row => row.pi),
    providerId: prior.providerId, nativeId: prior.nativeSessionId } as const;
}
