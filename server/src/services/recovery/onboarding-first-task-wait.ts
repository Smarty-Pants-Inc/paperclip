import { sql, type SQLWrapper } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { ONBOARDING_FIRST_TASK_ORIGIN_KIND, PRIMARY_AGENT_LINK_ORIGIN_KIND } from "@paperclipai/shared";

function noUserActivitySql(companyId: SQLWrapper, issueId: SQLWrapper) {
  return sql`NOT EXISTS (SELECT 1 FROM issue_comments c
      WHERE c.company_id = ${companyId} AND c.issue_id = ${issueId}
        AND (c.author_type = 'user' OR (c.author_type IS NULL AND c.author_user_id IS NOT NULL)))
    AND NOT EXISTS (SELECT 1 FROM issue_thread_interactions t
      WHERE t.company_id = ${companyId} AND t.issue_id = ${issueId} AND t.resolved_by_user_id IS NOT NULL)`;
}

export function onboardingFirstTaskAwaitingUserSql(companyId: SQLWrapper, issueId: SQLWrapper, originKind: SQLWrapper) {
  return sql`${originKind} = ${ONBOARDING_FIRST_TASK_ORIGIN_KIND}
    AND ${noUserActivitySql(companyId, issueId)}`;
}

/**
 * A fresh member/board voice conversation issue (`origin_kind = 'chat_channel'`
 * with a non-guest `chat_voice_sessions` row) is created when a call connects,
 * before the caller speaks and `submit_request` records their first user
 * comment and `chat:speko` wakeup. Until a user-authored comment exists,
 * liveness recovery must leave it idle so it does not prematurely start an
 * empty `issue_assigned` run that steals the conversation and drops
 * `chat:speko` publication origin.
 *
 * Guest-intake voice tasks (`caller_authority = 'guest_intake'`) are only
 * created on the first `submit_request` and land as system-authored comments,
 * so they are never pre-speech placeholders and must stay eligible for recovery.
 */
export function voiceConversationAwaitingCallerSql(companyId: SQLWrapper, issueId: SQLWrapper, originKind: SQLWrapper) {
  return sql`${originKind} = 'chat_channel'
    AND EXISTS (SELECT 1 FROM chat_voice_sessions v
      WHERE v.company_id = ${companyId} AND v.issue_id = ${issueId}
        AND v.caller_authority <> 'guest_intake')
    AND ${noUserActivitySql(companyId, issueId)}`;
}

/** The link `l` with its company `lc` works on this side: not stopped by anybody, not ended, not switched off for the company or the server. */
const primaryAgentLinkOpenSql = sql`lc.primary_agents_cross_company_enabled
      AND l.person_stopped_at IS NULL AND l.admin_stopped_at IS NULL AND l.ended_reason IS NULL AND l.peer_refusal IS NULL
      AND EXISTS (SELECT 1 FROM instance_settings s
        WHERE s.singleton_key = 'default' AND s.primary_agent_links_enabled AND NOT s.primary_agent_links_stopped)`;

/**
 * The thread of a primary agent link starts with the message that makes it, and liveness recovery leaves it alone, except where
 * a message would otherwise never be read. That is so when all of this holds:
 * - the link works on this side: nobody wants a start after a stop;
 * - a message came in here that this side has not answered (on the sending side none did, and an answered one is done);
 * - no wake is on its way that will read it: still to be asked for, its run is live, or asked for in the last five minutes
 *   (a request older than that without a run never gets one);
 * - the last message was not refused for its person or its agent.
 */
export function primaryAgentLinkThreadAwaitingPersonSql(companyId: SQLWrapper, issueId: SQLWrapper, originKind: SQLWrapper) {
  return sql`${originKind} = ${PRIMARY_AGENT_LINK_ORIGIN_KIND}
    AND ${noUserActivitySql(companyId, issueId)}
    AND NOT EXISTS (SELECT 1 FROM primary_agent_links l JOIN companies lc ON lc.id = l.company_id
      CROSS JOIN LATERAL (SELECT m.wake_state, m.reason FROM primary_agent_link_messages m
        WHERE m.company_id = l.company_id AND m.link_id = l.id AND m.direction = 'inbound'
        ORDER BY m.created_at DESC, m.id DESC LIMIT 1) latest
      WHERE l.company_id = ${companyId} AND l.thread_issue_id = ${issueId} AND ${primaryAgentLinkOpenSql}
        AND NOT (latest.wake_state = 'skipped' AND latest.reason IS NOT NULL AND latest.reason <> 'wake_expired')
        AND EXISTS (SELECT 1 FROM primary_agent_link_messages m JOIN issue_comments mc ON mc.company_id = l.company_id AND mc.id = m.comment_id AND mc.issue_id = l.thread_issue_id
          WHERE m.company_id = l.company_id AND m.link_id = l.id AND m.direction = 'inbound'
            AND NOT EXISTS (SELECT 1 FROM primary_agent_link_messages a
              WHERE a.company_id = l.company_id AND a.link_id = l.id AND a.direction = 'outbound'
                AND a.in_reply_to_message_id = m.message_id AND a.state IN ('delivered', 'not_confirmed')))
        AND NOT EXISTS (SELECT 1 FROM primary_agent_link_messages m
          LEFT JOIN agent_wakeup_requests w ON w.id = m.wake_request_id AND w.company_id = l.company_id
          LEFT JOIN heartbeat_runs r ON r.id = w.run_id AND r.company_id = l.company_id
          WHERE m.company_id = l.company_id AND m.link_id = l.id AND m.direction = 'inbound'
            AND (m.wake_state = 'pending' OR r.status IN ('queued', 'running', 'scheduled_retry')
              OR (w.status IN ('queued', 'claimed', 'deferred_issue_execution') AND w.run_id IS NULL
                AND COALESCE(w.claimed_at, w.created_at) > now() - interval '5 minutes'))))`;
}

/**
 * Whether a stop of the link holds a run that is still waiting to start in its thread. A run for a message always is; any other
 * one is while no person has written there: whoever stopped the link wants no agent to read what came over it.
 */
export async function primaryAgentLinkStopHoldsRun(db: Db, input: { companyId: string; issueId: string; forMessage: boolean }) {
  const [row] = await db.execute<{ held: boolean }>(sql`SELECT NOT (${primaryAgentLinkOpenSql})
      AND (${input.forMessage}::boolean OR ${noUserActivitySql(sql`l.company_id`, sql`l.thread_issue_id`)}) AS held
    FROM primary_agent_links l JOIN companies lc ON lc.id = l.company_id
    WHERE l.company_id = ${input.companyId} AND l.thread_issue_id = ${input.issueId}`);
  return row?.held === true;
}

export function awaitingFirstUserInputSql(companyId: SQLWrapper, issueId: SQLWrapper, originKind: SQLWrapper) {
  return sql`((${onboardingFirstTaskAwaitingUserSql(companyId, issueId, originKind)})
    OR (${voiceConversationAwaitingCallerSql(companyId, issueId, originKind)})
    OR (${primaryAgentLinkThreadAwaitingPersonSql(companyId, issueId, originKind)}))`;
}
