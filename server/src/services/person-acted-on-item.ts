import type { Db } from "@paperclipai/db";
import { sql, type SQL } from "drizzle-orm";

type Item = {
  id: string;
  taskIds: string[];
  requesterIds: string[];
  sourceRunId?: string | null;
};

/**
 * Only looking, or sorting their own lists. An open browser panel says about once a minute that somebody watches. Left out before
 * the ids of an entry are read: these are the most entries by far.
 */
const LOOKS = sql`('issue.read_marked', 'issue.read_unmarked', 'issue.attachment.read', 'issue.break_glass_read',
      'issue.tree_control_previewed', 'issue.kv_labels_updated', 'dot.attachment_read',
      'issue.file_resource_availability', 'issue.file_resource_availability_denied',
      'issue.file_resource_content_read', 'issue.file_resource_content_denied',
      'issue.file_resource_download', 'issue.file_resource_download_denied',
      'issue.file_resource_list', 'issue.file_resource_list_denied',
      'issue.file_resource_resolve', 'issue.file_resource_resolve_denied',
      'provider_trace.redacted_viewed', 'browser.resized', 'browser.viewing', 'audit.exported', 'mcp.event_subscribed', 'mcp.event_unsubscribed',
      'sidebar_preferences.project_order_updated',
      -- Comes with a change of the document, which has an entry of its own.
      'issue.document_annotation_remapped')`;

/** Entries about one item of the Inbox. The entry names it, whatever task it is filed under. */
const INBOX_ENTRY = sql`('attention.closed','attention.claimed','attention.transferred','inbox.dismissed','inbox.restored','inbox.snoozed',
  'decision_triage.updated','decision_retention.archived','decision_retention.revived','decision_retention.keep_updated',
  'decision_queue_item.added','decision_queue_item.removed','decision_training.created','decision_training.read')`;

const UUID = "[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}";

/**
 * The whole exception list for one item, with LOOKS. A new verb, a new field in a
 * change receipt, or an answer we cannot establish was plain counts.
 * In particular, never exempt a family of verbs by prefix.
 */
function saysNothing(companyId: string, userId: string, agentId: string, runId: string, chatId: string, item: Item, since: SQL) {
  return sql`coalesce(
    -- Opening a Markdown file makes the document that it is read in. A change of the file has its own entry.
    (act.action in ('issue.document_created','issue.document_updated') and act.d -> 'artifactReviewDocument' = 'true'::jsonb)
    -- Triage bumps a version even when the person saved identical values.
    or (act.action = 'decision_triage.updated' and exists (
      select 1 from decision_triage_events e where e.company_id = ${companyId}::uuid
        and e.source_kind = act.d ->> 'sourceKind' and e.source_id = ${item.id}
        and e.actor_type = 'user' and e.actor_user_id = ${userId} and e.action = 'triage.updated'
        and e.details -> 'version' = act.d -> 'version'
        and e.details -> 'previousDecideBy' = e.details -> 'decideBy'
        and e.details -> 'previousSnoozedUntil' = e.details -> 'snoozedUntil'))
    or (act.action = 'issue.feedback_vote_saved' and act.d ->> 'vote' = 'up' and act.d -> 'hasReason' = 'false'::jsonb)
    -- Side effects of a plain done, not the person's own archive or dismissal.
    or (act.action = 'issue.inbox_archived' and act.d ->> 'source' = 'issue_status_done')
    or (act.action = 'issue.thread_interaction_expired' and act.d ->> 'source' = 'issue.status_transition.issue_closed'
      and act.d #>> '{result,outcome}' = 'issue_closed')
    or (act.action = 'issue.completed' and act.d - array['claimEpoch','fromStatus','toStatus'] = '{}'::jsonb)
    or (act.action = 'issue.updated' and not act.d ?| array['source','resumeIntent','reviewInteractionId','interruptedRunId','workspaceChange']
      and case
        -- PATCH records what actually changed, including {} for an ignored or identical request.
        when jsonb_typeof(act.d -> 'changes') = 'object' then
          (act.d -> 'changes') - array['priority','labelIds','kvLabels'] = '{}'::jsonb
          or (act.d #>> '{changes,status,to}' = 'done' and
            (act.d -> 'changes') - array['priority','labelIds','kvLabels','status','statusVersion','completedAt'] = '{}'::jsonb)
        -- A plugin that acts for them names the changes under patch.
        when jsonb_typeof(act.d -> 'patch') = 'object' and act.d ? 'initiatingUserId' then
          (act.d -> 'patch') - array['priority','labelIds','kvLabels'] = '{}'::jsonb
          or (act.d #>> '{patch,status}' = 'done' and (act.d -> 'patch') - array['priority','labelIds','kvLabels','status'] = '{}'::jsonb)
        -- The headless status route records the two statuses instead.
        else act.d ->> 'status' = 'done' and act.d - array['identifier','status','previousStatus'] = '{}'::jsonb
      end)
    -- The approval route also attributes the resulting wake receipts to
    -- the decider. They are not separate clicks; test the decision itself.
    or act.action in ('approval.requester_wakeup_queued','approval.requester_wakeup_failed',
      'approval.review_path_wakeup_queued','approval.review_path_wakeup_failed')
    -- The same for a yes to a hire, and for one that connects the project's repositories: the approval or the card says what it was.
    or (act.action = 'agent.approved' and act.d ->> 'approvalId' is not null and act.subject <> all(${sql.param(item.requesterIds)}::text[]))
    or (act.action = 'project.git_authorized' and exists (select 1 from issue_thread_interactions c
      where c.company_id = ${companyId}::uuid and c.payload #>> '{projectGitAuthorization,projectId}' = act.subject
        and c.status = 'accepted' and c.resolved_by_user_id = ${userId} and c.resolved_at >= ${since}))
    -- A message that interrupts the chat's last turn is the one that this turn began with; a later one refuses before this check.
    or (act.action = 'heartbeat.cancelled' and act.d ->> 'source' = 'issue_comment_interrupt' and act.d ->> 'issueId' = ${chatId})
    -- What they answer to this turn itself goes into it, or ends it for all items (person-decided-since.ts).
    or (act.action = 'heartbeat.runtime_request_resolution_queued' and act.subject = ${runId})
    or (act.action = 'approval.approved' and act.subject <> ${item.id} and exists (
      select 1 from approvals a
      where a.company_id = ${companyId}::uuid and a.id::text = act.subject
        and exists (select 1 from issue_approvals sibling where sibling.company_id = a.company_id
          and sibling.approval_id = a.id and sibling.issue_id = any(${sql.param(item.taskIds)}::uuid[]))
        and a.status = 'approved' and a.decided_by_user_id = ${userId}
        and coalesce(btrim(a.decision_note), '') = '' and a.created_at < ${since}
        and not exists (select 1 from activity_log sent
          where sent.company_id = a.company_id and sent.entity_type = 'approval' and sent.entity_id = a.id::text
            and sent.action = 'approval.resubmitted' and sent.created_at >= ${since})))
    or (act.action = 'issue.thread_interaction_accepted' and exists (
      select 1 from issue_thread_interactions c
      where c.company_id = ${companyId}::uuid and c.issue_id::text = act.subject and c.issue_id = any(${sql.param(item.taskIds)}::uuid[])
        and c.id::text = act.d ->> 'interactionId' and c.id <> ${item.id}::uuid
        and c.kind = 'request_confirmation' and c.status = 'accepted' and c.resolved_by_user_id = ${userId}
        and c.result ->> 'outcome' = 'accepted' and c.result - array['version','outcome'] = '{}'::jsonb
        and ((c.created_by_agent_id = ${agentId}::uuid and c.source_run_id = ${runId}::uuid)
          or (c.created_at < ${since} and not exists (select 1 from activity_log changed
            where changed.company_id = c.company_id and changed.entity_type = 'issue' and changed.entity_id = c.issue_id::text
              and changed.action = 'issue.thread_interaction_updated' and changed.details ->> 'interactionId' = c.id::text
              and changed.created_at >= ${since})))))
    , false)`;
}

type Act = { action: string; above: boolean; asked: boolean; onTask: boolean; elsewhere: boolean };

// These are descriptions, never a list of what to refuse. No title, identifier,
// reason or other caller-controlled text from the log goes back to the agent.
function describe({ action, above, asked, onTask, elsewhere }: Act) {
  if (elsewhere && !asked) return "wrote or did something on another task that names this item";
  const task = above ? "a task above this item" : "this item's task";
  const run = asked ? "the run that asked" : onTask ? `a run on ${task}` : "a run of the agent that asked";
  switch (action) {
    case "decision_triage.updated": return "changed when to decide this item in the Inbox";
    case "decision_retention.archived": return "archived this item in the Inbox";
    case "decision_retention.revived": return "restored this item in the Inbox";
    case "attention.closed": return "put this item away in the Inbox";
    case "attention.transferred": return "handed this item on in the Inbox";
    case "attention.claimed": return "claimed this item in the Inbox";
    case "inbox.dismissed": return "dismissed this item in the Inbox";
    case "inbox.restored": return "restored this item in the Inbox";
    case "inbox.snoozed": return "put this item off in the Inbox";
    case "decision_queue_item.removed": return "took this item out of a queue";
    case "decision_queue_item.added": return "put this item in a queue";
    case "issue.inbox_archived": return `archived ${task} in the Inbox`;
    case "issue.comment_deleted": return `deleted a comment on ${task}`;
    case "issue.comment_added": return `wrote on ${task}`;
    case "issue.tree_hold_created": return `paused or cancelled ${task}`;
    case "issue.tree_hold_released": return `released a hold on ${task}`;
    case "issue.cancelled": return `cancelled ${task}`;
    case "issue.attachment_added": return `added a file to ${task}`;
    case "issue.work_product_created": return `added work to ${task}`;
    case "issue.reviewers_updated": return `changed the reviewers of ${task}`;
    case "issue.blockers_updated": return `changed what blocks ${task}`;
    case "issue.retry_requested": return `asked to retry ${task}`;
    case "issue.feedback_vote_saved": return `gave feedback on ${task}`;
    case "issue.thread_interaction_item_verdicts_submitted": return `gave a verdict on ${task}`;
    case "issue.thread_interaction_decision_submitted": return `made a choice on ${task}`;
    case "issue.thread_interaction_skipped": return `skipped a question on ${task}`;
    case "issue.thread_interaction_dismissed": return `dismissed a card on ${task}`;
    case "issue.thread_interaction_withdrawn": return `withdrew a card on ${task}`;
    case "issue.thread_interaction_rejected": return `rejected a card on ${task}`;
    case "issue.thread_interaction_answered": return `answered a question on ${task}`;
    case "issue.thread_interaction_accepted": return `accepted a card on ${task}`;
    case "approval.comment_added": return "commented on a related approval";
    case "approval.rejected": return "rejected a related approval";
    case "approval.revision_requested": return "asked for a related approval to be revised";
    case "approval.approved": return "approved another request on the task";
    case "decision.dismissed": return "dismissed a related decision";
    case "decision.decided": case "decision.effect_executed": return "made a decision about this work";
    case "tool_request.declined": return `declined a tool request on ${task}`;
    case "agent.paused": return "paused the agent that asked";
    case "agent.terminated": return "terminated the agent that asked";
    case "heartbeat.stop_requested": case "heartbeat.cancelled": return `stopped ${run}`;
    case "chat.stop_requested": case "chat.slack_session_stopped": case "chat.slack_session_stop_filtered": return "stopped work from a connected chat";
    case "issue.session_goal_changed": return `changed the goal of an agent's session on ${task}`;
    case "issue_access_grant.created": return `gave somebody access to ${task}`;
    case "issue_access_grant.revoked": return `took somebody's access to ${task} away`;
    case "project.access_member_added": return "gave somebody access to the project";
    case "project.access_member_removed": return "took somebody's access to the project away";
    case "budget.policy_upserted": return "set a budget that covers this work";
    case "budget.incident_resolved": return "decided about a budget that covers this work";
    default:
      if (action.startsWith("issue.thread_interaction_")) return `acted on a card on ${task}`;
      if (action.startsWith("approval.")) return "changed a related approval";
      if (action.startsWith("agent.") && asked) return "changed the agent that asked";
      if (action.startsWith("heartbeat.")) return `acted on ${run}`;
      if (action.startsWith("project.")) return "changed the project";
      if (action.startsWith("issue.")) return `changed ${task}`;
      return "acted on this item or the work it concerns";
  }
}

/**
 * Check again under the answer lock. Work from the linked tasks up, never
 * down or sideways. Return at most one safe description.
 *
 * Every entry under the person's name since the message is read, of whatever kind, and
 * the ids that it holds decide: as its subject or anywhere in its details. It counts when
 * - its subject is one of the item's ids: the item, its tasks and those above, their projects, approvals and
 *   decisions, the agent and the run that asked, and any run of those tasks;
 * - it names the item itself, wherever it stands;
 * - it names one of those ids, and doesn't stand on another task, approval, decision or run: what they do
 *   there can name the task above it or the agent that asked, and is still about that other work;
 * - it stands on none of these and names the run that asked, whatever task that run was on: a Stop in a connected chat.
 * So a kind of entry that a later build adds counts, unless somebody puts it on the short list.
 */
export async function personActedOnItem(
  db: Db,
  input: { companyId: string; forUserId: string; agentId: string; runId: string; chatId: string; sentAt: string; commentIds: string[] },
  item: Item,
): Promise<string | null> {
  const { companyId, forUserId: user, agentId, runId, chatId } = input;
  // Bind the cutoff as a value: the time index matters on a long company log.
  const since = sql`${input.sentAt}::timestamptz`;
  const opening = sql`${sql.param(input.commentIds)}::text[]`;
  const company = sql`${companyId}::uuid`;
  const roots = sql`${sql.param(item.taskIds)}::uuid[]`;
  const [act] = await db.execute<Act>(sql`
    with recursive tasks as (
      select id, parent_id, privacy_parent_issue_id, project_id, status, cancelled_at from issues
        where company_id = ${company} and id = any(${roots})
      union
      select p.id, p.parent_id, p.privacy_parent_issue_id, p.project_id, p.status, p.cancelled_at
        from tasks t join issues p on p.company_id = ${company} and p.id = t.parent_id
    ), sharing(id, above) as (
      -- Who may see a private task also hangs on the task that it was made from.
      select id, privacy_parent_issue_id from tasks
      union
      select p.id, p.privacy_parent_issue_id from sharing s join issues p on p.company_id = ${company} and p.id = s.above
    ), linked(id) as (
      select l.approval_id from issue_approvals l where l.company_id = ${company} and l.issue_id in (select id from tasks)
    ), asking_runs(id) as (
      select ${item.sourceRunId ?? null}::uuid
      union all
      select sent.run_id from activity_log sent where sent.company_id = ${company}
        and sent.entity_type = 'approval' and sent.entity_id = ${item.id}
        and sent.action in ('approval.created','approval.resubmitted') and sent.run_id is not null
    ), theirs as materialized (
      select l.id, l.action, l.entity_type, l.entity_id, l.details as d from activity_log l
      where l.company_id = ${company} and l.created_at >= ${since} and l.action not in ${LOOKS}
        and ((l.actor_type = 'user' and l.actor_id = ${user})
          -- A plugin that does it in their name.
          or (l.actor_type = 'plugin' and l.details ->> 'initiatingUserId' = ${user}))
        and not coalesce(l.action = 'issue.comment_added' and l.details ->> 'commentId' = any(${opening}), false)
        -- Most of a long log is about other tasks. There only an entry that names the item itself can count.
        and (l.entity_type <> 'issue' or l.entity_id in (select id::text from tasks) or strpos(lower(l.details::text), ${item.id}) > 0)
    ), named(entry, id) as materialized (
      select distinct t.id, found[1]::uuid from theirs t,
        lateral regexp_matches(lower(concat_ws(' ', t.entity_id, t.d::text)), ${UUID}, 'g') found
    ), runs(id, issue_id) as materialized (
      -- Read from the entries: a task can have thousands of runs.
      select r.id, coalesce(r.native_issue_id::text, r.issue_id::text, nullif(r.context_snapshot ->> 'issueId', ''),
          nullif(r.context_snapshot ->> 'taskId', ''))
        from heartbeat_runs r where r.company_id = ${company} and r.id in (select id from named)
    ), ids(id) as materialized (
      select id from tasks union select project_id from tasks union select id from linked union select id from asking_runs
      union select ${item.id}::uuid union select unnest(${sql.param(item.requesterIds)}::uuid[])
      union select id from runs where issue_id in (select id::text from tasks)
      union select d.id from decisions d where d.company_id = ${company} and d.id in (select id from named)
        and d.origin_issue_id in (select id from tasks)
    ), hits(entry, item, asking) as materialized (
      select n.entry, bool_or(n.id = ${item.id}::uuid), bool_or(n.id in (select id from asking_runs)) from named n
        where n.id in (select id from ids) group by n.entry
    ), acts(action, subject, d, place) as materialized (
      select t.action, t.entity_id, t.d, case t.entity_type when 'issue' then t.entity_id when 'issue_access_grant' then t.d ->> 'issueId' when 'heartbeat_run' then run.issue_id end
      from theirs t left join hits on hits.entry = t.id left join runs run on t.entity_type = 'heartbeat_run' and run.id::text = lower(t.entity_id)
      where (hits.item or lower(t.entity_id) in (select id::text from ids)
          or (t.entity_type = 'issue_access_grant' and t.d ->> 'issueId' in (select id::text from sharing))
          -- A budget of the whole company stops the agent that asked too.
          or (t.entity_type in ('budget_policy','budget_incident') and t.d ->> 'scopeId' = ${companyId})
          or (hits.entry is not null and case
            when t.entity_type in ('issue','approval','decision') then false
            when t.entity_type = 'heartbeat_run' then run.issue_id is null
            else coalesce(hits.asking, false)
              or coalesce(coalesce(t.d ->> 'issueId', t.d ->> 'sourceIssueId', t.d ->> 'originIssueId') in (select id::text from tasks), true) end))
        -- What they did about another item in the Inbox is about that one, also when it is filed under this task.
        and not coalesce(t.action in ${INBOX_ENTRY} and not hits.item
          and coalesce(t.d ->> 'sourceId', substring(lower(coalesce(t.d ->> 'itemKey', t.entity_id)) from ${`${UUID}$`})) not in (select id::text from tasks), false)
      union all
      -- Decisions and archive proposals are executed by the system. Attribute
      -- only those effects, not everything done on behalf of a responsible user.
      select l.action, l.entity_id, l.details, null from activity_log l
      where l.company_id = ${company} and l.created_at >= ${since} and l.actor_type = 'system' and (
        (l.action = 'decision.effect_executed' and l.details ->> 'decidedByUserId' = ${user}
          and l.details ->> 'targetIssueId' in (select id::text from tasks)
          and not exists (select 1 from decisions earlier where earlier.company_id = l.company_id
            and earlier.id::text = l.entity_id and earlier.decided_at < ${since}))
        or (l.action = 'decision_retention.archived' and l.actor_id = 'decision-archive-proposal'
          and l.responsible_user_id = ${user} and l.entity_id = ${item.id}))
      union all
      select case when d.metadata ->> 'dismissed' = 'true' then 'decision.dismissed' else 'decision.decided' end, d.id::text, null, null
        from decisions d where d.company_id = ${company} and d.decided_by_user_id = ${user} and d.decided_at >= ${since}
          and (d.origin_issue_id in (select id from tasks) or exists (
            select 1 from decision_target_issues target where target.company_id = d.company_id
              and target.decision_id = d.id and target.issue_id in (select id from tasks)))
      union all
      select 'issue.comment_added', c.issue_id::text, null, null from issue_comments c
        where c.company_id = ${company} and c.issue_id in (select id from tasks)
          and c.author_user_id = ${user} and c.author_agent_id is null and c.derived_author_agent_id is null
          and greatest(c.created_at, c.updated_at) >= ${since} and c.deleted_at is null and c.id::text <> all(${opening})
      union all
      select 'approval.comment_added', n.approval_id::text, null, null from approval_comments n
        where n.company_id = ${company} and n.approval_id in (select id from linked)
          and n.author_user_id = ${user} and n.author_agent_id is null and greatest(n.created_at, n.updated_at) >= ${since}
      union all
      select 'approval.' || a.status, a.id::text, null, null from approvals a
        where a.company_id = ${company} and a.id in (select id from linked)
          and a.decided_by_user_id = ${user} and a.decided_at >= ${since}
      union all
      select 'issue.thread_interaction_' || c.status, c.issue_id::text, jsonb_build_object('interactionId',c.id), null
        from issue_thread_interactions c where c.company_id = ${company} and c.issue_id in (select id from tasks)
          and c.resolved_by_user_id = ${user} and c.resolved_at >= ${since}
          and c.result ->> 'outcome' is distinct from 'issue_closed'
      union all
      -- With a card the card says it. Without one nothing is logged.
      select 'tool_request.declined', r.issue_id::text, null, null from tool_action_requests r
        where r.company_id = ${company} and r.issue_id in (select id from tasks) and r.status in ('rejected','cancelled')
          and r.decided_by_user_id = ${user} and r.decided_at >= ${since}
      union all
      select 'issue.tree_hold_created', m.issue_id::text, null, null from issue_tree_holds h
        join issue_tree_hold_members m on m.company_id = h.company_id and m.hold_id = h.id
        where h.company_id = ${company} and h.created_by_user_id = ${user} and h.created_at >= ${since}
          and m.issue_id in (select id from tasks) and (not m.skipped or coalesce(btrim(h.reason), '') <> '')
      union all
      -- A cancellation can precede its log (in particular during a run stop).
      -- A cancellation known to be someone else's is not this person's act.
      select 'issue.cancelled', t.id::text, null, null from tasks t
        where t.status = 'cancelled' and t.cancelled_at >= ${since}
          and not exists (select 1 from activity_log other where other.company_id = ${company}
            and other.created_at >= ${since} and (
              (other.entity_type = 'issue' and other.entity_id = t.id::text
                and (other.action in ('issue.cancelled','issue.tree_cancel_status_updated')
                  or (other.action = 'issue.updated' and other.details ->> 'status' = 'cancelled')))
              or (other.action = 'decision.effect_executed' and other.details ->> 'targetIssueId' = t.id::text)))
    )
    select case when act.action = 'issue.updated' and act.d ->> 'status' = 'cancelled' then 'issue.cancelled'
                when act.action = 'attention.closed' and act.d ->> 'mode' = 'snooze' then 'inbox.snoozed'
                else act.action end as action,
      coalesce(act.place, act.subject) in (select id::text from sharing where not (id = any(${roots}))) as above,
      act.subject in (select id::text from asking_runs) or act.subject = any(${sql.param(item.requesterIds)}::text[]) as asked,
      act.place is not null as "onTask", coalesce(act.place not in (select id::text from sharing), false) as elsewhere
    from acts act where not ${saysNothing(companyId, user, agentId, runId, chatId, item, since)}
    limit 1`);
  return act ? `The person ${describe(act)}, so this item stays theirs until they write again in this chat.` : null;
}
