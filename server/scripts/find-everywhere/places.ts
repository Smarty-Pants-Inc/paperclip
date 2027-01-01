import { sql, type SQL } from "drizzle-orm";
import { type Reader, ident, list } from "./database.js";
import { type Links } from "./scope.js";

// Ordered edges, not a recursive foreign-key crawl. In particular, following
// agent_id, project_id or an attachment's issue_id backwards would sweep in
// unrelated conversations. A leaf still follows its direct task/run columns.
type Edges = Record<string, string>;
type Rule = { via?: Edges; collect?: Edges };
const via = (via: Edges, collect?: Edges): Rule => ({ via, collect });
const collect = (collect: Edges): Rule => ({ collect });
const details = {
  "details.runId": "run", "details.invocationId": "invocation", "details.issueId": "issue",
  "details.commentId": "comment", "details.attachmentId": "attachment", "details.documentId": "document",
  "details.interactionId": "interaction", "details.assetId": "asset", "details.taskId": "issue",
};
const source = via({ source_id: "entity" });
const document = via({ document_id: "document" });
export const places: Record<string, Rule> = {
  issues: via({ id: "issue" }, { execution_workspace_id: "workspace" }),
  // No event_type filter: turn.submitted contains input, not just diagnostics.
  heartbeat_run_events: {},
  native_run_results: {},
  native_run_finalizations: {},
  native_runner_checkpoints: {},
  work_assessments: {},
  status_decisions: collect({ id: "statusDecision" }),
  status_decision_effects: via({ decision_id: "statusDecision" }),
  completion_contracts: via({ id: "contract" }),
  agent_commentary: {},
  agent_instruction_revisions: {},
  agent_instruction_working_copies: {},
  agent_runtime_state: {},
  agent_task_sessions: collect({ id: "agentSession" }),
  agent_session_goal_actions: via({ session_id: "agentSession" }),
  heartbeat_run_watchdog_decisions: {},
  run_identity_contexts: {},
  issue_comments: via({ id: "comment" }, { id: "comment" }),
  issue_attachments: via({ id: "attachment", issue_comment_id: "comment" }, { id: "attachment", asset_id: "asset" }),
  issue_work_products: collect({ id: "product" }),
  issue_thread_interactions: via({ source_comment_id: "comment", "origin_comment_ids[]": "comment" }, { id: "interaction" }),
  issue_question_response_deliveries: via({ interaction_id: "interaction" }),
  issue_thread_interaction_idempotency_keys: via({ interaction_id: "interaction" }),
  issue_connection_content_deletions: via({ "scope.runIds[]": "run" }),
  issue_plan_decompositions: via({ accepted_interaction_id: "interaction" }),
  issue_execution_decisions: collect({ id: "executionDecision" }),
  issue_create_idempotency_keys: {},
  issue_batch_idempotency_keys: via({ "response_payload.tasks[].id": "issue" }),
  issue_recovery_actions: {},
  issue_tree_hold_members: {},
  issue_tree_holds: {},
  issue_watchdogs: {},
  issue_relations: {},
  issue_reference_mentions: via({ source_record_id: "entity" }),
  external_object_mentions: via({ source_record_id: "entity" }),
  issue_requirement_links: collect({ record_requirement_id: "requirement" }),
  record_requirements: via({ id: "requirement" }),
  record_issue_links: {},
  records: via({ document_id: "document" }, { id: "record" }),
  record_changes: via({ record_id: "record" }),
  record_attachments: via({ asset_id: "asset" }),
  case_issue_links: {},
  cases: collect({ id: "case" }),
  case_events: via({ case_id: "case" }),
  case_attachments: via({ asset_id: "asset" }),
  case_documents: document,
  routine_documents: document,
  pipeline_case_documents: document,
  pipeline_documents: document,
  case_handoffs: via({ comment_id: "comment" }, { wakeup_request_id: "wake" }),
  pipeline_case_issue_links: {},
  pipeline_cases: {},
  pipeline_case_events: {},
  pipeline_automation_executions: {},
  status_cards: via({ "mentioned_issue_ids[]": "issue", document_id: "document" }, { id: "card" }),
  status_card_updates: via({ card_id: "card" }),
  summary_slots: document,
  issue_documents: via({ document_id: "document" }, { document_id: "document" }),
  document_revisions: via({ document_id: "document" }, { document_id: "revised", id: "revision" }),
  documents: via({ id: "document", latest_revision_id: "revision" }),
  document_annotation_threads: via({ document_id: "document" }, { id: "thread" }),
  document_annotation_anchor_snapshots: via({ document_id: "document", thread_id: "thread", from_revision_id: "revision", to_revision_id: "revision" }),
  document_annotation_comments: via({ document_id: "document", thread_id: "thread", issue_comment_id: "comment" }, { id: "annotation" }),
  document_annotation_comment_reactions: via({ comment_id: "annotation" }),
  tool_invocations: collect({ id: "invocation", result_artifact_id: "asset" }),
  tool_action_requests: via({ invocation_id: "invocation", interaction_id: "interaction" }, { id: "action", approval_id: "approval" }),
  tool_action_deliveries: via({ action_request_id: "action", interaction_id: "interaction" }),
  tool_call_events: via({ invocation_id: "invocation", action_request_id: "action" }),
  tool_mcp_app_views: via({ invocation_id: "invocation" }),
  tool_mcp_elicitations: via({ invocation_id: "invocation" }),
  tool_mcp_tasks: via({ invocation_id: "invocation", last_invocation_id: "invocation" }),
  tool_access_audit_events: via(details),
  tool_gateway_sessions: {},
  tool_mcp_gateways: {},
  tool_runtime_slots: {},
  connection_token_issuances: {},
  connection_intent_deliveries: via({ interaction_id: "interaction" }),
  company_secret_proposals: via({ interaction_id: "interaction" }),
  issue_approvals: collect({ approval_id: "approval" }),
  approvals: via({ id: "approval" }),
  approval_comments: via({ approval_id: "approval" }),
  decision_bundles: {},
  decision_target_issues: collect({ decision_id: "decision" }),
  decisions: via({ id: "decision" }, { id: "decision" }),
  decision_effect_executions: via({ decision_id: "decision" }),
  decision_training_examples: via({ source_id: "entity", "snapshot.runs[].id": "run", "snapshot.comments[].id": "comment" }),
  decision_invocations: {},
  prompt_injection_invocations: via({ tool_invocation_id: "invocation" }),
  decision_archive_notification_outbox: source,
  decision_queue_items: source,
  decision_queues: {},
  decision_retention: source,
  decision_triage: source,
  decision_triage_events: source,
  user_attention_scores: source,
  user_decision_behavior_events: source,
  feedback_votes: via({ target_id: "entity" }, { id: "vote" }),
  feedback_exports: via({
    target_id: "entity", feedback_vote_id: "vote", "payload_snapshot.target.createdByRunId": "run",
    "payload_snapshot.bundle.agentContext.runtime.sourceRun.id": "run",
    "payload_snapshot.bundle.issueContext.items[].id": "entity",
  }),
  chat_conversations: collect({ id: "chat" }),
  chat_message_links: via({ comment_id: "comment", conversation_id: "chat" }, { publication_id: "publication", delivery_id: "delivery" }),
  chat_publications: via({ id: "publication", comment_id: "comment", conversation_id: "chat" }, { id: "publication" }),
  chat_github_reviews: collect({ delivery_id: "delivery" }),
  chat_deliveries: via({ id: "delivery", conversation_id: "chat" }, { id: "delivery" }),
  chat_actions: via({ delivery_id: "delivery", conversation_id: "chat" }),
  chat_completion_deliveries: via({ response_comment_id: "comment" }),
  chat_task_handoffs: {},
  chat_teams_file_transfers: via({ comment_id: "comment", attachment_id: "attachment" }),
  chat_voice_sessions: collect({ id: "voice" }),
  chat_voice_inbound_calls: via({ session_id: "voice" }),
  chat_voice_replies: via({ session_id: "voice" }),
  chat_voice_reports: via({ session_id: "voice" }),
  chat_voice_tool_calls: via({ session_id: "voice" }),
  email_messages: via({ conversation_id: "chat", "attachment_ids[]": "attachment" }),
  email_sends: via({ publication_id: "publication" }),
  fast_response_requests: via({ comment_id: "comment", source_comment_id: "comment", delivery_id: "delivery" }),
  primary_agent_links: {},
  primary_agent_link_messages: via({ comment_id: "comment" }, { wake_request_id: "wake", message_id: "message" }),
  primary_agent_link_audit_events: via({ message_id: "message" }),
  agent_wakeup_requests: via({
    id: "wake", "payload.issueId": "issue", "payload.taskId": "issue", "payload.runId": "run",
    "payload.originCommentIds[]": "comment", "payload.wakeCommentId": "comment",
    "payload.commentId": "comment", "payload.issueCommentId": "comment", "payload.interactionId": "interaction",
    "payload._paperclipWakeContext.issueId": "issue", "payload._paperclipWakeContext.taskId": "issue",
  }),
  browser_use_sessions: collect({ id: "browser" }),
  browser_use_runs: via({ session_id: "browser", invocation_id: "invocation" }),
  browser_use_browsers: via({ session_id: "browser" }),
  dot_runner_assignments: collect({ id: "dot" }),
  dot_mailbox_items: via({ assignment_id: "dot" }),
  dot_runner_operations: via({ assignment_id: "dot" }),
  grok_bot_dispatches: via({ assignment_id: "dot" }),
  muse_runner_assignments: collect({ id: "muse" }),
  muse_mailbox_items: via({ assignment_id: "muse" }),
  muse_input_deliveries: via({ assignment_id: "muse" }),
  muse_runner_operations: via({ assignment_id: "muse" }),
  external_agent_holds: {},
  company_onboarding_seeds: {},
  company_skill_test_runs: {},
  coordination_dependency_edges: {},
  responsibility_links: {},
  responsibility_dashboard_versions: via({ interaction_id: "interaction" }),
  routine_runs: {},
  routines: {},
  routine_revisions: {},
  scheduled_board_posts: {},
  board_events: via({ "payload.commentId": "comment", "payload.runId": "run" }),
  plugin_entities: via({ scope_id: "entity" }),
  plugin_availability_notifications: {},
  budget_resume_claims: {},
  budget_run_attempts: {},
  budget_reservations: {},
  billing_invoice_lines: {},
  cost_events: {},
  finance_events: {},
  run_usage_receipts: {},
  secret_access_events: {},
  execution_admissions: {},
  sandbox_creation_operations: collect({ execution_workspace_id: "workspace" }),
  environment_leases: via({ "metadata.nativeHarnessBackup.normalizedSessionId": "session" }, { execution_workspace_id: "workspace", "metadata.nativeHarnessBackup.sessionScopeSha256": "scope" }),
  workspace_runtime_services: {},
  workspace_operations: collect({ id: "operation", execution_workspace_id: "workspace", log_ref: "operationLog",
    "metadata.conversationObject.objectKey": "object" }),
  execution_workspaces: via({ id: "workspace" }, { id: "workspace" }),
  execution_workspace_repositories: {},
  execution_workspace_repository_access: {},
  execution_workspace_runtime_leases: {},
  execution_workspace_snapshots: via({ source_operation_id: "operation", execution_workspace_id: "workspace" },
    { object_key: "object", execution_workspace_id: "snapshotWorkspace" }),
  execution_workspace_restore_points: via({ execution_workspace_id: "workspace" }, { object_key: "object" }),
  native_harness_backups: via({ scope_digest: "scope", run_id: "sessionRun" }, { run_id: "backupRun", scope_digest: "scope", "reference.objectKey": "object", id: "backup" }),
  native_provider_artifact_references: via({ backup_id: "backup" }, { artifact_id: "artifact" }),
  native_provider_artifacts: via({ id: "artifact" }, { "reference.objectKey": "object" }),
  provider_trace_records: collect({ trace_ref: "trace" }),
  runner_api_response_reservations: via({ asset_id: "asset" }, { asset_id: "asset", pending_delete_object_key: "object" }),
  mcp_attachment_uploads: via({ attachment_id: "attachment" }, { object_key: "object" }),
  assets: via({ id: "asset" }, { object_key: "object", provider: "provider" }),
  stored_object_deletions: via({ object_key: "queued" }),
  activity_log: via({ entity_id: "entity", ...details }, { id: "activity" }),
  mcp_event_subscriptions: collect({ id: "subscription" }),
  mcp_event_deliveries: via({ subscription_id: "subscription", activity_id: "activity" }),
  mcp_mutation_receipts: via({ "result.issueId": "issue", "result.id": "entity", "result.taskId": "issue" }),
};

// On versions with sealed events the notes are additional evidence, never
// prerequisites for listing the run's prefix.
export const sealed = ["heartbeat_run_event_copies", "heartbeat_run_event_shortenings"];
export const noWords: Record<string, string> = {
  process_work_claims: "Transfer/plugin job ids, not heartbeat runs.",
  automatic_run_brakes: "Company circuit breaker state and probe bookkeeping.",
  ai_connection_task_pins: "Routing affinity, not session contents.",
  issue_access_grants: "Principal, grant source and revocation only.",
  issue_inbox_archives: "Per-reader archive markers.",
  issue_labels: "Join keys only.",
  issue_read_states: "Read cursor only.",
  issue_recovery_deferrals: "Queue name and due time only.",
  person_read_tracked_runs: "Read claim timestamp only.",
  person_scoped_reads: "First-read source and time only.",
  person_stop_receipts: "Run id only.",
  smoke_run_steps: "References smoke_runs, not heartbeat_runs.",
  task_content_withdrawals: "Last withdrawal time only.",
  tool_oauth_states: "OAuth handshake state, not a tool response.",
  user_recent_tasks: "Navigation history only.",
};

const directRun = /^(?:run|(?:heartbeat|execution|last|created_by|derived_created_by|source|originating|origin|target|owner|actor|active|started_by|updated_by|released_by|added_by|archived_by|set_by|resolved_by)_run)_id$/;
const directTask = /^(?:(?:source|origin|work|owner|thread|intake|requested|requested_by|generation|generating|execution|linked|evaluation|watch|root|approval|target|recovery|related|watchdog)_)?(?:issue|task)_id$|^task_key$/;

function field(path: string) {
  const [col, ...parts] = path.split(".");
  return parts.length ? sql`${ident(col!)} #>> string_to_array(${parts.join(".")}, '.')` : ident(col!);
}

function match(path: string, values: string[]): SQL {
  if (path.includes("[]")) {
    const [column, child] = path.split("[]");
    const [name, ...parts] = column!.split(".");
    const json = parts.length ? sql`${ident(name!)} #> string_to_array(${parts.join(".")}, '.')` : ident(name!);
    if (child === ".id") return sql`exists (select 1 from jsonb_array_elements(case when jsonb_typeof(${json}) = 'array' then ${json} end) e where e->>'id' in (${list(values)}))`;
    return sql`${json} ?| array[${list(values)}]::text[]`;
  }
  if (values.length > 256) return sql`${field(path)}::text in (select jsonb_array_elements_text(${JSON.stringify(values)}::jsonb))`;
  return sql`${field(path)} in (${list(values)})`;
}

export async function collectRows(reader: Reader, links: Links) {
  const company = reader.report.target.company;
  for (const run of links.get("run")) links.add("sessionRun", run);
  const fromRun = !links.get("issue").length && links.get("run").length > 0;
  // For a run-created revision, follow its links without sweeping in every
  // other revision. The latest body is matched separately by revision id.
  const rules = Object.entries(places).filter(([name]) => name !== "stored_object_deletions" && !(fromRun && name === "issue_documents"));
  if (fromRun) rules.push(["issue_documents", via({ document_id: "revised" })]);
  // Include keys from optional ledgers when looking for queued objects.
  for (const table of sealed) if (reader.shapes.has(table)) rules.push([table, collect({ object_key: "object" })]);
  rules.push(["stored_object_deletions", places.stored_object_deletions!]);
  for (const [table, rule] of rules) {
    const { columns } = reader.shape(table);
    const edges: Edges = { ...rule.via };
    if (table !== "issues") for (const key of columns) {
      if (directRun.test(key) && !(key in edges)) edges[key] = "run";
      if (directTask.test(key)) edges[key] = "issue";
    }
    const tests: SQL[] = [];
    for (const [path, link] of Object.entries(edges)) {
      const values = link === "entity"
        ? ["issue", "run", "comment", "interaction", "document", "product", "attachment", "invocation", "asset", "decision", "executionDecision", "approval", "revision", "annotation"].flatMap(k => links.get(k))
        : link === "queued"
          ? [...links.get("object"), ...links.get("log"), ...links.get("run").flatMap(r => [r, `${company}/workspace-recovery/conversations/${r}`])]
          : links.get(link);
      if (values.length) tests.push(match(path, values));
    }
    if (!tests.length) continue;
    const refs = Object.fromEntries(Object.entries(rule.collect ?? {}).map(([path, key]) => [key, field(path)]));
    for await (const row of reader.rows(table, sql.join(tests, sql` or `), refs)) {
      if (table === "native_harness_backups") {
        const owner = reader.report.turns.get(row.refs.backupRun!);
        if (owner && owner !== links.group) continue;
        const key = `${company}/native-harness-backups/${row.refs.scope}/${row.refs.backup}.pchn`;
        if (owner) reader.report.saves.set(key, owner);
        links.add("object", key);
      }
      reader.record(links.group, table, row);
      for (const [key, value] of Object.entries(row.refs)) links.add(key, value);
    }
  }
}
