/**
 * Fork: a fixed name for every known reason why the close of a warm session fails, for its run event and log lines. An error's
 * text can carry paths, addresses or provider output, so only names from this file go out, never the text.
 *
 * `failureKind` answers what happened, in few words. `failureCode` is the exact place. What no list knows is kind `other` with
 * the code `unforeseen_<error class>`; the stage stands beside it. The test walks every road to this place, and fails when an
 * error on it has no name here.
 */

/** Messages that already are a code of ours, by kind. With a colon: a code and its exact detail. */
const CODES_BY_KIND = {
  sandbox_not_answering: [
    "native_adopted_runner_authentication_timeout", "native_session_close_unrecoverable:unreadable_after_window",
    "plugin_call_timeout", "remote_workspace_operation_timed_out", "runner_remote_checkpoint_snapshot_failed:timeout",
    "runner_remote_provider_state_unavailable:sync_out_timeout", "runner_remote_provider_verification_unavailable",
    "runner_remote_state_unavailable",
  ],
  sandbox_gone: ["retained_sandbox_absent"],
  runner_gone: ["native_adopted_runner_exited"],
  runner_did_not_stop: [
    "native_session_close_unrecoverable", "native_session_close_unrecoverable:not_suspended_after_settle",
    "native_session_close_unrecoverable:suspend_not_completed", "runner_process_termination_unconfirmed",
  ],
  turn_not_settled: [
    "native_harness_migration_source_unsettled", "native_harness_storage_offline_owner_unsettled",
    "native_runner_authority_rotation_requires_settled_state", "native_runner_checkpoint_projection_held:journal_commands_unsettled",
    "native_runner_checkpoint_projection_held:journal_terminal_unsettled",
    "native_runner_checkpoint_projection_held:journal_tool_input_unanswered",
    "native_runner_checkpoint_projection_held:runner_lifecycle", "native_session_close_unrecoverable:proven",
    "runner_harness_state_mismatch:exited_idle_suspension_unproven", "runner_harness_state_mismatch:exited_idle_suspension_unsettled",
    "runner_warm_custody_state_unsettled",
  ],
  files_changed: [
    "native_harness_archive_source_changed", "native_harness_backup_size_mismatch", "native_harness_backup_source_changed",
    "native_harness_storage_preservation_source_changed", "native_harness_storage_prestage_source_changed",
    "native_provider_artifacts_source_changed", "native_state_file_changed", "runner_warm_checkpoint_state_changed",
    "native_provider_artifacts_cache_changed",
  ],
  too_many_files: [
    "native_harness_archive_too_many_files", "native_harness_backup_entry_limit", "runner_remote_checkpoint_too_many_entries",
  ],
  save_too_large: [
    "export_session_too_large", "file_exceeds_16_mib", "native_harness_archive_too_large", "native_harness_storage_size_limit_exceeded",
    "native_provider_artifacts_size_limit", "provider_state_too_large", "runner_durable_identity_too_large",
    "runner_remote_checkpoint_archive_expanded_too_large", "runner_remote_checkpoint_archive_too_large",
    "runner_remote_checkpoint_expanded_too_large", "runner_state_too_large",
  ],
  link_refused: ["native_harness_archive_link_refused", "runner_remote_checkpoint_archive_link_refused", "runner_remote_checkpoint_link_refused"],
  file_kind_refused: [
    "native_harness_archive_file_kind_refused", "native_harness_backup_unsupported_entry", "native_harness_migration_unsafe_source",
    "native_provider_artifacts_file_unsafe", "native_provider_artifacts_source_unsafe", "runner_harness_backup_unsupported_entry",
    "runner_remote_checkpoint_archive_unsafe_entry", "runner_remote_checkpoint_unsafe_entry",
  ],
  upload_refused: [],
  upload_interrupted: [
    "native_harness_storage_persist_deadline_exceeded", "native_harness_storage_upload_stalled", "native_provider_artifacts_transfer_timeout",
  ],
  read_back_differs: [
    "native_harness_storage_hash_mismatch", "native_harness_storage_size_mismatch", "native_provider_artifacts_object_changed",
    "native_harness_storage_manifest_mismatch", "native_harness_storage_plaintext_mismatch",
    "native_harness_storage_provider_artifacts_mismatch", "native_harness_storage_store_check_mismatch",
    "native_provider_artifacts_size_mismatch",
  ],
  conversation_owned_elsewhere: [
    "native_harness_storage_owner_missing", "native_harness_storage_owner_superseded", "native_harness_storage_publication_retired",
    "native_harness_storage_broken_off_turn_changed",
    "native_provider_artifacts_owner_changed", "native_runner_checkpoint_owner_lost", "native_runner_checkpoint_retired",
    "native_session_lease_lost",
  ],
  server_shutting_down: ["native_controller_detached_for_restart"],
  database_failed: ["CONNECTION_CLOSED", "CONNECTION_DESTROYED", "CONNECTION_ENDED", "CONNECT_TIMEOUT"],
  other: [
    "checkpoint_crypto_worker_exited", "native_harness_storage_binding_mismatch", "native_harness_storage_earlier_save_missing",
    "native_harness_storage_key_invalid", "native_harness_storage_reference_invalid", "native_provider_artifacts_binding_mismatch",
    "native_provider_artifacts_descriptor_invalid", "native_provider_artifacts_key_invalid", "native_provider_artifacts_receipt_invalid",
    "native_provider_artifacts_reference_invalid", "native_runner_checkpoint_retirement_invalid",
    "dot_provider_checkpoint_unavailable", "dot_runner_checkpoint_authority_mismatch", "download_closed", "export_archive_invalid",
    "export_session_header_invalid", "export_session_identity_conflict", "export_session_missing", "heartbeat_run_event_binding_mismatch",
    "idle_checkpoint_capture_failed",
    "heartbeat_run_event_not_persisted", "heartbeat_run_event_run_update_unsupported", "native_cleanup_maintenance_unproven",
    "native_event_replay_conflict", "native_harness_archive_invalid", "native_harness_archive_path_refused",
    "native_harness_migration_source_invalid_json", "native_harness_migration_source_unavailable",
    "native_harness_storage_download_stalled", "native_harness_storage_durable_storage_required",
    "native_harness_storage_idle_timeout_invalid", "native_harness_storage_offline_writers_required",
    "native_harness_storage_prestage_requires_runtime_owner", "native_harness_storage_prestage_source_active",
    "native_harness_storage_provider_artifacts_require_runtime_owner", "native_harness_storage_restore_deadline_exceeded",
    "native_harness_storage_scope_invalid", "native_harness_storage_seal_invalid", "native_provider_artifacts_account_invalid",
    "native_provider_artifacts_admission_unverified", "native_provider_artifacts_launch_root_invalid",
    "native_provider_artifacts_manifest_invalid", "native_provider_artifacts_pending_limit", "native_provider_artifacts_target_invalid",
    "native_provider_artifacts_unavailable", "native_remote_recovery_lease_mismatch", "native_runner_authority_rotation_state_unsafe",
    "native_runner_checkpoint_projection_held", "native_runner_checkpoint_projection_held:held_root_entry",
    "idle_save_archive_mismatch", "idle_save_controller_mismatch",
    "idle_save_identity_mismatch", "idle_save_journal_mismatch",
    "idle_save_lease_changed", "idle_save_lease_unavailable",
    "idle_save_live_cut_mismatch", "idle_save_manifest_mismatch",
    "idle_save_newer_work", "idle_save_not_eligible",
    "idle_save_stamp_unavailable", "native_runner_checkpoint_projection_held:journal_identity_mismatch",
    "native_runner_checkpoint_projection_held:journal_schema_unsupported", "native_runner_checkpoint_projection_held:journal_staged_attachment",
    "native_runner_checkpoint_projection_held:journal_unreadable", "native_runner_checkpoint_projection_held:journal_warm_transition",
    "native_runner_checkpoint_projection_held:root_unsafe", "native_runner_checkpoint_projection_held:unexpected_root_entry",
    "native_runner_release_identity_conflict", "native_runner_release_unavailable", "native_runner_released_cleanup_unavailable",
    "native_session_close_unrecoverable:wrong_identity", "native_session_release_reconciliation_stopped", "plugin_capability_denied",
    "plugin_cross_tenant_config", "plugin_invocation_scope_denied", "plugin_method_not_implemented", "plugin_unknown_error",
    "plugin_worker_error", "plugin_worker_unavailable", "provider_transport_failed", "runner_harness_backup_lease_mismatch",
    "runner_harness_backup_lease_missing", "runner_harness_backup_predecessor_lease_mismatch", "runner_harness_backup_scope_invalid",
    "runner_harness_state_mismatch", "runner_harness_state_mismatch:backup_directory_missing",
    "runner_harness_state_mismatch:backup_provider_identity_missing", "runner_harness_state_mismatch:checkpoint_directory_missing",
    "runner_harness_state_mismatch:checkpoint_identity_incomplete", "runner_harness_state_mismatch:checkpoint_source_unavailable",
    "runner_harness_state_mismatch:exited_idle_predecessor_changed", "runner_harness_state_mismatch:exited_idle_provider_changed",
    "runner_harness_state_mismatch:provider_identity_changed", "runner_harness_state_mismatch:provider_identity_incomplete",
    "runner_harness_state_mismatch:provider_state_unreadable", "runner_harness_state_mismatch:runner_identity",
    "runner_harness_state_mismatch:runner_state_invalid_json", "runner_idle_cut_invalid", "runner_remote_artifact_unavailable",
    "runner_remote_checkpoint_archive_invalid", "runner_remote_checkpoint_archive_unsafe_path", "runner_remote_checkpoint_exclusion_invalid",
    "runner_remote_checkpoint_failed", "runner_remote_checkpoint_incomplete", "runner_remote_checkpoint_snapshot_failed",
    "runner_remote_process_identity_unavailable", "runner_remote_provider_artifact_incompatible", "runner_remote_provider_state_unavailable",
    "runner_remote_provider_state_unavailable:invalid_json", "runner_remote_provider_state_unavailable:native_sync_out_required",
    "runner_remote_recovery_identity_mismatch", "runner_runtime_incompatible", "runner_state_identity_mismatch",
    "runner_state_identity_mismatch:remote_warm_session_not_idle", "runner_warm_checkpoint_owner_changed",
    "s3_multipart_listing_cursor_invalid", "s3_object_versions_still_present", "s3_version_listing_cursor_invalid", "s3_version_listing_invalid",
  ],
} as const;

export type WarmCloseFailureKind = keyof typeof CODES_BY_KIND;
export type WarmCloseFailureCode = typeof CODES_BY_KIND[WarmCloseFailureKind][number];
type Named = readonly [code: string, kind: WarmCloseFailureKind];
const KIND_OF = new Map<string, WarmCloseFailureKind>(
  (Object.entries(CODES_BY_KIND) as [WarmCloseFailureKind, readonly string[]][]).flatMap(([kind, codes]) => codes.map(code => [code, kind] as const)));

/** Errors that say it in words: how the message starts, its name and its kind. */
const SENTENCES: ReadonlyArray<readonly [start: string, ...named: Named]> = [
  ["Plugin Runner connection unavailable", "plugin_runner_connection_unavailable", "sandbox_not_answering"],
  ["Plugin Runner status unavailable", "plugin_runner_status_unavailable", "sandbox_not_answering"],
  ["Plugin Runner state unavailable", "plugin_runner_state_unavailable", "sandbox_not_answering"],
  ["Plugin Runner termination is unconfirmed", "plugin_runner_termination_unconfirmed", "runner_did_not_stop"],
  ["Plugin Runner suspended state identity mismatch", "plugin_runner_suspended_state_mismatch", "turn_not_settled"],
  ["Plugin Runner adoption identity mismatch", "plugin_runner_adoption_identity_mismatch", "other"],
  ["Plugin Runner recovery identity unavailable", "plugin_runner_recovery_identity_unavailable", "other"],
  ["Plugin Runner state identity unavailable", "plugin_runner_state_identity_unavailable", "other"],
  ["Plugin Runner credential snapshot unavailable", "plugin_runner_credentials_unavailable", "other"],
  ["Plugin Runner startup cancelled", "plugin_runner_startup_cancelled", "other"],
  ["Google Antigravity runtime retirement remains unconfirmed", "antigravity_retirement_unconfirmed", "runner_did_not_stop"],
  ["Durable recovery runner timed out", "runner_exit_wait_timed_out", "runner_did_not_stop"],
  ["Native preparation drain timed out", "native_preparation_drain_timed_out", "runner_did_not_stop"],
  ["Native runner attachment cleanup is unconfirmed", "native_runner_attachment_cleanup_unconfirmed", "runner_did_not_stop"],
  ["Native runner startup cleanup is unconfirmed", "native_runner_startup_cleanup_unconfirmed", "runner_did_not_stop"],
  ["Native provider hello probe timed out", "native_provider_hello_timed_out", "other"],
  ["Controller journal drain timed out", "controller_journal_drain_timed_out", "turn_not_settled"],
  ["Provider drain state is malformed", "provider_drain_state_malformed", "other"],
  ["PRP command ", "runner_command_failed", "other"],
  ["runnerd transport closed during provider startup", "runner_transport_closed_during_startup", "other"],
  ["The provider confirmed the retained sandbox no longer exists", "retained_sandbox_absent", "sandbox_gone"],
  ["Object does not belong to company", "storage_object_of_other_company", "upload_refused"],
  ["Invalid object key", "storage_object_key_invalid", "upload_refused"],
  ["companyId is required", "storage_company_missing", "upload_refused"],
  ["namespace is required", "storage_namespace_missing", "upload_refused"],
  ["contentType is required", "storage_content_type_missing", "upload_refused"],
  ["body must be a Buffer or Readable", "storage_body_invalid", "upload_refused"],
  ["Streamed files require an exact byte size", "storage_stream_size_missing", "upload_refused"],
  ["File is empty", "storage_file_empty", "upload_refused"],
  ["S3 storage bucket is required", "storage_bucket_missing", "upload_refused"],
  ["S3 storage region is required", "storage_region_missing", "upload_refused"],
  ["Object storage did not return a publication ETag", "storage_etag_missing", "upload_refused"],
  ["S3 did not return a multipart upload id", "storage_upload_id_missing", "upload_refused"],
  ["S3 upload part is incomplete", "storage_upload_part_incomplete", "upload_interrupted"],
  ["S3 upload source was truncated", "storage_upload_source_truncated", "upload_interrupted"],
  ["S3 upload source file was truncated", "storage_upload_file_truncated", "files_changed"],
  ["S3 upload source file does not match its declared size", "storage_upload_file_size_changed", "files_changed"],
  ["S3 upload source file changed before it was sent", "storage_upload_file_changed", "files_changed"],
  ["S3 upload source exceeds its declared size", "storage_upload_source_grew", "files_changed"],
  ["S3 object version mismatch", "storage_object_version_mismatch", "read_back_differs"],
  ["Object not found", "storage_object_not_found", "read_back_differs"],
  ["Local disk storage has no object versions", "storage_versions_unsupported", "other"],
  ["Unsupported S3 body stream type", "storage_body_stream_unsupported", "other"],
  ["Premature close", "transfer_closed_early", "upload_interrupted"],
  ["The operation was aborted", "operation_aborted", "other"],
];

/** What a plugin's worker call answers. See PLUGIN_RPC_ERROR_CODES in the plugin SDK. */
const PLUGIN_CALLS = new Map<number, WarmCloseFailureCode>([[-32000, "plugin_worker_unavailable"], [-32001, "plugin_capability_denied"],
  [-32002, "plugin_worker_error"], [-32003, "plugin_call_timeout"], [-32004, "plugin_method_not_implemented"],
  [-32005, "plugin_invocation_scope_denied"], [-32006, "plugin_cross_tenant_config"], [-32099, "plugin_unknown_error"]]);

/** Codes of the network, and codes of the operating system. */
const NETWORK_CODES = new Set(["EAI_AGAIN", "ECONNABORTED", "ECONNREFUSED", "ECONNRESET", "EHOSTUNREACH", "ENETUNREACH", "ENOTFOUND", "EPIPE",
  "ERR_STREAM_PREMATURE_CLOSE", "ETIMEDOUT", "UND_ERR_BODY_TIMEOUT", "UND_ERR_CONNECT_TIMEOUT", "UND_ERR_HEADERS_TIMEOUT", "UND_ERR_SOCKET"]);
const SYSTEM_CODES = new Set(["EACCES", "EADDRINUSE", "EBUSY", "EDQUOT", "EEXIST", "EIO", "EISDIR", "ELOOP", "EMFILE", "ENFILE", "ENOENT",
  "ENOMEM", "ENOSPC", "ENOTDIR", "ENOTEMPTY", "EPERM", "EROFS", "ESRCH"]);

/** Error classes that may be named when nothing else is known about the error. */
const CLASSES = new Map<string, Named>([["AbortError", ["abort_error", "other"]], ["AssertionError", ["assertion_error", "other"]],
  ["DOMException", ["dom_exception", "other"]], ["DrizzleQueryError", ["database_query_error", "database_failed"]],
  ["HttpError", ["http_error", "other"]], ["JsonRpcCallError", ["plugin_call_error", "other"]],
  ["PostgresError", ["database_error", "database_failed"]], ["RangeError", ["range_error", "other"]],
  ["ReferenceError", ["reference_error", "other"]], ["RemoteWorkspaceOperationError", ["remote_workspace_operation_error", "other"]],
  ["S3ServiceException", ["storage_service_error", "upload_refused"]], ["SecretProviderClientError", ["secret_provider_error", "other"]],
  ["SyntaxError", ["syntax_error", "other"]], ["TimeoutError", ["timeout_error", "other"]], ["TypeError", ["type_error", "other"]],
  ["ZodError", ["schema_error", "other"]]]);

/** Where a save was when it failed. The Runner's own checks bring their stage along instead. */
export type WarmCloseFailureStage = "read_state" | "copy_files" | "check_files" | "upload" | "publish";
type Note = { code?: WarmCloseFailureCode; stage?: WarmCloseFailureStage };
const notes = new WeakMap<object, Note>();

/** Says more about an error for its report, and changes nothing about the error itself. What was noted first stays. */
export function noteWarmCloseFailure<T>(error: T, note: Note): T {
  if (error && typeof error === "object") notes.set(error, { ...note, ...notes.get(error) });
  return error;
}

const MAX_ERRORS = 16;

/** The error, what it collects and what caused it, nearest first. */
function errorsOf(error: unknown): Error[] {
  const found: Error[] = [];
  const waiting: unknown[] = [error];
  while (waiting.length && found.length < MAX_ERRORS) {
    const next = waiting.shift();
    if (!(next instanceof Error) || found.includes(next)) continue;
    found.push(next);
    if (next instanceof AggregateError) waiting.push(...next.errors.slice(0, MAX_ERRORS));
    waiting.push(next.cause);
  }
  return found;
}

const known = (code: string | undefined): Named | null => {
  const kind = code === undefined ? undefined : KIND_OF.get(code);
  return kind ? [code!, kind] : null;
};
const codeOf = (error: Error): unknown => "code" in error ? error.code : undefined;

function ownName(error: Error): Named | null {
  const noted = known(notes.get(error)?.code);
  if (noted) return noted;
  const code = codeOf(error);
  if (typeof code === "string") {
    // The Runner's close says how its wait for the suspension ended.
    const { settlement } = error as { settlement?: { proofWindowEnd?: unknown } };
    const name = known(`${code}:${String(settlement?.proofWindowEnd)}`) ?? known(code);
    if (name) return name;
  }
  const [, head, detail] = /^([a-z][a-z0-9_]*)(?:: ?([a-z0-9_]+))?/.exec(error.message) ?? [];
  const name = (error.message === head || error.message[head?.length ?? 0] === ":") ? known(`${head}:${detail}`) ?? known(head) : null;
  if (name) return name;
  const sentence = SENTENCES.find(([start]) => error.message.startsWith(start));
  return sentence ? [sentence[1], sentence[2]] : null;
}

function outsideName(error: Error, stage: string | null): Named | null {
  const code = codeOf(error);
  if (typeof code === "number") return known(PLUGIN_CALLS.get(code));
  if (typeof code !== "string") return null;
  if (NETWORK_CODES.has(code)) return [`network_${code.toLowerCase()}`, stage === "upload" ? "upload_interrupted" : "sandbox_not_answering"];
  return SYSTEM_CODES.has(code) ? [`system_${code.toLowerCase()}`, "other"] : null;
}

/** Reads the kind from the Runner check's own reason, which says more than the error it is attached to. */
const KIND_OF_REASON = new Map<string, WarmCloseFailureKind>([["process_not_running", "runner_gone"], ["probe_timeout", "sandbox_not_answering"],
  ["probe_transport_failed", "sandbox_not_answering"], ["marker_read_failed", "sandbox_not_answering"], ["state_read_failed", "sandbox_not_answering"]]);

export function nameWarmCloseFailure(error: unknown, reason: string | null = null):
  { failureKind: WarmCloseFailureKind; failureCode: string; stage: WarmCloseFailureStage | null } {
  const errors = errorsOf(error);
  const stage = errors.map(candidate => notes.get(candidate)?.stage).find(noted => noted !== undefined) ?? null;
  const first = (nameOf: (candidate: Error) => Named | null) => errors.map(nameOf).find(name => name !== null) ?? null;
  const [failureCode, kind] = first(ownName) ?? first(candidate => outsideName(candidate, stage))
    ?? first(candidate => {
      const named = CLASSES.get(candidate.name) ?? CLASSES.get(candidate.constructor.name);
      return named ? [`unforeseen_${named[0]}`, named[1]] : null;
    }) ?? [errors.length ? "unforeseen_error" : "unforeseen_value", "other"];
  return { failureKind: (reason === null ? undefined : KIND_OF_REASON.get(reason)) ?? kind, failureCode, stage };
}
