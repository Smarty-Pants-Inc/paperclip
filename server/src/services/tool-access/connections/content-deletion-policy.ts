// The switch for deleting what agents read through a connection: the Delete data button, and the deletion that
// starts with no click when a Google Workspace connection's access ends (access_revoked, connection_removed,
// member_removed, instance_removed, provider_access_ended).
//
// It is OFF unless PAPERCLIP_CONNECTION_CONTENT_DELETION is the exact text "on". While it is off nothing is deleted
// and no deletion is queued: Delete data is refused and its button is hidden, and no run log, run record, run event or
// saved response is touched. If a Google Workspace connection's access ends, or a user asks for a deletion, a task is
// raised at once for the agent named in PAPERCLIP_CONNECTION_CONTENT_DELETION_CASE_AGENTS (content-deletion-case.ts),
// and that agent takes the case to the product owner the same hour: one task per connection and start while it is
// open. Ordinary storage cleanup of stored files queued as files keeps running
// (stored-object-deletion.ts); run logs, saved responses and objects queued before that kind existed wait.
//
// Not covered by this switch: Google technical information retention (google-technical-information.ts) keeps
// running. After 30 days it clears the error text of Google tool calls, of their tool-call events and of the task
// interaction results linked to them. It clears Google connections' health text and strips their catalog entries
// after 30 days, or at once for a removed connection, and it drops a revoked Google grant's OAuth details at once.
//
// Until the saves of whole conversations (native_harness_backups, and each server's own folder of them) and the history
// store lose deleted content as well, this stays off on every server of another org: what it called deleted would still
// be there.
//
// Nobody turns this on, on any server of ours, without the product owner's word in the register. Turning it on is an
// exception to the product owner's rule that a trace is never deleted or altered.
// Nobody removes or revokes the Google Workspace connection 34fa0e0f without the product owner's word.
export const CONNECTION_CONTENT_DELETION_VARIABLE = "PAPERCLIP_CONNECTION_CONTENT_DELETION";
export const CONNECTION_CONTENT_DELETION_CASE_AGENTS_VARIABLE = "PAPERCLIP_CONNECTION_CONTENT_DELETION_CASE_AGENTS";

export function connectionContentDeletionDisabled(): boolean {
  return process.env[CONNECTION_CONTENT_DELETION_VARIABLE] !== "on";
}

/**
 * The agents a switched-off deletion is raised to, by id, in the setting's order; the first one in the connection's
 * company gets the task. Ids are compared in lowercase, the form the database returns, whatever their spelling here.
 */
export function contentDeletionCaseAgentIds(): string[] {
  const ids = (process.env[CONNECTION_CONTENT_DELETION_CASE_AGENTS_VARIABLE] ?? "")
    .split(",")
    .map((id) => id.trim().toLowerCase())
    .filter((id) => /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(id));
  return [...new Set(ids)];
}
