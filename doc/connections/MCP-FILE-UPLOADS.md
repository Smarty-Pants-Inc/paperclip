# MCP file uploads

An agent can hand a file of its task to a connected app. Paperclip sends the
bytes itself. The agent, the task chat, the audit trail, and the run record
never get the app's one-time upload address.

Spec: [MCP File Uploads and Downloads, draft](https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md)
(`io.modelcontextprotocol/files`). The extension is a draft. Paperclip uses it
only with a stateless (2026-07-28) server that declares `upload` and names no
`revision`.

## Why not give the agent the address

Some apps return a one-time upload address from an action, for the caller's
own shell. Paperclip removes credentials from action results, so the key in
such an address is hidden from the agent, and an upload to it fails. That
stays so. With this extension no address reaches the agent at all.

## What the agent sees

The app marks a file argument with `x-mcp-file`. Paperclip replaces that
argument in the schema (`projectMcpFileInputSchema`) with a way to name a file:

| Member | Meaning |
| --- | --- |
| `path` | A file in the task's work folder. Read through the calling run, so it needs a run on Paperclip's Runner. |
| `attachmentId` | A file attached to the same task. |

Exactly one is given. If a person must approve the action first, only
`attachmentId` works, because the work folder may be gone by then. The call is
refused with `mcp_file_approval_needs_attachment`. The approval shows the file
name. Its signature covers the attachment identity, metadata and a hash of
the bytes. Approval authorizes that snapshot even if the requesting run ends;
a changed attachment needs a new review. A pending approval without a file
binding cannot authorize a file.

For file calls, omit `approvedActionRequestId`: only the server executes the approval. Supplying the field returns `409 mcp_file_server_approval_required` without changing the card; repeat the original call without it to continue or read the outcome.

## One call

1. The gateway opens each named file: size limit, work-folder confinement, and
   task ownership are checked before the app hears of the call. A local path
   is resolved only under the run's own root. Each source is copied in pieces
   to a private temporary file; the gateway hashes and sends the same copy.
2. It sends `tools/call` with the file's name, type, and size (and SHA-256, if
   the app's schema has `digest`).
3. The app answers with upload targets and a `requestState`. The targets must
   match the files exactly (`readMcpUploadRequest`).
4. The gateway sends each file (`PUT`, or a `POST` form), then repeats the call
   once with the `requestState`.
5. The agent gets the app's final answer. The file's public address stays whole,
   also when it has the same path as an upload address whose key is in the query.

A second upload request ends the call. For an ordinary run the gateway checks
that the run still owns the task and is not stopped before each send and the
repeat, and monitors it during the transfer. Stop aborts the in-flight request;
it cannot take back bytes already sent or buffered by the network.

A question binds the answer to the original arguments and file bytes, even if
the app did not request a digest. With other bytes the app is asked anew. The
app's opaque continuation state is sealed separately from the displayed
question. Upload redactions stay in process: after eviction or restart a
post-upload question cannot resume. The call says so, and the same call then
starts over. If the server ended while it carried the answer, the outcome is
unknown, as after any lost answer. File calls don't offer the optional durable MCP Tasks extension or
relay side-channel progress and server requests. Stateless form questions
and final results are screened before projection.

## The same call again

For a write, the bytes of each named file are part of which call it is:

- Changing the bytes at the same path or attachment ID makes a new call.
  Before returning an approved success, Paperclip checks the current bytes
  and the same task-wide hold used at dispatch. If another agent's identical
  attempt is unresolved, the caller gets a warning, not the older success or
  anything from the other agent's response.
  A new call must pass current policy, including a new review if required.
- Repeating a successful write in the same run with the same arguments and
  bytes can replay the saved answer. The order of named fields does not matter.
- A failure marked `mcpFileAction: "not_run"` permits a new attempt under
  current policy. A paused connection or action, or a lapsed sign-in at the
  local dispatch check, can stop an attempt before the first request or
  while a form answer waits. Restore access before trying again. An expired
  review, failure to reopen the approved bytes, a broken first offer and a
  store refusal can also leave the action unsent.
  An abandoned unsigned review can expire after the signing grace period,
  including when a different agent takes over.
- A question from the app continues the same signed review. If an allowed
  call now needs approval, Paperclip asks before carrying the answer. A
  `provider_retry_requested` result without a question is different: the
  agent can continue with the saved state and may need a fresh review.
- While an attempt is in progress or its outcome is unclear, Paperclip does
  not send it again or ask for another approval. This includes a crash that
  left no outcome mark. The check follows the task, not the run, agent,
  idempotency key or approval setting. It compares the connection, action,
  complete arguments (including the path or attachment ID), and file
  fingerprints. Array order and which file goes in which field matter.
- Check in the app. Only if it did not run, use a new filename or attach
  the file again. In a recovery run the broader operation check can still
  hold even a new attachment (`recovery_effect_outcome_unresolved`).

The gateway serializes the check and the recording of the call in one short
database transaction. It checks again before dispatch, including when an
existing signed review runs. It does not share results or approvals between
agents. No database lock is held while waiting for approval or sending bytes.

The invocation starts with `mcpFileAction: "not_run"`. Before any
`tools/call` that can act on uploaded bytes, the gateway must save
`"unknown"` on that executing invocation. If it cannot save the change,
it does not send. Only an app reply that requests further input switches
that mark back. A refusal, retry or restart does not reset it. A saved
success is the receipt; the mark governs incomplete and failed calls.

After ten minutes an interrupted review can settle through the review sweep.
For an allowed call, the next identical request can retire an abandoned claim
after the same interval. Both require a saved `not_run` for a new attempt.
The gateway rechecks the claim before the offer and each transfer. An
action-capable send requires a conditional update of the executing row.
A retired worker cannot restart that row. A crash between saving
`unknown` and sending can still require checking the app.

After upload, sending a person's answer or a retry state can run the action.
If the app does not confirm the outcome, the gateway spends that answer and
state. It does not send them again, even after catalog refresh.

## Where a file may go

- to the app's own MCP address (a `path` target, or a `url` on the same origin);
- to a host in `fileUploadHosts` of the app's definition, over HTTPS, on a
  public address.

Any other host is refused. Redirects are not followed. Paperclip's credential
for the app goes only to the app's own address, and only if the target asks
for it.

## Failures

An app cannot run the action before it has the files. From then on, every
`tools/call` without a usable answer has an unknown outcome, also one that
follows a question or a "try again". An error of the app or its action, a
malformed answer, an answer that may not reach the agent and one that could not
be saved count as unusable. Every such message begins with the warning that the
action may have run, for a call that a person approved too. If the app refuses
the call before it has the files, the action did not run.

After the upload, HTTP errors (including 400, 401 and 403) do not prove
non-execution. The gateway does not try another protocol version or issue
an authentication retry for the same action. This applies to the immediate
repeat and to later calls carrying input or retry state.

A valid `input_required` means the action is still pending. An app that acts
and then asks for input violates the draft; the gateway cannot detect that.

These are **invocation codes**. An assigned tool prefixes 4xx refusals with
the code, but not 5xx messages. Read the warning even without a code prefix.

| What happened | Code | Did the action run? |
| --- | --- | --- |
| The local lookup refused the paused connection, unavailable action or expired organization sign-in | `mcp_remote_connection_disabled`, `tool_not_found`, `organization_authorization_required` | No. Restore access first. |
| The dispatch mark could not be saved | `mcp_file_dispatch_not_saved` | No request was sent at this step. |
| An interrupted attempt still had a saved `not_run` | `mcp_file_dispatch_interrupted` | No |
| The run stopped before the repeat | `mcp_file_stopped` | No |
| The file no longer matches the reviewed copy | `mcp_file_changed` | No |
| The store refused the file, or was not reachable | `mcp_file_transfer_failed` | No |
| The app named a host that is not on the list | `mcp_file_upload_host_refused` | No |
| A pending review expired before dispatch | `action_expired` | No |
| The first offer was empty or the upload request was invalid | `mcp_file_upload_request_invalid` | No |
| The deadline passed before the repeat | `tool_timeout` | No |
| The app did not answer before it had the files | `mcp_file_app_unreachable` | No |
| A question waited after the upload, and the server restarted | `mcp_file_session_expired` | No |
| The repeat, or a later call of the same upload, got no answer (including Stop or deadline), a malformed one, an HTTP error, or a JSON-RPC error (also `-32602`, the app refusing its own state) | `mcp_file_call_outcome_unknown` | Not known. Paperclip never repeats the call. |
| The app returns `isError: true` | `tool_error` for an allowed call; `tool_execution_failed` when the server executes on approval | No before upload. Not known after upload. |
| The answer may not reach the agent, or could not be saved | `prompt_injection_blocked`, `tool_execution_failed` | Not known. Paperclip never repeats the call. |
| A review is interrupted without proof of non-execution | `tool_execution_outcome_unknown` | Not known. The stale-review sweep reports it. |
| An identical call is held | `failed_call_not_repeated` | It was not sent again. Check the earlier attempt in the app. |

For `tool_error`, the assigned tool shows `assigned_tool_error:` unless the
app supplied a stable code (a simple word gets a `tool_` prefix). This is
different from the stored code. A server-run review reports the outcome on
the accepted card. A successful approval is not proof of a successful upload.

The stored execution evidence of a failed call holds the host, the HTTP
status, method, and the byte count of each transfer, and nothing else of the target.

## Limits

One file is at most 256 MB, or less if the app says so. One call sends at most
10 files, which share one place in the upload spool. The call gets 60 seconds plus one second per megabyte, at most six
minutes. Inline (base64) transfer and download targets are not supported.
