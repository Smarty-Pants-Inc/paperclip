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
5. The agent gets the app's final answer.

A second upload request ends the call. For an ordinary run the gateway checks
that the run still owns the task and is not stopped before each send and the
repeat, and monitors it during the transfer. Stop aborts the in-flight request;
it cannot take back bytes already sent or buffered by the network.

A question binds the answer to the original arguments and file bytes, even if
the app did not request a digest. The app's opaque continuation state is sealed
separately from the displayed question. Upload redactions stay in process:
after eviction or restart a post-upload question cannot resume without a new
review. File calls don't offer the optional durable MCP Tasks extension or
relay side-channel progress and server requests. Stateless form questions
and final results are screened before projection.

## Where a file may go

- to the app's own MCP address (a `path` target, or a `url` on the same origin);
- to a host in `fileUploadHosts` of the app's definition, over HTTPS, on a
  public address.

Any other host is refused. Redirects are not followed. Paperclip's credential
for the app goes only to the app's own address, and only if the target asks
for it.

## Failures

| What happened | Code | Did the action run? |
| --- | --- | --- |
| The run stopped before the repeat | `mcp_file_stopped` | No |
| The file no longer matches the reviewed copy | `mcp_file_changed` | No |
| The store refused the file, or was not reachable | `mcp_file_transfer_failed` | No |
| The app named a host that is not on the list | `mcp_file_upload_host_refused` | No |
| The upload request was not valid | `mcp_file_upload_request_invalid` | No |
| The repeat was dispatched but no answer arrived (including Stop or deadline) | `mcp_file_call_outcome_unknown` | Not known. Paperclip never repeats the call. |

The stored execution evidence of a failed call holds the host, the HTTP
status, method, and the byte count of each transfer, and nothing else of the target.

## Limits

One file is at most 256 MB, or less if the app says so. One call sends at most
10 files. The call gets 60 seconds plus one second per megabyte, at most six
minutes. Inline (base64) transfer and download targets are not supported.
