---
title: Tool Connections
summary: Remove a connection or one of its grants, cancel a first sign-in, read what happened at the provider, and read what to set up in AWS for an AWS role connection
---

Removing a connection or a grant always completes in Paperclip. The response says what happened at the provider when Paperclip can ask the provider to end access.

## List Tool Gallery

```
GET /api/companies/{companyId}/tools/gallery
```

The caller needs company access and `connections:read`. The `200` response returns the company's available app catalog (`apps`, `pluginApps`), setup capabilities, credential sources, and OAuth callback URLs:

- `oauthCallbackUrl` (optional string) — this Paperclip instance's direct OAuth callback URL (`<origin>/api/tools/oauth/callback`), used by curated apps and direct custom MCP OAuth flows. Omitted when the request origin does not support OAuth redirects. Tool-access OAuth callback endpoints (`GET /api/tools/oauth/callback`, `GET /api/tools/oauth/cloud-connector/callback`, `GET /api/tools/oauth/paperclip-id/callback`, and `GET /api/tools/vercel-connect/callback`) and `POST /api/tools/oauth/{connectionId}/complete-code` share a per-IP rate limit of 30 requests per 60-second window (`X-RateLimit-Limit`, `X-RateLimit-Remaining`, and `429` with `Retry-After` when exceeded), and `start-authorization` endpoints clamp `returnTo` to the instance's trusted browser origin.
- `mcpOAuthCallbackUrl` (optional string) — fixed Paperclip Cloud OAuth callback relay URL advertised by the configured Paperclip Cloud connector broker (for example `https://my.paperclip.app/v1/connector/oauth/mcp/callback`). Present only when the broker advertises the `mcpOAuthRelay` capability for this instance; omitted on self-hosted instances and whenever the relay is disabled or unavailable. When present, new custom remote MCP connections (DCR, CIMD, and newly registered manual OAuth clients) use this fixed callback URL while PKCE verifiers, client credentials, and token exchanges remain on the Paperclip instance. Existing manual custom OAuth clients that were already registered against `oauthCallbackUrl` (including legacy manual clients without a recorded `clientRedirectUri`) continue to use the direct callback.

## List Connections

```
GET /api/companies/{companyId}/tools/connections
GET /api/companies/{companyId}/tools/connections?view=permissions
```

The caller needs company access and `connections:read`. The `200` response has
a `connections` array containing the connections visible to the caller.

Pass `view=permissions` to request the slim projection used by Agent Detail
Overview and Permissions views. Each returned connection includes only `id`,
`companyId`, `applicationId`, `name`, `uid`, `connectionKind`,
`connectionPurpose`, `ownership`, `transport`, `authKind`, `credentialSource`,
`credentialPolicy`, `status`, `enabled`, `healthStatus`, `config` and
`transportConfig` containing only `sourceTemplateKey` when present,
`createdByUserId`, and `installs`. It omits `agentInstructions`,
`externalCredential`, `credentialRefs`, `credentialSecretRefs`, `healthMessage`,
`lastError`, `lastUsedAt`, and grant-derived annotations, while preserving
plugin availability filtering, draft-owner visibility, agent capability checks,
and `hiddenCount` for board readers. Any unsupported `view` value returns `400`.

For board users, the response also has `hiddenCount`, a nonnegative integer
that counts company connections omitted from the array. This includes another
user's draft connection and connections whose plugin is unavailable. A zero
count means the response did not omit any connection at the time of the check.
Agent responses do not include this field. Connections belonging to AI provider
plugins with `managedHarness.hideFromPlugins: true` are excluded from the
Plugins surfaces (`tools/connections`, `tools/applications`, and
`tools/apps/attention`) and do not increment `hiddenCount`; see
[AI Connections](ai-connections.md) for managed-harness discovery.

Older servers can omit `hiddenCount`. An absent count means completeness is
unknown; callers must not treat it as zero. In particular, the session replay
source check keeps work content masked when the count is missing or positive.
The count and the connection list are separate queries, so concurrent changes
can temporarily make them differ.

## List Tool Policies

```
GET /api/companies/{companyId}/tools/policies
GET /api/companies/{companyId}/tools/policies?agentId={agentId}
```

The caller needs company access and `connections:profiles`. The `200` response
has a `policies` array of non-trust company policies visible to the caller,
ordered by `priority` ascending and `updatedAt` descending.

Pass `agentId` (a UUID) to filter the response to enabled visible policies that
govern that agent (policies that name the agent in `selectors.agentId` or
`selectors.agentIds`, or carry no agent/actor restriction excluding `"agent"`).
Each returned policy includes `order`, its 1-based position in the caller's
full visible company policy list before agent filtering. Passing a non-UUID
`agentId` returns `400`.

## Mark a Connection's Writes as Repeatable

```
PATCH /api/tool-connections/{connectionId}
{
  "repeatableWrites": true
}
```

A write can fail, time out, or never report an end. Nobody knows then whether the other server carried it out, and an error answer
doesn't tell either. So Paperclip doesn't send it again:

- In the same run, the same call with the same arguments returns `409`, `failed_call_not_repeated`, with the earlier error. Only a call
  that could not have run goes out again. A 401 while opening an MCP session is such a case, once the connection is healthy.
  A 401 after dispatch is not, even if the sign-in was renewed. Check whether the write went through before trying again with
  changed arguments. A 404 in a session only counts as an ended session if it says so and does not carry the tool request's id.
- In a run that continues an earlier one, each write with the same tool on that task returns `409`, `recovery_effect_outcome_unresolved`.
  Commenting on or editing the task doesn't lift this.

Where a double entry does no harm, such as a memory that merges what it already knows, a person can mark the connection. On its page this is
the switch "Agents may send a failed save again". Open pages follow changes to the mark on other devices. Then:

- A write goes out again when the agent asks for it again, and the agent reads the server's answer.
- A write is no longer refused in a run that continues an earlier one.
- A destructive action is refused as before in the same run. In a run that continues an earlier one it is refused only when an earlier open
  one had the same arguments, or when the arguments of that one aren't known.

Paperclip never sends a call again by itself because of the mark. Each request of an agent comes with an id: a runner's call id, or the
`id` of a JSON-RPC request to the gateway's MCP address. The same request delivered twice goes out once, and of two requests at the same
moment one goes out. These are not sent again in the same run, with the mark or without it:

- a call that is still running, or that a restart of Paperclip has cut off
- a request without an id (`POST /api/tool-gateway/tools/call`), unless it has a new `idempotencyKey`
- a message to Slack, because its own record says whether it arrived
- a marked write after ten attempts in this run, including attempts that failed while opening the session

Whether a tool writes or destroys is its risk level in the connection's catalog.

Only a person who is signed in at the board can set the mark, change it, or give a marked connection another `url`, `endpoint`,
`remoteUrl` or `sourceTemplateKey`. The same request from an agent, from any API key (a board API key too), or through an MCP sign-in
changes nothing and returns `403` with `details.code` `repeatable_writes_person_only`.

The mark is saved as `repeatableWrites: true` in the connection's `config`. It counts only if a person has set it, so the setting alone
doesn't tell. `GET /api/tool-connections/{connectionId}/grants` does: `repeatableWrites.on` says whether the mark counts, and
`repeatableWrites.canSet` whether the caller may change it.

The mark goes when the connection gets another key or account: a new key (`POST /api/tool-connections/{connectionId}/reconnect`, new
credential references or a swap of keys between headers in a `PATCH`, a new default account through `POST /api/tool-connections/{connectionId}/grants/installations`, or a new
client, secret or key of a machine sign-in), a new setup, or a new sign-in with a shared account. One person's own sign-in leaves it, and so
does a new version of a secret that is made in the secret store itself. If a new setup fails and the connection goes back to what it was,
the mark comes back with it.

Each time, the activity log gets a line with who did it: `tool_connection.repeatable_writes_set`,
`tool_connection.repeatable_writes_removed`, or `tool_connection.repeatable_writes_restored` after a failed setup.

## Change a Connection's Address

```
PATCH /api/tool-connections/{connectionId}
```

A saved credential is only sent to the origin (scheme, host and port) it was saved for. While a connection holds a credential, a change to `config` or `transportConfig` that moves or removes its server, sign-in or token address, its region or tenant host, its app, or its connection method returns `409` with `details.code` `credential_destination_changed`. Other settings, and another path on the same origin, can still change. To use another address, add the app again as a new connection.

Health checks, action refreshes and tool calls compare the address again before they use the credential. If it does not match, they send nothing and report `credential_destination_changed`. Add the app again to continue, or change the connection back to the address the credential was saved for. Reconnecting does not move a connection.

The sign-in server is part of the address. If a new sign-in finds another server while the connection holds a credential, the sign-in is refused with `409` before anything is saved. Existing sign-ins keep working at their own server.

A credential saved for one connection can be used by another only at the same address. Sign-in tokens cannot be shared between connections.

A connection saved before origins were recorded keeps working. Its address is recorded when the server starts. A gallery app must be at an address its provider uses, including regional and tenant hosts. A custom server keeps the address it has.

## Remove a Connection

```
DELETE /api/tool-connections/{connectionId}
DELETE /api/tool-connections/{connectionId}?deleteStoredContent=true
```

The caller needs `connections:configure` for the connection. Only a board user can set `deleteStoredContent=true`.

The `200` response is the archived connection with a `removal` object. `removal` holds counts of what was torn down, for example `secretsRevoked` and `grantsRevoked`. With `deleteStoredContent=true`, the response also has `contentDeletion`.

## Cancel a First Sign-In

```
POST /api/tool-connections/{connectionId}/sign-in/cancel
```

Use this when a user cancels the provider sign-in for a new connection. The caller needs `connections:configure` for the connection.

Paperclip removes the connection only if it is an OAuth draft that never held a credential. The removal is the same teardown as `DELETE`, and the activity log gets `tool_connection.sign_in_cancelled`. The `200` response is `{ "abandoned": true, "connection": ... }` with the archived connection.

For any other connection, Paperclip changes nothing. This includes an active connection and a connection that needs a new sign-in after it worked before. The `200` response is `{ "abandoned": false, "connection": ... }` with the unchanged connection.

`GET /api/companies/{companyId}/tools/connections` sets `firstSignInPending: true` on an OAuth draft that never held a credential. The Apps page does not show these drafts, and the next setup for the same app reuses them.

## Remove a Grant

```
DELETE /api/tool-connections/{connectionId}/grants/{grantId}
```

The caller needs `connections:configure` for the connection, or must be the grant's own user. The `200` response is the revoked grant.

## Google Access (`providerAccess`)

For a Google connection that Paperclip Cloud manages, the connection response has `removal.providerAccess` and the grant response has `providerAccess`. Other connections do not have this field.

```json
{
  "provider": "google",
  "result": "ended",
  "outcomes": ["revoked"]
}
```

`result` is one of:

| `result` | Meaning |
| --- | --- |
| `ended` | Google ended Paperclip's access for every removed grant. |
| `ended_unconfirmed` | Google ended access for at least one removed grant, and the others reported other connections. Paperclip cannot tell whether they were the same Google account. |
| `other_connections_remain` | Other Paperclip connections still use this Google account, so Google keeps the access. |
| `retrying` | Google did not confirm yet for at least one removed grant (Paperclip Cloud or Google could not be reached, or Google failed). Paperclip keeps that token in a pending record and retries in the background; the user does not need to act. |
| `not_ended` | Paperclip Cloud gave a final answer that it cannot end the access at Google for at least one removed grant, or the token could not be kept for a retry. The user can remove it at https://myaccount.google.com/connections. |

`outcomes` has one code for each refresh token Paperclip sent, in order. The codes are for diagnosis, not for display.

A failure to end access at Google does not undo the local removal. On both routes the local removal completes first, then Paperclip asks Paperclip Cloud to end access at Google once in the request. When that is not confirmed and can be retried, the result is `retrying`: a background worker retries with backoff from 1 minute up to 6 hours, for at most 30 days. When the retry ends, the connection's audit history gets a `connection.google_access_retry` event, and the activity log gets `tool_connection.google_access_ended` or `tool_connection.google_access_not_ended`. Revoking an organization grant whose token the connection itself still uses does not end access at Google and has no `providerAccess`; removing the connection does. The activity entry for the removal records the same `providerAccess`, and the connection's audit history gets a `connection.google_access_removal` event with it.

## AWS Role Setup

```
GET /api/tool-connections/{connectionId}/aws-setup
GET /api/tool-connections/{connectionId}/aws-setup?accessLevel=full
```

Returns what to create in AWS for an AWS role connection (`connectionMethodKey` `aws-role`): an IAM OpenID Connect identity provider for the company's issuer and a role that trusts only this connection. The setup screen reads it after saving the connection as a draft, and again on reconnect. It never contains a secret.

The caller needs `connections:configure` for the connection.

`accessLevel` is optional (`read_only` or `full`). It sets up for an access level that is not saved yet, such as one changed while reconnecting. Without it, the saved access level is used. For `read_only` the template's `AccessPolicyArn` defaults to `ReadOnlyAccess`; for `full` it has no default.

When this instance can serve the role method, the `200` response is:

```json
{
  "available": true,
  "issuer": "https://paperclip.example.com/oidc/companies/<companyId>",
  "audience": "sts.amazonaws.com",
  "subject": "connection:<connectionId>",
  "providerHost": "paperclip.example.com/oidc/companies/<companyId>",
  "roleName": "paperclip-<connectionId>",
  "savedRoleArn": null,
  "accessLevel": "read_only",
  "trustPolicy": { "Version": "2012-10-17", "Statement": ["..."] },
  "cloudFormationTemplate": "{ ... }",
  "cloudFormationConsoleUrl": "https://console.aws.amazon.com/cloudformation/home#/stacks/create",
  "issuerPublished": true
}
```

- `roleName` is the role the template and the agent prompt create. It is named after the connection, and CloudFormation fills in the account, so the template needs no edits.
- `savedRoleArn` is the role ARN saved on a finished connection when it is this connection's own role (`roleName`), or `null`. Drafts never keep a role ARN, and a role with any other name is not offered, because the setup steps tell an AWS administrator to update this role.
- `trustPolicy` is for setting up by hand. `ACCOUNT_ID` in it stands for the customer's AWS account ID.
- `issuerPublished` is `true` when the company's signing key is published, so AWS can validate the issuer.

Otherwise the `200` response is `{ "available": false, "reason": "<reason>" }`:

| `reason` | Meaning |
| --- | --- |
| `no_public_url` | The instance has no public address, so AWS cannot reach its issuer. |
| `not_https` | The instance is not served over HTTPS, which AWS requires. |
| `has_port` | The instance address includes a port, which AWS does not allow. |
| `loopback` | The instance runs on this computer only. |
| `address_changed` | The instance address changed after this draft was saved. Saving the draft again uses the current address. A finished connection is set up for the current address instead, since reconnecting records it. |

Errors: `404` when the connection does not exist or is not accessible, and `422` with code `aws_role_setup_unavailable` when the connection does not use an AWS role.

## Get Effective Tool Profiles for an Agent

```
GET /api/companies/{companyId}/tools/profiles/effective/agents/{agentId}
GET /api/companies/{companyId}/tools/profiles/effective/agents/{agentId}?view=summary
GET /api/companies/{companyId}/tools/profiles/effective/agents/{agentId}?view=connections
```

The caller needs company access and `connections:profiles`. Returns the effective active tool profiles, entries, bindings, `allowedTools`, `allowedToolNames`, and `installedConnections` for `agentId` (or the compact connection-only projection when `view=connections`).

`view` is optional (`full`, `summary`, or `connections`, default `full`):

- `full` (default, or when `view` is omitted): hydrates full `ToolCatalogEntry` records for `allowedTools`, including `description`, `inputSchema`, `outputSchema`, `annotations`, and `icons`.
- `summary` (`?view=summary`): returns compact `ToolCatalogSummaryEntry` rows (`id`, `connectionId`, `toolName`, `title`, `riskLevel`, `isReadOnly`, `isWrite`, `isDestructive`) and stripped profile `entries`/`bindings` so Permissions UI callers avoid transferring large tool schemas.
- `connections` (`?view=connections`): skips per-tool catalog hydration and returns only four fields — `agentId`, `profileIds` (effective active profile IDs), `allowedConnectionIds` (sorted distinct connection IDs with at least one allowed active tool under the effective profile rules and install boundaries), and `installedConnections` — for surfaces such as Agent Identity widgets that do not render individual tools.
