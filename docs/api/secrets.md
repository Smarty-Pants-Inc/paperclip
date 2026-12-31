---
title: Secrets
summary: Secrets CRUD
---

Manage encrypted secrets that agents receive through environment bindings or fetch on demand.

Server-owned connector credentials, including Tailscale enrollment tokens and
node state, are excluded from company secret catalogs. Generic secret bindings,
runtime projection, and agent value reads cannot resolve them. Existing bindings
do not bypass this restriction; those requests return `403`.

## Agent List and Fetch

These routes require the current run-bound agent JWT. They are not available to
long-lived agent keys, low-trust review agents, task-bridge keys, or skill-test
tokens.

List the secrets accessible to the current run without materializing values:

```
GET /api/agents/me/secrets
```

```json
{
  "secrets": [
    {
      "key": "github_token",
      "secretRef": "11111111-1111-4111-8111-111111111111",
      "name": "GitHub token",
      "description": null,
      "delivery": "env",
      "projectionClass": "unclassified",
      "latestVersion": 2,
      "versionSelector": "latest",
      "resolvedVersion": 2
    }
  ]
}
```

`delivery` is `env`, `api`, or `both`. `secretRef` is a stable opaque handle,
not secret material or a capability; every consuming route re-authorizes it.
The list never returns values, the internal `secretId` field, binding IDs, or
config paths. An `env.*` binding implies read access through this API; an
`access.*` binding grants API access without environment injection.

Fetch a value only when it is needed. The request has no body and the response
uses `Cache-Control: no-store`:

```
POST /api/agents/me/secrets/github_token/value
```

```json
{
  "key": "github_token",
  "value": "decrypted-secret-value",
  "version": 2
}
```

Prefer env injection when the adapter or its child processes need the value on
every run. Prefer on-demand fetch for values used only on some runs, large or
structured values, or skills and tools that do not inherit adapter env. Every
successful or failed value fetch is audited in both `secret_access_events` and
`activity_log`; agents must not log or paste fetched values into issues,
comments, or documents.

## Agent Secret Proposals

These routes use the same current run-bound agent JWT as the list and fetch
routes:

```
POST /api/agents/me/secret-proposals
GET /api/agents/me/secret-proposals
DELETE /api/agents/me/secret-proposals/{proposalId}
```

An agent can ask Paperclip to bind an existing secret under a new path without
knowing a secret ID. Set `kind` to `binding` and identify the source by the
agent's own existing `env.*` or `access.*` config path:

```json
POST /api/agents/me/secret-proposals
{
  "kind": "binding",
  "sourceConfigPath": "access.openai_api_key",
  "configPath": "access.evals_openai_api_key",
  "justification": "Use the existing OpenAI credential under the eval-specific alias"
}
```

`sourceConfigPath` must resolve from the proposing agent's own binding. An
unknown path or another agent's path returns `404`. A binding request must
provide exactly one of `sourceConfigPath`, `secretId`, or `secretProposalId`.
Omit `targetAgentId` to target the proposing agent; under the default policy a
manager may instead target one of its reports. `configPath` accepts
`env.<KEY>` for environment injection or `access.<ALIAS>` for API-only access.

### Agent secret binding policy

Each company has a policy for these binding requests. It is `automatic` unless
a company admin changed it, for every company, current and new.

Under `automatic`, the policy may apply a binding request by itself when all of
these hold:

- the company is active and the run may propose secrets under the current
  agent, task and project policies. A run that holds more than one task needs
  each of them to allow it. The person the run acted for when it made the
  request must still be an active member, not a viewer;
- the proposer, target and any managers between them are active and have
  standard trust;
- it names an active company-scope secret, by `secretId` or by the proposing
  agent's own binding (`sourceConfigPath`); the proposing agent need not hold
  the secret itself (a `secretProposalId` and a person's own user secret still
  wait for a person);
- the target is the proposing agent or one of its reports, and not a person's
  own main agent (their primary agent), whose bindings always go to a person;
- no company admin marked the secret as needing a person;
- a company admin has sorted the secret as fine for agents (below): every
  company-scope secret starts unsorted, one made later too, unless the admin
  who makes it sorts it in the same request;
- no connection, grant or app registration uses the secret as its own
  credential. This includes Slack app and manager credentials, webhooks,
  managed profiles, bots, network and observability integrations. Access to a
  connection does not grant access to its raw key. The check covers these uses
  only: a key that an execution environment, a sandbox provider or a plug-in
  keeps as a company secret is sorted like any other company secret, so mark it
  if a person should decide each time;
- for a 1Password secret, the read check below passes for the proposing agent
  and for the target.

#### 1Password pointers: the read check

A binding request for a linked item on the server's refused list fails with
`403 access_denied`. It does not create a proposal or an approval card. If the
item joins that list while the binding waits, the server rejects the waiting
proposal instead of asking a person. An approval card that was already open
when the item joined the list stays open. Approving it fails with
`403 access_denied`, so a person can only reject it.

For other 1Password pointers, automatic approval requires a matching connection
for both the proposing agent in its run and the target without a run. A request
to bind to oneself needs only the first check. A waiting request checks both
agents again without a run. Failure sends the request to a person. A pointer
that nobody has sorted still needs a card. Sorting it can allow a **new**
request; it does not approve the original one.

A matching connection is enabled and active, and so is its application. Its
default shared grant must use the provider's account token, and the grant's
audience must admit the person the gateway would count for the run:

- In a run that a person asked for, that person counts. A scheduled routine's
  run counts the routine's responsible user.
- A run that nobody asked for, such as a scheduled heartbeat, carries the
  company's default responsible user, but nobody counts. If such a run gives
  another agent a task, the receiving run also counts nobody while it inherits
  that default identity. A grant that is limited to some people does not admit
  these runs, even if the default user is one of them. A check without a run
  counts nobody either.
- The person a run carries, the default user included, must be an active
  company member and not a viewer. Otherwise the check fails, whatever the
  audience, because the server also refuses that run's own request to open a
  tool session.

The tool access policy must allow a current field or item action
(`onepassword_resolve_secret` or `onepassword_get_item`). Ask first is not an
allow. A preview does not consume a rate limit. A delivery check does.

This checks policy, not service availability. It does not check connection
health or the size of an item result. The caller does not yet supply the size
information needed to exclude oversized item reads. An allow does not prove
that the provider will return a value.

The server records each binding the policy applies (agent, path, secret and
request). Removing it, changing its secret or approving that path in person
removes the record. A person can take over the same binding at `latest`. A
pinned version conflicts with an approval for `latest` (`409`). The policy
never overwrites an occupied path. A person's binding is outside this check.
An agent can hold one secret at two paths. An on-demand read takes an `access.`
path before an `env.` path. If the policy bound that path and the agent also has
one from a person, the read prefers the person's path and its version, unless
the policy's version comes first. `latest` comes before every pinned version,
even if both are the same version, and a higher pin comes before a lower one.
When the policy's version comes first, the person's is the fallback: the read
uses it only if the policy's value is withheld, and the access record then shows
both reads. The agent's list shows the version of the preferred path, not of the
fallback.

At run preparation and on-demand reads, a recorded binding must still pass
the check. A new secret-level mark for a person also stops delivery, including
on the next prepared turn of the same task. These checks do not retract a
value already delivered to an open run. Item-level marks are not covered.

On refusal, the resolver omits that binding's value. The run continues. The
wake and access record identify the omission (`connection_withholds` or
`secret_marked_for_person`). This does not clear a variable inherited from
the host. An on-demand refusal returns `403` with the same code. Other errors,
including provider unavailability after an allow, can still fail a launch.

The target gets the version the proposer itself uses: that of the binding the
request named by `sourceConfigPath`, or else the one version all of the
proposer's own bindings of the secret select. A proposer pinned to version 3
passes on version 3, and one on `latest` passes on `latest`. When the proposer
holds no binding of the secret, or its bindings select different versions, the
target gets the latest version, as a person's approval gives. A waiting binding
applied later reads the proposer's configuration again. One that named its
source by `sourceConfigPath` applies at the version that source selected when
the request was raised, as long as the proposer's configuration still binds the
same secret at that path with that version, however often it is saved
meanwhile (an unrelated alias added, the configuration saved again); once that
path is gone or names another secret or version, a person decides.

If the target holds no kept conversation, the binding is applied in the same
request. If it holds some (a task session, saved or still being started, on a
task that is not done or cancelled, or a run of the target that has not
finished, since a live first turn saves its session only when it ends),
applying would start each of them over, so the binding stays
`pending` with `waitsFor: "target_conversations"` and no card, and the policy
applies it by itself once the target has none left: it checks again when a run
of the target ends, and every ten minutes while it waits. The response's
`waitingNote` says this in plain words, and what helps meanwhile: a person can
attach the secret in the agent's settings, or a run can fetch the value where it
is kept. An agent that asks for itself nearly always waits, since its own run
and the conversation of its open task count. The target sees the same proposal on its
own `GET /api/agents/me/secret-proposals`. A session with no task, such as
a timer session, also counts. If it stays open, the request waits the full
14 days and expires without applying.

A request belongs to the task its run has checked out: the one the run switched
to, if it holds another besides its own. The server keeps that task and the
person the run acted for with the request, and checks authority again under both
in the transaction that applies the binding. For a 1Password secret it asks the
read check there too. It does not matter that the run has ended by then, or that
somebody else wrote to it and it acts for them now. If the proposer or that
person loses permission, or the linked item joins the refused list, the server
rejects the request with a reason. After a wait it checks that task, the task
the run was started for and that person; another task the run held is checked
only when it asks. Completing or cancelling that task expires a request that
waits for its target, and one with a card on the task, also when the asking
agent itself completes it. Deleting it expires only
a request that waits. A pending request with no card on a task, or whose task
was deleted, can still be decided in the company's settings. If the task the run
was started for has been deleted, a person decides. If only the policy changes
(for example the company turned to `approval`, the secret was marked as holding
another party's data, the secret became a connection's credential, or a
1Password secret no longer passes the read check),
it gets a person's card, and the card keeps the hold (`approvalWaitsFor:
"target_conversations"`): approval from the board or a plug-in is refused with `409`
(`secret_binding_target_busy`), and writes nothing, until the target's kept
conversations and unfinished runs have ended, so none of them starts over. A
card that never waited keeps today's behaviour. If the write fails, it is
rejected with the reason. A waiting binding still
expires 14 days after it was raised (`expiresAt`), like any pending proposal: a
target that always holds an open conversation ends `expired`, not applied, and
nothing errors. The agent may raise it again then.

The request runs the same checks and the same write as a person's approval:
the chain-of-command check, the agent configuration write, `agent.updated`, and
`secret.binding.created` when the reference is new. The `201` response has
`status: "approved"`, `resolvedByPolicy: "automatic"`, `resolvedByUserId: null`
and `appliedBindingConfigPath`. The activity log records
`secret.proposal.approved` with actor `system` / `agent_secret_binding_policy`.
No card is made. If the write fails (for example the path already holds another
value, `409`), the whole request is undone and nothing is left pending. An
`access.*` binding can be fetched at once; an `env.*` binding reaches the agent's
environment from its next run.

Under `automatic`, a request is refused with `403`, saved nowhere and shown to nobody
when the company, the proposer, the target or a manager between them is not active, one of
them is not approved yet, one of them or a task or project has low trust, or the
person the run acts for is not an active member or is a viewer. No person is asked
in these cases. Under `approval`, a request is refused in the same way when the task
the run was started for has low trust, or when that person is not an active member
or is a viewer. Another task that the run holds is not checked then, since a person
decides.

Under `approval`, and for the other requests above that do not qualify (for example
a marked secret, a secret not sorted yet, a connection's own credential, a
1Password secret that fails the read check, or a person's own main agent as the
target), the proposal
stays `pending` until a person decides. A proposal of a new secret value (kind
`secret`) always waits for a person.

Only a company admin (owner or admin member, or an instance admin) reads or
changes the policy; other members and every agent get `403`:

```
GET /api/companies/{companyId}/agent-secret-binding-policy
PUT /api/companies/{companyId}/agent-secret-binding-policy
{ "mode": "approval", "personApprovalSecretIds": ["<secret id>"], "expectedRevision": "<revision>" }
{ "sort": [{ "secretId": "<secret id>", "as": "fine_for_agents" }], "expectedRevision": "<revision>" }
```

Both return `{ companyId, mode, personApprovalSecrets: [{ id, name, key }], unsortedSecrets: [{ id, name, key }], revision }`.
Send only what changes. `personApprovalSecretIds`, when sent, replaces the set
of marked secrets; each must be a live company secret of the company (`422`
otherwise). Every change needs `expectedRevision`, the `revision` of the policy
the change was based on (`422` without it). A change is
refused with `409` if another admin changed the policy since that read, so a
stale view never undoes their change: read the policy again and retry. The mark
is for secrets that hold a client's or another party's data. The admin decides
it, for the secrets the company has and each one it adds; agents never classify
them, and an empty list does not mean none exist.

`unsortedSecrets` lists the live company secrets that no company admin has
sorted yet. Every company-scope secret starts on it: migration 0656 records
the secrets that already exist, and a database trigger records each one
written later, by any release and any path. The company admin who makes a
secret can sort it in the same request (`agentSort` under Create Secret). A
binding of one of them waits for a person, in
`automatic` too, until an admin sorts it once with `sort`: `fine_for_agents`
takes it off the list, so the policy treats it like any other secret;
`client_data` takes it off the list and marks it, so its bindings always wait
for a person. Marking a secret in `personApprovalSecretIds` sorts it as client
data too. Each id must be on the list (`422` otherwise), and a change that
sorts a secret differently from the marks it sends is refused (`422`). A sorted
secret can be marked or unmarked later like any other. The revision covers
the list, so a sort from a stale view is refused with `409`. The decision is
made from these stored rows only, never from a secret's name or key.

A sort applies to the whole company, not to a particular agent. Under
`automatic`, sorting a secret as `fine_for_agents` makes it eligible for
**every** agent allowed to propose a binding, for itself or its reports,
subject to the other checks above. The sort belongs to the secret, not its
version. Rotating the value keeps the sort, even when a member who is not
an admin rotates it. Deleting and creating a new secret starts a new sort.

Each change is logged as `company.agent_secret_binding_policy_updated` with no
details: the company activity that every member and agent reads, and its live
event, show only who changed the policy and when. The mode, the marks and the
secrets not yet sorted are read only through this route. Settings, Secrets,
Requests shows the same setting to company admins, with the two choices beside
each secret not yet sorted.

### Waiting proposals

For a run with a checked-out origin issue, a waiting binding proposal
automatically creates a human-only **Confirm secret binding** card in that
issue. API clients must not create a second interaction. The card contains only
non-secret metadata: the source label, target agent, new config path,
justification, and expiry.

A card whose binding waited for its target cannot be accepted while the target
still has an open conversation or an unfinished run: accepting it is refused
(`409`, code `secret_binding_target_busy`), and the card and its proposal stay
pending.

Selecting **Create binding** accepts the card and then triggers a separate,
freshly authorized binding write. Card acceptance is not execution. Read
`result.secretProposal.status` for the actual outcome:

- `executed` means the binding write completed.
- `failed` means the card was accepted but execution failed. The card renders
  **FAILED**, exposes a non-secret `errorCode`, and Paperclip posts a **Secret
  binding execution failed** comment with `Binding created: no`.
- `rejected`, `withdrawn`, or `expired` means no binding was created.

The card wakes the issue assignee after resolution. The wake payload includes
`secretProposal.configPath`, `decision`, `executionStatus`, and instructions.
After any secret card, call `GET /api/agents/me/secrets` again and confirm the
expected secret metadata and delivery before using the new binding. Acceptance
is not execution; a failed wake or missing metadata means the alias must be
treated as unavailable until a fresh proposal executes successfully.

## List Secrets

```
GET /api/companies/{companyId}/secrets
```

Returns secret metadata (not decrypted values).

## Create Secret

```
POST /api/companies/{companyId}/secrets
{
  "name": "anthropic-api-key",
  "value": "sk-ant-..."
}
```

The value is encrypted at rest. Only the secret ID and metadata are returned.

A company admin can sort the new secret for the agent secret binding policy in
the same request, with `"agentSort": "fine_for_agents"` or
`"agentSort": "client_data"` (which marks it). Anyone else who sends
`agentSort` is refused (`403`) and nothing is created. Without it the secret
starts unsorted: an agent's binding of it waits for a person until a company
admin sorts it in the policy.

Linking a 1Password field that the company already links returns the secret
that links it, so `agentSort` can then name an older secret. It only ever gives
a first sort: it sorts that secret when no admin has sorted it yet, and changes
nothing when it repeats the sort the secret has. A different sort is refused
(`409`, code `secret_already_sorted`, with `sortedAs`) and changes nothing, so
it never takes off a `client_data` mark. An admin changes a sort in Settings,
Secrets, Requests.

To link a provider-owned secret without copying the value into Paperclip, create
an external-reference secret:

```json
{
  "name": "prod-stripe-key",
  "provider": "aws_secrets_manager",
  "managedMode": "external_reference",
  "externalRef": "arn:aws:secretsmanager:us-east-1:123456789012:secret:paperclip/prod/stripe",
  "providerVersionRef": "version-id-or-label"
}
```

Paperclip stores the provider reference and a non-sensitive fingerprint only.
The value is resolved, when the provider is configured, through the server
runtime path that enforces binding context and records access events.

## Provider Health

```
GET /api/companies/{companyId}/secret-providers/health
```

Returns provider setup diagnostics, warnings, and local backup guidance. Health
responses must not include secret values or provider credentials.

For `aws_secrets_manager`, an unready health response names the missing
non-secret provider environment variables, the AWS SDK default credential source
expected by the server runtime, and the custody rule that AWS bootstrap
credentials must not be stored in Paperclip `company_secrets`.

The equivalent CLI check is:

```sh
npx paperclipai secrets doctor --company-id {companyId}
```

## Provider Vaults

Provider vaults are named, company-scoped configurations that route secret
material to one of the supported provider backends. See the
[secrets deploy guide](/deploy/secrets#provider-vaults) for the operator model
and custody rules.

All routes below require user auth and company access. Mutating routes emit
`secret_provider_config.*` activity-log entries. No route in this surface
returns provider credential values; submitting credential-shaped fields in
`config` is rejected at validation time.

### List Vaults

```
GET /api/companies/{companyId}/secret-provider-configs
```

Returns every vault for the company (including disabled rows for audit), each
with id, provider, displayName, status, isDefault, non-sensitive `config`,
latest health snapshot (`healthStatus`, `healthCheckedAt`, `healthMessage`,
`healthDetails`), `disabledAt`, and audit columns.

### Create Vault

```
POST /api/companies/{companyId}/secret-provider-configs
{
  "provider": "aws_secrets_manager",
  "displayName": "Prod US-East",
  "isDefault": true,
  "config": {
    "region": "us-east-1",
    "namespace": "paperclip",
    "secretNamePrefix": "paperclip",
    "kmsKeyId": "arn:aws:kms:us-east-1:123456789012:key/abcd-...",
    "environmentTag": "production"
  }
}
```

Per-provider `config` shapes:

- `local_encrypted`: optional `backupReminderAcknowledged: boolean`.
- `aws_secrets_manager`: required `region`; optional `namespace`,
  `secretNamePrefix`, `kmsKeyId`, `ownerTag`, `environmentTag`.
- `gcp_secret_manager` (coming soon): optional `projectId`, `location`,
  `namespace`, `secretNamePrefix`.
- `vault` (coming soon): optional origin-only HTTPS `address`, `namespace`,
  `mountPath`, `secretPathPrefix`. `address` values with embedded credentials,
  paths, query strings, or fragments are rejected.

`status` defaults to `ready` for `local_encrypted` and `aws_secrets_manager`,
and to `coming_soon` for `gcp_secret_manager` and `vault`. Coming-soon and
disabled vaults cannot be marked `isDefault`. Setting `isDefault: true` clears
the previous default for the same provider in the same transaction.

### Get Vault

```
GET /api/secret-provider-configs/{id}
```

### Update Vault

```
PATCH /api/secret-provider-configs/{id}
{
  "displayName": "Prod US-East-2",
  "config": {
    "region": "us-east-2",
    "kmsKeyId": "arn:aws:kms:us-east-2:123456789012:key/abcd-..."
  }
}
```

`config` is replaced wholesale on update — pass the full provider config
payload, not a partial diff. Status transitions for `gcp_secret_manager` and
`vault` are constrained to `coming_soon` and `disabled` until their runtime
modules ship.

### Disable Vault

```
DELETE /api/secret-provider-configs/{id}
```

Soft-deletes the vault: status flips to `disabled`, `isDefault` clears, and
`disabledAt` is stamped. Disabled vaults remain in `GET` results for audit
purposes but are no longer offered in the secret create/rotate flow.

### Set Default

```
POST /api/secret-provider-configs/{id}/default
```

Marks the target vault as the default for its provider family and clears the
previous default. Returns 422 when the target is `coming_soon` or `disabled`.

### Run Health Check

```
POST /api/secret-provider-configs/{id}/health
```

Runs a provider-specific health probe and persists the result on the vault.
Response shape:

```json
{
  "configId": "<uuid>",
  "provider": "aws_secrets_manager",
  "status": "ready" | "warning" | "error" | "coming_soon" | "disabled",
  "message": "Provider vault is ready to handle managed writes",
  "details": {
    "code": "provider_ready",
    "message": "...",
    "guidance": ["..."]
  },
  "checkedAt": "2026-05-06T14:00:00.000Z"
}
```

Health responses never include provider credentials or secret values. For AWS
vaults, `details.guidance` may include missing non-secret env names and the
expected AWS SDK credential source; coming-soon vaults always return
`status: "coming_soon"` with `code: "runtime_locked"` and never call into
provider modules.

### Selecting A Vault When Creating Or Rotating Secrets

`POST /api/companies/{companyId}/secrets` and
`POST /api/secrets/{secretId}/rotate` both accept an optional
`providerConfigId` field that pins the secret to a specific vault. When
omitted (or null), the operation runs through the deployment-level provider
configuration — the same path existing installs already use. The web app
preselects the company's default vault for the chosen provider before
submitting, so callers should usually send an explicit `providerConfigId`.
Coming-soon and disabled vaults are rejected with a 422; a vault that does not
match the secret's provider is rejected the same way.

```json
POST /api/companies/{companyId}/secrets
{
  "name": "prod-stripe-key",
  "provider": "aws_secrets_manager",
  "providerConfigId": "<vault-uuid>",
  "managedMode": "external_reference",
  "externalRef": "arn:aws:secretsmanager:us-east-1:123456789012:secret:paperclip/prod/stripe"
}
```

### Response Redaction Rules

Every route in this surface enforces the same redaction contract:

- Secret values are never returned. The web app never has a "reveal value"
  affordance; resolution happens server-side at runtime under a binding.
- Provider credential values are never accepted, stored, returned, logged, or
  echoed in error messages. Submitting credential-shaped fields fails
  validation with a non-leaking error.
- Activity log entries record vault id, provider, displayName, status, and
  isDefault transitions — never `config` payloads or health detail bodies.

## Remote Import From Provider Vaults

Remote import links existing entries of a provider vault into Paperclip as
`external_reference` secrets. Import stores provider reference metadata only; it
does not copy the remote secret plaintext into Paperclip. Two providers list
entries for import: AWS Secrets Manager and 1Password (`listsRemoteSecrets` on
the provider descriptor).

The routes are user-only and company-scoped. `providerConfigId` must point to
a same-company provider vault of a provider that lists entries: an AWS vault
with status `ready` or `warning`, or a 1Password vault with status `ready`
whose vault is the one the server maps this company to. Disabled, coming-soon,
other providers' and cross-company vaults are rejected. Imported secrets
resolve later through the selected vault, so runtime reads still need
`secretsmanager:GetSecretValue` and any required KMS decrypt permission on the
selected external secret for AWS, and the provider's service account access to
the item for 1Password.

For 1Password, a candidate's `externalRef` is a reference made of ids, and its
`name` and `key` are built from those ids; the item's title is returned as
`remoteName` for the board only. The preview reads no item. Each committed row
is verified with one read and linked once per field: a field already linked is
reported as skipped with an `exact_reference` conflict, and a blank field is
refused. Selected `name` and
`key` values are ignored for 1Password.

Import takes no `agentSort`. Every imported secret starts unsorted, so an
agent's binding of it waits for a person until a company admin sorts it in the
agent secret binding policy (Settings, Secrets, Requests).

### Preview Remote Import Candidates

```
POST /api/companies/{companyId}/secrets/remote-import/preview
{
  "providerConfigId": "<aws-vault-uuid>",
  "query": "stripe",
  "nextToken": "opaque-provider-token",
  "pageSize": 50
}
```

`query` is optional and is passed to AWS Secrets Manager inventory filtering.
Treat it as non-secret metadata because AWS may record list request parameters
in CloudTrail. `nextToken` is an opaque AWS cursor; callers must pass it back
unchanged and must not synthesize offsets. `pageSize` is optional, defaults to
50 in the UI, and is capped at 100.

Preview uses AWS `ListSecrets` only. It must not call `GetSecretValue` or
`BatchGetSecretValue`, must not request `SecretString`, and must not require KMS
decrypt. The response contains sanitized metadata for display and conflict
decisions:

```json
{
  "providerConfigId": "<aws-vault-uuid>",
  "provider": "aws_secrets_manager",
  "nextToken": null,
  "candidates": [
    {
      "externalRef": "arn:aws:secretsmanager:us-east-1:123456789012:secret:prod/stripe",
      "remoteName": "prod/stripe",
      "name": "prod/stripe",
      "key": "prod-stripe",
      "providerVersionRef": null,
      "providerMetadata": {
        "createdDate": "2026-05-06T00:00:00.000Z",
        "lastChangedDate": "2026-05-06T00:00:00.000Z",
        "hasDescription": true,
        "hasKmsKey": true,
        "tagCount": 3
      },
      "status": "ready",
      "importable": true,
      "conflicts": []
    }
  ]
}
```

Candidate statuses:

- `ready`: the row can be selected for import.
- `duplicate`: a Paperclip secret already links the same canonical provider
  reference for the same provider vault.
- `conflict`: the row has a name/key collision or provider guardrail failure.

Conflict types are `exact_reference`, `name`, `key`, and
`provider_guardrail`. AWS refs under Paperclip's own managed namespace are
blocked as external references; use the Paperclip-managed secret flow for those
resources instead.

### Import Selected Remote References

```
POST /api/companies/{companyId}/secrets/remote-import
{
  "providerConfigId": "<aws-vault-uuid>",
  "secrets": [
    {
      "externalRef": "arn:aws:secretsmanager:us-east-1:123456789012:secret:prod/stripe",
      "name": "Stripe production key",
      "key": "stripe-production-key",
      "description": "Stripe key used by production checkout",
      "providerVersionRef": null,
      "providerMetadata": {
        "createdDate": "2026-05-06T00:00:00.000Z"
      }
    }
  ]
}
```

The `secrets` array accepts 1-100 rows. Each row may override the suggested
Paperclip `name`, `key`, optional Paperclip `description`,
`providerVersionRef`, and sanitized `providerMetadata`. Blank descriptions are
stored as `null`; AWS provider descriptions are not copied into Paperclip
descriptions. The backend re-checks duplicate refs and name/key conflicts at
submit time; a stale preview does not bypass those checks.

The import response is row-level:

```json
{
  "providerConfigId": "<aws-vault-uuid>",
  "provider": "aws_secrets_manager",
  "importedCount": 1,
  "skippedCount": 1,
  "errorCount": 0,
  "results": [
    {
      "externalRef": "arn:aws:secretsmanager:us-east-1:123456789012:secret:prod/stripe",
      "name": "Stripe production key",
      "key": "stripe-production-key",
      "status": "imported",
      "reason": null,
      "secretId": "<paperclip-secret-id>",
      "conflicts": []
    }
  ]
}
```

Row statuses:

- `imported`: Paperclip created an active `external_reference` secret and one
  metadata-only version row.
- `skipped`: the row had an exact-reference duplicate or name/key conflict.
- `error`: the provider rejected the reference or the row failed validation.

Activity logs for preview/import store aggregate counts, provider id, and vault
id only. They must not store remote secret names, ARNs, descriptions, tags,
plaintext values, provider credentials, or raw AWS error blobs.

## User-Specific Secret Definitions

```
GET /api/companies/{companyId}/user-secret-definitions
GET /api/companies/{companyId}/user-secret-definitions?includeCoverage=true
```

Lists non-deleted user-specific secret definitions for a company. Requires company admin access (active `owner` or `admin` membership, instance admin, or local implicit board access); non-admin members and agents receive `403`.

When `includeCoverage=true` is passed by an authorized company admin, each returned definition includes a `coverage` summary matching `GET /api/companies/{companyId}/user-secret-definitions/{definitionId}/coverage`:

```json
[
  {
    "id": "def-uuid",
    "companyId": "company-uuid",
    "key": "github_api_token",
    "name": "GitHub API Token",
    "status": "active",
    "coverage": {
      "definitionId": "def-uuid",
      "configuredCount": 3,
      "inactiveCount": 1,
      "missingCount": 2
    }
  }
]
```

Omitting `includeCoverage` (or passing any value other than `true`) returns the plain definition objects without `coverage`.

## Rotate Secret

```
POST /api/secrets/{secretId}/rotate
{
  "value": "sk-ant-new-value..."
}
```

Creates a new version of the secret. Agents referencing `"version": "latest"`
automatically get the new value on next heartbeat. Pin to a specific version
when a bad `latest` rollout would affect many agents at once.

## Using Secrets in Agent Config

Reference secrets in agent adapter config instead of inline values:

```json
{
  "env": {
    "ANTHROPIC_API_KEY": {
      "type": "secret_ref",
      "secretId": "{secretId}",
      "version": "latest"
    }
  }
}
```

The server resolves and decrypts secret references at runtime, injecting the
real value into the agent process environment. Paperclip's custody guarantees
end at injection: the agent process can read, log, or forward the value, so
treat any secret bound to an agent as exposed to that agent. See the custody
boundaries note in the [secrets deploy guide](/deploy/secrets#custody-boundaries).

User-specific env bindings use a definition key instead of a concrete
`secretId`. The concrete value is resolved for the run's responsible user:

```json
{
  "env": {
    "GITHUB_TOKEN": {
      "type": "user_secret_ref",
      "key": "github_api_token",
      "version": "latest",
      "required": true,
      "allowMissingOverride": false
    }
  }
}
```

`required` defaults to `true` and `allowMissingOverride` defaults to `false`.
Missing required user-secret values must fail closed before adapter dispatch.
Optional missing values omit the environment variable; they must not inject an
empty string or another user's value. Paperclip records value-free access
events with `secretScope`, `responsibleUserId`, `credentialOwnerUserId`, and
`userSecretDefinitionId`.

## Portability

Company export/import APIs represent agent and project environment requirements
as declarations in the package manifest. Exports omit secret values, secret IDs,
provider references, and encrypted provider material. Use:

```sh
npx paperclipai secrets declarations --company-id {companyId}
```

to inspect the declarations that an export would emit before moving a package.
