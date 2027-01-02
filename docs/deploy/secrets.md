---
title: Secrets Management
summary: Master key, encryption, and strict mode
---

Paperclip encrypts secrets at rest using a local master key. Agent environment variables that contain sensitive values (API keys, tokens) are stored as encrypted secret references.

## Custody Boundaries

Paperclip protects secret values up to the moment they are handed to an agent
or workload:

- Storage: values are encrypted at rest by the active provider. The local
  provider keeps them encrypted with a key that never leaves the host.
- Transport: values are decrypted server-side and injected into the agent
  process environment, SSH command env, sandbox driver, or HTTP request
  immediately before the call. Paperclip does not return decrypted values to
  the web app.
- Audit: each resolution records a non-sensitive event (secret id, version,
  provider id, consumer, outcome) without the value or provider credentials.

Once a value reaches the consuming process, Paperclip can no longer guarantee
secrecy. The agent (or sandbox, or remote host) can read the value, write it to
its own logs or transcript, or pass it to downstream tools. Treat any secret
you bind to an agent as exposed to that agent. Limit blast radius with bindings
(only bind what each agent needs), short-lived provider credentials where the
provider supports them, and rotation when an agent transcript or downstream
system might have captured a value.

Paperclip masks the resolved value of each secret-bound environment variable in
the run output that it stores: the run log, the run excerpts, and the run
transcript events. This applies to local and native runs. The mask is
`***REDACTED***`. Paperclip masks only exact text: the full value, the value
without outer whitespace, its JSON-escaped form, and each line of a multi-line
value. Paperclip does not mask a value or line that has fewer than 8
characters. This mask prevents accidental leaks. It is not a security boundary:
an agent can change a value (for example, encode it in base64) before it prints
it.

## Using Secrets In Runs

Creating a company secret does not automatically create an environment variable.
You use a secret by binding it into an agent, project, environment, or plugin
configuration field that supports secret references.

For agent and project environment variables:

1. Create or link the secret in `Company Settings > Secrets`.
2. Open the agent's `Environment variables` field, or the project's `Env`
   field.
3. Add the environment variable key the process expects, such as `GH_TOKEN` or
   `OPENAI_API_KEY`.
4. Set the row source to `Secret`, select the stored secret, and choose either
   `latest` or a pinned version.

At runtime, Paperclip resolves the selected secret server-side and injects the
resolved value under the env key from the binding row. The stored secret name
can be human-readable; the binding key is what the agent process receives.

Project env applies to every issue run in that project. When a project env key
matches an agent env key, the project value wins before Paperclip injects its
own `PAPERCLIP_*` runtime variables.

Separately from env bindings, the **server itself** consumes a company secret
named `GITHUB_TOKEN`, `GH_TOKEN`, or `PAPERCLIP_GITHUB_TOKEN` (by name, no
binding needed) to authenticate server-side git operations — cloning private
GitHub repos for repo-only project workspaces and refreshing worktree base
refs. See
[Execution workspaces](../guides/board-operator/execution-workspaces-and-runtime-services.md#private-repositories-and-repo-only-project-workspaces).

## User-Specific Secrets

User-specific secrets let a shared agent or project declare a slot such as
`github_api_token`, then resolve the value owned by the run's responsible user
at dispatch time. The environment binding stores only the definition key:

```json
{
  "env": {
    "GITHUB_TOKEN": {
      "type": "user_secret_ref",
      "key": "github_api_token",
      "required": true,
      "allowMissingOverride": false
    }
  }
}
```

Paperclip stores the feature as value-free metadata plus the user's own secret
value record:

- `user_secret_definitions`: company-level metadata for the reusable slot.
- `user_secret_declarations`: target/config-path declarations for
  `user_secret_ref` bindings, including required/optional policy.
- `company_secrets` rows with `scope = "user"`, `owner_user_id`, and
  `user_secret_definition_id`: the current user's actual value record.
- `company_secret_versions`: encrypted or provider-backed version metadata for
  the value record.

Organization administrators manage definitions and coverage. Individual users manage
their own values. Administrative coverage views must stay metadata-only: they can
show missing, configured, inactive, provider, and vault status, but not
plaintext values, raw external refs, provider credentials, or provider error
payloads.

Required user-secret refs fail closed when the responsible user is missing,
the definition is missing, or the responsible user has no active value.
Optional refs may omit the env var. They must not inject blank credentials or
fall back to another user's value.

### Vault Placement

User-scoped values can use the same provider families as company secrets:

- `local_encrypted`: the default local path. It is appropriate for local
  trusted installs and small self-hosted deployments. The same master key
  protects both company and user-scoped values.
- `aws_secrets_manager`: the hosted/provider-vault path. Use it when the
  deployment already relies on AWS Secrets Manager, KMS, CloudTrail, and
  infrastructure IAM for custody.
- Dedicated provider vaults: optional. Use a dedicated vault only when you need
  a separate AWS account, Region, KMS key, prefix, retention posture, or
  import boundary for user-owned values. Do not create one vault per user by
  default; prefer one vault per environment or compliance boundary.

A user-secret definition can carry provider and vault defaults. A user's value
may also carry provider/vault metadata when the implementation path supports
overrides. In both cases, provider vault config contains non-secret routing
metadata only. Provider credentials still come from deployment infrastructure
identity, not from Paperclip secrets.

### External Reference Naming

External vault references are secret-adjacent metadata. Treat paths, ARNs,
versions, aliases, and tags as operationally sensitive even though they are not
plaintext secret values.

Recommended external ref shape for operator-owned AWS paths:

```text
paperclip-ext/{environment}/{company-id}/user-secrets/{definition-key}/{opaque-owner-id}
```

Guidance:

- Use the user-secret definition key for the credential type, such as
  `github_api_token`.
- Use an opaque stable user id or one-way mapped subject id for the owner
  segment. Avoid emails, personal names, customer names, OAuth scopes, or
  ticket identifiers in provider paths.
- Keep provider metadata value-free. Safe metadata examples are provider id,
  vault id, Region, KMS key id or alias, tag counts, and fingerprint hashes.
  Do not store raw AWS descriptions, full tag maps, token scopes, provider
  error bodies, or anything copied from the secret value.
- Keep Paperclip-managed AWS values under the Paperclip managed namespace.
  External refs under that namespace are blocked by guardrails; use the
  Paperclip-managed flow when Paperclip should create and rotate the value.

### IAM Caveats

Paperclip enforces company scoping, responsible-user derivation, declaration
policy, current-user value APIs, redaction, and access-event metadata. It does
not replace the IAM policy of an external vault.

For AWS Secrets Manager, the Paperclip runtime role needs `GetSecretValue` and
any required KMS decrypt permission for every user-scoped value it may resolve.
If you link user-specific external refs outside the Paperclip managed prefix,
scope those permissions to the approved external prefixes and KMS keys. AWS
tag/name filters help operators search, but they are not a reliable permission
boundary for resolution.

If stronger provider-side isolation is required, split user-secret workloads by
provider vault, AWS account, Region, prefix, or runtime role before linking the
refs. Paperclip can prevent an agent from choosing another credential owner,
but a runtime role with broad external vault read permissions can still read
what IAM allows if another code path is introduced outside Paperclip.

## Default Provider: `local_encrypted`

Secrets are encrypted with a local master key stored at:

```
~/.paperclip/instances/default/secrets/master.key
```

This key is auto-created during onboarding. The key never leaves your machine.
Paperclip best-effort enforces `0600` permissions when it creates or loads the
key file. `paperclipai doctor` and the provider health API warn when the file is
readable by group or other users.

Back up the key file together with database backups. A database backup without
the key cannot decrypt local secrets, and a key backup without the database
metadata is not enough to restore named secret versions.

## Configuration

### CLI Setup

Onboarding writes default secrets config:

```sh
pnpm paperclipai onboard
```

Update secrets settings:

```sh
pnpm paperclipai configure --section secrets
```

Validate secrets config:

```sh
pnpm paperclipai doctor
npx paperclipai secrets doctor --company-id <company-id>
```

### Environment Overrides

| Variable | Description |
|----------|-------------|
| `PAPERCLIP_SECRETS_MASTER_KEY` | 32-byte key as base64, hex, or raw string |
| `PAPERCLIP_SECRETS_MASTER_KEY_FILE` | Custom key file path |
| `PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY` | Keys that only open what they encrypted, separated by commas (base64 or hex). Used while the master key is changed |
| `PAPERCLIP_SECRETS_STRICT_MODE` | Set to `true` to enforce secret refs |

## Changing the Master Key

Change the master key while the instance runs. During the change the new key encrypts and both keys open values.
The maintenance command can then encrypt older values again and let the servers start without the old key.

**Keep the old key offline for good.** Database backups and archives from before the change still need it. Do not
remove it from a server before retirement succeeds.

Each encrypted value names its key by a short fingerprint. Once a change has begun, a server logs the names of its keys
when it starts (`Secrets master keys of this server`), and it refuses to start without a key that has data.

**Before you begin,** set `PAPERCLIP_TOOL_ACTION_SIGNING_SECRET` if it is not set. Without it, servers sign waiting tool
calls with a secret derived from the master key, and recognise a repeated call by it. Let running turns and waiting calls
finish, stop all servers, set it, and start them. Otherwise a waiting call is cancelled, or a turn that repeats a call
sends it twice. A server with a second key refuses to start without it.

Use the inline `PAPERCLIP_SECRETS_MASTER_KEY` on each server and for the commands below. A file mount can change
under a running process. Keep each server's settings fixed until its next restart. If host names or paths change, set
`PAPERCLIP_RECOVERY_DISK_ID` to a stable, non-secret name for each sign-in recovery directory before starting.
Use the same name only for the same disk. Otherwise the server uses its host name and directory path.

1. **Let every server read the new key.** Put it in `PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY` and restart each server.
   The old key still encrypts. Go on only when every server runs this release and logs the same two names. Look on the
   machines themselves that no server of an older release is left. An idle one can be invisible in the database.
2. **Swap the two.** The new key goes in `PAPERCLIP_SECRETS_MASTER_KEY`, the old one in
   `PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY`. Restart the servers one after another.
3. **Encrypt the older values again.** Finish work-folder imports first. Do not run other maintenance writers,
   checkpoint moves, imports or restores during the pass or retirement. Check the machines again for older servers.
   Use the servers' settings and database role with `DATABASE_URL`. With no argument the command shows the writers.
   Check the names against step 2. The other commands report counts and error codes, never values.

   ```sh
   node server/dist-runtime/secrets-master-key.mjs
   node server/dist-runtime/secrets-master-key.mjs count
   node server/dist-runtime/secrets-master-key.mjs encrypt-again --megabytes-per-second=20
   ```

   The command checks each replacement before it commits a small batch and its saved position together. Stop it
   with Ctrl-C. Start it again to resume. Exit code 3 means stopped or rows still busy (`leftForLater`). Let the
   work finish and run it again. A completed round resets the saved position. `count` always starts a fresh scan.
   `workspace_import_in_progress_or_interrupted` gives the number of unfinished work-folder imports. An interrupted
   import leaves a reservation even if its program has stopped. Resume and finish the import with both keys before
   retrying. Waiting or clearing the reservation by hand is not a fix.
4. **Restart every server with both keys.** A process that saw an older value can still write it back from memory.
   Check every disk, including servers that are down. Start a server on each disk. Look on the machines for old
   processes that no longer have a database connection. Stop them before you continue.
5. **Check again, then retire.** Run `count`, then `node server/dist-runtime/secrets-master-key.mjs retire`.
   Retirement counts again and checks the servers before and after the scan. Exit code 1 is a refusal. Keep both keys.
   - `stillOnAnotherKey` counts readable database values still needing the old key. Repeat steps 3 and 4 for these.
     `runningTurns` counts live turns from the overlap. Let them finish. Held event text is not rewritten.
   - `movedStates` counts moved checkpoints from before the switch or without a current file key. The records inside
     a file may still require the old key. Restore these states with both keys, then repeat steps 3 and 4. Only move
     states with the new writer and a mover that also encrypts the enclosed records again.
   - `olderFiles` counts sign-in recovery files that still need the old key. Let normal sign-in recovery settle them.
     The command never replaces a file. Each server reports on startup, every 30 seconds and on shutdown.
     `uncheckedDisks` means a disk needs a successful report after the last old writer stopped. Check permissions and
     start a server with both keys on that disk. A crashed server counts as present for at least five minutes.
   - `unreadable` and `unreadableFiles` count database values and recovery files that neither key opens. These stay
     unchanged and do not block retirement. Investigate them separately. The local startup log identifies files by
     the SHA-256 of their full path (no trailing newline), with `recovery_unreadable` or `recovery_old_key`.

   **Only after retirement succeeds**, remove `PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY` and restart the servers.
   Run `count` once more. Do not start an old deployment. The instance keeps the retired derivation root encrypted
   under the new key so it can open old run traces. It never rewrites the trace objects.

**To go back before retirement,** stop the command, swap the settings back and restart with both keys. Repeat steps
2–5 in the reverse direction, with the original key writing. Do not downgrade to a single-key release: it cannot
read traces from the intervening period. After retirement, the retired key cannot become the writer again.

**A key that is lost for good.** What it encrypted can't be opened any more. To let the servers start without it, stop
them, and delete its row: `delete from secrets_master_keys where key_id = '<its name in the message>'`.

## Strict Mode

When strict mode is enabled, sensitive env keys (matching `*_API_KEY`, `*_TOKEN`, `*_SECRET`) must use secret references instead of inline plain values.

```sh
PAPERCLIP_SECRETS_STRICT_MODE=true
```

Recommended for any deployment beyond local trusted.

Authenticated deployments default strict mode on unless explicitly overridden by
configuration or `PAPERCLIP_SECRETS_STRICT_MODE=false`.

## External References

Provider-owned secrets can be linked without copying values into Paperclip by
using `managedMode: "external_reference"` plus a provider `externalRef`.
Paperclip stores metadata and a non-sensitive fingerprint, never the value.
Runtime resolution remains server-side and binding-enforced.

The built-in AWS, GCP, and Vault provider IDs currently accept external
reference metadata, but runtime resolution requires provider configuration in the
deployment. Their provider health check reports this as a warning until
configured.

For hosted Paperclip Cloud on AWS, see the AWS Secrets Manager operational
contract — required env vars, IAM/KMS scoping, naming and tag conventions, and
backup/rotation/incident runbooks — in `doc/SECRETS-AWS-PROVIDER.md`.

## Provider Vaults

A *provider vault* is a named, company-scoped configuration that points secret
material at one of the supported provider backends. Each company can configure
multiple vaults, including more than one vault per provider family, and pick a
default vault per family for new secret operations. Existing secrets created
before any vault was configured continue to resolve through the deployment-level
default provider — no migration is required.

### Where to configure

Open `Organization Settings → Secrets` in the web app and switch to the
`Provider vaults` tab. From there you can:

- Create a vault for any supported provider family.
- Edit the non-secret config of an existing vault.
- Set one ready vault per provider family as the company default.
- Disable a vault (a soft delete that keeps audit history).
- Run a health check against a vault and read the latest result inline.

The same operations are exposed under
`/api/companies/{companyId}/secret-provider-configs` for automation. See the
[secrets API reference](/api/secrets#provider-vaults) for the full route table.

### Custody Of Provider Credentials

Provider vaults intentionally store only **non-sensitive** configuration:
region, project id, namespace, prefix, KMS key id, mount path, address, and
similar routing metadata. The API, UI, and activity log never accept, return,
or display provider credential values. Submitting fields with names like
`accessKeyId`, `secretAccessKey`, `token`, `password`, `serviceAccountJson`,
`privateKey`, `keyFile`, `unsealKey`, or any common credential alias is rejected
at validation time.

That keeps the bootstrap rule from the AWS provider applicable to every
provider family: **provider credentials live in deployment infrastructure
identity, not in Paperclip company secrets**. Allowed credential sources are
workload identity attached to the Paperclip server (instance profile, IRSA, ECS
task role), `AWS_PROFILE` / SSO / shared config for local runs, an orchestrator
secret store that boots the server, or short-lived shell credentials for local
development. Do not paste long-lived API keys into the vault config.

### Vault Status

Each vault carries a status that drives what the runtime can do with it:

| Status        | Meaning                                                                                       |
|---------------|-----------------------------------------------------------------------------------------------|
| `ready`       | Selectable for create/rotate/resolve. Eligible to be the default.                             |
| `warning`     | Saved config exists but health needs attention (for example missing AWS env). Still selectable. |
| `coming_soon` | Visible and editable as draft metadata, but locked out of all runtime operations.            |
| `disabled`    | Soft-deleted. Hidden from the secret create/rotate flow.                                      |

`gcp_secret_manager` and `vault` are pinned to `coming_soon` until their
runtime modules ship. The settings UI lets you save draft configuration for
those providers (and surfaces them on the vault list), but secret create,
rotate, and resolve calls that target a coming-soon vault fail with a clear
runtime-locked error.

### Default Vault Behavior

A company can mark **one** ready (or warning) vault per provider family as the
default. The secret create and rotate dialogs preselect the default vault for
the chosen provider so operators don't have to remember which vault to pick.
Coming-soon and disabled vaults cannot be marked default; attempting to do so
returns a validation error. Setting a new default automatically clears the
previous default for that provider.

If a secret is created without any `providerConfigId` (no vaults exist yet, or
the operator clears the selector), runtime resolution falls back to the
deployment-level provider configuration — the same path existing installs use.
This keeps secrets created before any provider vault was configured working
without migration. Picking the default in the UI is an explicit selection, not
a runtime fallback: the create call still sends an explicit `providerConfigId`.

### Multiple Vaults Per Provider

Multiple vaults from the same provider family are first-class. Common patterns:

- Two AWS vaults pointing at different regions or KMS keys for environment
  separation.
- A staging Vault address alongside a production address.
- A dedicated GCP project for a single product line while the rest of the
  company uses another.

Each vault has its own display name, status, default flag, and health record.
Operators choose the vault explicitly when creating or rotating a secret; the
default vault is preselected to avoid accidental routing to the wrong account.

### Per-Vault Health Checks

`POST /api/secret-provider-configs/{id}/health` runs a provider-specific health
probe and stores the result on the vault row. The settings UI exposes the same
action and renders the result inline. Health responses include a status,
operator-facing message, and structured guidance (such as missing env var
names, expected credential sources, and backup reminders). They never include
provider credentials or secret values. Coming-soon vaults always return a
`runtime_locked` health code and never call into provider modules.

### Provider-Specific Notes

**Local encrypted vaults** wrap the existing `local_encrypted` provider. The
master key path and rotation guidance described above still applies. A local
vault config is mostly bookkeeping plus an explicit acknowledgement that the
key file is backed up alongside the database.

**AWS Secrets Manager vaults** read the per-vault `region`, `namespace`,
`secretNamePrefix`, `kmsKeyId`, `ownerTag`, and `environmentTag` to route
managed writes and external-reference reads. The vault config supplements (and
can override) the deployment-level `PAPERCLIP_SECRETS_AWS_*` env. Bootstrap
credentials still come from the AWS SDK default credential chain — see
`doc/SECRETS-AWS-PROVIDER.md` for the full IAM and KMS contract.

**1Password vaults** link existing 1Password item fields as company secrets.
The provider is link-only: it never creates, changes or archives an item, and
creating, rotating or writing a value through it is refused. See
[1Password Provider](#1password-provider-link-only) below.

**GCP Secret Manager** and **HashiCorp Vault** vaults are coming soon. You can
save draft `projectId`, `location`, `namespace`, `address`, and `mountPath`
metadata so the company is ready to flip them on when the provider modules
ship. Vault `address` values must be origin-only `http(s)://host[:port]` URLs;
addresses with embedded credentials, paths, query strings, or fragments are
rejected.

### 1Password Provider (link only)

The `onepassword` provider reads fields of existing 1Password items with a
service account token that the deployment holds. It fills the same provider
slot as AWS Secrets Manager. Paperclip's secret store keeps a pointer, never the
value: each resolution reads 1Password, and nothing is cached in the provider.

**The run's copy.** A value served to an agent's run, in its environment or
through the agent's own read, is also registered on that run so Paperclip can
mask it in the run's logs, outputs and task text, as it does for every secret.
That copy is encrypted with the server's master key and kept in the run record's
redaction registry for as long as the run record exists. Turning a provider
vault off, refusing the item or unlinking the secret does not remove it, and run
records are never rewritten. It is read only to mask.

**Server settings.** All are deployment settings; none is a company secret or
a vault config field. The first three are required.

| Variable | Meaning |
|---|---|
| `PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN` | The service account token. Never stored in Paperclip. |
| `PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS` | Comma-separated `<companyId>:<vaultId>` pairs: the one vault each company may use. |
| `PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS` | Comma-separated 26-character item ids that are never served, such as the server's own keys. |
| `PAPERCLIP_SECRETS_ONEPASSWORD_RUN_READS_PER_HOUR` | Optional. The hourly ceiling on each company's runtime reads (see Budget). Default 2,000. |

The provider is ready only when the token is present, the mapping parses and
maps at least one company, and the refused list is present and parses. An absent refused list is not an empty
list: the provider then reports not ready and serves nothing. A board user
cannot change the mapping; adding a company is an edit and a restart.

**The token stays with the server.** While the server is still loading, and before
any of its modules starts a process, it moves the token out of its own
environment into memory and deletes `PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN` from
the environment. A token set in the server's `.env` file is moved the moment that
file is loaded; one in the environment wins over it. So no process the server
starts (the version and platform checks at startup, a workspace's provision
command or runtime service, an agent's command, a chat session, a remote command)
inherits it; only the provider's worker is handed it. The maintenance programs
(`agent-files`, `ephemeral-migration`, `native-harness-prestage` and
`online-workspace-migration`) do the same. Changing the token is an edit and a
restart.

**What is enforced, before any call to 1Password:**

- A company may create a 1Password provider vault only for its mapped vault.
  Linking, binding, listing and every resolution also need that vault in the
  `ready` state; `warning` is not enough, and a 1Password secret with no
  provider vault never resolves.
- Company secrets only. User-scope values and plugin-owned secrets are refused.
- References are ids only: `op://<vaultId>/<itemId>/<fieldId>`, or
  `op://<vaultId>/<itemId>/<sectionId>/<fieldId>` for a field in a section.
  Vault and item ids are 26 letters and digits; section and field ids are 1 to
  128 letters, digits, `_`, `-` or `.`. Names and any other spelling are
  refused.
- A refused item id is refused at linking, at binding and at every resolution,
  and again on the item id 1Password returns.
- Only `latest`. A pinned version or a provider version reference is refused.
  A pointer has nothing to rotate in Paperclip: a rotation of one is refused,
  including one that saves the same reference again.
- One pointer per field: a partial unique index on the company and the stored
  reference. Linking the same field again returns the existing secret. A
  pointer's name and key are built from the field's ids, never from the item's
  title, and changing a pointer's reference, provider vault, name or key is
  refused. Another field is another secret.

**Linking.** A link is verified with one read of the item: the ids found must
equal the ids asked for, an archived item is `not_found`, and an item tagged
both `service/paperclip` and `use/service` is refused. A blank field, one that is
empty or holds only whitespace, is refused too. The stored reference is
built from the ids verification returned. The import preview does not read
items; an import's commit verifies each row.

**Resolution** reads the item and picks the field by its ids, never by a label:
another field whose label equals the id is never served in its place, also once
the linked field is gone (`not_found`). The value is used only if
the returned vault is the company's mapped vault and the returned item is the
stored item. A provider vault that is turned off, missing or another company's
answers `provider_unavailable`. A field that has become blank since it was linked
answers `invalid_request`, so a run never gets an empty value that counts as
success. Failures map to fixed codes, which are also
written to the access records: `not_found`, `invalid_request`, `throttled`, `access_denied` and
`provider_unavailable`. All of them fail closed, and no text from 1Password is
shown. A prepared setup that holds a 1Password value is never kept for warm
turns.

**Isolation.** The provider's reads run in their own worker thread with an
empty environment and a 30-second deadline. A result over 1 MiB (counted in
bytes), or one that contains the token, is refused whole; it is never altered.
These reads are not tools, and nothing is added to a 1Password connection.

**Health.** The global check makes no call: it reports whether the token is
present, the mapping parses and the refused list is there. A provider vault's
health check reads the mapped vault once, and reports, for each 1Password
connection of the company, whether its credential is the provider's token,
compared by SHA-256 so that neither is shown.

**Import.** A ready 1Password vault lists its items for import (board only). The
default field is `credential` for API Credential items and `password` for
Password and Login items; any other field is linked by its ids. An imported
secret's name and key are built from the field's ids, so the import dialog shows
them without letting them be edited; only a description can be added. A vault's
listing is kept for sixty seconds and shared by requests made at the same time, so
paging and searching reuse one read.

**Budget.** Each company has an hourly budget of 1Password reads for board work:
at most 20 listings, and at most 300 reads in all for listing, verifying links
and imports, and health checks. Runtime reads (a run's or an agent's read of a
pointer, which is read on every use) have their own bounds: an hourly ceiling of
2,000 reads per company, counted per reference (set another with
`PAPERCLIP_SECRETS_ONEPASSWORD_RUN_READS_PER_HOUR`), and at most 16 of a
company's reads in flight at once. Past any of these, a read is refused with
`throttled` before any call. The budgets are kept in memory by each server
process.

**Tests.** `server/src/__tests__/onepassword-secrets-provider.integration.test.ts`
drives the server's routes and database, with nothing replaced, for what needs no
call to 1Password: readiness, the mapping, refused items, `latest` only, link only,
company scope only and the listing budget. The calls are tested against a real account by
`server/src/__tests__/onepassword-secrets-provider.live.integration.test.ts`, which
runs only with `PAPERCLIP_ONEPASSWORD_LIVE=1`; see its header. The typecheck holds
the SDK 0.5.0 contract in `server/src/secrets/onepassword/sdk-contract.ts`.

### Remote Import From AWS Vaults

AWS provider vaults can import existing AWS Secrets Manager entries as
Paperclip `external_reference` secrets. This is a metadata-only link: Paperclip
stores the AWS ARN/path, a fingerprint/version reference, and binding metadata.
It does not read, copy, store, log, or display the remote plaintext secret
value during preview or import.

Operator flow in the web app:

1. Open `Company Settings -> Secrets`.
2. Confirm at least one AWS provider vault is `ready` or `warning`.
3. In the `Secrets` tab, choose `Import from vault`.
4. Select an AWS vault, search the remote inventory, and load more pages as
   needed.
5. Check the rows to import, review/edit the Paperclip name and key, then
   submit.
6. Review the result summary for created, skipped, and failed rows.

The preview list is intentionally paged and search-first. AWS accounts can have
large per-Region inventories, and `ListSecrets` returns opaque `NextToken`
cursors. Do not expect Paperclip to crawl a whole account in the background;
load pages deliberately and retry throttled requests with backoff.

Remote import exposes AWS secret metadata visible to the Paperclip runtime
role, including names/ARNs and safe derived fields such as dates, whether a
description or KMS key exists, and tag count. Treat names, ARNs, tags, and
search text as operational metadata that may be sensitive. The API and activity
log must not store raw descriptions, tags, plaintext values, provider
credentials, or raw AWS error blobs.

Required AWS posture:

- Preview needs optional `secretsmanager:ListSecrets` permission on
  `Resource: "*"`. AWS does not support constraining `ListSecrets` to
  individual secret ARNs or tags as an IAM boundary.
- Preview/import must not call `secretsmanager:GetSecretValue`,
  `secretsmanager:BatchGetSecretValue`, or KMS decrypt.
- Runtime resolution of an imported reference still needs
  `secretsmanager:GetSecretValue` on the selected external ARN/path and KMS
  decrypt when that secret uses a customer-managed key.
- Keep managed create/rotate/delete permissions scoped to the Paperclip
  deployment prefix. Do not broaden managed write/delete permissions just
  because import inventory is enabled.

Safe scoping comes from deployment posture rather than AWS list filtering:
dedicated Paperclip runtime roles per environment/account, AWS vaults pointed at
the intended account and Region, import-enabled roles only where inventory
exposure is acceptable, and user-only access to the import routes. Tags and
name filters are search aids, not a permission model.

If import preview fails:

- `AccessDenied` or `not authorized`: the runtime role is missing
  `secretsmanager:ListSecrets`; add the optional inventory statement only if
  remote import should be enabled for that vault.
- Throttling: retry after a short delay and narrow the search before loading
  more pages.
- Invalid cursor: refresh the preview; AWS `NextToken` values are opaque and
  can expire or become stale.
- Runtime resolution failure after import: verify `GetSecretValue` and KMS
  decrypt scope for the selected external secret. Being visible in inventory is
  not proof that the runtime role can read the value.

### Backup And Restore

Each provider family has a different backup story:

- `local_encrypted`: back up the local master key file and the Paperclip
  database together. Either alone is not enough to restore the encrypted
  values, and the vault row only records the path and acknowledgement, not the
  key bytes. This includes user-scoped values: the database holds
  `user_secret_definitions`, `user_secret_declarations`,
  `company_secrets.scope = "user"` rows, version metadata, and owner ids; the
  key file is required to decrypt their local material.
- `aws_secrets_manager`: back up Paperclip's database for vault metadata
  (vault id, region, prefix, KMS key id, default flag, bindings, version
  pointers, user-secret definitions/declarations, owner ids, and access-event
  metadata). The actual secret values live in AWS Secrets Manager under the
  configured prefix or operator-owned external refs; restore by pointing the
  same Paperclip company at the same AWS namespace and confirming the runtime
  role still has `GetSecretValue` plus KMS decrypt for both managed and linked
  user-scoped values. The full restore checklist lives in
  `doc/SECRETS-AWS-PROVIDER.md`.
- `gcp_secret_manager` and `vault`: while these are coming soon, only the
  draft vault config exists in Paperclip. Database backups capture it. There
  is nothing to restore on the provider side until runtime support lands.

### AWS Provider Bootstrap Boundary

The AWS Secrets Manager provider cannot bootstrap itself from Paperclip
`company_secrets`. Its initial AWS access must be present before the server can
create or resolve AWS-backed company secrets, regardless of whether you use the
deployment-level default or a per-company vault.

For Paperclip Cloud, provision the server runtime IAM role/workload identity,
KMS key, deployment prefix, and non-secret `PAPERCLIP_SECRETS_AWS_*` environment
configuration before enabling AWS-backed secrets in the web app. For
self-hosted and local runs, use the AWS SDK default credential chain: instance
profile, ECS task role, EKS IRSA/OIDC web identity, AWS SSO/shared config via
`AWS_PROFILE`, or short-lived shell credentials for local development.

Do not store AWS root credentials or long-lived IAM user access keys in
Paperclip secrets. Bootstrap material belongs in infrastructure IAM/workload
identity, the process environment, an AWS profile, or the orchestrator secret
store.

## Migrating Inline Secrets

If you have existing agents with inline API keys in their config, migrate them to encrypted secret refs:

```sh
npx paperclipai secrets migrate-inline-env --company-id <company-id>
npx paperclipai secrets migrate-inline-env --company-id <company-id> --apply

# low-level script for direct database maintenance
pnpm secrets:migrate-inline-env         # dry run
pnpm secrets:migrate-inline-env --apply # apply migration
```

Use the CLI command for normal operations because it goes through the Paperclip
API, creates or rotates secret records, and updates agent env bindings with
audit logging.

## Portable Declarations

Company exports include only environment declarations. They do not include
secret IDs, provider references, encrypted material, or plaintext values.

```sh
npx paperclipai secrets declarations --company-id <company-id> --kind secret
```

Before importing a package into another instance, use those declarations to
create local values or link hosted provider references in the target deployment.
For hosted providers such as AWS Secrets Manager, the hosted provider remains
the value custodian; Paperclip stores metadata and provider version references,
not provider credentials or plaintext secret values.

## Secret References in Agent Config

Agent environment variables use secret references:

```json
{
  "env": {
    "ANTHROPIC_API_KEY": {
      "type": "secret_ref",
      "secretId": "8f884973-c29b-44e4-8ea3-6413437f8081",
      "version": "latest"
    }
  }
}
```

The server resolves and decrypts these at runtime, injecting the real value into the agent process environment.
