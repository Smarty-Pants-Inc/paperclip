---
title: Google Antigravity
summary: Set up and run Google Antigravity agents in Paperclip with Gemini 4 and Gemini 3.8 Flash, Google sign-in or Gemini API keys, and read-only /plan reviews
---

Google Antigravity runs as a qualified harness (`antigravity_runtime`) under Paperclip Runner. Paperclip executes Google's pinned official Antigravity ACP server (`1.5.2`) with exact-model admission, so you can assign real repository tasks to Gemini 4 and Gemini 3.8 Flash agents alongside Claude Code and Codex in one Paperclip company.

Every run executes one turn at a time in the task's configured workspace (an isolated local worktree when enabled, your project checkout, or a Cloud sandbox) with company skills, Paperclip MCP tools, plain-language task threads, token usage tracking, instant **Stop**, and automatic recovery from process crashes or transient Google `503` overload responses.

## 1. Quickstart

Google Antigravity is a qualified ACPX profile (revision `2`) and requires no experimental flag or operator candidate grant for ordinary tasks.

### Step 1: Provision the runtime (self-hosted only)

On a self-hosted Paperclip host (`darwin-arm64` Apple Silicon macOS or `linux-x64`), install the pinned Antigravity ACP `1.5.2` runtime once:

```sh
paperclipai runtime setup antigravity
```

This command downloads Google's versioned `1.5.2` archive, verifies its registry checksums, and installs the patched two-executable closure into Paperclip's sealed runtime store. On Paperclip Cloud, the runtime closure is bundled in the Cloud image and needs no local setup.

### Step 2: Create or update an agent

1. Open **New Agent** (or open an existing agent's **Harness** settings at `/agents/:id/runtime`).
2. Select **Google Antigravity** as the harness.
3. Connect a Google credential through `/apps/connect?source=antigravity` using either method:
   - **Antigravity sign-in:** Authenticates with your Google subscription via OAuth. On a local self-hosted instance, complete sign-in in the browser window and return to Paperclip. On a hosted or remote instance where the browser's `127.0.0.1` redirect page cannot load, copy the full redirect URL from your browser's address bar, paste it into **Antigravity redirect URL**, and click **Submit redirect URL**.
   - **Gemini API key:** Enter a `GEMINI_API_KEY` in the **API key** field (`Enter API key`).
4. Pick a model family and thinking level (for example, **Gemini 4 Neon (High)** on Google sign-in, or **Gemini 3.8 Flash (High)** on a Gemini API key).
5. Save the agent and assign a repository task.

![Google Antigravity agent setup, sign-in, and model picker](/images/adapters/antigravity/setup-connect.png)
*Selecting Google Antigravity, connecting through `/apps/connect?source=antigravity`, and choosing a Gemini model and thinking level.*

## 2. Mental model and key choices

Google Antigravity plugs into Paperclip's standard control plane: one assignee per task, atomic task checkout, shared company skills and MCP tools, activity logs, and human approval gates. Four configuration choices stay independent:

| Choice | Options | What it controls |
| --- | --- | --- |
| **Authentication route** | **Antigravity sign-in** or **Gemini API key** | Determines how Paperclip authenticates runs and which model catalog is discovered or suggested. |
| **Model and thinking level** | `<family>-<level>` (e.g. `gemini-4-neon-high`, `gemini-3.8-flash-high`) | Sets the model family and reasoning budget admitted for each turn. |
| **Execution mode** | Standard task vs. read-only **`/plan`** mode | Controls whether the agent can edit workspace files immediately or must produce a Paperclip Plan document for human approval first. |
| **Execution target** | Self-hosted host (`darwin-arm64`, `linux-x64`) or Paperclip Cloud sandbox | Controls where the pinned `1.5.2` ACP server and workspace execute. |

### Warm session and recovery lifecycle

Google Antigravity can reuse a warm session on a plugin environment that supports it. A follow-up within the warm window (half an hour by default) reuses the live Antigravity session. After the window closes, the next turn starts a new Antigravity process and resumes the saved conversation. Everywhere else, Paperclip keeps Antigravity on one turn at a time, even if a warm session is configured.

Paperclip can resume the saved Antigravity conversation in a new process after an idle close, a Stop, or a crash, so an interrupted turn can continue on the same conversation instead of starting fresh. If the saved conversation cannot be resumed, Paperclip reports the saved state as incompatible and **Retry** starts a replacement conversation in the same workspace.

### Read-only `/plan` approval workflow

Start a task comment with `/plan <request>` (or send bare `/plan` to switch the composer into **Plan** mode). Paperclip routes the turn in read-only Plan mode so the Antigravity agent inspects the repository without modifying workspace files and writes a structured Paperclip Plan document. Workspace edits begin only after a human approves the plan.

![Read-only /plan document and human approval gate](/images/adapters/antigravity/plan-approval.png)
*Antigravity inspecting a repository read-only and waiting for human approval on a structured Plan document.*

## 3. Configuration and model catalog

Under the hood, Paperclip stores a Google Antigravity agent as `adapterType: "paperclip_runner"` with:

```json
{
  "provider": "acpx",
  "acpxAgent": "antigravity",
  "model": "gemini-4-neon-high"
}
```

### Continue on another agent when quota runs out

Set `runtimeConfig.quotaFallbackAgentId` on the Antigravity agent to the UUID of an active, assignable agent in the same company with on-demand wakes enabled. The fallback agent cannot use Antigravity. For example, to continue on Opus, choose a Pi agent configured for Opus. Add the field to the existing `runtimeConfig`, not `adapterConfig`, and keep the other runtime settings:

```json
{
  "runtimeConfig": {
    "quotaFallbackAgentId": "c6a3e73a-ef9a-4c11-bf05-a4c9392aafc2"
  }
}
```

Paperclip checks the agent when you save and again before reassignment. If Gemini quota is exhausted before dispatch or Google ends a turn with a quota refusal, Paperclip comments on the task, names the new agent and its configured model, and reports Google's reset time if available. The new agent starts a fresh session from the task thread. Paperclip does not switch accounts mid-turn or transfer the previous agent's session or model overrides.

Omit the field or set it to `null` to skip the pre-dispatch usage probe and keep the normal quota hold. If the configured agent is no longer eligible, a task comment explains why the task is waiting. Chats, disabled quota windows, `/swarm` limits, and temporary rate limits do not trigger reassignment. If a person's message or annotation question is still awaiting delivery, or a Retry is pending, Paperclip keeps that request with the original agent.

While the field is set, each turn takes input from one person. If two or more people comment before a turn starts, each other person's comment waits and goes to the agent in its own turn, including when one of them presses **Retry**. Comments from one person still go together. If a run stops before any provider work, an automatic recovery of that run, or the same person's **Retry**, carries that person's undelivered input. Delivery is not guaranteed in every case. If another person's waiting comment starts the next run instead, the stopped person's input is not carried into it and can be left without a turn. This is a known gap with a follow-up. Reply to the task to send it again.

If Google reports no reset time and the task cannot transfer, Paperclip rechecks the quota once. If the account is still empty, the original agent keeps the task and its pending input without another automatic retry. Use **Retry** or reply to the task to recheck. Changing the account also triggers a recheck.

### Model IDs and thinking levels

Antigravity model IDs combine a model family and a thinking level (`<family>-<level>`). Thinking level labels map to `Minimal`, `Low`, `Medium`, `High`, `Extra high` (`extra_high` on the ACP server; `xhigh` in Google account catalogs), and `Max` (Google account catalogs only).

| Auth route | Catalog source | Default suggestion | Available families and levels |
| --- | --- | --- | --- |
| **Antigravity sign-in** (Google OAuth) | Live discovery from the signed-in Google account | Account catalog order | All models enabled on that Google account, including **Gemini 4 Neon** (`Low`, `Medium`, `High`, `Extra high`), **Gemini 4 Hydrogen** (`Low`, `Medium`, `High`, `Extra high`), **Gemini 4 Carbon** (`Low`, `Medium`, `High`), **Gemini 4 Argon** (`Low`, `Medium`, `High`), **Gemini 3.8–3.5 Flash**, and **Gemini 3.1 Pro**. |
| **Gemini API key** (`GEMINI_API_KEY`) | Static catalog from pinned `1.5.2` runtime (suggestions, not an allowlist) | `gemini-3.8-flash-high` | 14 Gemini 3 variants (**Gemini 3.8 / 3.7 / 3.6 / 3.5 Flash** at `High`/`Medium`/`Low`; **Gemini 3.1 Pro** at `High`/`Low`) plus 14 Gemini 4 variants labeled **`needs a paid Gemini API plan`**. |

> **Gemini API-key quota note:** On the `GEMINI_API_KEY` route, Paperclip's exact-model admission patch (`1.5.2-paperclip.2`) admits Gemini 4 model IDs directly, but Gemini 4 inference requires a **paid Gemini API plan with Gemini 4 quota**. Free-tier API keys have zero Gemini 4 Neon quota, and free-tier API-key prompt execution is unverified in the current qualification (keys can be admitted yet still refused at prompt time). Use a paid Gemini API key (with `gemini-3.8-flash-high` as the default suggestion for keys with Gemini 3 Flash inference quota) or connect a Google subscription via **Antigravity sign-in**.

> **No Orchestrator model:** Google's pinned `1.5.2` ACP server does not expose the `"Orchestrator (Neon)"` model option.

### Running alongside other harnesses

You can run Google Antigravity agents in the same company as Claude Code, Codex, OpenCode, GitHub Copilot, and other Paperclip harnesses, or switch an existing agent's harness in `/agents/:id/runtime` without rebuilding its instructions, skills, or repository assignments.

![Antigravity runtime settings and multi-harness team view](/images/adapters/antigravity/runtime-team.png)
*Google Antigravity configured in `/agents/:id/runtime` alongside Claude Code and Codex teammates.*

### Operator-managed host: let `agy` own Google sign-in

This opt-in subscription mode is for an ordinary ACP turn on a dedicated local or SSH account. The runner must already run as that OS user. It does not switch users, borrow the controller's home, support disposable sandbox targets or enable `/swarm`. The SSH provider pack supplies runner code; the account supplies its own unmodified `agy`.

1. As that account, install Google's CLI by hand and keep `AGY_CLI_DISABLE_AUTO_UPDATE=true` in the account profile. Use the literal `true`, not `1` ([Google troubleshooting](https://antigravity.google/docs/cli/troubleshooting#resolve-self-updater-locks-and-failures), [CLI issue #1046](https://github.com/google-antigravity/antigravity-cli/issues/1046), read 2026-12-19). `agy --version` must report at least 1.5.31. The default executable is `~/.local/bin/agy`; to select another, put the **same absolute** `agyPath` in both objects below.
2. Use the same keyring/session as the runner. Paperclip does not force file-backed token storage. Disable telemetry in `/config` and check the account's setting there. For local accounts, sign in directly with `agy login` and verify `agy login --status` exits zero.
3. Set the company's billing policy to `subscription_only`. Set `"useG1Credits": false` in `~/.gemini/antigravity-cli/settings.json` and `"useAiCredits": false` inside `userSettings` in `~/.gemini/config/config.json`. Google can remove the first key at startup, because off is its default ([settings](https://antigravity.google/docs/settings), read 2026-12-21). The runner reads that omission as off, except for an ACP command without the session override below. The shared setting must always be explicitly false. Missing or unreadable files, invalid JSON, `true` and non-boolean values refuse the turn with `AGY_CREDITS_NOT_OFF`. The board reports `true` as credits on, and the other refusals as credits not confirmed off.
4. Create the agent **without** this grant first. The controller's `PAPERCLIP_AGY_SIGN_INS` is a JSON array of operator approvals, for example `[{"companyId":"<company UUID>","agentId":"<agent UUID>","agyOsUser":"agy-seat","agyHome":"/home/agy-seat","agyEnvironmentId":null}]`. Use the target OS user's absolute, canonical home. Use `null` for local, or the company's SSH environment UUID in both objects. Each user name and home must occur only once, even across companies, environment IDs and executable paths. Leave the setting unset to disable this mode.
5. For SSH, the operator can add `signInCommand` to the assignment. Use one plain Terminal line, for example `ssh -t operator@host.example 'sudo -iu agy-seat bash -lc "agy login --no-browser"'` for an operator who already has that access. Do not put credentials, passwords or keys in this field. Paperclip displays the line verbatim. It never runs it. Without this field the board shows a direct SSH command using the assigned OS user, environment address and approved CLI path. This requires your own SSH access as that user.
6. Open **Plugins → Antigravity → Gemini accounts** as a connection manager. Choose **Add Gemini account** on the assigned host user and agent, enter the Google email label and choose **Add account**. Review the command, choose **Copy command** and run it in Terminal. Complete sign-in directly in Google's CLI. Enter the code only there. Choose **Check sign-in** on the board. Use the same steps to renew. **Credits off at launch** describes the agent launch requirement, not a live session or a value read from a file. Paid credits are off by default in Google's CLI. It can drop that default from its settings at startup. **Set credits off** writes both preferences and checks them again. The status and credit controls need a verified SSH provider pack containing `dist/cli/agy-login.js`.
7. For local assignments or API setup, `POST /api/companies/<company UUID>/ai-connections` with a new shared grant. `agentIds` must contain only the approved agent. You cannot install this grant during hiring or extend it to another agent or the whole company. You can remove it even after the operator revokes approval. Recreate grants saved before agent binding. The email is an operator-supplied attribution label, not an identity obtained from Google.

```json
{
  "provider": "google", "method": "subscription", "ownership": "shared",
  "name": "Host subscription", "agentIds": ["<agent UUID>"],
  "agyOsUser": "agy-seat", "agyEnvironmentId": null,
  "agyAccountEmail": "account@example.org"
}
```

**Operator note: session bus.** On Linux, a user session bus can make `agy` look in a different session store. A failed status check does not prove the account signed out. If the assigned user's bus socket is present, the board reports unknown instead of probing a different store. Confirm the runner and the interactive CLI use the same account environment before trying again. The board does not change the bus, the keyring or the token store. It reports the agent launch policy, not the account-level telemetry setting.

The grant contains no credential reference. Only `agy` handles sign-in and renewal. The runner checks the status command's exit code, discards its output, and runs ACP with `HOME` and `GEMINI_HOME` set to the target user's OS home, `--gemini-dir` set to its `.gemini` directory. It checks the installed executable and credits before prompting. A changed binary invalidates the saved session; start fresh without deleting the old account store. Renew sign-in on the target, not through the browser callback in Paperclip. Model suggestions are static; the target confirms the requested model.

The runner saves the conversation ID in `antigravity-session.json` in runner state, separate from the account's `.gemini` store. Stop and process exit do not erase these files. If the runner cannot replace the pointer, `AGY_SESSION_POINTER_WRITE_FAILED` stops admission before the prompt. Check the runner state directory and keep the old files.

Every operator-managed local and SSH launch starts with `agy --settings '{"useG1Credits":false}' acp`. The runner checks the command's fixed arguments and both files at launch and before each prompt. A check that gates no model request (status, usage and the board's credits report) reads an omitted `useG1Credits` as Google's default, off. An ACP command without the override still requires it explicitly, and the shared setting is always required. ACP launch does not edit either file. Only the explicit **Set credits off** action writes both preferences. If Google changes the default, the command still requests `false`; there is no retry without the override.

Each operator-managed launch records one `harness.diagnostic` run event with code `acpx_agy_launch` once the `agy` process answers its first ACP request. A binary the launcher refuses never starts and is not recorded. When `agy` starts but then refuses the session, the record does not reach the run's events yet. Its JSON message carries only the fixed label `agy` followed by the sealed launch arguments (with account-home paths reduced to basenames), the `AGY_CLI_DISABLE_AUTO_UPDATE` value, and the installed `agy` binary's SHA-256, which identifies the binary. The operator's file name for the executable is never recorded. It carries no environment dump, credential path or secret.

Google documents [startup normalization](https://antigravity.google/docs/settings#how-the-cli-reads-and-saves-settingsjson) and [command-line overrides](https://antigravity.google/docs/settings#command-line-overrides) for the current session (read 2026-12-19). `--settings` belongs **before** `acp`, not among the [ACP subcommand flags](https://antigravity.google/docs/ide/extensions/acp#flags). Verify the effective setting in Google's `/config` on the target version before use; argument acceptance alone does not verify ACP behavior.

Sources (read 2026-12-18): Google's [installer](https://antigravity.google/cli/install.sh) verifies its download against the platform manifest's SHA-512; [installation and login](https://antigravity.google/docs/install) describes native keyrings and `--status`; [settings](https://antigravity.google/docs/settings) documents sparse preferences, the CLI path and `useG1Credits`. `agy acp --help` (1.6.0) lists `--gemini-dir` (default `.gemini`).

## 4. Security, credentials, and permissions

The stored-credential and pack-pin behavior below applies to the standard Paperclip-managed routes, not the operator-managed host mode above.

- **Separate runtime credential:** **Antigravity sign-in** stores a dedicated Antigravity runtime credential in Paperclip's encrypted company secret store. Google Drive and other workspace app connections stay separate.
- **Task-private credential staging:** For each run, Paperclip stages a sanitized credential JSON (client ID, client secret, refresh token, token URI, required scopes, and optional `project_id` — never an access-token cache or raw account email) into a private per-task directory (`0700` directory, `0600` token file) and removes it when the run ends. Rotated refresh tokens write back with account-identity and generation checks so concurrent reconnects cannot mix credentials.
- **Reserved environment variables:** Paperclip strips or blocks `PAPERCLIP_ACPX_ANTIGRAVITY_AUTH_JSON_SECRET`, `GEMINI_*`, and `GOOGLE_*` overrides from untrusted project environments so task-configured variables cannot hijack credentials.
- **Disconnect deletes Paperclip's copy only:** Disconnecting or removing an **Antigravity sign-in** deletes the stored credential in Paperclip and logs an activity entry, but **does not call Google's token revoke endpoint**. Your local Antigravity app and CLI stay signed in. To revoke access at Google as well, remove the app under your Google account's third-party connections (which signs that Google account out of Antigravity everywhere).
- **Binary integrity:** Every launch hashes the pinned `1.5.2` executable descriptor against its pinned digest before spawning.

## 5. Self-hosted vs. Paperclip Cloud

| Dimension | Self-hosted Paperclip | Paperclip Cloud |
| --- | --- | --- |
| **Availability** | Available now after running `paperclipai runtime setup antigravity`. | Live in production Paperclip Cloud (`antigravity_runtime`, rev 2) with no local runtime setup required. |
| **Supported host platforms** | **`darwin-arm64`** (Apple Silicon macOS) and **`linux-x64`** are supported and verified. `darwin-x64` (Intel Mac) is not supported. `linux-arm64` is statically verified only and not live-qualified. | Managed `linux-x64` Cloud environments (Paperclip Computer, Daytona, Unikraft, and platform-managed sandboxes). |
| **Google sign-in flow** | Local OAuth loopback in your browser (with manual redirect URL paste available when accessing remotely). | Hosted redirect-URL paste flow in `/apps/connect?source=antigravity` (paste the `127.0.0.1` redirect URL and click **Submit redirect URL**; single-use, POST-body only, never logged). |
| **Gemini API key** | Supported via `GEMINI_API_KEY` connection. | Supported via `GEMINI_API_KEY` connection. |
| **Experimental `/swarm`** | Opt-in local-only (see Section 7). | Not available in Cloud. |

## 6. Troubleshooting and recovery

| Symptom or error | Cause | What to do |
| --- | --- | --- |
| **`<Model> is not available with this Gemini API key. Use a key on a paid Gemini API plan that includes Gemini 4, or choose a Gemini 3 model.`** | A Gemini 4 model was selected with a Gemini API key that lacks Gemini 4 access or has zero quota (a zero-quota `429` refusal, distinct from ordinary rate limits or transient `503` overload). | Attach a paid Gemini API key with Gemini 4 quota, connect **Antigravity sign-in**, or select `gemini-3.8-flash-high` if your key has Gemini 3 Flash inference quota (free-tier API-key inference is unverified). |
| **`<Model> is not available to this Google account.`** | The selected model ID is not enabled on the signed-in Google account. | Refresh models on the connection and select a model returned in that account's catalog. |
| **`This server does not have the current Google Antigravity runtime...`** | The pinned `1.5.2` runtime closure is missing or outdated on a self-hosted server. | Run `paperclipai runtime setup antigravity` on the host (`darwin-arm64` or `linux-x64`) and retry model discovery. |
| **Transient Google `503` overload during a run** | Temporary provider capacity refusal from Google. | Paperclip automatically retries transient capacity errors and preserves already-accepted completions without duplicate replies. Wait for recovery or use **Retry** if bounded retries exhaust. |
| **Hosted redirect URL paste rejected** | Expired attempt, mismatched OAuth `state`, reused code, or another user's attempt. | Start a fresh sign-in attempt in `/apps/connect?source=antigravity` and paste the complete `127.0.0.1` URL from the address bar. |

Inspect full run traces, token usage, model receipts, and error codes directly in the task thread and run inspector.

## 7. Experimental local-only `/swarm` (off by default)

Google's pinned `1.5.2` ACP server does not include native `/swarm`. Paperclip provides an optional, **experimental, local-only** `/swarm` integration routed through Google's separate Antigravity CLI (`agy acp` `1.5.15`):

- **Enablement:** Off by default. Turn on **Settings → Experimental → Google Antigravity swarm** (`enableAntigravitySwarm`) and install the CLI runtime on the host with `paperclipai runtime setup antigravity-cli`.
- **Requirements:** Local self-hosted instance (`darwin-arm64` or `linux-x64`), local Google sign-in (on macOS the CLI uses its own keychain sign-in), and a `standard` task. Maximum request length is `16,000` characters.
- **Refused up front:** Paperclip refuses `/swarm` in Paperclip Cloud or remote environments, with a Gemini API key, in chats, in **Plan** or **Ask** mode, or when per-message model/effort overrides are set.
- **Channel selection:** Defaults to `PAPERCLIP_ANTIGRAVITY_SWARM_CHANNEL=provider_default` (Google's default CLI channel, which can change with less notice); set `stable` to target Google's stable endpoint.
- **Trust and UI boundaries:** Swarm helpers execute shell commands in Antigravity `auto` mode and are **not OS-sandboxed by Paperclip** (Paperclip's outside-path check stops the swarm on visible coordinator changes outside the task folder, not inside helper sub-shells). Paperclip displays coordinator progress steps and one combined token usage total; per-helper live UI cards are not shipped.
