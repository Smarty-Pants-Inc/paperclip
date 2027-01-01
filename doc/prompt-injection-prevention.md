# Prompt Injection Prevention

Settings → Connections is always available. It contains Decision model, Prompt
Injection Prevention, and (when its experiment is enabled) Fast response.
Decision model settings are no longer duplicated in General settings.

A connection manager can choose a **shared OpenRouter API-key connection** or a
**shared model gateway connection**, optionally edit the model, enable model
checks, and save. A gateway connection sends each check to its own saved address
with its own key, over Chat Completions, Responses or Messages, and offers the
models saved on it. A Messages address works with or without its version at the
end. Its checks go nowhere else: if the gateway is slow, full or down, built-in
detection decides. For OpenRouter, the default is
`openai/gpt-oss-safeguard-20b`. Use an OpenRouter API model ID without an extra
`openrouter/` prefix. Model suggestions are optional; a catalog outage does not
prevent manual entry. New companies and existing installations stay unconfigured
until explicitly saved. Disabling checks keeps the selection and saves the model
as entered: while checks are off, an empty field or an `openrouter/` prefix does
not stop the save. Clearing the selection turns checks off and resets the model
to the default without deleting the connection. Both work even if the connection
is gone. Switching from a gateway or a missing connection to OpenRouter starts
with the default.

The selected provider receives the complete secret-redacted tool result and a
fixed, versioned classification policy. API usage is paid and appears in Costs,
including company/project/agent/user attribution when applicable. Redaction
reduces credential exposure; operators should select a provider suitable for
their tool data. Scanned content, prompts, and model reasoning are not stored in
classifier accounting records.

At existing tool-result guards, a valid model verdict replaces the built-in
regex verdict. This allows benign source code or security-test examples that
resemble attacks. Unsafe verdicts retain `prompt_injection_blocked`. Turning off
model checks leaves built-in detection active. Missing authorization, budgets,
provider failures, invalid verdicts, or timeouts also use the original regex over
the complete original result. Local tool events/audit details record the selected
detector and bounded fallback reason. Successful model classification does not
provide a guarantee that all attacks will be detected.

If outbound redaction hides content that the existing tool return contract
would still deliver, model classification is unavailable for that result.
The guard records `input_redaction_mismatch` and scans the complete original
result with regex without dispatching or charging a model request. This prevents
instructions in secret-named fields of root strings or arrays from being
hidden behind a safe verdict, while preserving existing return values.

After two checks in a row with no answer (the deadline below passes, or a proxy
returns HTTP 502, 503 or 504), built-in detection decides at once for one minute,
so that tool calls do not each wait for a silent connection. An answer to an
older read ends this pause early. Otherwise, one check tries again after the
minute. HTTP 429 with a future `Retry-After` starts a separate wait, capped at
five minutes from that response. Overlapping checks can extend the deadline
but never shorten or cancel it. Reads queued for budget admission also honor
`Retry-After` when their turn comes. During either pause, built-in detection
records the reason without a model invocation, reservation or charge.
**Test model checks** bypasses both pauses, not authorization or budgets.
A passing test (both samples correct on the same selection) ends both pauses
and is the only way to end `Retry-After` early. Each server process keeps pauses
in memory by company, connection, grant and model, for OpenRouter and gateways.

Each classification makes at most one provider request, with a 10-second deadline
that cancels the request. Client disconnects and existing active-run cancellation
signals also cancel classification; a caller that stops during classification
gets no regex fallback. If a read finds the checks off or not set up when it
starts, it behaves as usual even if its caller stops meanwhile. Approved actions
retain their own lifetime after the originating run ends.

The complete serialized request body, including policy, input, model,
and API options, must fit in 256 KiB; larger inputs use built-in detection without
truncating a prefix for the model. Output is capped at 4,096 tokens, including model reasoning. Caller
cancellation propagates after accounting settlement. Existing argument checks,
result return values, summary hashes, signatures, and ignored paths are unchanged.
A blocked tool result cannot undo a write already performed by the tool.

Error messages from a tool's MCP server and resources an agent reads through a
named MCP gateway (`resources/read`) pass the same check as tool results. The
agent receives the same redacted resource value a tool result would deliver.
A blocked read returns `prompt_injection_blocked` and is recorded in the audit
log. A client disconnect cancels the read's model check.

**Test model checks** uses two fixed samples (benign code and malicious
instructions) from saved settings. Both must receive correct model verdicts to
pass; fallback is a failed model test. Save edits before testing. The test is
charged and does not accept arbitrary content.

## Management API

All paths start with `/api/companies/:companyId/prompt-injection-prevention`.
Company access and board identity are required. Configuration, model listing,
and tests require connection-management permission. Agents cannot manage this
service. GET returns null settings and empty choices to a board user without that
permission. No API returns credentials.

| Method | Suffix | Operation |
| --- | --- | --- |
| GET | (none) | Settings/defaults and eligible shared connections |
| PUT | (none) | Strict `{ enabled, connectionId, grantId, model }` settings |
| GET | `/models?connectionId=...` | Authorized cached OpenRouter suggestions, or a gateway connection's saved models |
| POST | `/test` | Empty object; two fixed sample classifications |

Identified users retain membership and credential audience restrictions. Agents
retain installation restrictions. Company sponsorship applies only to an
already-admitted gateway operation without a responsible user; a denied person
is never retried as a system caller. Runtime credentials always come from the
connection vault, never process environment fallback.

## Accounting and recovery

`company_prompt_injection_prevention` retains selections after connection
removal. `prompt_injection_invocations` keeps archival attribution, policy/model,
verdict categories, bounded errors, token usage, provider request ID, and a link
to the cost event. It stores no scanned content. Each check reserves the largest
reservation specified by the applicable hard-stop spending policies. With such a
policy, checks in the same company take turns reading exposure and committing
their reservations. This includes settings tests. A check takes its turn before
it locks any row, so waiting checks never keep others from the company's row.
They wait in the server's memory, and only the first of each server process
waits on a database connection. A check that is still in that line after five
seconds leaves it, and built-in detection decides with the reason `timeout`,
without an invocation, a reservation or a charge. This does not count as a
silent connection. There is no line and no extra lock without such a policy.
All admission locks end before the model request, so requests that fit can run
together. Reservations are estimates, not provider price caps; other kinds of
paid work can still start from the same balance.

Settlement records the charge and updates the hold together without the company
writer lock. Charges use `usageKind: prompt_injection`, biller `openrouter` or
the gateway kind (such as `chat-completions-api`), and idempotency key
`prompt-injection:<invocation-id>`. Run attribution stays on the invocation;
there is no heartbeat run receipt. Financial changes queue threshold evaluation.

- A known rejection without usage, cancellation before dispatch, or a request
  that never left costs nothing and leaves no hold. A request never leaves if
  its connection fails to open: refused, unknown host or failed TLS handshake.
  A reported price counts even if the check failed.
- Gateway usage without a price is unpriced, even if the gateway omitted the
  token counts. The same applies to timeouts, server errors and cancellation
  after dispatch without a price: the provider may have done work. The hold
  ends only if the saved connection still identifies a gateway. A hard stop
  that blocks unpriced usage refuses further work in scope until correction
  or window expiry. An explicit allow policy permits unpriced usage but does
  not discard outstanding reservations. Neither policy invents a price.
- Recovery marks checks running for more than 120 seconds interrupted without
  retrying. It treats missing receipts as unpriced. If the connection record
  is missing or unreadable, recovery records the biller as `unknown`. As with
  OpenRouter, the hold stays until reconciliation and prevents agent deletion.
  A late price can correct the same event and settle the hold.

This change adds no first-party Telemetry.

## Google Workspace content

Email bodies, documents, files and calendar events returned by the built-in
Google Workspace connection are treated as untrusted. Before an agent receives
a Google result, Paperclip checks the whole result, including structured data,
text inside embedded file resources and error text from Google. If it finds
instructions aimed at the agent, such as "ignore previous instructions" or a
request to send credentials, it withholds the entire result and the agent gets a
`prompt_injection_blocked` error instead. One detector decides each result. By
default it is the built-in pattern detection. If the company has turned on model
checks, the selected model classifies the result, and a valid model verdict
replaces the pattern verdict: an unsafe verdict blocks the result, and a safe
verdict lets it through even if a pattern matched. When the model check cannot
give a valid verdict (for example a timeout, a provider failure, a missing
budget, a result too large for the model request, or redaction that would hide
delivered text from the model), the built-in patterns decide instead.

The check runs on every path that hands Google content to an agent: direct tool
calls, repeated calls that collect a long-running result, ask-first actions when
they run after approval (a later replay returns only the already-checked
result), board test calls, calls made from an MCP Apps view, and resource reads
through a named MCP gateway. Results larger than 1,000,000 bytes are rejected
without being delivered. Results too large for the model request (256 KiB) are
still checked in full by the built-in patterns.

The check does not guarantee that every attack is caught. Built-in patterns
cover a small set of common English phrasings; reworded, translated or
obfuscated instructions can pass. A model verdict can also be wrong, and a
safe model verdict is final even when a pattern matched. Text is checked as it appears in the result: base64-encoded file bytes and
images are not decoded or read. Blocking a result cannot undo a write the same
call already made. Not checked: tool names and descriptions that Google
publishes, prompt templates (`prompts/get`), questions Google asks a person
during a call, failure messages of long-running Google tasks (at most 500
characters), and MCP Apps view documents, which go to the browser rather than
to the agent. Arguments an agent sends to Google are not checked for injected
instructions.
