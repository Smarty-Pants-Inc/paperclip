---
title: Primary Agent Links
summary: Links between one person's primary agents in two companies, on one server or two
---

A link is the standing permission for a person's primary agent in one company to
message that same person's primary agent in another company, and to act as it
(see [Acts](#acts)). The two companies
can be on one server or on two. Each company keeps its own **half** of the link,
and each half governs both directions at its own end.

Only an instance admin makes a link. The person stops and restarts their own
link. An instance admin may stop any one link. Three switches pause links while
they are set, and are never written onto a link:

- the company's own setting (`PUT /api/companies/{companyId}/primary-agents-cross-company`), on by default;
- the server's kill switch, `primaryAgentLinksStopped` in `PATCH /api/instance/settings/general`;
- the instance guard, `enablePrimaryAgentLinks` in `PATCH /api/instance/settings/experimental`.

The guard is off by default, and a missing or invalid value reads as off. While
it is off, no link can be made or remade, every half is paused, the exchange
refuses every call, and the link key sets are not served. Only an instance admin
changes the guard or the kill switch, signed in. A Cloud experimental-settings
manager cannot change the guard, and an assistant connection cannot change
either.

## What is trusted, and what is not

Nothing secret crosses between servers, and nothing needs renewing. The operator
passes only public facts: an address, a company id and a user id.

- Each company has a **link-only signing key** (ES256). It is a separate set from
  the keys that sign connection tokens for clouds, with its own key ids, so a link
  statement is never signed with a key a cloud trusts. The private half is
  encrypted with the vault master key.
- Each call between servers carries a signed statement in the header
  `Paperclip-Primary-Agent-Link-Assertion`. The receiver reads the sender's link
  key set from the address the instance admin recorded on its own half, never from
  the statement.
- **What a verified statement proves:** which company of which server sent the
  call, and for which of that company's people, as mapped on both servers by an
  instance admin. Every local identity, target and label comes from the receiving
  server's own half.
- **What it does not prove:** which agent or run on the other server asked, or
  that the other server checked its own person, membership, setting or primary
  agent. A dishonest or compromised linked company can call as any of **its
  mapped people**. For a message, that reaches the matching local primary agent
  as text. For an act, it runs the listed operations as that person's primary
  agent here, with that agent's own rights and within that person's own
  authority here (see [Acts](#acts)). It never reaches people who are not
  mapped, it cannot answer a card or an approval (those are not on the act list
  in this cut), and the receiving server applies its own checks to every call.
- For `hello`, `stop` and messages, the https origin is the root of trust.
  **An act verifies only with a key the half trusts:** each half records the
  other company's link keys (each key id with its public key's thumbprint) read
  at the make, at a remake and at a re-issue, and adds a key only when a
  statement signed by a key it already trusts names it by thumbprint. When the key set cannot be read at the make (the other company has not
  signed anything yet, or its server is not reachable), the first `hello`,
  `stop` or message the half verifies records the key that signed it: that is
  the first pairing. An act never records trust, and elapsed time never adds a
  key. So whoever later controls the other server's name or
  certificate cannot act here with a key of their own; an instance admin here
  re-issues the half to trust a new key set.
- Someone who steals both the vault master key and the key database can sign as
  any company on that server. What limits the damage: the other servers' kill
  switches, an emergency rotation, and an admin's stop.

### The statement

| Claim | Value |
|-------|-------|
| header `typ` / `alg` | `paperclip-primary-agent-link+jwt` / `ES256` |
| `iss` | `{origin}/oidc/companies/{companyId}/primary-agent-links` (the sending company's link issuer) |
| `sub` | `primary-agent-link-user:{sender's user id}` |
| `aud` | `{receiver origin}/api/primary-agent-link-exchange`, exactly |
| `to_company`, `to_user` | the receiving company and person, which must match the receiver's half |
| `kind` | `hello`, `stop`, `message` or `act`, equal to the body's `kind` |
| `body_sha256` | SHA-256 of the exact request body |
| `iat`, `nbf`, `exp`, `jti` | `nbf` = `iat`, `exp` at most `iat` + 60 s, a fresh `jti` on every attempt |
| `link_keys` | optional: the keys the sender publishes now for links (its active key and a planned next one), each `{ kid, thumbprint }` (RFC 7638), at most four. The signing key vouches for them |

The receiver accepts a statement from `iat` − 30 s to `exp` + 30 s, a window of at
most 120 seconds. It refuses a `hello`, `stop` or `act` whose `jti` it has already
seen. The replay store survives restarts and is shared by every server process. A
half holds at most 20 `hello` and `stop` keys (kind, generation and a digest of the
statement id). They normally last about 91 seconds. A switch turned on again during
a pass can send another `hello` at the same generation. An extra `hello` at
capacity gets `429 statement_limit`. Acts keep their own 20 current keys per half,
counted apart, so a burst of acts never refuses a stop.

A new stop advances the generation. It covers older keys and any hello at its
own generation **before** the limit is applied, in the same transaction as the
stop. The stop key lasts at least until all covered keys would have expired.
At capacity only a covered slot can be reused, without shortening its expiry.
The receiver removes expired slots at startup and on the half's next verified
statement, only after the last second of allowed clock skew.
Even after re-issue the receiver refuses earlier generations and a hello at the
stopped generation while that key is live. A repeated id still held gets
`409 statement_replayed`; superseded statements get `409 stale_generation`.
Repeated stops with fresh ids at one unchanged generation still have the limit.
Restart advances again, so its hello can confirm the link.

Two refused `hello` statements of this server in a row mark the half "needs
re-issue"; that run is counted on the half itself, so a restart or a second
process does not lose it. The
body is at most 128 KiB, checked before anything parses it, on HTTP and on the
in-process path alike.

Before it reads any key set or verifies anything, the receiver checks its own
contact: the guard, the kill switch and the company's setting. When contact is
off, it answers `409 paused` and fetches nothing.

### Keys and rotation

A link key set is cached for five minutes, as its `Cache-Control` says. On an
unknown key id it is read again, at most once every 60 seconds per issuer (the
other company's key-set address). That is a best-effort cooldown: two first reads
at the same moment can both fetch, and dropping the cached sets resets it. A
planned rotation publishes the next key 24 hours before it signs, so receivers see
no gap. Every statement lists the sender's active and next keys by thumbprint
(`link_keys`), signed by the active key, so a receiver that trusts the active key
also trusts the next one from the first statement it verifies in those 24 hours.
When a planned rotation publishes its next key (`key-rotation` with `begin`,
by an instance admin), every usable half of that company says `hello` at once,
before the call answers, so even a quiet link learns the next key before it
signs; acts then continue across the rotation with no admin. A key with no such
signed path (an emergency rotation, or a key id that later names another key)
is not trusted for acts: the act is refused `401 acts_need_reissue`, the half
shows "acts need a re-issue" (`actsNeedReissue`) to its person and to instance
admins, with one audit row, and every act on it waits until an instance admin
re-issues it. Messages are not affected. After an **emergency rotation**, a
receiver can keep trusting the retired key from its cache for up to five
minutes. An admin's stop of a half, or turning the kill switch on, drops the
cached key sets at once. A key set that cannot be read
refuses that call, but never marks a half "needs re-issue".

## Stop history

Every half has a **stop generation**. It advances on every stop, end, restart,
re-bind and switch change, in the same transaction as the change. A `hello`
carries the sender's generation, and the answer carries the receiver's. The two
generations (this half's and the other's) are confirmed only by a successful
`hello` at the current generation. Work queued for a link binds to the
generations it was accepted on. It may be sent only while they are still the
confirmed ones, and the receiver checks them again.

- Stop takes effect here before its one notice. With contact off here nothing is
  sent. A missing or negative acknowledgement logs a warning but cannot undo the
  stop. A server that missed the notice can still show Open indefinitely. It
  sends no periodic hello. A later exchange, such as a hello after a switch
  cycle there, can reveal the stop. Restart here sends a hello if usable.
- Turning a switch back on says `hello` to every half that is usable again and not
  confirmed now, in batches of ten: one batch inside the call that changed the
  switch, and the rest in later passes, one batch each second. A half the person
  also stopped stays stopped.
- Saving a switch at the value it already has changes nothing: no generation
  moves, nothing is sent and no audit row is written.
- A membership that becomes active again (through company access, a member's
  status or a board claim) advances the person's halves. It never clears an end.
- A `hello` or `stop` older than one already seen is refused with
  `409 stale_generation`.

## Address rule

A server's address for links is an origin only, over https, on a name: not an IP
literal and not `localhost`. On an isolated TEST box, and only there, setting
`PAPERCLIP_PRIMARY_AGENT_LINKS_ALLOW_INSECURE_LOOPBACK=true` also allows http on
a loopback address. Calls and key-set reads leave the server process through the
guarded fetch, never from a run's box.

## Admin routes

All take an instance admin: a session, an unscoped board key, or the local
board. Agents and assistant connections are refused with
`403 instance_admin_required`.

| Method | Path | Body | Answers |
|--------|------|------|---------|
| POST | `/api/companies/{companyId}/primary-agent-links` | `{ userId, peer: { server, companyId, userId, companyName? }, checkedAt }` | `201 { link, created: true, remade: false }`; `200 { link, created: false, remade }` for a half that exists |
| GET | `/api/companies/{companyId}/primary-agent-links?userId=` | | `200 { links }` (without the label) |
| GET | `/api/companies/{companyId}/primary-agent-links/audit?linkId=&limit=` | | `200 { events }` |
| POST | `/api/companies/{companyId}/primary-agent-links/{linkId}/admin-stop` | `{}` | `200` link |
| POST | `/api/companies/{companyId}/primary-agent-links/{linkId}/admin-restart` | `{}` | `200` link (clears only an admin's stop) |
| POST | `/api/companies/{companyId}/primary-agent-links/{linkId}/reissue` | `{ peer?: { server }, checkedAt? }` | `200` link |
| POST | `/api/companies/{companyId}/primary-agent-links/key-rotation` | `{ step: "begin" \| "complete" \| "emergency" }` | `200 { step, keyId }`; `409 workload_identity_rotation_not_ready` for a `complete` within 24 hours of `begin` |

A make for a half that exists changes nothing and returns it in any state. It
remakes the half only after a recorded end (`membership_ended`,
`primary_agent_replaced`) with a `checkedAt` later than the end, and only if the
make's current checks pass. It never clears a person's or an admin's stop.

A re-issue with a new address for the other server is a new bind of the same
person and company. It needs a `checkedAt` later than the half's, passes the
make's checks, keeps every stop, and drops the old confirmation and all waiting
work. Nothing queued moves to the new address.

Refusals: `409 peer_conflict` (with the existing `link`); `422 links_disabled`,
`company_setting_off`, `kill_switch_on`, `member_inactive`, `no_primary_agent`,
`self_link`, `invalid_peer_server`, `no_public_origin`, `checked_at_in_future`,
`checked_at_required`.

## The person's routes

These take the person signed in (a session, or the local board), for their own
links only. Agents and API keys are refused with `403 signed_in_person_required`.
Another person's link answers `404`.

| Method | Path | Answers |
|--------|------|---------|
| GET | `/api/companies/{companyId}/primary-agent-links/me` | `200 { links }`: label, state, stop, `canStop`, `canRestart` |
| POST | `/api/companies/{companyId}/primary-agent-links/me/{linkId}/stop` | `200 { links }` |
| POST | `/api/companies/{companyId}/primary-agent-links/me/{linkId}/restart` | `200 { links }` (clears only the person's own Stop) |

## Between servers

| Method | Path | Answers |
|--------|------|---------|
| GET | `/oidc/companies/{companyId}/primary-agent-links/jwks.json` | the company's link key set; `404` while the guard is off |
| POST | `/api/primary-agent-link-exchange` | `200 { ok, state, generation, kinds }` for `hello` (`kinds`: what this server accepts), `200 { ok, state, generation }` for `stop`; for `act`, `200 { result: "settled", actId, operation, status, projection \| refusal, replayed }`, or `200 { result: "in_progress" \| "outcome_unknown" \| "not_found", actId }` |

Exchange refusals: `401 assertion_invalid` or `acts_need_reissue`, `404 no_link`,
`409 stopped`, `paused`, `stale_generation`, `statement_replayed`,
`idempotency_conflict` or `act_in_progress`, `413 body_too_large`,
`422 envelope_invalid`, `429 statement_limit` or `act_rate_limited`. No company
name is ever sent. The person's label for the other company comes only from the
admin's make call.

The sender reads every answer by one rule, over HTTP and in process alike: at
most 16 KiB of a JSON object, within 15 seconds. A larger answer, an array, an
empty body or anything that is not JSON reads as an empty answer; a late one as
no answer. An older server answers an act with `422 envelope_invalid`; the
sender reports that as "the other server cannot act yet" (`act_not_supported`)
and claims nothing more.

## Acts

An act lets a person's primary agent here run one listed operation as the same
person's primary agent in the other company, and read back a projection of the
answer. The other server runs it through its own API routes, as its own primary
agent for the person its half names, with every route guard, permission
decision and activity row a run's call gets there. The call has no run, so it
cannot send a message or an act on to a third company.

### The routes

Both take the calling primary agent's live, task-bound run, with a standard
credential issued for the run's one responsible person, whose current primary
agent the caller is.

| Method | Path | Body | Answers |
|--------|------|------|---------|
| GET | `/api/agents/me/primary-agent-links` | | `200 { links }`: each link's `linkId`, the label the admin gave the other company, its state and the person's thread here |
| POST | `/api/agents/me/primary-agent-links/{linkId}/acts` | `{ operation, arguments, idempotencyKey }` | `201` receipt for a new act, `200` for a repeat; `410 act_receipt_expired` for a repeat past seven days |
| GET | `/api/agents/me/primary-agent-links/{linkId}/acts/{actId}` | | `200` the act's receipt here; `410 act_receipt_expired` past its seven days |

An act is sent only on a half whose last confirmed `hello` answer listed `act`
(`409 peer_cannot_act` otherwise).

### The operations

`agentId` may name only the receiving half's mapped primary agent. Omitting it means that agent. Each operation answers these fields and nothing else:

| Operation | Arguments | Projection |
|-----------|-----------|------------|
| `agent.model.read` | `agentId?` | `agentId`, `model`, `status`, `configurationRevision`, `updatedAt` |
| `agent.model.update` | `agentId?`, `model`, `expectedConfigurationRevision` | `agentId`, `model`, `previousModel`, `unchanged: { provider, harness, binding }`, `configurationRevision`, `revisionAt` |

`unchanged` is computed on the receiving server from the agent's `adapterType`,
`adapterConfig.provider`, `acpxAgent` and `runtimeConfig.aiConnection` before
and after the change.

Every model name in a projection, `previousModel` included, is redacted as the
agent routes redact an agent's configuration when they answer it, and each
server keeps only the listed fields (also inside `unchanged`) and redacts
them both when storing the receipt and when answering from it. Any other target,
including one outside the company, settles as `403 act_target_not_mapped` before
the agent route runs. If the projection would exceed the 16 KiB exchange answer limit,
the act settles as `422 act_projection_too_large`. A change reserves space
for the full prior model before it runs; names are never truncated.

The complete agent receipt also has a 16 KiB limit, measured as UTF-8 JSON
on POST, GET and repeat POST. A result can fit the exchange but not the
receipt. The sender then stores and returns the success with its own status,
`result: null` and `projectionOmitted: true`. It applies the same rule on
first access to an oversized receipt kept by an earlier sender. Neither
audit changes and the act does not run again. The flag is absent when the
result fits.

A model change sends the model alone, on the same harness, provider and AI
connection, with the configuration revision the caller read; the route's own
revision check refuses a competing edit. The sender rejects a name that would
be redacted or changed by validation, or that exceeds the 200-character model
limit before trimming. Any other argument is refused
(`422 act_arguments_invalid`), and so is any other operation
(`422 operation_not_allowed`), before anything runs.

Not on the act list in this cut, and refused the same way (later rows add them,
each with its projection and settlement):

- a call that answers a card or gives an approval;
- a call that lists the person's pending cards and approvals;
- a lift of one of the four stops: Restart on his half, the company's
  cross-company setting, the kill switch, the guard.

Never, whatever the list becomes:

- setting any stop, and the link's admin routes: make, list, audit, admin-stop,
  admin-restart, re-issue, and the managed mark;
- the direct making of a standing credential or the direct giving of consent:
  an agent key, a board key, an assistant connection, a sign-in flow;
- a call whose answer the runner's list marks sensitive;
- deleting a task, a project, a company or an agent (deleting an agent deletes
  its run records);
- a link route, an upload or a stream.

Both are refused with `422 operation_not_allowed` before anything runs.

**A remote change never ends a turn.** A running turn blocks it
(`409 act_target_running`); try again when the agent is idle. A run starting
at the same time keeps its starting model. A goal or goal action blocks the
reset (`409 act_goal_history_present`). The reset clears only task session
pointers and runtime session state, as by hand. A receiver that disallows
discarding any task session refuses instead (`409 act_session_present`).
Run records, events, logs and provider traces stay intact.
This does not change the local configuration route for a person.

### What rights an act carries

An act carries only what the other company's primary agent may already do on
that server, acting for the person its half names, as that server's own checks
decide. It adds no right of its own: the agent's own grants, then
that person's own permissions in that company as a ceiling. A primary agent
changes its own model as a self-change. While paused it accepts only that
change, which wakes, resumes and re-budgets nothing. A read then settles as
`409 receiver_agent_paused`, which is not the link's `paused`. A primary
agent that is terminated, awaiting approval or
still being set up takes no act (`409 receiver_agent_unavailable`).

### Where an act may start

Only from the run itself: the call carries the run's own token
(`PAPERCLIP_API_KEY` in the run). A stored API key that names a live run is
refused `403 run_not_task_bound`; it can still list the links and read a
receipt.

Only from a run whose server-recorded initiating delivery is a message the
person wrote in their own chat with this primary agent, in this company,
while signed in. The server saves with each chat message which kind of
sign-in sent it. A message sent with a board key, by an assistant the person
connected or by a support login does not count, and neither does a message
from before that record existed. If another kind of sign-in edits a waiting
message or adds a file to it, it stops counting. Every other input delivered
into that run must be the person's own message in the same chat, and a
direct message by the server's own definition (no agent author, no run
author, no outside chat channel), sent signed in. Refused
`403 origin_not_person` for a task that is not that chat, or a run that a
message sent another way, a routine, a monitor, a continuation, an
assignment, a retry or another agent's comment started; `403 origin_mixed`
when the person's message was joined by input they did not write;
`403 origin_unproven` when the start is not recorded or a record is missing.
A steer the person sent into a run their message started counts as theirs;
it never makes eligible a run something else started. Anything else steered
into the turn refuses its acts from then on (`403 origin_mixed`): the
primary agent finishes the turn and asks the person to write again.

A question that the agent asks with its question tool does the same, whoever
answers it. So does a goal in the chat's session, unless it was complete
before the run started: a goal's words and every comment written while it is
worked on go into the turn. Neither says who sent the words. After a change
of the agent's own model or provider, in the turn or since the last one, the
server has no record of an earlier goal, and the turn is refused too. The
primary agent finishes the turn and asks the person in the chat instead, not
with the question tool or a card, and to clear a goal that is still there.
Only the person's next message starts a turn that may act. A permission
prompt changes nothing. A message that waited behind another turn does not
count when its own turn comes, and neither does an old message that a wake
names again. A later wake the person did not start cannot act: the primary
agent asks the person again.

### One act, one outcome

An act's identity is the link, its act id and the hash of its request. The act
id comes from the link, the sending task and the `idempotencyKey`. Each server
keeps one receipt per act, for seven days, with one state:

- `in_progress`: accepted, not yet answered;
- `settled`: answered once, with the status of the call there and its
  projection, or a refusal's code and reason;
- `outcome_unknown`: the sender got no usable answer (no answer within 15
  seconds, a server error, an answer it could not read), or the receiving
  server stopped while running it. The act may have run; it never runs again;
- `not_executed` (sender only): the other server has no record of it and can no
  longer accept the attempt, so it never ran there.

A repeat with the same identity runs nothing new. A settled receipt answers here.
An unknown outcome is settled by a **status query**: the same act id with
`attempt: "status"`, which runs nothing and answers `settled` (with the first
status and projection), `in_progress`, `outcome_unknown` or `not_found`. The
sending server asks by itself, with backoff, for up to ten minutes after an
unanswered attempt, and a repeat of the agent's call asks too. The time of the
first query is stored with the unknown outcome, in the same write, so a server
that starts again with the guard on resumes the queries independently of receipt
purge. If it restarts while an unanswered send is still within the 60-second
bound, it checks again after the bound and asks for status only.

An attempt can arrive after a status query found nothing. So `not_found` makes
the sender's receipt `not_executed` only when the query was signed at least 121
seconds after the last attempt: the statement's 60 seconds, the 30-second clock
allowance twice (the other clock may run behind) and the last whole second. Until
then the outcome stays unknown and the queries go on. A later run the person's
own message started may then send the act again with the same key. A miss that
arrives after a later attempt was sent changes nothing. An attempt refused
`statement_replayed` stays unknown as well: a copy of it was accepted there.

The receiving server lets an act stay `in_progress` for at most 60 seconds (the
15-second answer timeout plus a margin for a slow route and for clocks between
processes). Past that, at the next repeat and when the server starts, the act
becomes `outcome_unknown` there too and never runs again: a process stopped
between the change and its settlement does not apply the change twice. A repeat
then answers `outcome_unknown`, and the sender reads the agent (`agent.model.read`)
to learn where it stands. A
timeout is never taken as a failure. The sender repeats an unsettled act only
within 24 hours (`409 act_repeat_expired` after that: read the agent instead).
A receipt and its projection are kept for seven days; the act's identity and
status (link, act id, request hash, state, HTTP status, times) stay in its audit
row for the audit's life. Past the seven days the receipt is expired, whether or
not it was purged yet: the agent's read of the act and a repeat of its call are
refused `410 act_receipt_expired`, with the act's `state` and `status` from the
audit row in `details` and never the projection, and the act never runs again.
A status query or a repeat that reaches the receiving server past its seven
days is answered from its audit row there, with `projectionExpired: true`
and no projection or new execution. Both success and refusal return
`result: "settled"`, the status and `replayed: true`; a refusal includes its
code. An unknown outcome returns `result: "outcome_unknown"` with the act id
and the same expiry flag.
A success whose kept projection does not fit the 16 KiB answer (a receipt
written by an earlier build) is answered with `result: "settled"`, its own
status, `projectionOmitted: true` and no projection: the act ran, and it is
never answered as a refusal. The sending server stores it that way and its
receipt answers the same status with `projectionOmitted: true` and no model.
Each server purges receipts past their seven days, with their projections, when
it starts, every hour and at a half's next act; the audit rows stay. The same
act id with another request is refused `409 idempotency_conflict` on either
server. Receipts hold no request or answer body beyond the projection.

Each end takes at most 60 acts per half per hour (`429 act_rate_limited`),
counted apart from the statement ids above: the statement cap bounds a burst
(at most 20 acts in about 91 seconds), the hourly cap bounds sustained use, and
neither refuses a `hello` or a `stop`.

### Stopping it

Every stop of a link stops its acts from the next act on, on both sides:

- **The one step that stops all of a person's access to one company:** the
  person's own Stop of their link, signed in, on either server:
  `POST /api/companies/{companyId}/primary-agent-links/me/{linkId}/stop`.
- An instance admin's stop of one half; the company's own setting, by its owner
  or an instance admin (stops every link of that company); the server's kill
  switch and the instance guard.

The sender refuses a stopped or paused link at once (`409 link_stopped`,
`link_paused`); the receiver refuses with `409 stopped` or `paused`.

### Where the answer goes

An act's answer goes only into the calling run's own record, as the answer to
the agent's call. The server copies nothing of it into a task, a comment, a
document or memory.

### What is recorded

Every act, reads included, leaves one row in the link audit on **each** server,
written before it runs and completed when it settles, matched by its act id:
the link, the direction, the local person and primary agent, the operation's
name, the result, the status, the answer's size and both generations. The
sending row also names the run, the task and the person's chat message that
started the run. The receiving row names where the act came from, for example
"Ada's Smarty on Acorn, over the link (a.example.test)", built only from that
half's own stored fields when the row is written: the person's name there, the
label the instance admin gave the other company (or, with no label, the other
server's host and company id) and the other server's host. Nothing the other
server says about itself is part of that name or kept anywhere: an envelope
with a field the exchange does not list is refused (`422 envelope_invalid`)
before anything is stored. Every activity row the call writes
there carries the same name and the act id (`details.viaPrimaryAgentLink`), so
the company's activity view shows it. Rows never hold a body, a query, a
statement or a key.

### What this still depends on

That two logins are one person rests on the checked line an instance admin
makes each half from; the servers do not check it. A wrong line maps one person
onto another, and an act then carries the other's authority. The person sees
each of their links and can stop it.

## Storage limits

- A company keeps up to 1,024 halves, at most 256 with any one other company
  across all addresses. A stop or end keeps its slot and history. At capacity,
  a new half gets `409 link_limit`; an existing one can still be read or remade.
  Normalized server origins and the local maker and admin stop ids each have a
  1,024-byte limit (`422 link_field_too_long`).
- All of a company's links share up to 32 signing keys. The last slot is
  reserved for an emergency rotation. Before adding a key, the server removes
  only keys retired for more than 24 hours, never an active, next or retiring
  key. If no slot is available the rotation rolls back (`429 link_key_limit`).
- `act_sent` and `act_received` together have a lifetime limit of 50,000
  per half and 200,000 per company, including moved and ended halves. At
  either limit the full server refuses a new act (`429 act_audit_limit`)
  without inserting a statement, receipt or audit row. It still answers a
  repeat of an act it already holds and a status query, and the sender may
  send again an act it already recorded: none of these adds an audit row.
  The limits do not apply to controls. At 8 KiB per insert the company limit
  represents about 1.6 GB of act audit payloads, excluding database overhead.
- The last hour's 60 control changes on a half, and 60 changes of each switch
  (the company's own, the kill switch and the guard) in a company, count
  separately. At any of these limits, changes that restore contact or
  re-issue a link wait (`429 link_change_limit`). Stops, recorded ends and
  switches cutting contact still work. Acts use their own limits. An audit
  entry over 8 KiB at insertion fails the change (`422 link_audit_too_large`);
  the server does not truncate or age out the audit.

## Logs and audit

The exchange, the admin routes and the person's routes are private in HTTP logs.
The logs record only the method, a fixed route name and the status: never headers
(the statement), bodies or error text. The link audit holds ids, results, reasons
and generations, never message text, a key or a statement. Each message has one
settlement per link and direction. Link activity is the person's own: it is
hidden from company feeds, and the company event bus carries only an
invalidation.

The audit holds acts by people and admins on a half (made, remade, stopped,
restarted, re-issued), the recorded ends, and switch changes. A switch change is
one company-level row (no half named) for each real change, an owner's or an
admin's act, never one row per link. A recorded end (`membership_ended`,
`primary_agent_replaced`) is written when this server first notices it, which can
be during an incoming `hello` or a switch pass: one `link_stopped` audit row and
one activity row per newly recorded end, never per repeat.

The exchange's own events are kept on each half as counts: confirmations (with the
last time), refusals by the other half (with the time and generation of the last
one; a later confirmation, remake or re-issue clears that time), refusals here
(with the last time, reason and generations), and re-issues needed (a count only;
the half's own "needs re-issue" mark carries the current reason and time). They
are in the `exchange` field of the admin's list, and the person sees when their
link was last confirmed. So nothing the other server sends writes an audit row of
its own, and switch cycles add only the company-level row for each real change. A
`hello` that confirms generations already confirmed, a `stop` already recorded,
and a refusal with the same reason and generations as the last one change nothing
on the half and write no audit row. A repeated refusal at a new local generation
updates its time, generation and count. A late refusal from a previous local
generation cannot replace newer state. Every write to a half, its audit and its
replay keys also matches its company.
