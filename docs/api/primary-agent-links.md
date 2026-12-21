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
  mapped, never answers a card or an approval, and the receiving server applies
  its own checks to every call.
- For `hello`, `stop` and messages, the https origin is the root of trust.
  **An act verifies only with a key the half trusts:** each half records the
  other company's link key ids read at the make and at a re-issue, and adds a
  key only when a statement signed by a key it already trusts lists it. Elapsed
  time never adds a key. So whoever later controls the other server's name or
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
| `link_kids` | optional: the key ids the sender publishes now for links (its active key and a planned next one), at most four |

The receiver accepts a statement from `iat` − 30 s to `exp` + 30 s, a window of at
most 120 seconds. It refuses a `hello`, `stop` or `act` whose `jti` it has already
seen. The replay store survives restarts and is shared by every server process. A
half holds at most 20 `hello` and `stop` keys (kind, generation and a digest of the
statement id). They normally last about 91 seconds. A switch turned on again during
a pass can send another `hello` at the same generation. An extra `hello` at
capacity gets `429 statement_limit`. Acts keep their own 20 current keys per half,
counted apart, so a burst of acts never refuses a stop.

A new stop advances the generation. It replaces older keys and any hello at its
own generation **before** the limit is applied, in the same transaction as the
stop. The stop key lasts at least until all replaced keys would have expired.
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
no gap. Every statement lists the sender's active and next key ids (`link_kids`),
so a receiver that trusts the active key also trusts the next one from the first
statement it verifies in those 24 hours; acts then continue across the rotation.
A link that carries no statement in that window, and every emergency rotation,
needs an instance admin's re-issue on the receiving side before acts verify
again (`401 key_not_trusted` until then); messages are not affected. After an
**emergency rotation**, a receiver can keep trusting the retired key from its
cache for up to five minutes. An admin's stop of a half, or turning the kill
switch on, drops the cached key sets at once. A key set that cannot be read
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
| POST | `/api/primary-agent-link-exchange` | `200 { ok, state, generation }` for `hello` and `stop`; `200 { result: "settled", actId, operation, status, projection \| refusal, replayed }` for `act` |

Exchange refusals: `401 assertion_invalid` or `key_not_trusted`, `404 no_link`,
`409 stopped`, `paused`, `stale_generation`, `statement_replayed`,
`act_conflict` or `act_in_progress`, `413 body_too_large`,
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
| POST | `/api/agents/me/primary-agent-links/{linkId}/acts` | `{ operation, arguments, idempotencyKey }` | `201` receipt for a new act, `200` for a repeat |

### The operations

`agentId` names an agent of the other company and defaults to the primary agent
there. Each operation answers these fields and nothing else:

| Operation | Arguments | Projection |
|-----------|-----------|------------|
| `agent.read` | `agentId?` | `agentId`, `model`, `configurationRevision`, `revisionAt` |
| `agent.model.update` | `agentId?`, `model`, `expectedConfigurationRevision` | `agentId`, `previousModel`, `model`, `providerHarnessAndBindingUnchanged`, `configurationRevision`, `revisionAt` |
| `agent.last_run.read` | `agentId?` | `agentId`, `run: { runId, status, model, startedAt, finishedAt }` or `null` |

A model change sends the model alone, on the same harness, provider and AI
connection, with the configuration revision the caller read; the route's own
revision check refuses a competing edit. Any other argument is refused
(`422 act_arguments_invalid`), and so is any other operation
(`422 act_operation_not_allowed`), before anything runs. An act never answers a
card or an approval, never calls a link route, never makes, shows or revokes a
credential or a consent, and never uploads or streams.

**A model change resets that agent's sessions.** As when a person changes the
model by hand, it clears the agent's task sessions and runtime session state,
and it may end a turn the agent holds. The saved model is used from that
agent's next run.

### What rights an act carries

Exactly the rights of the other company's primary agent there, acting for the
person its half names, decided by that server: the agent's own grants, then
that person's own permissions in that company as a ceiling. A primary agent
changes its own model as a self-change. Another person's primary agent is
refused there as it is for any agent (`403 RESPONSIBLE_USER_UNAUTHORIZED`,
`details.reason` `deny_primary_agent_owner`), and the act's receipt carries
that code and reason. While the receiving primary agent is paused, only a model
change runs, and it wakes, resumes and re-budgets nothing; the others settle as
`409 agent_paused`. A primary agent that is terminated, awaiting approval or
still being set up takes no act (`409 agent_unavailable`).

### Where an act may start

Only from a run whose server-recorded initiating delivery is a message the
person wrote in their own chat with this primary agent, in this company. Every
other input delivered into that run must be the person's own message in the
same chat. Refused with its own code: a task that is not that chat
(`act_origin_not_chat`), no recorded start (`act_origin_missing`), a message
the person did not write (`act_origin_not_person`), a routine, schedule or
monitor wake (`act_origin_scheduled`), a continuation (`act_origin_continuation`),
a retry (`act_origin_retry`), and a run that also holds input the person did not
write (`act_origin_mixed_inputs`). A later wake the person did not start cannot
act: the primary agent asks the person again.

### One act, one outcome

An act's identity is the link, its act id and the hash of its request. The act
id comes from the link, the sending task and the `idempotencyKey`. Each server
keeps one receipt per act, for seven days, with one state:

- `in_progress`: accepted, not yet answered;
- `settled`: answered once, with the status of the call there and its
  projection, or a refusal's code and reason;
- `outcome_unknown`: the sender got no usable answer (no answer within 15
  seconds, a server error, an answer it could not read). The act may have run.

A repeat with the same identity runs nothing new: a settled receipt answers
here; otherwise the sender asks again with the same act id, and the other server
answers from its own receipt, so a lost answer settles on the next repeat. A
timeout is never taken as a failure. The sender repeats an unsettled act only
within 24 hours (`409 act_repeat_expired` after that: read the agent instead).
The same act id with another request is refused `409 act_conflict` on either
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
sending row also names the run and the task. The receiving row names where the
act came from, for example "Ada's primary agent in Acorn (over a link)", built
only from that half's own stored fields: the person's name there and the label
the instance admin gave the other company. Every activity row the call writes
there carries the same name and the act id (`details.viaPrimaryAgentLink`), so
the company's activity view shows it. Rows never hold a body, a query, a
statement or a key.

### What this still depends on

That two logins are one person rests on the checked line an instance admin
makes each half from; the servers do not check it. A wrong line maps one person
onto another, and an act then carries the other's authority. The person sees
each of their links and can stop it.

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
