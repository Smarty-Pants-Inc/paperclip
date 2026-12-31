---
title: Primary Agent Links
summary: Links between one person's primary agents in two companies, on one server or two
---

A link is the standing permission for a person's primary agent in one company to
message that same person's primary agent in another company. A link made by an
instance admin on both sides also permits [acts](#acts). The two companies
can be on one server or on two. Each company keeps its own **half** of the link,
and each half governs both directions at its own end.

A signed-in person links their own accounts in two companies on one server in
one call (`POST /api/companies/{companyId}/primary-agent-account-links`): both
halves are checked and written in one transaction and confirmed by the
automatic `hello`. Across two servers they make a one-time code on one of them
(`POST .../primary-agent-account-links/claims`, valid for ten minutes) and give it
to the same call on the other. The other server says `hello` before it answers: once
that has arrived the link stands, even when the answer is lost. When neither
arrives, or when a link has ended because the person's primary agent changed or their membership came back,
they make a new code and call again: a half that exists stays as it is, an ended
one opens again, and a stop is never lifted. A success does not say
that the link is open: read its `state`, which can be `stopped`. A `4xx` refusal of the other
server is passed on with its status, and with its code when this server knows it, else as
`invalid_answer`: so its limit of changes arrives as `429 invalid_answer`. When it gives
no usable answer, a `5xx` included, the call answers `502`. An instance admin may still make, stop, restart and re-issue
an administrative link. The person stops and restarts their own link. An
instance admin may stop any one link. Three switches pause links while they are
set, and are never written onto a link:

- the company's own setting (`PUT /api/companies/{companyId}/primary-agents-cross-company`), on by default;
- the server's kill switch, `primaryAgentLinksStopped` in `PATCH /api/instance/settings/general`;
- the instance guard, `enablePrimaryAgentLinks` in `PATCH /api/instance/settings/experimental`.

The guard is off by default, also after an upgrade: an instance admin turns it on
for the server with `enablePrimaryAgentLinks: true`. While it is off, no link can
be made or remade, every half is paused, the exchange refuses every call, and the
link key sets are not served.
Both are kept apart from the other settings, so neither a damaged setting nor an
older version of the server that saves the settings can turn links on again.
Only an instance admin changes the guard or the kill switch. A Cloud
experimental-settings manager cannot change the guard, and an assistant
connection cannot change either.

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
  call, and for which of that company's people. A one-server person link maps
  the person's own local account in both companies; an administrative link maps
  them as recorded on both servers by an instance admin. Every local identity,
  target and label comes from the receiving server's own half.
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
  other company's link keys, each key id with its public key's thumbprint. After
  a make or a remake it reads them once the other server has confirmed its first
  `hello`; until then that `hello` is the only call, and an answer such as
  `no_link` records nothing. A re-issue, an admin's own act of trust, reads them
  at once. When they cannot be read, the first `hello`, `stop` or message the
  half verifies records the key that signed it: that is the first pairing. After
  that a half adds a key only when a statement signed by a key it already trusts
  names it by thumbprint. An act never records trust, and elapsed time never adds
  a key. An act that reaches a half with no key at all is refused
  `409 stale_generation` once its signature has been checked, and the sender says
  `hello` once before its next act. A half that waits for a re-issue answers
  `401 acts_need_reissue` instead, also without a key.
- **Nothing is pinned before the first confirmation:** whoever answers at the
  recorded address then is trusted. Whoever controls the other server's name or
  certificate later cannot act here with a key of their own; an instance admin
  here re-issues the half to trust a new key set.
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
| `kind` | `hello`, `stop`, `message`, `account_link` or `act`, equal to the body's `kind` |
| `body_sha256` | SHA-256 of the exact request body |
| `iat`, `nbf`, `exp`, `jti` | `nbf` = `iat`, `exp` at most `iat` + 60 s, a fresh `jti` on every attempt |
| `link_keys` | only on a `hello`, `message` or `act` from a half that is confirmed at that moment and that an instance admin made: the keys the sender publishes now for links (its active key and a planned next one), each `{ kid, thumbprint }` (RFC 7638), at most four. The signing key vouches for them |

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
The receiver tries to remove expired slots at startup. It also removes them
on the half's next verified statement, only after the last second of allowed
clock skew.
Even after re-issue the receiver refuses earlier generations and a hello at the
stopped generation while that key is live. A repeated id not covered by a stop
gets `409 statement_replayed`; covered statements get `409 stale_generation`.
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
no gap. After an **emergency rotation**, a receiver can keep trusting the retired
key from its cache for up to five minutes. An admin's stop of a half, or turning
the kill switch on, drops the cached key sets at once in the server process that
took the request; another process can keep its copy until its five minutes are
over. A key set past its five
minutes is not trusted until it is read again. While it cannot be read, calls are
refused with `503 server_error`, the address is asked at most once every ten
seconds, and no half is marked "needs re-issue".

A statement from a confirmed half that an instance admin made lists the sender's
active and next keys by thumbprint (`link_keys`), signed by the active key, so a
receiver that trusts the active key also trusts the next one from the first such
statement it verifies in those 24 hours. A `stop`, a person's `account_link` and
every call from a half that is not confirmed never carry the list: not a first
`hello`, nor one after a stop, a re-issue or a switch.
When a planned rotation publishes its next key (`key-rotation` with `begin`,
by an instance admin), every usable half of that company says `hello` at once,
before the call answers, so even a quiet confirmed link learns the next key
before it signs; acts then continue across the rotation with no admin. If a
company changes its key while a link is stopped, model changes wait for one
re-issue by an admin. Messages are not affected. A key with no such
signed path (an emergency rotation, or a key id that later names another key)
is not trusted for acts: the act is refused `401 acts_need_reissue`, the half
shows "acts need a re-issue" (`actsNeedReissue`) to its person and to instance
admins, with one audit row, and every act on it waits until an instance admin
re-issues it. Messages are not affected.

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
literal and not `localhost`. A link may name only this server itself or one that
its operator listed in `PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS`, as comma-separated
origins; without that list links stay inside the server. Any other server gets
`422 peer_server_not_approved` when a link, a claim or a move names it, and
`404 no_link` when it calls. A server taken off the list is not called and not
answered from then on. On an isolated TEST box, and only there, setting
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
`self_link`, `invalid_peer_server`, `peer_server_not_approved`, `no_public_origin`,
`checked_at_in_future`, `checked_at_required`; and those of the storage limits below.

## The person's routes

These take the person signed in (a session, or the local board), for their own
links only. Agents, API keys and Cloud support logins are refused with
`403 signed_in_person_required`. Another person's link answers `404`, and a
person who is no longer an active member of the company sees no link there and
can neither stop nor restart one. When the other account is already linked with
someone else here, the person's own make answers `409 peer_conflict` with
`link: null`.

| Method | Path | Answers |
|--------|------|---------|
| GET | `/api/companies/{companyId}/primary-agent-links/me` | `200 { links }`: label, state, stop, `canStop`, `canRestart` |
| POST | `/api/companies/{companyId}/primary-agent-links/me/{linkId}/stop` | `200 { links }` |
| POST | `/api/companies/{companyId}/primary-agent-links/me/{linkId}/restart` | `200 { links }` (clears only the person's own Stop) |

## Messages

These take a person's current primary agent, in its own running, task-bound run for
that person, with a standard credential.

| Method | Path | Body | Answers |
|--------|------|------|---------|
| GET | `/api/agents/me/primary-agent-links` | | `200 { links }`: label, state, thread |
| POST | `/api/agents/me/primary-agent-links/{linkId}/messages` | `{ body, idempotencyKey, inReplyToMessageId? }` | `201` or, for the same key again, `200` with the same message |

- Each server keeps one private thread for the link: the person's, assigned to their
  current primary agent there. Only those two read it, whatever another agent may read
  for its owner. The agent reads it only in a run whose own task is that thread, while that run is
  going: what a run reads stands in its record, which every reader of the run's task may
  open. In any other run, the person's chat included, without a run, and on the live event
  stream, the thread is not there for it: not in a list, not in a search over tasks or
  traces, and what the thread's run asked of an app not in a log of calls. A run's token proves its run; an agent's own key only names one, so agents that
  work with a key are trusted to name the run they are in. For the same reason a message sent from an open task or
  from the chat can be read there; a private one is sent from the thread. No grant names it, and no feed row holds its title or
  text; the rows about a run's box carry its bare id, as for every private task.
  The person reads it signed in: a board key or an assistant connection that acts for
  them does not. It is in no company export, with none of its files, an agent's sessions
  and runtime state leave it out for everyone else, and an agent with the right to read
  the person's inbox does not find it there. An agent's client saves no answer that holds
  it as a file: page a long one with `responseText`.
- A delivered message wakes the agent on the other side once. When a primary agent is
  replaced, or the person's membership ends, the thread is taken from it at once: a run
  that still waits is not started. The next agent gets it with the first message after
  the link is made again.
- A message without an answer is tried again for 24 hours, also after a restart, and is
  delivered once. The same call tries it at once, at most 50 times for one message; each
  try leaves one audit row. After that the call only says where the message stands.
- A text that holds a whole value registered as secret for the run that writes it, or
  one of many kinds of keys by its shape, is refused with `422 message_holds_secret`.
  Nothing is saved, nothing leaves, and the answer names the place, not the value. Known
  shapes are a PEM block with a private key, keys that begin with `pcp_`, the common keys
  of GitHub, OpenAI, Slack, Stripe and Google, the id of an AWS key, signed tokens and an
  address with a password in it. Keys of other shapes are not found, nor is a password
  told in words or as `password: …`; the prompt forbids them.
- **What a message's state says.** `delivered`: the other server has it. `cancelled` and
  `refused`: it does not have it and will not get it. `not_confirmed` with the reason
  `may_have_arrived`: it left this server and no answer came.
  A stop does not change that one to `cancelled`. While the link rests nothing is sent;
  when it is open again the other server is asked once more, and then both sides read the
  same. A message that server does not have is refused then and does not arrive late.
  After 24 hours, when the sender's own copy was edited or deleted, or when the task it
  was sent from has become private, it is no longer tried and keeps saying so.
  `undelivered`: 24 hours passed and it never left this server.
  One exception: when a proxy between the servers repeats a call by itself after the
  message was taken, and the other server's links were paused in that moment, the sender
  can read `refused` for a message the other server has.
- **A waiting message is checked again before it leaves.** When the task it was sent from
  has become private meanwhile, nothing is sent: it ends `cancelled` with the reason
  `source_private`, unless it may have arrived already (see above).
- **An agent answers from the thread at most ten times without a word from its person.**
  Then its send gets `409 waits_for_person`, and the person's page shows
  `waitsForPerson: true`. It goes on once the person writes in the thread, or has the
  agent send from another task or from their chat. Each side counts its own answers.
- A half sends and receives at most 120 messages in an hour (`429 link_rate_limited`),
  and keeps at most 100,000 for good (`409 link_limit`). Nothing is deleted to make room.
- **The agent is told, in its prompt.** In a person's chat with their primary agent: where
  links are listed and how to write over one. Others in the company may read that chat and
  its runs, so the text is the same for every person, with a link or without. In the
  link's thread, which only the two read: that a comment there stays in this company,
  which call carries an answer back, the id of the newest message, and that nothing from
  there goes into the chat, another task or memory. No message text.
- A thread nobody has written in starts no run of its own: on the receiving side the
  message's one wake does, on the sending side nothing is owed. An answer is not copied
  into the person's chat, because others in the company may read that chat.

## Between servers

| Method | Path | Answers |
|--------|------|---------|
| GET | `/oidc/companies/{companyId}/primary-agent-links/jwks.json` | the company's link key set; `404` while the guard is off |
| POST | `/api/primary-agent-link-exchange` | `200 { ok, state, generation, kinds }` for `hello` (`kinds`: what this server accepts), `200 { ok, state, generation }` for `stop`; for `act`, `200 { result: "settled", actId, operation, status, projection \| refusal, replayed }`, or `200 { result: "in_progress" \| "outcome_unknown" \| "not_found", actId }` |

Exchange refusals (treat a code not named here by its status): `401 assertion_invalid`,
`404 no_link`, `409 paused` while links or
the company's setting are off here, `413 body_too_large` and `400` or
`422 envelope_invalid`; for `hello` also `409 stopped` or `paused` by the half's own
state; for `hello` and `stop` also `409 stale_generation` or `statement_replayed` and
`429 statement_limit`; for a person's code also `403` or `404 claim_invalid`,
`409 claim_replayed`, `claim_expired`, `peer_conflict` or `link_limit`,
`429 link_change_limit` when the ended half it would open again has had its 60 changes of
the hour, and the `422` codes of a make; for a message also `409 stopped` or
`paused` by the half's own state, `stale_generation`, `message_id_conflict` or
`link_limit` and `429 link_rate_limited`; and `503 server_error` while the
sender's key set cannot be read: a set older than five minutes is not trusted until
it is read again. The sender tries again later, and nothing is marked for re-issue. No company name is ever sent. The person's label for the
other company comes only from the admin's make call.

For acts: `401 assertion_invalid` or `acts_need_reissue`,
`403 act_link_not_admin_made`, `404 no_link`,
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

Only a link whose halves an instance admin made carries acts. A link that the
person made carries messages and stops, and an act over it gets
`403 act_link_not_admin_made`. The sending server refuses it before anything is
written or sent. The receiving server decides by its own half, whatever the
sending server let through.

### The routes

All three routes require a live, task-bound run of the responsible person's
current primary agent. **POST requires the run's own token.** A standard
stored agent key for that person can name the run on either GET, but cannot
send an act (`403 run_not_task_bound`).

| Method | Path | Body | Answers |
|--------|------|------|---------|
| GET | `/api/agents/me/primary-agent-links` | | `200 { links }`: each link's `linkId`, the label the admin gave the other company, its state and the person's thread here |
| POST | `/api/agents/me/primary-agent-links/{linkId}/acts` | `{ operation, arguments, idempotencyKey }` | `201` receipt for a new act, `200` for a repeat; `410 act_receipt_expired` for a repeat past seven days |
| GET | `/api/agents/me/primary-agent-links/{linkId}/acts/{actId}` | | `200` the act's receipt here; `410 act_receipt_expired` past its seven days |

An act is sent only on a half whose last confirmed `hello` answer listed `act`
(`409 peer_cannot_act` otherwise). Both operations target only the mapped
primary agent there. A running turn or any goal or goal action in that
agent's session history blocks a model change, not a read.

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
limit before trimming, and the receiver makes the same check. Any other argument is refused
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
(`409 act_target_running`); try again when the agent is idle. A run starting at
the same time keeps its starting model. A goal or goal action blocks it too
(`409 act_goal_history_present`), also when no session would be deleted.

What becomes of the agent's saved task sessions is the same as by hand. When only
the model of a Pi agent changes, and both model names carry their provider, the
sessions stay and its conversations go on with the new model. On any other agent
of the `paperclip_runner` adapter the change deletes them and clears the runtime
session state, and setting the model back doesn't bring them back: the agent
starts its conversations afresh. A receiver that disallows discarding any task
session refuses such a change instead (`409 act_session_present`). On another
adapter nothing is deleted.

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
person wrote in their own chat with this primary agent, in this company, while
signed in. The server saves with each chat message which kind of sign-in sent
it. A message sent with a board key, by an assistant the person connected or by
a support login does not count, and neither does a message from before that
record existed. If another kind of sign-in edits a waiting message or adds a
file to it, it stops counting. This includes switching between the person's
browser and Cloud sign-ins: the message can still answer their cards here,
but it cannot start an act over a link. When somebody else acts under the person's name,
every message that their chat holds by then stops counting: any write by a
support login, a connected assistant's change in the chat or on a run of it, a
file or a work product that such an assistant adds, changes or takes from the
chat, a plugin's change of the chat's fields, and a card or approval decided
with no more than the person's id (a voice call, a chat channel, a plugin), also
when this agent's card stands on another task. A running turn then cannot act
any more, its receipts can still be read, and what the person writes next
counts. The same holds for acts when a full board key takes something back,
changes something in the chat or decides something under the person's name,
although such a key may answer their cards here. Once the person has deleted a
message that the turn began with, the turn cannot act either; one they take back
while the turn still waits simply drops out. Every other input delivered into
that run must be the person's own message in the same chat, and a direct message
by the server's own definition (no agent author, no run author, no outside chat
channel), sent signed in. Refused `403 origin_not_person` for a task that is not
that chat, or a run that a message sent another way, a routine, a monitor, a
continuation, an assignment, a retry or another agent's comment started; `403
origin_mixed` when the person's message was joined by input they did not write;
`403 origin_unproven` when the start is not recorded or a record is missing. A
steer the person sent into a run their message started counts as theirs; it
never makes eligible a run something else started. Anything else steered into
the turn refuses its acts from then on (`403 origin_mixed`): the primary agent
finishes the turn and asks the person to write again.

During a turn the agent can read other tasks, files and web pages and follow
what stands there, whoever wrote it, and it can still act over the link in that
turn. Text on a task under the person's name may come from another sign-in, and
nothing shows that.

**The person's newest word comes first.** Once they have written again in the
chat, the turn cannot act (`409 person_wrote_again`): the primary agent finishes
it, and their message comes next. The turn that message gets cannot act either,
because it had waited (`403 origin_not_person`); what the person writes after
that counts. Every message under their name counts,
also one sent by an assistant or a key, and one of the same moment. Another
agent's message does not, nor one they deleted. Their own message steered into
the turn counts as read only once the agent has it. The sending server checks
this before the link's lock and again under it, each time an act would be sent,
also when it is sent again. Asking what became of an earlier act with its key
stays possible. An act that has already been sent stays, and a call that the agent
had already begun when the message reached it can still go out.

**A Stop or a Pause of the turn ends its right to act** (`403 origin_not_person`),
from the press on and whoever pressed it: a Stop of the run, a pause of the chat's
task, a pause or a cancel of a task above it, and a pause of the agent. It counts
also when the interrupt fails and the turn runs on, and after a quick Resume. No
message that the turn had can start an act any more. A message that waited behind
the turn is not touched, and what the person writes afterwards counts.

**What the person does on something this agent asked them ends the turn's right
to act** (`409 person_declined`), whether or not the agent has seen it yet. The
refusal names the place, except for a task or a document that is gone. It is
checked at the same two points and for the same acts as their newest message. It
covers what the agent asked on any task and in any turn, as long as it was still
open at the message or was asked later: a card, an approval, a decision, a task
that it gave to review, that it made for them or that it handed to them, a
document that it wrote, a piece of work or a file that it handed in, a routine, a
responsibility or an area that it made or proposed, a change of their Dashboard
that it made, a tool call or a secret that waits for a yes. For the turns of that
message it also covers a permission prompt, whatever such a turn wrote on another
task, in a comment, in the task's text or in a file, or as a note on somebody
else's document, and a routine, a responsibility or an area of the person's own
that such a turn changed, because an agent can ask there too.

These end it:

- a No: rejected, cancelled, closed without an answer, sent back or declined,
  also when the agent has sent an approval in again, and also a declined
  permission prompt, whatever it was for;
- a yes with words or conditions: a note on an approval, items ticked on a list,
  one item decided on a card that is still open, a choice on a decision, a
  decided review of a task (an approval of it always has a note);
- a close with words, also of a question, or a No given as the reason when they
  archive, put off or hand on a card, an approval or a decision in the Inbox, or
  leave it out of a decision queue;
- a review of a record that they send back, or say isn't needed;
- on a task or a document that asks them, also by a comment of the turn: cancelling
  it, sending or handing it back, changing it, stopping a run of the task,
  whichever agent's, a vote against the comment, or a note on the document. When a
  turn of the message has noted on a task's document, settling that note or a
  thumbs up on it ends it as well. What a plugin changes on such a task in the
  person's name counts like their own change;
- in the chat itself: a vote against a message, a note on a document there or a
  change of it, and a piece of work that they send back, also one of their own;
- whatever they do with a piece of work or a file that this agent handed in, or
  that it changed by more than approving or sorting it, in the chat or on a task
  and in any turn, except what leaves the turn standing below: they change its
  text, title or address, send it back, mark it as closed, failed, archived or
  anything else, or take away the piece or only its file;
- a note on a document that this agent wrote, a change of it, or its deletion by
  them. The first two count also when somebody else deletes the document
  afterwards;
- whatever they do with a routine that this agent made, in any turn, or that a
  turn of the message changed or noted on, except what leaves the turn standing
  below: they archive, pause, rename or change it, write a note on its text, put
  back an earlier version, add, change, turn off or remove a schedule or another
  trigger, replace the key of a webhook or put a webhook under test;
- a reply in words in a note on a routine's text where this agent had written, in
  any turn and whoever opened the note, and opening such a note again;
- whatever they do with a responsibility or an area that this agent made or
  proposed, in any turn, or that a turn of the message changed, with the same
  exception: they dismiss, adjust, let go of or delete a responsibility, move it to
  another area, take something out from under it, record a number or write a report
  on it, or hand out a task under it; they rename, archive or delete an area. What
  they accepted on a card of this agent's counts as made by it;
- undoing on their Dashboard what this agent changed there, in any turn, with Undo
  or by putting back an older version;
- changing back what a turn of the message changed on a routine, a responsibility
  or an area, whichever way it was changed, also by turning it on again, sorting it
  or filing something under it. A task that the turn made under their
  responsibility counts, and so do the task of a review that it asked for there and
  what a plugin changed on its own routine because of a tool call of the turn.
  After such a change, whatever they change on the same page ends the turn, unless
  the log names both changes and they are about something else: when the turn has
  renamed a routine, they can still turn its schedule on. Under a responsibility a
  project counts as the same thing as any task or routine, because those can come
  with their project. What the turn made itself they can turn on, sort and use,
  also after the turn changed something else about it in a further step. This stops
  one yes too many: when the turn made a routine and then paused it, and they turn
  it on, the turn ends. Likewise, when the turn switches off a schedule on a
  routine it made or installed with a team, turning that same trigger back on
  ends the turn. Turning on a different trigger does not;
- whatever they write there, under any sign-in: on the approval, on a task that
  it is linked to, on the task of the card or the decision, on the task under
  review, or under the turn's own comment. A deleted comment does not count, and
  an edited one counts from its last change. On the task of a card, an approval or
  a decision their words count wherever they put them: in its text, in a document
  or a file, or in a piece of work, also one of their own, that they add, change,
  send back or take away;
- the deletion of a whole task where this agent had been, or to which an approval
  of its was linked, whoever deleted it: an answer there still counts, and the
  server can no longer tell whether there was one. Their words on a task from
  which such an approval was unlinked still count too, in a comment or in its
  text.

These leave the turn standing, and so does what "What does not stop the turn" below
names:

- a plain yes to a confirmation or an approval that this turn asked for, or that
  was asked before the message. Accepting a routine or an automation that was
  offered, a bar, or changes of their Dashboard ends the turn;
- an answer that this turn has received;
- a question that they skipped or closed without a word, and a card, an approval
  or a decision whose task they closed, cancelled or handed on without a word;
- a review of a record or a decision that was over before the message, and any other
  requirement of that record;
- a piece of work that they approve without words, mark as merged, make the main
  one, set the health of (also to unhealthy) or only read, also by opening the
  preview of a Markdown file, and what they do in the chat with one of their own
  that this agent has not changed, unless they send it back. On a task a change of
  their own piece ends the turn where a turn of the message wrote, where a card, an
  approval or a decision of this agent's stands, or when this agent made the task
  for them or handed it to them;
- a routine, a responsibility or an area that they keep, turn on, sort or only
  read, unless they change back what a turn of the message changed there: a
  proposal that they confirm as it is, a routine, a schedule or a webhook that they
  turn on again, a responsibility's or an area's place in the list, a routine's
  priority or folder, and anything that they save without a change. The same holds
  when they file something under a responsibility or choose how its numbers are
  shown, and always when they run a routine, ask how a responsibility stands or open
  the conversation about its bar. Some things end the turn also without a change: a
  trigger on records or reviews that they turn on again, a responsibility's numbers,
  standards or permissions that they save as they were, and dismissing or letting go
  of a responsibility, or archiving an area, a second time;
- the deletion of a document by somebody else when they had said nothing there
  since their message;
- a task made for them that they close as done without a word, or only read or
  sort, and a vote for a message;
- a card or an approval that they only archive or put off in the Inbox, or leave
  out of a decision queue, without a word;
- a card that expired, or that the agent or the server withdrew;
- what others say to the agent's requests, except to a card that the turn raised:
  another member's no to it ends the turn, and other things they do with it can.
  The turn goes on, for example, after another member's yes with a condition, and
  after an instance admin's no to its approval. The turn acts on the person's own
  message, so nobody else's yes is needed for it.

If they want the change after all, they write again in the chat after the turn has
ended, and that message counts. A message that a card held comes back for a turn of its own, which cannot
act if they decided on the card in the meantime.

**What does not stop the turn.** The person's No stops the turn when they give it
in their chat, on a task, card or approval where the agent asked or wrote since
their message, on a card, approval or task that an earlier turn gave them and that
was still open, or on something of this agent's that the list above names. A task
counts there also when it was below one that a decision would cancel with
everything under it, at the time when the agent asked. What they write on a task
that came under it later does not stop the turn. While that task is there, the
decision cancels nothing.

Their No does not stop the turn when they write it on a task where only an earlier
turn wrote or handed in work, or on an approval under which only an earlier turn
wrote. When they take back a change to their own routine, responsibility or area
that this agent made in an earlier turn, the turn goes on; if a turn of the same
message made the change, it ends. The instructions of a routine and the standards
of a responsibility are stricter: whatever they change in such a text ends the turn
when this agent had written in it in any turn. When an earlier turn had only left a
note on a routine of theirs, the turn goes on also when they change or archive that
routine or write a new note beside it. Making a new one in place of one that the
turn archived or deleted does not count as taking it back, nor does a new place for
the routines of a folder, or for the responsibilities of an area, that the turn
deleted.

Their No does not stop the turn either when they write in a note on a routine's
text that they had settled themselves before the message, after this agent's last
words there, or when they only react to such a note or settle it, unless a turn of
the message had opened it again. The same holds when they answer a comment on a
company skill, react to a message in an outside chat, or change or archive
something else, such as a project, a goal, a record or a folder. A piece of work
that was handed in before this version, or that a person promoted, is not always
seen. What an older server logged without saying what changed stops the turn only
when a document was deleted, or when a turn of the message had changed the same
routine and had not made it. The person's Stop of a run ends the acts of that turn.
It ends those of another turn only when the run worked on a task where whatever
they do counts, as the list above says. It does not on any other task, for a run
without a task, or on a task where only a card, an approval or a decision of this
agent's stands or that it only gave to review. A Stop from a connected chat counts
when the log names its task. If a plugin changes a task or the chat without naming
the person, or changes the chat's blockers or documents, the agent can still act in
that turn. A new message in the chat stops the turn in any case.

If an app window in the chat left a note for this turn, the turn cannot act
(`403 origin_mixed`). It can work again on a new turn once the app has cleared
the note. The server checks the note recorded when the turn opened, not a later
change. On restart or resume, every native run that reuses its saved input
keeps that same record. A missing record is `403 origin_unproven`.
An earlier app note, like
quoted text or a title, may still be in the session's history.

A question that the agent asks with its question tool does the same, whoever
answers it. So does a goal in the chat's session, unless it was complete
before the run started: a goal's words and every comment written while it is
worked on go into the turn. A saved goal, snapshot or update needs a completion
time before the first second of the run. If the driver reports that the goal
check failed, the turn cannot act, even after a later successful check. A new
turn can act once the check succeeds. An empty answer, no goal API or goals
disabled by policy are not failures. An empty update or a cleared goal blocks
the turn. So does an open goal action, or one created or updated during the run.
After a change
of the agent's own model or provider, in the turn or since the last one, the
server has no record of an earlier goal, and the turn is refused too. The
primary agent finishes the turn and asks the person in the chat instead, not
with the question tool or a card, and to clear a goal that is still there.
Only the person's next message starts a turn that may act. A permission
prompt that they accept changes nothing. A message that waited behind another turn does not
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
  seconds, a server error, a success without its result, an answer it could not
  read), or the receiving server stopped while running it, or its route failed
  with a server error during a change, which may have been saved by then. The
  act may have run; it never runs again;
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
purge. Turning the guard off suspends these queries. Turning it back on resumes
them at their stored due times, without resending the act or extending the
original ten minutes. Every server process looks for itself whether links are on
again, so none depends on the one that turned them on. Other stops defer a due question by 15 seconds without
advancing its backoff. If contact is allowed but the link is not confirmed,
the sender tries one `hello` at that due time and checks the link again before
asking. Once the ten minutes have passed only a repeat asks again.
If it restarts while an unanswered send is still within the 60-second
bound, it checks again after the bound and asks for status only. It does the
same, without a restart, when an answer arrives while its database is away and
cannot be saved.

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
`link_paused`), and one whose server was taken off this server's list
(`409 peer_server_not_approved`); the receiver refuses with `409 stopped` or `paused`.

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

### Act limits

- `act_sent` and `act_received` together have a lifetime limit of 50,000
  per half and 200,000 per company, including moved and ended halves. At
  either limit the full server refuses a new act (`429 act_audit_limit`)
  without inserting a statement, receipt or audit row. It still answers a
  repeat of an act it already holds and a status query, and the sender may
  send again an act it already recorded: none of these adds an audit row.
  The limits do not apply to controls. At 8 KiB per insert the company limit
  represents about 1.6 GB of act audit payloads, excluding database overhead.
- One `acts_reissue_needed` entry marks the first act whose key cannot be
  trusted. Repeated calls do not add another entry. Only a remake or re-issue
  clears the mark; both count towards the control limits below.

## Storage limits

- A company keeps up to 1,024 halves, at most 256 with any one other company
  across all addresses. A stop or end keeps its slot and history. At capacity,
  a new half gets `409 link_limit`; an existing one can still be read or remade.
  A person's own link takes a slot in each company; when the other server's company
  is full, nothing is left on either. Normalized server origins and the local maker
  id each have a 1,024-byte limit (`422 link_field_too_long`).
- A person keeps at most 64 claims in a company (`409 link_limit`). Rely only on
  the newest claim for the same other company, and only for ten minutes: an older or
  unused one may be removed at any time, and may also still be there later.
- All of a company's links share up to 32 signing keys. The last slot is
  unavailable to a planned rotation. Before adding a key, the server removes
  only keys retired for more than 24 hours, never an active, next or retiring
  key. With no slot, key creation fails (`link_key_limit`). A notice that
  cannot be signed does not roll back the local change. The workload identity
  route rotates a separate key set, never these keys.
- Apply the control limit independently to the person's stops and restarts
  and to admin changes (make, remake, re-issue, stop and restart) plus
  recorded ends, not once per actor id.
- The last hour's 60 control changes on a half, and 60 changes of each switch
  (the company's own, the kill switch and the guard) in a company, count
  separately. At any of these limits, changes that restore contact or
  re-issue a link wait (`429 link_change_limit`). Stops, recorded ends and
  switches cutting contact still work and count. Since clearing a cutoff
  needs an admitted change, at most one extra personal stop, admin stop and
  end per half and one extra cutoff per switch can follow: about 123 rows
  per half plus 183 per company per hour. What messages record is not counted here.
- Each of these allowances also ends for good at 4,096 recorded changes: the
  person's on a half, the admin's on a half, and each switch in a company. Then a
  change that restores contact, or a re-issue, gets `409 link_limit`. Stops,
  recorded ends and switches cutting contact still work. No row is deleted to
  make room, so a half keeps at most about 8,200 rows.
- Audit inserts are limited to 8 KiB of UTF-8 (`422 link_audit_too_large`).
  For an admin stop or company Off, a user id over 1,024 bytes or shaped
  like an activity reference is stored by reference to the same transaction's
  company activity. The admin view and audit show the full id. No audit
  history is truncated or aged out.

## Logs and audit

The exchange, the admin routes and the person's routes are private in HTTP logs.
The logs record only the method, a fixed route name and the status, and for a
server fault its type, code and stack frames: never headers (the statement),
bodies or error text. The link audit holds ids, results, reasons
and generations, never message text, a key or a statement. Each message has one
settlement per link and direction. Link activity is the person's own: it is
hidden from company feeds, and the company event bus carries only an
invalidation.

The audit holds changes by people and admins on a half (made, remade, stopped,
restarted, re-issued), the recorded ends, and switch changes. A switch change is
one company-level row (no half named) for each real change, never one row
per link. A recorded end (`membership_ended`, `primary_agent_replaced`) is
written when this server first notices it, which can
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
generation cannot replace newer state. Writes for a half match its company.
The best-effort startup sweep removes expired replay slots across all companies by expiry alone.
