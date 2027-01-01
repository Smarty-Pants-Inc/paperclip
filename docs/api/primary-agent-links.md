---
title: Primary Agent Links
summary: Links between one person's primary agents in two companies, on one server or two
---

A link is the standing permission for a person's primary agent in one company to
message that same person's primary agent in another company. The two companies
can be on one server or on two. Each company keeps its own **half** of the link,
and each half governs both directions at its own end.

A signed-in person links their own accounts in two companies on one server in
one call (`POST /api/companies/{companyId}/primary-agent-account-links`): both
halves are checked and written in one transaction and confirmed by the
automatic `hello`. Across two servers use **Link my accounts** instead. Neither
direct company route accepts a cross-server request: `403 round_required`. The page makes and uses
each one-time code only within the confirmed round. The other server says
`hello` before it answers: once that arrives the company link stands, even when
the answer is lost. A stop is never lifted by making a link again. A success does not say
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

## Link my accounts

Open **Link my accounts** in the account menu or go to `/link-accounts`, even
if you have no company. Check your login, give the other server's full origin
and choose the companies to include. Press **Link**. Your browser visits the
other server and returns automatically to check it holds both sessions. Check
both exact logins, leave only the companies you want checked, and press **Link**
there. Sign in on each server's own site; after 15 minutes the button asks for
your password too. These steps accept a local authenticated session only, not
the implicit board, an agent, a support login, an API key, a Cloud handoff or a
sign-in without a password.

The whole round lasts 15 minutes from your first press. Both servers must list
each other and have links enabled. Nothing on this page changes the list or a
switch. With no companies selected the accounts alone are linked. A company
that is off, lacks a main agent or has reached its limit does not undo the
account link. New memberships are not added automatically. Email never
chooses the login. Up to 64 company combinations can be selected per round.
If there are more, the first 64 start checked. The page marks the ones left
out. Uncheck one before adding another.
Only the browser carries company names for display; servers exchange IDs.
If two of your companies on one server have the same name, the page adds the
prefix of their task numbers to all your companies there, and the browser
carries it along with the name.
A name from another server stays on its own line: blanks become one space and
it ends after 100 characters. Why a company was not linked is said in this
page's own words; the other server gives only a code.

When a link is confirmed or ended, each server shows a short notice to its
own login, even without a company. Follow **Review account links** to see the
local list. Dismissing the notice in the session that made the change hides
it only there. Other sessions, including new ones, still see it until another
session dismisses it. Only a digest of the changing session ID is kept in
the notice audit. Waiting is not
permission to send messages. The starting server decides. If an answer goes
missing the servers ask about that same link ID; a timeout is not a refusal.
The page on which you pressed **Link** looks again at once and then every three seconds. When
both servers have confirmed, it goes on and links the companies you left
checked. If you closed it, open the page again in the same browser: the list
names the companies that are not linked yet, on both servers, and **Finish
linking the companies** links them until the round's 15 minutes are over. After
that, or in another session, press **Unlink** and link the accounts again.
When the deadline passes, you can unlink even if the other side still has
not answered. **Unlink** accepts your existing session without a password.
It takes effect locally immediately. Failed deliveries retry after 30 seconds,
2 minutes, 10 minutes, 1 hour, then every 6 hours until acknowledged. A login
can have 20 open steps and unacknowledged Unlinks together; a new round waits
until one of them is settled. Unlink itself is never refused for that. Unsettled
links use the same backoff after the round deadline, even off the list. To undo all links for this login on this server,
check the list and confirm **Unlink this account from everything**. Earlier
company links without an account link have Stop, not Unlink.

The two logins and the company links have distinct records. Unlink ends the
associated halves with `account_unlinked`, advances their generations, cancels
waiting messages that never left, and releases their thread assignments. A
message that left without an answer stays `not_confirmed` with the reason
`may_have_arrived`. It is not sent over an ended link or to a replacement
login. History remains.
The same two logins reuse their thread; a different login starts a new one.
For this login and these two companies, the latest outstanding personal
stop and the latest outstanding administrator stop carry over independently,
including from older ended links. A stop on an ended link affects the next
opening, not a different link already open. Restart on the live link clears
that kind of stop across its history and records each lift. An account-unlinked
half cannot itself be restarted. For other ends, such as a replaced primary
agent, lifting a stop does not remove the end. An administrator trying to remake a person’s ended
cross-server link receives `409 person_link_required`. The person must link
again. Administrative remakes on one server keep the usual checks. A person can
have eight such historical halves with one other company before a new login
there is refused. Unlink is not subject to this limit. On an older build an
administrator can remake an ended half with a later check time; this does
not reopen the other half, so messages cannot pass through that link.

### Server signing key and trust

The server has a separate ES256 key encrypted by the same local provider as
company keys. It signs only approval, one read of a press, finish, status,
cancel and unlink. It cannot sign messages, connection tokens or acts. No
answer is signed. The receiving server checks the purpose, destination,
lifetime, single-use statement ID and pinned public key. Initial trust comes
from the operator-listed HTTPS address. Exchange requests are limited to
128 KiB. An address change or a failed check never silently replaces a pin.

A signed call between servers that is not accepted is answered five seconds
after it came in. On a first contact the other server has those five seconds to
read this server's key; a key that arrives later is saved for the next try. At
most 256 such calls wait. One more ends the wait of the oldest. The answers of
this exchange carry no `Server-Timing` header.

A freshly signed-in instance admin can POST `{"step":"begin"}` and then
`{"step":"complete"}` to `/api/person-links/rotate`. Completion uses the
current key to announce its successor to listed pinned peers before switching.
An unacknowledged successor leaves the current key active. So does one that
this server cannot open or that does not match its ID: `complete` then answers
`{"rotated":false}`, and only the emergency change replaces it. Rotation also
works while the guard is off or the kill switch is on, locally or remotely.
Accepting a successor does not enable links. For an exposed, missing or damaged
key use `{"step":"emergency"}` instead, in this order:

1. On **every** server linked to the affected server, take the affected
   server off the operator list and start the server that takes calls. It
   forgets only the unlisted pins. It does not end the links.
2. On the affected server make the emergency change.
3. Only then restore the entry on each other server and start it again.
   Its next exchange reads the new public key from the listed origin.
   Restoring the entry too soon may trust the stolen key again.

A missing or empty list at startup forgets **all** pins. Invalid entries do
not count. Every restored address is trusted anew. Standby and command-line
processes do not reset pins. The insecure loopback option is for isolated
tests only; supply an explicit nonempty list to test removal.

With the server key and a link ID an intruder could end the link. Where
automatic company links exist they could cause unusable company links to be
made. Control of the server address alone can falsely answer that no link
exists; this exchange does not treat ordinary HTTP errors as that answer.
Control of both could let someone invent companies, publish their keys and
act as already-linked people in those companies to the extent the receiving
server permits. This version permits messages and stops, not reading or
changing an agent. Neither key nor address replaces the two local presses
for a new person. The kill switch, the list, stops and Unlink limit exposure.

Each login can start or receive 60 visits an hour, with 20 open steps. A visit
to an address that this server does not accept counts too. Failed
or cancelled steps expire from storage after a day. An unanswered Unlink
stays pending. The local account audit retains at most 4,096 recent outcomes
per login, without names, addresses, cookies or codes.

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
  mapped people**. That reaches the matching local primary agent with its
  ordinary rights, but never people who are not mapped, and never a person's
  approval. The receiving server applies its own checks to every call.
- The https origin is the root of trust. Key ids are not pinned. A possible
  hardening is to keep the key ids seen on a link and require a re-issue when a
  key set shares none of them.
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
| `kind` | `hello` or `stop`, equal to the body's `kind` |
| `body_sha256` | SHA-256 of the exact request body |
| `iat`, `nbf`, `exp`, `jti` | `nbf` = `iat`, `exp` at most `iat` + 60 s, a fresh `jti` on every attempt |

The receiver accepts a statement from `iat` − 30 s to `exp` + 30 s, a window of at
most 120 seconds. It refuses a `hello` or `stop` whose `jti` it has already seen.
The replay store survives restarts and is shared by every server process. A half
holds at most 20 keys (kind, generation and a digest of the statement id). They
normally last about 91 seconds. A switch turned on again during a pass can send
another `hello` at the same generation. An extra `hello` at capacity gets
`429 statement_limit`.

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
the kill switch on, drops the cached key sets at once. A key set past its five
minutes is not trusted until it is read again. While it cannot be read, calls are
refused with `503 server_error`, the address is asked at most once every ten
seconds, and no half is marked "needs re-issue".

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
- When a person makes a link with a code of the other server and an earlier stop
  carries over, the same notice is sent once after the make. It tells the other
  server that this half exists and is stopped.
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
`422 peer_server_not_approved` when an administrator's link or a move names it, and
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
- A new send refused with `409 link_stopped` from the link's own thread leaves
  one system note there per run, without the text. The note wakes nobody and
  does not count as a reply or a word from the person. The refusal does not
  depend on the note: if the note cannot be saved, the answer is still
  `409 link_stopped`, and the run's next refused send saves it. A send from a
  chat or another task leaves no note. If the peer has not confirmed the link, the server
  checks once: a fresh Stop gives the same refusal, a pause or no answer gives
  `409 link_paused`. After Restart a still-running reply can go out.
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
| POST | `/api/primary-agent-link-exchange` | `200 { ok, state, generation }` for `hello` and `stop` |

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
  cannot be signed does not roll back the local change. There is no link-key
  rotation endpoint here; the workload identity route uses a separate key set.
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
