# Smarts, the living documents

A Smart is one of Paperclip's documents with a live draft behind it: several
people write in it at the same time. It is off until the experimental setting
**Smarts** (`enableSmarts`) is switched on.

## The parts

| Where | What |
| --- | --- |
| `server/src/smarts/service/` | A small program of its own: the live connections, the log of edits, the rooms |
| `server/src/smarts/supervisor.ts` | Starts, stops and restarts it |
| `server/src/smarts/passthrough.ts` | Passes the live connections on to it; it listens on `127.0.0.1` only |
| `server/src/smarts/service/line.ts` | The connection on which the database says that somebody's rights may have changed |
| `server/src/smarts/service/finish.ts` | When a draft becomes a finished version |
| `server/src/smarts/versions.ts` | Saves finished versions like any other write of a document |
| `server/src/smarts/make.ts` | The one way to make a new Smart |
| `server/src/smarts/existing.ts` | How a document that is there already becomes one, when somebody opens it |
| `server/src/smarts/markdown/` | The converter: a text becomes a page, and a page a text |
| `server/src/smarts/agent-writes.ts` | An agent's text on its way to the process, also from another server |
| `server/src/smarts/service/agent.ts` | That text on the page: compared, made, and saved with its version |
| `server/src/smarts/service/page-thread.ts` | The thread for work on a whole page, so that nobody's typing waits for it |
| `server/src/routes/smart-documents.ts` | The addresses of one Smart, `/api/smarts/{id}` |
| `packages/db/src/schema/smarts.ts` | Its tables. Only Paperclip's migrations create or change them |

## Rules

- **Who may do what is Paperclip's answer, never the service's own.** It asks
  `GET /api/smarts/{id}/may` with the person's own sign-in: when they open a
  document, for every edit after the edit has arrived and before it is saved, when
  somebody's rights may have changed, when the sign-in runs out, and before
  something new reaches them if the last yes is older than 0.9 seconds. That address
  uses the checks that hold for any document of the task, and reads them fresh from
  the database. While nothing happens, nothing is asked.
- **The database says when rights may have changed,** not the code that changes them.
  See "Changed rights" below.
- **An edit is saved before it is confirmed or shown to anyone else.** No answer
  from Paperclip is neither a yes nor a no: the edit waits.
- **One process writes at a time.** The right to write is the row in
  `smart_writer`. It runs out after 15 seconds by the database's clock, and its
  number rises with each new holder. Every save proves it in its own transaction,
  so a late save is refused. It is held only while a document is open.
- **Locking and deleting are in one order with the saves.** Each save locks
  Paperclip's own row of the document and looks at it.
- **A whole text that comes in by Paperclip's ordinary ways goes onto the page,**
  never beside it: an agent's, a plugin's, or a person's from another program. See "An
  agent writes". A plugin has to name the version it has read (`baseRevisionId`), as
  everybody has to. Bringing back an older version is refused to people so far (`409`).
  Reading, locking and deleting work as for any document. With the switch off,
  everybody writes as before.
- **Whoever writes the first content claims it on the same terms:** Paperclip is
  asked after the claim arrived, and the claim is written like a save.
- **The server's log gets the kind of an error and its place, never its words**
  (`service/kind-of.ts`). A database quotes the row it refused, and in that row is
  what somebody typed.
- **The edits are kept as long as the document.** Deleting it deletes them, as it
  deletes the revisions of any document.
- **The way a draft is stored has a number,** `smart_documents.storage_version`.
  Raise it with a migration whenever an older service could not read or write the
  new form.

## Markdown in and out

A page keeps, for each line, how it was written in the text it came from
(`markdown:sources` in the page itself). A line that still says the same goes out
letter for letter as it came in, whatever happens around it. Only a changed line is
written anew. A line counts as changed if something changed that Markdown can say:
its words, kind, tick, cells or code language. Folding it doesn't count.

What the editor has no block for, such as HTML, a file's header or a picture from
another address, stands on the page as its source text (`smarty:source`). It is
never run, and nothing is loaded for it.

A document becomes a Smart when somebody opens it who may write in it
(`POST /api/issues/{id}/documents/{key}/smart`). No new version is saved. It stays
in today's view if it is locked, if somebody has an open comment in it, if
Paperclip writes it itself, if nobody has said yet that its text may be trusted, if its
page would take more than 2.5 MB, or if that page would not give back every letter.

How large a page gets is reckoned from the text before anybody tries (`size.ts`): a
thread that runs out of memory can take its whole process with it, and this one runs in
Paperclip's own server.

## An agent writes

An agent reads the last finished version and sends back a whole text, by any of
Paperclip's ways of writing a document. What happens then:

1. **The server asks everything that can refuse it:** the agent's rights, its trust,
   the newest version. Nothing after this refuses it but the process.
2. **The process compares the text with the version it was made from**
   (`compare.ts`), and makes only that difference on the page as it is now
   (`change.ts`). What people have typed since stays.
3. **It refuses, and saves nothing, if a line that the agent changes, moves or takes
   out has been changed since that version,** or if somebody's cursor has moved in it
   in the last 10 seconds. The agent is told which line.
4. **It saves the edit and the agent's text as a finished version in one
   transaction.** What people have typed and not finished isn't in that version.
5. **The server makes that version a revision,** in one transaction with the log
   entry, the end of approvals of the old text and the tool's receipt.

- **After step 4 there are two answers:** "saved", and "not known, send the same call
  again" (`saved: null`). The version carries a number of the call (`call_id`), so the
  same call finds it and is never saved twice. If the agent's server dies in between,
  the server with the process completes the version after 10 seconds.
- **The whole way has 5 seconds.** The process saves nothing any more once nobody
  waits for the answer.
- **At most three such calls are under way in one server.** Each holds a database
  connection while it waits; the others wait before they open one.
- **A long text is never refused for its length.** What would be too large as a page of
  lines goes there as one block of its source.
- **If somebody's edit is saved while the agent's is on its way,** the two are compared
  by the parts of the page they touch (`parts.ts`). With nothing in common the agent's
  is saved as it is. Else it is made again.
- **A lock first saves what agents were told is saved,** in its own transaction. A
  document that isn't a Smart is locked as before. A text that arrives while nothing is
  saved because of a lock is turned away at once: the lock waits for the agent's
  transaction, and that one for the process.
- **An agent's first text in an empty Smart is made into a page once.** That page goes
  live and is kept with the version. Made twice, no line of the two would be the same
  one, and a line that is later taken out of the text would stay on the page.
- **Always lock the task first, then the approval, then the document.** Never hold the
  document's row while you wait for the process: its save needs it.

### Several servers

The process runs in one server. Another one finds it with a small question to all
(`smarts.here`) and sends the text over the signed way between servers
(`services/peer-ipc.ts`, `smarts.agent-text`). This kind of message may have 4 MB, so
it is taken only exactly as our own sender sends it: signed with its length and with
the receiver's own address, and without a header that something in between has added.

The server with the pages needs an address for that: `PAPERCLIP_PEER_IPC_URL`, and, if
that is a name and not a private IP, `PAPERCLIP_PEER_IPC_ALLOWED_ORIGINS` on all
servers. Without them, agents in the other servers are told that their text isn't
saved. A small message of another kind gets through all the same, so it proves nothing.

## Changed rights

Whoever loses the right to read an open document is out at once, whichever server or
program took it away. Each table that the answer of `/may` is read from has a trigger
that sends a message on the channel `smart_rights` (migration `smart_rights`).
PostgreSQL passes it on when the change is committed. It names nobody: the process
then asks once about everybody who has a document open.

- **If `/may` or a check it calls reads something new,** add a trigger for it, or the
  column to the trigger's `WHEN`. `smart-rights.integration.test.ts` fails until then:
  it takes every other table and column away from the server and asks again.
- **The messages come on one connection of their own,** held only while a document is
  open. The right to write is renewed on it every 5 seconds, and each renewal has to
  hear itself. If it doesn't within 3 seconds, the connection counts as down.
- **While it's down, nobody's access counts as confirmed:** nothing reaches a page and
  nothing is saved. Once it's up again, everybody is asked about once. After 20
  seconds the pages close, and ask why themselves.
- **The messages are numbered** (`smart_rights_changes`). If a number is missing, that
  counts as a change.
- **That connection may not lead through a pooler.** It uses
  `PAPERCLIP_DATABASE_LISTEN_URL`, as the rest of Paperclip does, or else the
  database's own address. Where no message comes through, Smarts don't start.
- **What sends no message:** `TRUNCATE`, and a restore that switches triggers off.
  Restart the server after either.

## Finished versions

Agents, search, links and approvals see a document's last finished version, never
the draft. The process makes one of the draft

- when the last person goes back or opens something else. Whoever only lost their
  connection may be in the middle of a sentence, so that doesn't count;
- after 5 minutes in which nobody has typed;
- after 30 minutes of steady typing, at the next pause of 3 seconds, or 5 minutes
  later without one;
- right before the document is locked, and when Smarts are switched off. What people type
  while it is being locked waits, and the lock looks once more in its own transaction. If it can't
  be done just then, because the process is starting for example, the document isn't
  locked, and whoever wanted to is told to try again (`503`). A server that doesn't run
  the process can't have it done, so there that holds as long as something is unfinished.
  A page that can't be made into a text at all is locked with the text it has.

The times come from the saved edits, so a restart in between changes nothing. A
restart by itself finishes nothing.

The process keeps the version in `smart_versions`: a whole copy of the page, its
title and its text. Then the server saves the text with the function that every
write of a document uses, in the name of whoever typed last, and does everything
that follows such a write. That function refuses any other text for a Smart: it
compares the document, the title, the text and the author with the version that is
named (`not-smart.ts`). Nobody's rights are asked about again here: every edit in
a version was accepted while its author had the right to write. So a version is also
made, in their name, if they have lost access since. If neither the text nor the title has changed, there is
no new revision, because one would cancel an approval that waits. With a new
revision, an approval of the old text ends in the same transaction. If a server on
an older build has saved a text beside the draft while somebody has it open, that text
stays in the history, and the new revision says which one it replaces. A text that was
saved while nobody had it open, or while Smarts were off, comes onto the page when the
document is next used. While it can't, nobody is shown the older page. If it is in a line
that somebody hadn't finished, theirs is finished first and replaces it.

## Running it

- **It needs people who sign in.** In `local_trusted` mode it doesn't start, and its
  addresses say that Smarts are off: Paperclip takes any program on the machine
  for the owner there, so there is nobody to ask about.
- **`PAPERCLIP_SMARTS_SERVICE=off`** keeps the program from starting in this
  server. Set it in every server that shares the database but does not serve the
  pages. Anything else, or nothing, lets it start while the switch is on.
- It may use 512 MB and ends first if the machine runs out of memory. It gets no
  settings of the server but the database's address and the server's own.
- On a stop it saves everything that has arrived and ends within 5 seconds. The
  server waits for it before it stops listening, because the last saves still ask
  about the person.
- `/api/health` says `"smarts": "off" | "starting" | "ready" | "failed"`. "Ready"
  means that it has held the right to write and read a saved document. After a
  crash "starting" can last 15 seconds.
- `GET /api/instance/task-drain?upgradeReadiness=1` has `smartsLastTypedAt`, the
  time somebody last typed in any Smart. If it can't be read, the field is missing.
- `GET /api/instance/smarts/metrics`, for instance admins, has its counters: how
  long saves take, how much memory it counts, how many people were refused.

## Testing

`server/src/__tests__/smart*.integration.test.ts` start a real server with made-up
people and use it from outside. To test the server as it is built for the image:

```sh
SMARTS_TEST_ENTRY=dist-runtime/index.mjs pnpm --filter @paperclipai/server exec vitest run src/__tests__/smarts.integration.test.ts
```
