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
| `server/src/smarts/service/share.ts` | One person's share of the program: how much may arrive, be saved and be open |
| `server/src/smarts/service/finish.ts` | When a draft becomes a finished version |
| `server/src/smarts/versions.ts` | Saves finished versions like any other write of a document |
| `server/src/smarts/figures.ts` | The figures of a live dashboard, as whoever asks may see them |
| `server/src/smarts/make.ts` | The one way to make a new Smart |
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
- **Whoever writes the first content claims it on the same terms:** Paperclip is
  asked after the claim arrived, and the claim is written like a save.
- **The server's log gets the kind of an error and its place, never its words**
  (`service/kind-of.ts`). A database quotes the row it refused, and in that row is
  what somebody typed.
- **The edits are kept as long as the document.** Deleting it deletes them, as it
  deletes the revisions of any document.
- **Paperclip's ordinary way of writing refuses a Smart** (`409`), for people and
  agents. Reading, locking and deleting work as for any document.
- **The way a draft is stored has a number,** `smart_documents.storage_version`.
  Raise it with a migration whenever an older service could not read or write the
  new form.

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
an older build has saved a text beside the draft, that text stays in the history,
and the new revision says which one it replaces.

## One person's share

One person can't use up the program for the others. The limits count for each person,
over all their windows and documents. Whoever writes, pastes and reads meets none.

| What | At once | Then | Past it |
| --- | --- | --- | --- |
| Open windows | 40 each, and one for each MB of memory for everybody | | The window closes with the code `4429` and words |
| Documents opened | 100 | 8 a second | `429`; the page tries again |
| What arrives | 24 MB | 1 MB a second | Nothing more is read from them for a while |
| What is saved | 64 MB, with 440 bytes for each edit | 16 KB a second | The edit is refused (`too-much`). The page keeps it, and hears when to send it again |
| Questions to Paperclip because of their edits | 120 | 40 a second | Their next edits share a question |
| Messages over 64 KB on their way | 1 each, 2 for everybody at 512 MB | | The rest waits on the sender's side |
| Reads of histories and figures | 1 | | Up to 20 wait in line for at most 10 seconds, then `429` |

- **A document has up to 8 parts,** and a window shows up to 4 cursors. A cursor of more
  than 32 KB shows only who is there.
- **Finished versions are made one after the other,** with a rest in between that is
  three times as long as the last one took. Locking a document doesn't wait for that.
- `limits` in the metrics counts how often somebody met one.

`smart-limits.integration.test.ts` does all of this at once to a real server while
somebody else writes: they have to be able to go on, and the process has to stay
the same one and below 512 MB.

## Figures

`GET /api/smarts/{id}/figures?show=org.tasks,org.blocked` answers what a live
dashboard shows.

- **Whoever asks gets their own figures:** a page asks with its person's sign-in, an
  agent with its own key. There is no way to ask as somebody else.
- **A figure counts and names what its reader finds in Paperclip's own lists,** by the
  same checks. Nothing says that there is more. An agent's work is named only if the
  reader may open that task.
- **The values are never stored:** not in the document, its history or its Markdown, and
  not in memory. The documents' process never asks for them.
- **The server's own load is no figure here.** Where several organizations share a
  machine, it would show everybody's.

## Long documents

The editor goes through all lines for each new one. At 1,000 lines the page says so and
offers to put the second part into a new Smart on the same task. The new one has its
part, saved, before anything is taken from the old one, and only if nobody has changed
that part meanwhile. Comments stay with the old one, in its list.

## How the tables grow

Each saved letter takes about 440 bytes with its indexes, and nothing removes them. A
person who writes all day (20,000 keys in 40 sittings) adds about 9 MB, and 14 MB of
write-ahead log. Each finished version keeps a whole copy: about 80 KB for a page of
1,000 lines.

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
