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
| `server/src/smarts/make.ts` | The one way to make a new Smart |
| `server/src/routes/smart-documents.ts` | The addresses of one Smart, `/api/smarts/{id}` |
| `packages/db/src/schema/smarts.ts` | Its tables. Only Paperclip's migrations create or change them |

## Rules

- **Who may do what is Paperclip's answer, never the service's own.** It asks
  `GET /api/smarts/{id}/may` with the person's own sign-in: when they open a
  document, about once a second while it is open, and for every edit after the
  edit has arrived and before it is saved. That address uses the checks that
  hold for any document of the task, and reads them fresh from the database.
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

`server/src/__tests__/smarts*.integration.test.ts` start a real server with made-up
people and use it from outside. To test the server as it is built for the image:

```sh
SMARTS_TEST_ENTRY=dist-runtime/index.mjs pnpm --filter @paperclipai/server exec vitest run src/__tests__/smarts.integration.test.ts
```
