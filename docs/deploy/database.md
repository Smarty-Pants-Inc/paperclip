---
title: Database
summary: Embedded PGlite vs Docker Postgres vs hosted
---

Paperclip uses PostgreSQL via Drizzle ORM. There are three ways to run the database.

## 1. Embedded PostgreSQL (Default)

Zero config. If you don't set `DATABASE_URL`, the server starts an embedded PostgreSQL instance automatically.

```sh
pnpm dev
```

On first start, the server:

1. Creates `~/.paperclip/instances/default/db/` for storage
2. Ensures the `paperclip` database exists
3. Runs migrations automatically
4. Starts serving requests

Data persists across restarts. To reset: `rm -rf ~/.paperclip/instances/default/db`.

The Docker quickstart also uses embedded PostgreSQL by default.

## 2. Local PostgreSQL (Docker)

For a full PostgreSQL server locally:

```sh
docker compose up -d
```

This starts PostgreSQL 17 on `localhost:5432`. Set the connection string:

```sh
cp .env.example .env
# DATABASE_URL=postgres://paperclip:paperclip@localhost:5432/paperclip
```

Push the schema:

```sh
DATABASE_URL=postgres://paperclip:paperclip@localhost:5432/paperclip \
  npx drizzle-kit push
```

## 3. Hosted PostgreSQL (Supabase)

For production, use a hosted provider like [Supabase](https://supabase.com/).

1. Create a project at [database.new](https://database.new)
2. Copy the connection string from Project Settings > Database
3. Set `DATABASE_URL` in your `.env`

Use the **direct connection** (`db.<project-ref>.supabase.co:5432`) for migrations and the **pooled connection** (port 6543) for the application. The `*.pooler.supabase.com` host is a pooler on both ports. With `PAPERCLIP_CROSS_PROCESS_WORK=true`, every server connection must use the direct connection, listed in `PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS`.

If your transaction-mode pooler does not support protocol-level named prepared statements, disable them via the environment:

```sh
DATABASE_PREPARED_STATEMENTS=false
```

For a direct connection or a pooler that supports named prepared statements,
`DATABASE_PREPARED_STATEMENTS=true` also prepares parameterized ORM queries and
queries inside transactions and reserved or dedicated connections. Check the
provider's configuration before you enable it. Preparation caches statement
metadata, not query results. Unset preserves the existing ORM behavior and the
driver default for tagged SQL. Explicit per-query options still apply.
Each database client and its private pools admit up to 1,000 distinct SQL
texts for preparation, of up to 8,192 characters each, at their first use.
`DATABASE_PREPARE_AFTER_USES` can keep the slots for texts that are used
often. Some SELECTs that the application marks have slots of their own.

A prepared statement can be lost, or its copy in the pooler can be stale after a
schema change. The database driver may then prepare it again by itself. If the
driver still reports the error, Paperclip stops preparing that statement. In
some cases, such as a statement sent on its own through the pool, it also
attempts to run the statement once more, unprepared. That attempt can fail too.
In other cases, such as a later statement in a transaction, the caller gets the
error at once. `doc/DATABASE.md` in the repository lists the cases. Paperclip
does not give the slot of such a statement to another one, so an ordinary text
that comes later may run unprepared until the server restarts.

Related optional client tuning: `DATABASE_POOL_MAX`, `DATABASE_POOL_REUSE_LAST`, `DATABASE_IDLE_TIMEOUT_SECONDS`, `DATABASE_CONNECT_TIMEOUT_SECONDS`, `DATABASE_CONNECT_ATTEMPT_TIMEOUT_MS`, `DATABASE_MAX_LIFETIME_SECONDS`, `DATABASE_APPLICATION_NAME`. Driver defaults apply when unset, except that idle pooled connections close after 60 seconds (`DATABASE_IDLE_TIMEOUT_SECONDS=0` keeps them open), each address of the database host gets 2 seconds to answer a connection attempt, and the server's main pool reports `application_name=paperclip:<boot id>` (other pools use names that start with `paperclip`). See [Connection pool settings](#connection-pool-settings).

## Connection Pool Settings

The server opens one postgres.js pool for its own queries (and a second one when `DATABASE_MIGRATION_URL` points at a different connection). Every setting is optional:

| Variable | Default | Effect |
|----------|---------|--------|
| `DATABASE_POOL_MAX` | `25` (single-process `createDb`; `10` driver default for standalone `connectPostgres` or uncapped multi-process) | Maximum pooled connections. |
| `DATABASE_IDLE_TIMEOUT_SECONDS` | `60` | Close a pooled connection after this much idle time. `0` keeps idle connections open forever (the driver default). |
| `DATABASE_POOL_REUSE_LAST` | Unset | `true` takes the pooled connection that was used last instead of the next in turn. Connections the process does not need then rest and close after the idle time. |
| `DATABASE_CONNECT_TIMEOUT_SECONDS` | `30` (driver) | Give up on a connection attempt after this long. |
| `DATABASE_CONNECT_ATTEMPT_TIMEOUT_MS` | `2000` | When the database host name resolves to several addresses, wait this long for one address before trying the next. Node's own default (250 ms) is shorter than one TCP retransmission, so a single dropped packet could fail the connection. `DATABASE_CONNECT_TIMEOUT_SECONDS` still bounds the whole attempt. |
| `DATABASE_MAX_LIFETIME_SECONDS` | 30–60 min, randomized (driver) | Recycle a pooled connection once it is this old. |
| `DATABASE_APPLICATION_NAME` | `paperclip:<boot id>` (server main pool) | Value of `application_name` in `pg_stat_activity`. The boot id tells the sessions of each server process apart after a restart. With `PAPERCLIP_CROSS_PROCESS_WORK=true`, every pool uses `paperclip:<boot id>` and this setting is ignored. Find Paperclip's backends with `SELECT * FROM pg_stat_activity WHERE application_name LIKE 'paperclip%';` |
| `DATABASE_DEDICATED_CONNECTION_MAX` | `24` | Dedicated lock connections in use at once per process before new callers wait. Nested callers do not wait. |
| `DATABASE_DEDICATED_CONNECTION_WAIT_MS` | `30000` | After this wait, a queued caller gets a dedicated connection over the limit. |
| `DATABASE_PREPARED_STATEMENTS` | Unset | `true` opts parameterized ORM queries into preparation. `false` disables preparation. Use `false` when the pooler does not support named statements. Unset preserves existing behavior. |
| `DATABASE_PREPARE_AFTER_USES` | `1` | With `DATABASE_PREPARED_STATEMENTS=true`, prepare a statement text from this use on, counted within ten minutes. `1` prepares it at its first use. A higher number, such as `30`, keeps the slots for texts that are used often. More of these may then run on one plan for all values, which can be slower. A marked statement with a slot of its own does not wait. |

The server ends its pools during shutdown (SIGINT/SIGTERM) and when startup fails after the pool was opened, so a restarting server does not leave idle backends behind. Size `max_connections` on the PostgreSQL side for at least `DATABASE_POOL_MAX` per server process plus your other clients. Each server process also opens private pools and dedicated lock connections. With the defaults, one process can open up to 90 connections: `DATABASE_POOL_MAX` (25), 11 in private pools (lease renewal, checkpoints, file storage, health probes), 2 notification listeners, and up to 52 dedicated lock connections (`application_name=paperclip-workspace-finalization-lock`). `DATABASE_DEDICATED_CONNECTION_MAX` (default 24) bounds the dedicated connections in use; the worst case is twice that value plus 4 idle. Count all of these per process when you size `max_connections`, or lower `DATABASE_DEDICATED_CONNECTION_MAX` to fit.

## Switching Between Modes

| `DATABASE_URL` | Mode |
|----------------|------|
| Not set | Embedded PostgreSQL |
| `postgres://...localhost...` | Local Docker PostgreSQL |
| `postgres://...supabase.com...` | Hosted Supabase |

The Drizzle schema (`packages/db/src/schema/`) is the same regardless of mode.

If your previous fork build ran continuous Pi mode, follow the [pre-upgrade drain](./pi-continuity-upgrade.md) before swapping versions.
