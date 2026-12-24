// Shared by this folder's integration tests: a guarded temporary folder and a disposable Postgres on loopback.
import { once } from "node:events";
import { mkdtempSync } from "node:fs";
import { createRequire } from "node:module";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { randomUUID } from "node:crypto";

const dbRequire = createRequire(new URL("../../../packages/db/package.json", import.meta.url));
const { default: EmbeddedPostgres } = dbRequire("embedded-postgres");
const postgres = dbRequire("postgres");
export const host = "127.0.0.1";

export function temporaryFolder(prefix) {
  try { return mkdtempSync(join(tmpdir(), prefix)); } catch { throw new Error("Cannot create a temporary folder; check TMPDIR"); }
}

export async function listen(server, address = host, port = 0) {
  server.listen(port, address);
  await once(server, "listening");
  return server.address().port;
}

export async function freePort() {
  const reservation = createServer();
  const port = await listen(reservation);
  await new Promise(resolve => reservation.close(resolve));
  return port;
}

export async function startPostgres(dir) {
  const port = await freePort(), password = randomUUID();
  const server = new EmbeddedPostgres({ databaseDir: join(dir, "pg"), port, user: "timer", password,
    postgresFlags: ["-h", host, "-k", dir], initdbFlags: ["--locale=C", "--encoding=UTF8"], onLog() {} });
  await server.initialise();
  await server.start();
  const url = database => `postgres://timer:${password}@${host}:${port}/${database}`;
  const clients = [];
  const connect = database => {
    const sql = postgres(url(database), { max: 1, onnotice() {} });
    clients.push(sql);
    return sql;
  };
  return { port, password, url, connect, stop: async () => {
    for (const sql of clients) await sql.end();
    await server.stop();
  } };
}
