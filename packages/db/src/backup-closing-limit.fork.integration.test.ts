import { mkdtempSync, readdirSync, rmSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import postgres from "postgres";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { runDatabaseBackup } from "./backup-lib.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./test-embedded-postgres.js";

// Fork: the 5 s limit for closing a backup's connection. The backup copies a table (COPY), has read all that came, and the line is cut
// hard. Without the limit the closing of that connection never returns, and the backup with it.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("closing a backup's lost connection", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let root: string, proxy: net.Server, cuts = 0;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("closing-limit-");
    const sql = postgres(temporary.connectionString, { max: 1, onnotice: () => {} });
    await sql.unsafe("create table public.many_rows (id int primary key, words text)");
    await sql.unsafe("insert into public.many_rows select n, repeat(md5(n::text), 20) from generate_series(1, 20000) as n");
    // Blanking a column of ANOTHER table is what sends many_rows through COPY; blanked itself, it is read by a cursor.
    await sql.unsafe("create table public.other_rows (id int, secret text)");
    await sql.end({ timeout: 5 });
    root = mkdtempSync(path.join(tmpdir(), "closing-limit-files-"));
  }, 90_000);
  afterAll(async () => { proxy?.close(); await temporary?.cleanup(); if (root) rmSync(root, { recursive: true, force: true }); });

  it("ends the backup when the line is cut after all that came was read", async () => {
    const target = new URL(temporary.connectionString), port = Number(target.port), host = target.hostname;
    proxy = net.createServer(client => {
      const server = net.connect(port, host);
      let asked = "", seen = 0, over = false;
      client.on("data", data => { asked += data.toString("latin1"); if (!over) server.write(data); });
      server.on("data", data => {
        if (over) return;
        if (asked.includes('COPY "public"."many_rows"') && (seen += data.length) > 1_000_000) {
          over = true;
          server.destroy();
          // Once the reader has taken everything, a last small piece shows it: then nothing is left on the way.
          client.write(data, () => { const cut = () => { if (client.writableLength > 0) { setImmediate(cut); return; } cuts++; setTimeout(() => client.resetAndDestroy(), 500); }; cut(); });
          return;
        }
        if (!client.write(data)) { server.pause(); client.once("drain", () => server.resume()); }
      });
      for (const socket of [client, server]) socket.on("error", () => undefined);
      client.on("close", () => server.destroy());
      server.on("close", () => { if (!over) client.end(); });
    });
    await new Promise<void>(resolve => proxy.listen(0, "127.0.0.1", resolve));
    target.hostname = "127.0.0.1"; target.port = String((proxy.address() as net.AddressInfo).port);
    const dir = mkdtempSync(path.join(root, "run-"));
    await expect(runDatabaseBackup({ connectionString: target.toString(), backupDir: dir, nullifyColumns: { other_rows: ["secret"] },
      retention: { dailyDays: 7, weeklyWeeks: 4, monthlyMonths: 1 } })).rejects.toThrow();
    expect(cuts).toBe(1);
    expect(readdirSync(dir)).toEqual([]);
  }, 20_000);
});
