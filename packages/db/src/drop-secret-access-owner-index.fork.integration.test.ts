// test-budget:allow-standalone-db: the replay modifies the migration journal and needs its own database.
import { createHash } from "node:crypto";
import { readdir, readFile } from "node:fs/promises";
import postgres from "postgres";
import { expect, it } from "vitest";
import { applyPendingMigrations } from "./client.js";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase } from "./test-embedded-postgres.js";

it("drops the access owner index outside a transaction and tolerates replay", async () => {
  const migrations = new URL("./migrations/", import.meta.url);
  const files = (await readdir(migrations)).filter(file => file.endsWith("_drop_secret_access_events_credential_owner_idx.sql"));
  expect(files).toHaveLength(1);
  const hash = createHash("sha256").update(await readFile(new URL(files[0]!, migrations))).digest("hex");

  const db = await startEmbeddedPostgresTestDatabase("access-owner-index-");
  const sql = postgres(db.connectionString, { max: 1, onnotice: () => {} });
  try {
    const indexes = async () => (await sql`
      SELECT indexdef FROM pg_indexes
      WHERE schemaname = 'public' AND tablename = 'secret_access_events' ORDER BY indexname
    `).map(row => row.indexdef);
    const fresh = await indexes();
    expect(fresh.join("\n")).not.toContain("secret_access_events_company_credential_owner_idx");

    await sql`CREATE INDEX secret_access_events_company_credential_owner_idx
      ON secret_access_events (company_id, credential_owner_user_id, created_at)`;

    // Force the migrator to execute the SQL both times, as if it stopped before
    // recording the drop. PostgreSQL rejects DROP INDEX CONCURRENTLY inside BEGIN.
    for (let pass = 0; pass < 2; pass++) {
      const removed = await sql`DELETE FROM drizzle.__drizzle_migrations WHERE hash = ${hash}`;
      expect(removed.count).toBe(1);
      await applyPendingMigrations(db.connectionString);
      expect(await indexes()).toEqual(fresh);
    }
    expect(await sql`SELECT 1 FROM drizzle.__drizzle_migrations WHERE hash = ${hash}`).toHaveLength(1);
  } finally {
    await sql.end();
    await db.cleanup();
  }
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
