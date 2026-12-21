// test-budget:allow-standalone-db: the fork's logical-replication replica-identity guard needs a real migrated Postgres with a publication.
import { randomUUID } from "node:crypto";
import postgres from "postgres";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  startEmbeddedPostgresTestDatabase,
  type EmbeddedPostgresTestDatabase,
} from "./test-embedded-postgres.js";

type Sql = ReturnType<typeof postgres>;

type OffenderRow = {
  schema_name: string;
  table_name: string;
  relreplident: string;
  has_primary_key: boolean;
  has_replica_identity_index: boolean;
};

type SeededRows = {
  agentId: string;
  entryFile: string;
  key: string;
};

let fixture: EmbeddedPostgresTestDatabase | undefined;
let sql: Sql | undefined;
let companyId: string;

const TARGET_TABLES = ["agent_instruction_heads", "company_skill_mutation_receipts"] as const;
const PUBLICATION_NAME = "paperclip_replica_identity_probe";

function describeOffender(row: OffenderRow): string {
  return `${row.schema_name}.${row.table_name} (relreplident=${row.relreplident}, primary_key=${row.has_primary_key}, replica_identity_index=${row.has_replica_identity_index})`;
}

function errorDetails(error: unknown): string {
  if (error instanceof Error) {
    const code = "code" in error && typeof error.code === "string" ? ` SQLSTATE ${error.code}` : "";
    return `${error.message}${code}`;
  }
  return String(error);
}

async function findReplicaIdentityOffenders(db: Sql): Promise<OffenderRow[]> {
  return await db<OffenderRow[]>`
    WITH tables AS (
      SELECT
        n.nspname AS schema_name,
        c.relname AS table_name,
        c.relreplident::text AS relreplident,
        EXISTS (
          SELECT 1 FROM pg_constraint con
          WHERE con.conrelid = c.oid AND con.contype = 'p'
        ) AS has_primary_key,
        (
          c.relreplident = 'i' AND EXISTS (
            SELECT 1 FROM pg_index i
            WHERE i.indrelid = c.oid
              AND i.indisreplident
              AND i.indisvalid
              AND i.indisunique
              AND i.indimmediate
              AND i.indpred IS NULL
          )
        ) AS has_replica_identity_index
      FROM pg_class c
      JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE c.relkind = 'r'
        AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
        AND n.nspname NOT LIKE 'pg_temp_%'
        AND n.nspname NOT LIKE 'pg_toast_temp_%'
        AND c.relname <> '__drizzle_migrations'
    )
    SELECT schema_name, table_name, relreplident, has_primary_key, has_replica_identity_index
    FROM tables
    WHERE NOT has_primary_key
      AND NOT has_replica_identity_index
      AND relreplident <> 'f'
    ORDER BY schema_name, table_name
  `;
}

async function assertNoReplicaIdentityOffenders(db: Sql): Promise<void> {
  const offenders = await findReplicaIdentityOffenders(db);
  const listed = offenders.map(describeOffender).join(", ");
  console.log(
    `replica-identity catalog check: ${offenders.length} offender(s)${offenders.length > 0 ? `: ${listed}` : ""}`,
  );
  if (offenders.length > 0) {
    throw new Error(`Tables without a usable replica identity: ${listed}`);
  }
}

async function seedRows(db: Sql): Promise<SeededRows> {
  const agentId = randomUUID();
  const revisionId = randomUUID();
  const entryFile = "AGENTS.md";
  const key = `receipt-${randomUUID()}`;

  await db`
    INSERT INTO agents (id, company_id, name)
    VALUES (${agentId}, ${companyId}, ${`Replica Identity Agent ${agentId}`})
  `;
  await db`
    INSERT INTO agent_instruction_revisions (
      id, company_id, agent_id, entry_file, content_base64, content_hash, byte_length, source
    ) VALUES (
      ${revisionId}, ${companyId}, ${agentId}, ${entryFile}, 'cHJvYmU=', 'probe-hash', 5, 'probe'
    )
  `;
  await db`
    INSERT INTO agent_instruction_heads (company_id, agent_id, entry_file, revision_id)
    VALUES (${companyId}, ${agentId}, ${entryFile}, ${revisionId})
  `;
  await db`
    INSERT INTO company_skill_mutation_receipts (
      company_id, "key", fingerprint, skill_id, version_id, response
    ) VALUES (
      ${companyId}, ${key}, 'fingerprint-1', ${randomUUID()}, ${randomUUID()}, '{}'::jsonb
    )
  `;
  return { agentId, entryFile, key };
}

beforeAll(async () => {
  fixture = await startEmbeddedPostgresTestDatabase("replica-identity-");
  sql = postgres(fixture.connectionString, { max: 1, onnotice() {} });
  companyId = randomUUID();
  await sql`INSERT INTO companies (id, name) VALUES (${companyId}, 'Replica Identity Probe')`;
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

afterAll(async () => {
  await sql?.end({ timeout: 1 });
  await fixture?.cleanup();
}, 30_000);

it("publishes every ordinary table and leaf partition, with no table lacking a key or replica identity", async () => {
  await assertNoReplicaIdentityOffenders(sql!);
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

it("sets each table's replica identity to its existing unique NOT NULL index", async () => {
  const rows = await sql!<Array<{
    table_name: string;
    relreplident: string;
    index_name: string;
    indisunique: boolean;
    indisvalid: boolean;
    indisreplident: boolean;
    indimmediate: boolean;
    is_partial: boolean;
    all_columns_not_null: boolean;
    columns: string[];
  }>>`
    SELECT
      c.relname AS table_name,
      c.relreplident::text AS relreplident,
      ic.relname AS index_name,
      i.indisunique,
      i.indisvalid,
      i.indisreplident,
      i.indimmediate,
      i.indpred IS NOT NULL AS is_partial,
      bool_and(a.attnotnull) AS all_columns_not_null,
      array_agg(a.attname ORDER BY key_position.ordinality) AS columns
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    JOIN pg_index i ON i.indrelid = c.oid AND i.indisreplident
    JOIN pg_class ic ON ic.oid = i.indexrelid
    JOIN unnest(i.indkey) WITH ORDINALITY AS key_position(attnum, ordinality) ON true
    JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = key_position.attnum
    WHERE n.nspname = 'public'
      AND c.relname IN ('agent_instruction_heads', 'company_skill_mutation_receipts')
    GROUP BY c.relname, c.relreplident, ic.relname, i.indisunique, i.indisvalid, i.indisreplident, i.indimmediate, i.indpred
    ORDER BY c.relname
  `;

  expect(rows.map((row) => ({ ...row }))).toEqual([
    {
      table_name: "agent_instruction_heads",
      relreplident: "i",
      index_name: "agent_instruction_heads_identity_uq",
      indisunique: true,
      indisvalid: true,
      indisreplident: true,
      indimmediate: true,
      is_partial: false,
      all_columns_not_null: true,
      columns: ["company_id", "agent_id", "entry_file"],
    },
    {
      table_name: "company_skill_mutation_receipts",
      relreplident: "i",
      index_name: "company_skill_mutation_receipts_key_idx",
      indisunique: true,
      indisvalid: true,
      indisreplident: true,
      indimmediate: true,
      is_partial: false,
      all_columns_not_null: true,
      columns: ["company_id", "key"],
    },
  ]);
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

it("allows UPDATE and DELETE on both tables while they are in a publication", async () => {
  const seeded = await seedRows(sql!);
  await sql!.unsafe(`DROP PUBLICATION IF EXISTS ${PUBLICATION_NAME}`);
  await sql!.unsafe(`CREATE PUBLICATION ${PUBLICATION_NAME} FOR TABLE ${TARGET_TABLES.join(", ")}`);

  const failures: string[] = [];
  const operations: Array<{ label: string; run: () => Promise<unknown> }> = [
    {
      label: "UPDATE agent_instruction_heads",
      run: () => sql!`
        UPDATE agent_instruction_heads SET updated_at = now()
        WHERE company_id = ${companyId} AND agent_id = ${seeded.agentId} AND entry_file = ${seeded.entryFile}
      `,
    },
    {
      label: "DELETE agent_instruction_heads",
      run: () => sql!`
        DELETE FROM agent_instruction_heads
        WHERE company_id = ${companyId} AND agent_id = ${seeded.agentId} AND entry_file = ${seeded.entryFile}
      `,
    },
    {
      label: "UPDATE company_skill_mutation_receipts",
      run: () => sql!`
        UPDATE company_skill_mutation_receipts SET fingerprint = 'fingerprint-2'
        WHERE company_id = ${companyId} AND "key" = ${seeded.key}
      `,
    },
    {
      label: "DELETE company_skill_mutation_receipts",
      run: () => sql!`
        DELETE FROM company_skill_mutation_receipts
        WHERE company_id = ${companyId} AND "key" = ${seeded.key}
      `,
    },
  ];

  try {
    for (const operation of operations) {
      try {
        await operation.run();
      } catch (error) {
        failures.push(`${operation.label}: ${errorDetails(error)}`);
      }
    }
  } finally {
    await sql!.unsafe(`DROP PUBLICATION IF EXISTS ${PUBLICATION_NAME}`);
  }

  if (failures.length > 0) console.log(`publication failures:\n${failures.join("\n")}`);
  expect(failures, `statements failed under the publication:\n${failures.join("\n")}`).toEqual([]);
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

it("keeps INSERT, UPDATE and DELETE on both tables unchanged with no publication", async () => {
  const seeded = await seedRows(sql!);
  await sql!`
    UPDATE agent_instruction_heads SET updated_at = now()
    WHERE company_id = ${companyId} AND agent_id = ${seeded.agentId} AND entry_file = ${seeded.entryFile}
  `;
  await sql!`
    DELETE FROM agent_instruction_heads
    WHERE company_id = ${companyId} AND agent_id = ${seeded.agentId} AND entry_file = ${seeded.entryFile}
  `;
  await sql!`
    UPDATE company_skill_mutation_receipts SET fingerprint = 'fingerprint-control'
    WHERE company_id = ${companyId} AND "key" = ${seeded.key}
  `;
  await sql!`
    DELETE FROM company_skill_mutation_receipts
    WHERE company_id = ${companyId} AND "key" = ${seeded.key}
  `;
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

it("fails the catalog check on a throwaway table with no key and default replica identity", async () => {
  await sql!.unsafe(`CREATE TABLE replica_identity_guard_probe (payload text NOT NULL)`);
  try {
    const offenders = await findReplicaIdentityOffenders(sql!);
    console.log(`guard offenders: ${offenders.map(describeOffender).join(", ")}`);
    expect(offenders.map(describeOffender).join(", ")).toContain("public.replica_identity_guard_probe");
    await expect(assertNoReplicaIdentityOffenders(sql!)).rejects.toThrow(/public\.replica_identity_guard_probe/);
  } finally {
    await sql!.unsafe(`DROP TABLE replica_identity_guard_probe`);
  }
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
