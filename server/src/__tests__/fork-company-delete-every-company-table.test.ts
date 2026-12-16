// test-budget:allow-standalone-db: fork-only caught RED; the upstream company-deletion suite must stay unchanged
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { companies, createDb, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { deleteCompany } from "../services/company-deletion.js";
import { configureAgentLifecycle } from "../services/agent-lifecycle.js";

// A company is deleted in one transaction after steps that do not roll back, so a table whose rows still point at the company
// when its row is deleted fails the deletion at the very last statement. This case finds such tables from the catalog, so it
// cannot go stale: for every table with a foreign key to companies it seeds one row of that table for a company and deletes
// the company. A table that cannot be seeded from its columns alone (it needs a row of another table, or a value a check
// constraint wants) is named in the skipped list and covered by the parent it cascades from.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("deleting a company that has a row in each table that points at it", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("company-delete-every-table-");
    db = createDb(database.connectionString);
    // Termination of an agent a table's row needs completes: the case is about the rows, not about the lifecycle.
    configureAgentLifecycle(db, { requiredPluginIds: async () => [], runPlugin: async () => "complete", runHost: async () => "complete" });
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  type Column = {
    name: string; udt: string; required: boolean; enumLabel: string | null;
    parentTable: string | null; parentColumn: string | null;
  };

  /** Every table with a foreign key to companies on one column, and that column. */
  async function companyTables(): Promise<Array<{ table: string; companyColumn: string }>> {
    return db.execute<{ table: string; companyColumn: string }>(sql`
      select distinct c.conrelid::regclass::text as "table", a.attname as "companyColumn"
      from pg_constraint c
      join pg_attribute a on a.attrelid = c.conrelid and a.attnum = c.conkey[1]
      where c.contype = 'f' and c.confrelid = 'public.companies'::regclass and array_length(c.conkey, 1) = 1
        and c.conrelid <> 'public.companies'::regclass
      order by 1`);
  }

  async function columnsOf(table: string): Promise<Column[]> {
    return db.execute<Column>(sql`
      select a.attname as name, t.typname as udt,
        (a.attnotnull and not a.atthasdef and a.attgenerated = '' and a.attidentity = '') as required,
        (select e.enumlabel from pg_enum e where e.enumtypid = a.atttypid order by e.enumsortorder limit 1) as "enumLabel",
        (select f.confrelid::regclass::text from pg_constraint f where f.contype = 'f' and f.conrelid = a.attrelid
           and f.conkey = array[a.attnum] limit 1) as "parentTable",
        (select pa.attname from pg_constraint f join pg_attribute pa on pa.attrelid = f.confrelid and pa.attnum = f.confkey[1]
           where f.contype = 'f' and f.conrelid = a.attrelid and f.conkey = array[a.attnum] limit 1) as "parentColumn"
      from pg_attribute a join pg_type t on t.oid = a.atttypid
      where a.attrelid = ${table}::regclass and a.attnum > 0 and not a.attisdropped
      order by a.attnum`);
  }

  const valueFor = (column: Column) => {
    if (column.enumLabel) return sql`${column.enumLabel}`;
    switch (column.udt) {
      case "uuid": return sql`${randomUUID()}::uuid`;
      case "text": case "varchar": case "bpchar": return sql`${`v-${randomUUID()}`}`;
      case "int2": case "int4": case "int8": case "numeric": case "float4": case "float8": return sql`0`;
      case "bool": return sql`false`;
      case "timestamptz": case "timestamp": return sql`now()`;
      case "date": return sql`current_date`;
      case "jsonb": case "json": return sql`'{}'::jsonb`;
      case "_text": case "_varchar": return sql`'{}'::text[]`;
      case "_uuid": return sql`'{}'::uuid[]`;
      case "bytea": return sql`'\\x00'::bytea`;
      default: return null;
    }
  };

  /**
   * Inserts one row of a table, with a row of each parent table it needs (to a depth of four), all of the company where a table
   * has a company column, and returns the value of `returning`. Null when the table cannot be seeded from its columns alone.
   */
  async function seedRow(table: string, companyId: string, returning: string, depth = 0): Promise<unknown | null> {
    if (depth > 4) return null;
    const columns = await columnsOf(table);
    const companyColumn = (await companyTables()).find(entry => entry.table === table)?.companyColumn;
    const names: string[] = [];
    const values: Array<ReturnType<typeof sql>> = [];
    for (const column of columns) {
      if (column.name === companyColumn) { names.push(column.name); values.push(sql`${companyId}::uuid`); continue; }
      if (!column.required) continue;
      if (column.parentTable) {
        if (column.parentTable === "public.companies" || column.parentTable === "companies") { names.push(column.name); values.push(sql`${companyId}::uuid`); continue; }
        const parent = await seedRow(column.parentTable, companyId, column.parentColumn!, depth + 1);
        if (parent === null) return null;
        names.push(column.name); values.push(sql`${parent}`);
        continue;
      }
      const value = valueFor(column);
      if (value === null) return null;
      names.push(column.name); values.push(value);
    }
    try {
      const rows = await db.execute<Record<string, unknown>>(sql`insert into ${sql.raw(table)}
        (${sql.join(names.map(name => sql.identifier(name)), sql`, `)}) values (${sql.join(values, sql`, `)})
        returning ${sql.identifier(returning)} as value`);
      return rows[0]?.value ?? null;
    } catch {
      return null;
    }
  }

  it("deletes the company whichever of its tables holds a row", async () => {
    const stranded: Array<{ table: string; error: string }> = [];
    const skipped: string[] = [];
    const refused: string[] = [];
    let seeded = 0;
    for (const { table } of await companyTables()) {
      const companyId = randomUUID();
      await db.insert(companies).values({ id: companyId, name: "Every table", issuePrefix: `E${companyId.slice(0, 7)}` });
      const pk = (await db.execute<{ column: string }>(sql`select a.attname as "column" from pg_index i
        join pg_attribute a on a.attrelid = i.indrelid and a.attnum = i.indkey[0]
        where i.indrelid = ${table}::regclass and i.indisprimary limit 1`))[0]?.column;
      const seededRow = pk ? await seedRow(table, companyId, pk) : null;
      if (seededRow === null) {
        skipped.push(table);
        await db.delete(companies).where(eq(companies.id, companyId)).catch(() => undefined);
        continue;
      }
      seeded += 1;
      try {
        await deleteCompany(db, companyId);
        if ((await db.select().from(companies).where(eq(companies.id, companyId))).length !== 0) stranded.push({ table, error: "company kept" });
      } catch (error) {
        const cause = (error as { cause?: { constraint_name?: string; message?: string } }).cause;
        const code = (error as { details?: { code?: string } }).details?.code;
        // A row of run history is refused on purpose (some tables need a run as their parent): not a table that strands the deletion.
        if (code === "company_run_history_retained") { refused.push(table); continue; }
        stranded.push({ table, error: cause?.constraint_name ? `blocked by ${cause.constraint_name}` : (cause?.message ?? (error instanceof Error ? error.message : String(error))).slice(0, 200) });
      }
    }
    process.stderr.write(`CATALOG seeded=${seeded} refusedForRunHistory=${refused.length} skipped=${skipped.length}: ${skipped.join(", ")}\nSTRANDED: ${JSON.stringify(stranded, null, 1)}\n`);
    expect(seeded).toBeGreaterThan(10);
    expect(stranded).toEqual([]);
  }, 600_000);
});
