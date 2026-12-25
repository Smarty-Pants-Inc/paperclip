import { createRequire } from "node:module";
import postgres from "postgres";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb } from "./client.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./test-embedded-postgres.js";

// Fork: two faults of the client library that hand a caller a wrong answer without an error (patches/postgres@3.4.9.patch).
// 1. A statement failed after the server had sent some of its rows. The next answer on that connection began with that many
//    empty places, so `const [row] = await …` said "there is none".
// 2. The connection was lost between two batches of a cursor. The loop ended as if it had read everything.
const support = await getEmbeddedPostgresTestSupport();
const commonJs = createRequire(import.meta.url)("postgres") as typeof postgres;

describe.skipIf(!support.supported).each([["ES module", postgres], ["CommonJS", commonJs]])("answers of the database client (%s build)", (_name, client) => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let other: ReturnType<typeof postgres>;
  const open = (prepare: boolean) => client(temporary.connectionString, { max: 1, prepare, onnotice: () => {} });
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("whole-answers-");
    other = postgres(temporary.connectionString, { max: 1, prepare: false, onnotice: () => {} });
  }, 90_000);
  afterAll(async () => { await other?.end({ timeout: 1 }); await temporary?.cleanup(); });

  // About 900 KB of rows arrive before the division by zero.
  const failsLate = "select n, repeat('x', 200) as filler, 1 / (4000 - n) as quotient from generate_series(1, 5000) as n";

  it.each([true, false])("the answer after a statement that failed half-way is whole (prepared: %s)", async (prepare) => {
    const raw = open(prepare);
    try {
      for (let round = 0; round < 3; round++) {
        await expect(raw.unsafe(failsLate, [], { prepare })).rejects.toThrow("division by zero");
        const answer = await raw.unsafe("select $1::int as value", [round], { prepare });
        expect(answer).toHaveLength(1);
        expect(answer[0]).toEqual({ value: round });
      }
      // Also for statements already on their way behind the one that fails.
      const [failed, ...behind] = await Promise.allSettled([raw.unsafe(failsLate, [], { prepare }),
        ...[1, 2, 3].map(value => raw.unsafe("select $1::int as value", [value], { prepare }))]);
      expect(failed!.status).toBe("rejected");
      expect(behind.map(one => one.status === "fulfilled" && [...one.value])).toEqual([[{ value: 1 }], [{ value: 2 }], [{ value: 3 }]]);
    } finally { await raw.end({ timeout: 1 }); }
  }, 60_000);

  async function readAll(raw: ReturnType<typeof postgres>, statement: string, between?: (batch: number) => Promise<unknown>) {
    let rows = 0, batch = 0;
    for await (const part of raw.unsafe(statement).cursor(100)) {
      rows += part.length;
      await between?.(++batch);
    }
    return rows;
  }

  it("a cursor whose connection is lost between two batches ends with an error", async () => {
    const raw = open(false);
    let seen = 0;
    try {
      const [{ pid }] = await raw.unsafe("select pg_backend_pid() as pid") as unknown as [{ pid: number }];
      await expect(readAll(raw, "select n from generate_series(1, 1000) as n", async batch => {
        seen = batch;
        if (batch !== 3) return;
        await other.unsafe(`select pg_terminate_backend(${pid})`);
        // The client learns of it while the caller is still busy with this batch.
        await new Promise(resolve => setTimeout(resolve, 300));
      })).rejects.toThrow();
      expect(seen).toBe(3);
      expect([...await raw.unsafe("select 1 as value")], "the pool connects anew").toEqual([{ value: 1 }]);
    } finally { await raw.end({ timeout: 1 }); }
  }, 60_000);

  it("a cursor still ends without an error when it was read to the end, left early or empty, and with one when its statement fails", async () => {
    const raw = open(false);
    try {
      expect(await readAll(raw, "select n from generate_series(1, 1000) as n")).toBe(1_000);
      expect(await readAll(raw, "select n from generate_series(1, 1050) as n")).toBe(1_050);
      expect(await readAll(raw, "select n from generate_series(1, 0) as n")).toBe(0);
      for await (const part of raw.unsafe("select n from generate_series(1, 1000) as n").cursor(100)) { expect(part).toHaveLength(100); break; }
      await expect(readAll(raw, "select 1 / (450 - n) as quotient from generate_series(1, 1000) as n")).rejects.toThrow("division by zero");
      expect([...await raw.unsafe("select 1 as value")]).toEqual([{ value: 1 }]);
    } finally { await raw.end({ timeout: 1 }); }
  }, 60_000);
});

describe.skipIf(!support.supported)("answers of the server's own database client", () => {
  it("are whole after a statement that failed half-way", async () => {
    const temporary = await startEmbeddedPostgresTestDatabase("whole-answers-client-");
    const db = createDb(temporary.connectionString, { prepare: true, maxConnections: 1 });
    try {
      await expect(db.execute(sql`select n, repeat('x', 200) as filler, 1 / (4000 - n) as quotient from generate_series(1, 5000) as n`)).rejects.toThrow();
      const [row] = await db.execute(sql`select ${7}::int as value`) as unknown as { value: number }[];
      expect(row).toEqual({ value: 7 });
    } finally {
      await db.$client.end({ timeout: 1 });
      await temporary.cleanup();
    }
  }, 120_000);
});
