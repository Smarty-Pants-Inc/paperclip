import postgres from "postgres";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createPreparedQueryState, installPreparedQueries, MARKED_PREPARED_QUERY_TEXT_MAX_LENGTH, preparedPinHint, preparedQueryStats } from "./prepared-queries.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./test-embedded-postgres.js";

// A process prepares the first 1,000 distinct texts it meets and never evicts one, so a hot statement first met after
// that is planned on every call. Pinned selects (a named marker) and the one hinted long select hold slots beside that
// limit. Each case reads the server's own prepared statements on the client's one connection.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("pinned and long prepared texts beside the first-come limit", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let setup: ReturnType<typeof postgres>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("prepared-pins-");
    setup = postgres(temporary.connectionString, { max: 1, prepare: false, onnotice: () => {} });
    await setup.unsafe("create table prepared_pin_fixture(id text primary key, value integer not null)");
    await setup.unsafe("insert into prepared_pin_fixture(id, value) values ('a', 5)");
  }, 90_000);
  afterAll(async () => { await setup?.end(); await temporary?.cleanup(); });

  // The marker as written in a text; the case below checks that the exported helper writes the same.
  const hint = (name: string) => `/* paperclip:prepare-pin:${name} */`;
  const pin = (name: string, marker: string) => `select ${hint(name)} $1::integer as ${marker}`;
  const long = (marker: string, size = 9_000) => `select /* paperclip:prepare-long */ $1::integer as ${marker} /* ${"x".repeat(size)} */`;
  async function withState(options: Parameters<typeof createPreparedQueryState>[0], body: (tools: {
    run: (text: string, params?: unknown[]) => Promise<unknown[]>;
    /** Runs a text as the first statement of a transaction. */
    first: (text: string, params?: unknown[]) => Promise<unknown[]>;
    held: () => Promise<string[]>;
    state: ReturnType<typeof createPreparedQueryState>;
  }) => Promise<void>) {
    const raw = postgres(temporary.connectionString, { max: 1, prepare: true, onnotice: () => {} });
    const state = createPreparedQueryState(options);
    installPreparedQueries(raw, state);
    const run = async (text: string, params: unknown[] = [1]) => raw.unsafe(text, params as never[]) as unknown as unknown[];
    const first = async (text: string, params: unknown[] = [1]) =>
      raw.begin(tx => tx.unsafe(text, params as never[])) as unknown as unknown[];
    // The markers a text ends its select list with, as the server holds them.
    const held = async () => (await raw.unsafe("select statement from pg_prepared_statements", [], { prepare: false }))
      .map(row => /as (\w+)/.exec(String(row.statement))?.[1]).filter((marker): marker is string => Boolean(marker)).sort();
    try { await body({ run, first, held, state }); } finally { await raw.end(); }
  }

  it("holds a pinned text that arrives after the first-come texts fill, without taking one of their slots", async () => {
    await withState({ limit: 2, pinLimit: 2 }, async ({ run, held, state }) => {
      for (const marker of ["first_a", "first_b", "first_c"]) await run(`select $1::integer as ${marker}`);
      await run(pin("hot", "pinned_late"));
      await run(pin("hot", "pinned_late"));
      expect(await held()).toEqual(["first_a", "first_b", "pinned_late"]);
      expect(preparedQueryStats(state)).toMatchObject({ texts: 2, pinned: 1, unprepared: 1 });
    });
  });

  it("keeps every first-come slot when pinned and long texts arrive first", async () => {
    await withState({ limit: 2, pinLimit: 2 }, async ({ run, held, state }) => {
      await run(pin("one", "pinned_a"));
      await run(pin("two", "pinned_b"));
      await run(long("long_first"));
      for (const marker of ["first_a", "first_b", "first_c"]) await run(`select $1::integer as ${marker}`);
      expect(await held()).toEqual(["first_a", "first_b", "long_first", "pinned_a", "pinned_b"]);
      expect(preparedQueryStats(state)).toMatchObject({ texts: 2, pinned: 2, unprepared: 1 });
    });
  });

  it("holds a select distinct marked by the exported helper after the first-come texts fill, and refuses an invalid name", async () => {
    for (const name of ["", "Upper", "with space", "close*/", "x".repeat(65)]) expect(() => preparedPinHint(name)).toThrow();
    const read = `select distinct ${preparedPinHint("helper.read-1")} value as pinned_helper from prepared_pin_fixture where id = $1`;
    await withState({ limit: 1 }, async ({ run, held, state }) => {
      for (const marker of ["first_a", "first_b"]) await run(`select $1::integer as ${marker}`);
      expect(await run(read, ["a"])).toEqual([{ pinned_helper: 5 }]);
      expect(await run(read, ["a"])).toEqual([{ pinned_helper: 5 }]);
      expect(await held()).toEqual(["first_a", "pinned_helper"]);
      expect(preparedQueryStats(state)).toMatchObject({ texts: 1, pinned: 1, unprepared: 1 });
    });
  });

  it("lets one pin name hold only a few texts, so a call site whose list varies leaves the pins to the others", async () => {
    // No first-come slots: a text is held only in a pin slot.
    await withState({ limit: 0 }, async ({ run, held, state }) => {
      // One marked call site whose IN list takes 65 lengths, one more than the pin limit.
      for (let length = 1; length <= 65; length += 1) {
        const list = Array.from({ length }, (_, index) => `$${index + 1}::integer`).join(", ");
        await run(`select ${hint("varying")} 1 as varying_${length} where 1 in (${list})`, Array.from({ length }, () => 1));
      }
      await run(pin("unrelated", "pinned_unrelated"));
      expect(await held()).toEqual(["pinned_unrelated", ...Array.from({ length: 8 }, (_, index) => `varying_${index + 1}`)]);
      expect(preparedQueryStats(state)).toMatchObject({ texts: 0, pinned: 9, unprepared: 57 });
    });
  });

  it("sends a pinned text past the pin limit to the first-come slots, and refuses it once those are full", async () => {
    await withState({ limit: 1, pinLimit: 1 }, async ({ run, held, state }) => {
      for (const [name, marker] of [["one", "pinned_a"], ["two", "pinned_b"], ["three", "pinned_c"]]) await run(pin(name!, marker!));
      expect(await held()).toEqual(["pinned_a", "pinned_b"]);
      expect(preparedQueryStats(state)).toMatchObject({ texts: 1, pinned: 1, unprepared: 1 });
    });
  });

  it("holds the one hinted long select whatever the other budgets hold, and only one, within the long limit", async () => {
    await withState({ limit: 1, pinLimit: 1 }, async ({ run, held, state }) => {
      // Over the long limit: refused, and the long slot stays free.
      await run(long("long_over", MARKED_PREPARED_QUERY_TEXT_MAX_LENGTH));
      await run("select $1::integer as first_a");
      await run(pin("one", "pinned_a"));
      await run(long("long_late"));
      await run(long("long_late"));
      await run(long("long_second"));
      expect(await held()).toEqual(["first_a", "long_late", "pinned_a"]);
      expect(preparedQueryStats(state)).toMatchObject({ texts: 1, pinned: 1, unprepared: 2 });
    });
  });

  it("distinguishes a lost statement from a taken name when demoting the same mark", async () => {
    const warn = vi.spyOn(console, "warn");
    try {
      await withState({}, async ({ run, first, held, state }) => {
        const read = pin("lost", "saved");
        await first(read);
        expect(await held()).toEqual(["saved"]);
        await run("deallocate all", []);
        expect(await first(read)).toEqual([{ saved: 1 }]);
        expect(await first(read)).toEqual([{ saved: 1 }]);
        expect(await held()).toEqual([]);
        // A second text with the same mark meets a real duplicate PREPARE, even on retry.
        await run("prepare taken as select 1", []);
        await run("create function pg_temp.take_name() returns int language plpgsql as $$ begin prepare taken as select 2; return 2; end $$", []);
        await expect(run(`select ${hint("lost")} pg_temp.take_name() + $1::integer`)).rejects.toMatchObject({ code: "42P05" });
        expect(preparedQueryStats(state)).toMatchObject({ demoted: 2, restartedTransactions: 1, retried: 1 });
        expect(warn.mock.calls.map(([line]) => line)).toEqual([
          expect.stringMatching(/mark "lost".*statement is gone.*26000/),
          expect.stringMatching(/mark "lost".*name is taken.*42P05/),
        ]);
      });
    } finally { warn.mockRestore(); }
  });

  it("reports length and exhausted slots separately, once each for the same mark", async () => {
    const warn = vi.spyOn(console, "warn");
    try {
      const oversized = `${pin("mixed", "oversized")} /* ${"x".repeat(MARKED_PREPARED_QUERY_TEXT_MAX_LENGTH)} */`;
      await withState({ limit: 0 }, async ({ run, held }) => {
        for (let n = 0; n < 2; n++) await run(oversized);
        for (let n = 1; n <= 10; n++) await run(pin("mixed", `item_${n}`));
        expect(await held()).toHaveLength(8);
      });
      // A new client has fresh slots, but should not repeat an earlier warning.
      await withState({ pinLimit: 0 }, async ({ run, held }) => {
        await run(oversized);
        await run(pin("mixed", "ordinary"));
        expect(await held()).toEqual(["ordinary"]);
      });
      expect(warn.mock.calls.map(([line]) => line)).toEqual([
        expect.stringMatching(/mark "mixed".*characters \(limit 40960\)/),
        expect.stringMatching(/mark "mixed".*no slot left for this name.*8 of 8/),
        expect.stringMatching(/mark "mixed".*no pin slots left/),
      ]);
    } finally { warn.mockRestore(); }
  });

  it("does not give a demoted pin's slot to another pin", async () => {
    const read = `select ${hint("demoted")} value as pinned_read from prepared_pin_fixture where id = $1`;
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    await withState({ limit: 0, pinLimit: 1 }, async ({ run, first, held, state }) => {
      expect(await first(read, ["a"])).toEqual([{ pinned_read: 5 }]);
      expect(await held()).toEqual(["pinned_read"]);
      // A column type change makes the prepared statement fail in a transaction (outside one, the driver re-prepares
      // it itself): the client demotes the text and restarts the transaction, which reads the row unprepared.
      await setup.unsafe("alter table prepared_pin_fixture alter column value type bigint");
      try {
        expect(await first(read, ["a"])).toEqual([{ pinned_read: "5" }]);
        expect(preparedQueryStats(state)).toMatchObject({ pinned: 0, demoted: 1, restartedTransactions: 1 });
        expect(warn).toHaveBeenCalledOnce();
        expect(String(warn.mock.calls[0]![0])).toMatch(/^Prepared statement mark "demoted" holds no slot of its own: what it returns has changed, so it is planned at every call/);
        // The slot stays taken: another pin, with no first-come room, runs unprepared.
        await run(pin("next", "pinned_next"));
        expect(await held()).not.toContain("pinned_next");
        expect(preparedQueryStats(state)).toMatchObject({ texts: 0, pinned: 0, unprepared: 1 });
      } finally {
        await setup.unsafe("alter table prepared_pin_fixture alter column value type integer");
        warn.mockRestore();
      }
    });
  });

  it("keeps an explicit maximum length a hard cap for the long hint", async () => {
    await withState({ limit: 2, maxLength: 80 }, async ({ run, held }) => {
      await run(long("long_capped"));
      expect(await held()).toEqual([]);
    });
  });

  it("holds a long pinned text, also one that begins with WITH, and says once which mark holds no slot", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      await withState({ limit: 0 }, async ({ run, held, state }) => {
        const filled = (size: number) => `/* ${"x".repeat(size)} */`;
        await run(`${pin("grown", "pinned_long")} ${filled(23_000)}`);
        await run(`with ${hint("starts-with")} one as (select $1::integer as pinned_with) select pinned_with from one ${filled(12_000)}`);
        await run(`with recursive ${hint("starts-recursive")} one(v) as (select $1::integer) select v as pinned_recursive from one`);
        expect(warn).not.toHaveBeenCalled();
        for (let n = 0; n < 3; n++) await run(`${pin("outgrown", "pinned_too_long")} ${filled(MARKED_PREPARED_QUERY_TEXT_MAX_LENGTH)}`);
        expect(await held()).toEqual(["pinned_long", "pinned_recursive", "pinned_with"]);
        expect(preparedQueryStats(state)).toMatchObject({ pinned: 3, unprepared: 3 });
        expect(warn).toHaveBeenCalledOnce();
        expect(String(warn.mock.calls[0]![0])).toMatch(/^Prepared statement mark "outgrown" holds no slot of its own: 41\d{3} characters \(limit 40960\)/);
      });
    } finally { warn.mockRestore(); }
  });

  it("says it when a mark stands where it is not found, once for each name", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      await withState({ limit: 0 }, async ({ run, held }) => {
        const misplaced = [`select 1 as one, ${hint("second-column")} $1::integer as a`, `SELECT ${hint("capitals")} $1::integer as b`,
          `select  ${hint("two-spaces")} $1::integer as c`, `select ${hint("line-break")}\n$1::integer as d`,
          `select 1 as first, /* paperclip:prepare-long */ $1::integer as e /* ${"x".repeat(9_000)} */`];
        for (const text of [...misplaced, ...misplaced]) await run(text);
        await run("select /* paperclip:prepare-long */ $1::integer as short_text");
        expect(await held()).toEqual([]);
        expect(warn.mock.calls.map(([line]) => /mark "([^"]+)" holds no slot of its own: the mark does not begin the statement/.exec(String(line))?.[1]))
          .toEqual(["second-column", "capitals", "two-spaces", "line-break", "long"]);
      });
    } finally { warn.mockRestore(); }
  });
});
