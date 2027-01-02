import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { createDb, toolInvocations } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { notesServer, notesTask, type Answer } from "./helpers/repeatable-writes-fixture.js";

const support = await getEmbeddedPostgresTestSupport();
const HELD = {
  reasonCode: "recovery_effect_outcome_unresolved", status: 409,
  message: "A previous operation has an unconfirmed outcome. Reconcile it before repeating this operation; reads and independent work remain available.",
};

/** A run that goes on after an earlier one, on a connection that a person has marked and on one that nobody has. The gateway, its HTTP client and PostgreSQL are real. */
describe.skipIf(!support.supported)("a connection whose writes may be repeated", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let notes!: Awaited<ReturnType<typeof notesServer>>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-repeatable-writes-");
    db = createDb(temporary.connectionString);
  }, 90_000);
  afterEach(async () => { await notes?.close(); });
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  async function task(stored: unknown, risk: "write" | "destructive" = "write", byPerson = true) {
    notes = await notesServer();
    const fixture = await notesTask(db, notes, stored === undefined ? null : { stored, byPerson: byPerson && stored === true }, risk);
    /** An earlier run's call ends as `answer` says; the run after it goes on. */
    const continued = async (answer: Answer) => {
      const first = await fixture.run();
      notes.answers(answer);
      await expect(first.call("first", { timeoutMs: 400 })).rejects.toMatchObject({ status: expect.any(Number) });
      await first.fails();
      notes.answers("ok");
      return { first, next: await fixture.run(first.id) };
    };
    return { ...fixture, continued };
  }

  const UNCLEAR = [400, 404, 500, "cut", "silence"] as const;
  it.each([...UNCLEAR.map(answer => [true, answer] as const), ...UNCLEAR.map(answer => [undefined, answer] as const), [false, 500] as const, ["true", 500] as const, [1, 500] as const])(
    "with the mark %s, after a save that ended with %s: another note", async (mark, answer) => {
      const { next } = await (await task(mark)).continued(answer);
      if (mark === true) {
        await expect(next.call("second")).resolves.toMatchObject({ status: "completed" });
        await expect(next.call("third")).resolves.toMatchObject({ status: "completed" });
        expect(notes.arrived, "each one once").toEqual(["first", "second", "third"]);
      } else {
        await expect(next.call("second")).rejects.toMatchObject(HELD);
        await expect(next.call("first")).rejects.toMatchObject(HELD);
        expect(notes.arrived).toEqual(["first"]);
      }
    });

  it.each(["the other server gave no clear answer", "our server stopped before it had the answer"])("sends the same note again only when the agent asks for it: %s", async how => {
    const { run, restart } = await task(true);
    const first = await run(), stopped = how.startsWith("our server");
    notes.answers("silence");
    const call = first.call("a note", { timeoutMs: stopped ? 120_000 : 400 }).catch(error => error);
    await expect.poll(() => notes.arrived.length, { timeout: 20_000 }).toBe(1);
    if (!stopped) await call;
    const [row] = await db.select().from(toolInvocations).where(eq(toolInvocations.runId, first.id));
    expect(row!.status).toBe(stopped ? "executing" : "timed_out");
    notes.answers("ok");
    await restart();
    expect(notes.arrived, "the restart sends nothing").toEqual(["a note"]);
    await first.fails();
    const next = await run(first.id);
    await restart();
    expect(notes.arrived, "neither does the start of the run that goes on").toEqual(["a note"]);
    const again = await run(next.id);
    await expect(again.call("a note")).resolves.toMatchObject({ status: "completed" });
    expect(notes.arrived, "the agent asked for it anew").toEqual(["a note", "a note"]);
    await expect(again.call("a note")).resolves.toMatchObject({ status: "replayed" });
    expect(notes.arrived, "the same call in the same run is one call").toEqual(["a note", "a note"]);
  });

  it("doesn't count a mark that no person has set", async () => {
    const { next } = await (await task(true, "write", false)).continued(500);
    for (const text of ["second", "first"]) await expect(next.call(text)).rejects.toMatchObject(HELD);
    expect(notes.arrived).toEqual(["first"]);
  });

  it("holds the same deletion back, and lets another one through", async () => {
    const { next } = await (await task(true, "destructive")).continued("silence");
    await expect(next.call("first")).rejects.toMatchObject(HELD);
    await expect(next.call("second")).resolves.toMatchObject({ status: "completed" });
    await expect(next.call("first")).rejects.toMatchObject(HELD);
    expect(notes.arrived).toEqual(["first", "second"]);
  });

  it.each([null, ""])("holds every deletion back behind one whose arguments aren't known (%j)", async argumentsHash => {
    const { first, next } = await (await task(true, "destructive")).continued(500);
    await db.update(toolInvocations).set({ argumentsHash }).where(eq(toolInvocations.runId, first.id));
    await expect(next.call("second")).rejects.toMatchObject(HELD);
    expect(notes.arrived).toEqual(["first"]);
  });

  it("holds every deletion back on a connection without the mark", async () => {
    const { next } = await (await task(undefined, "destructive")).continued("silence");
    for (const text of ["first", "second"]) await expect(next.call(text)).rejects.toMatchObject(HELD);
    expect(notes.arrived).toEqual(["first"]);
  });
});
