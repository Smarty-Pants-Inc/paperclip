import { sql } from "drizzle-orm";
import postgres from "postgres";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { createDb } from "./client.js";
import { withDatabaseRequestFence, type DatabaseRequestFence } from "./request-fence.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./test-embedded-postgres.js";
import { DATABASE_WORK_CHANNEL, batchDatabaseWorkOnCommit, databaseWorkCommitNotification, enableRegisteredDatabaseWorkNotifications,
  registerDatabaseWorkNotificationTopic, sendCommittedDatabaseWorkHint, sendDatabaseWorkHintsAfterCommit, signalDatabaseWork,
  withDatabaseWorkStatement } from "./work-signals.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("hints that go out after their commit", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>, line: postgres.Sql, heard: { topic: string; hints?: string[] }[], undo: (() => unknown)[];
  let sent: string[][], active: boolean, broken: number, outbox: ReturnType<typeof sendDatabaseWorkHintsAfterCommit>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("work-hints-");
    const first = createDb(temporary.connectionString);
    await first.execute(sql`create table written (id serial primary key, word text)`);
    await first.$client.end();
  }, 90_000);
  afterAll(async () => { await temporary?.cleanup(); });
  beforeEach(async () => {
    heard = []; sent = []; active = true; broken = 0;
    db = createDb(temporary.connectionString);
    line = postgres(temporary.connectionString, { max: 1 });
    await line.listen(DATABASE_WORK_CHANNEL, text => { heard.push(JSON.parse(text)); });
    undo = [registerDatabaseWorkNotificationTopic(db, "task", { accepts: () => true }),
      registerDatabaseWorkNotificationTopic(db, "page", { accepts: () => true, payload: "batch" }),
      enableRegisteredDatabaseWorkNotifications(db, () => "controller")];
    outbox = sendDatabaseWorkHintsAfterCommit(db, {
      active: () => active,
      send: async payloads => {
        if (broken-- > 0) throw new Error("no line");
        sent.push(payloads);
        await line`select pg_notify(${DATABASE_WORK_CHANNEL}, p) from jsonb_array_elements_text(${JSON.stringify(payloads)}::text::jsonb) as n(p)`;
      },
    });
  });
  afterEach(async () => {
    await outbox.stop();
    for (const done of undo.reverse()) done();
    await Promise.all([db.$client.end(), line.end({ timeout: 1 })]);
  });
  const write = (word: string, also?: (tx: any) => Promise<unknown>) => db.transaction(async tx => {
    await signalDatabaseWork(tx, "task", word);
    await tx.execute(sql`insert into written (word) values (${word})`);
    await also?.(tx);
  });
  const hints = () => heard.filter(n => n.topic === "task").flatMap(n => n.hints ?? ["*"]);

  it("sends a hint only once its row can be read, and never inside the commit", async () => {
    let atCommit: string[][] | undefined;
    const readable: Promise<number>[] = [];
    await line.listen(DATABASE_WORK_CHANNEL, () => {
      readable.push(Promise.resolve(db.execute(sql`select word from written where word = 'a'`)).then(rows => rows.length));
    });
    await write("a", async () => { atCommit = [...sent]; });
    expect(atCommit).toEqual([]);
    await vi.waitFor(() => expect(hints()).toEqual(["a"]));
    expect(await Promise.all(readable)).toEqual([1]);
    expect(sent).toHaveLength(1);
  });
  it("says nothing for a transaction that was rolled back", async () => {
    await expect(write("undone", async () => { throw new Error("no"); })).rejects.toThrow("no");
    await expect(write("undone", tx => tx.execute(sql`select 1/0`))).rejects.toThrow();
    await write("kept");
    await vi.waitFor(() => expect(hints()).toEqual(["kept"]));
  });
  it("loses none of many hints at once, bundles them, and says each of the same words once per bundle", async () => {
    const words = Array.from({ length: 300 }, (_, i) => `w${i}`);
    await Promise.all([...words, ...words].map(word => write(word)));
    await vi.waitFor(() => expect(new Set(hints())).toEqual(new Set(words)));
    expect(sent.length).toBeLessThan(150);
    for (const bundle of sent) expect(new Set(bundle).size).toBe(bundle.length);
  });
  it("keeps the order of one writer's hints", async () => {
    for (let i = 0; i < 40; i++) await write(`o${String(i).padStart(2, "0")}`);
    await vi.waitFor(() => expect(hints()).toHaveLength(40));
    expect(hints()).toEqual([...hints()].sort());
  });
  it("leaves data in the commit and takes only the hints out of it", async () => {
    let inside = 0;
    await write("with-data", async tx => { await batchDatabaseWorkOnCommit(tx, "page", ["{\"text\":\"hello\"}"]); inside = sent.length; });
    await vi.waitFor(() => { expect(hints()).toEqual(["with-data"]); expect(heard.find(n => n.topic === "page")?.hints).toEqual(["{\"text\":\"hello\"}"]); });
    expect(inside).toBe(0);
    expect(sent.flat().some(text => text.includes("hello"))).toBe(false);
    expect(heard[0]!.topic).toBe("page");
  });
  it("sends in the commit, as before, while nobody would notice this server's end", async () => {
    active = false;
    await write("plain");
    await vi.waitFor(() => expect(hints()).toEqual(["plain"]));
    expect(sent).toEqual([]);
    expect(databaseWorkCommitNotification(db, "task")).toContain("\"topic\":\"task\"");
  });
  it("keeps hints while the line is down and sends them in order when it's back", async () => {
    broken = 3;
    for (const word of ["one", "two", "three"]) await write(word);
    await vi.waitFor(() => expect(hints()).toEqual(["one", "two", "three"]), { timeout: 5_000 });
  });
  it("says look at everything, not twenty thousand things, after a long time without a line", async () => {
    broken = Infinity;
    for (let i = 0; i < 20_001; i++) sendCommittedDatabaseWorkHint(db, "task", `many${i}`);
    broken = 0;
    await vi.waitFor(() => expect(hints()).toEqual(["*"]), { timeout: 5_000 });
  });
  it("hints although the answer to the commit was lost", async () => {
    // The commit goes through; the connection is gone before its answer arrives.
    const real = db.transaction.bind(db);
    await db.execute(sql`create or replace function end_me() returns trigger language plpgsql as $$ begin
      perform pg_terminate_backend(pg_backend_pid()); return null; end $$`);
    await db.execute(sql`create table if not exists cut (id int)`);
    await db.execute(sql`create constraint trigger cut_end after insert on cut deferrable initially deferred for each row execute function end_me()`);
    await expect(real(async tx => { await signalDatabaseWork(tx, "task", "unsure"); await tx.execute(sql`insert into cut values (1)`); })).rejects.toThrow();
    await vi.waitFor(() => expect(hints()).toEqual(["unsure"]));
    await db.execute(sql`drop table cut`);
  });
  it("hands a single statement no payload and hints once it's through, not when the database refused it", async () => {
    const run = (text: string) => withDatabaseWorkStatement(db, [["task", text]], payloads => {
      expect(payloads).toEqual([]);
      return db.$client.unsafe(text === "bad" ? "select 1/0" : "select 1");
    });
    await run("single");
    await expect(run("bad")).rejects.toThrow();
    expect(databaseWorkCommitNotification(db, "task")).toBeNull();
    sendCommittedDatabaseWorkHint(db, "task", "by-hand");
    await vi.waitFor(() => expect(hints()).toEqual(["single", "by-hand"]));
  });
  it("sends what is queued when it stops, and in the commit from then on", async () => {
    const last = write("last");
    await last;
    await outbox.stop();
    await vi.waitFor(() => expect(hints()).toEqual(["last"]));
    const before = sent.length;
    await write("after");
    await vi.waitFor(() => expect(hints()).toEqual(["last", "after"]));
    expect(sent.length).toBe(before);
  });
  it("still hints when the lease ends between a statement and its hint", async () => {
    const notice = databaseWorkCommitNotification(db, "task");
    active = false;
    expect(notice).toBeNull();
    sendCommittedDatabaseWorkHint(db, "task", "in-between");
    await vi.waitFor(() => expect(hints()).toEqual(["in-between"]));
  });
  it("doesn't carry the caller's request into the send", async () => {
    let ended = false;
    const fence = { assertCurrent: async () => { if (ended) throw new Error("this call has ended"); }, assertOwned: async () => { if (ended) throw new Error("this call has ended"); } } as unknown as DatabaseRequestFence;
    await withDatabaseRequestFence(fence, async () => { sendCommittedDatabaseWorkHint(db, "task", "fenced"); }).catch(() => undefined);
    ended = true;
    await vi.waitFor(() => expect(hints()).toEqual(["fenced"]));
  });
});
