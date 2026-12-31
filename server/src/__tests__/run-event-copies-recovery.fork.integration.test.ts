// Fork-only. Interruption at real PostgreSQL and object-store boundaries.
import { sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, it } from "vitest";
import { plainRows, reset, startRunEventCopyFixture, type RunEventCopyFixture } from "./helpers/run-event-copies.fork.js";
import { atVerification } from "./helpers/run-event-copy-gate.fork.js";

let f: RunEventCopyFixture, args: string[], run: string;
beforeEach(async () => {
  f = await startRunEventCopyFixture();
  const owner = await f.company();
  run = await f.finishedRun(owner, plainRows(3));
  args = [owner.companyId, run];
}, 180_000);
afterEach(async () => { await f.close(); }, 60_000);

it("loses the verification commit reply; the next command finds exactly one verified file", async () => {
  const gate = await atVerification(f);
  try {
    const cmd = f.start(args, { DATABASE_URL: gate.url });
    await cmd.reached(gate.reached(true));
    await cmd.done;
    expect(gate.withheld()).toBe(true);
    expect(await f.note(run)).toMatchObject({ state: "verified" });
  } finally { await gate.close(); }
  expect((await f.copy(...args)).code).toBe(0);
  expect(f.objects.writes(run)).toBe(1);
  expect(f.objects.versions(run)).toHaveLength(1);
  expect((await f.putBack(run)).summary).toMatchObject({ equal: true });
}, 180_000);

it("a kill after upload leaves an unreadable orphan; the next attempt writes beside it", async () => {
  const gate = await atVerification(f);
  try {
    const cmd = f.start(args, { DATABASE_URL: gate.url });
    await cmd.reached(gate.reached(false));
    expect(f.objects.versions(run)).toHaveLength(1);
    expect((await cmd.kill()).signal).toBe("SIGKILL");
    await gate.disconnectBlockedBackend();
  } finally { await gate.close(); }
  expect(await f.note(run)).toMatchObject({ state: "copying", wrappedKey: null });
  const orphan = f.objects.versions(run)[0]!;
  const requests = f.objects.requestsFor(orphan.key);
  await f.age(run);
  const next = await f.copy(...args);
  expect(f.objects.writes(run)).toBe(2);
  expect(f.objects.requestsFor(orphan.key)).toEqual(requests);
  expect(f.objects.versions(run)).toContainEqual(orphan);
  expect(next.summary).toMatchObject({ copied: 1, reused: 0, reported: 0, withCopy: 1 });
  expect((await f.putBack(run)).summary).toMatchObject({ equal: true });
}, 180_000);

it("two commands overlap: committed note before listing, no open transaction, no duplicate try", async () => {
  const list = f.objects.hold({ method: "GET", matches: key => !key, when: "before" });
  const first = f.start(args);
  try {
    await first.reached(list.reached);
    expect(await f.note(run)).toMatchObject({ state: "copying", storeId: expect.any(String) });
    const active = await f.db.execute(sql`select pid from pg_stat_activity where datname=current_database()
      and pid<>pg_backend_pid() and xact_start is not null and backend_type='client backend'`);
    expect(active).toHaveLength(0);
    expect((await f.copy(...args)).summary).toMatchObject({ tries: 0, passedOver: 1, byReason: { recent: 1 } });
  } finally { list.release(); }
  expect((await first.done).code).toBe(0);
  expect(f.objects.writes(run)).toBe(1);
}, 180_000);

it("never sends the PUT when the database start is already over ten minutes old", async () => {
  // A BEFORE trigger records a start eleven minutes ago, without changing the process clock or touching the note later.
  const [layout] = await f.db.execute<{ old: boolean }>(sql`select exists(select from information_schema.columns
    where table_name='heartbeat_run_event_copies' and column_name='claimed_at') as old`);
  const start = layout!.old ? "claimed_at" : "started_at";
  await f.db.execute(sql.raw(`create function old_start() returns trigger language plpgsql as $$
    begin new.${start} := clock_timestamp()-interval '11 minutes'; return new; end $$`));
  await f.db.execute(sql`create trigger old_start before insert or update on heartbeat_run_event_copies
    for each row when (new.state='copying') execute function old_start()`);
  const result = await f.copy(...args);
  expect(f.objects.writes(run)).toBe(0);
  expect(result.summary).toMatchObject({ tries: 1, errors: 1, withCopy: 0 });
  expect(await f.note(run)).toMatchObject({ reason: "upload_expired" });
}, 180_000);

for (const change of ["run", "rows", "note"]) {
  it(`cannot publish after the ${change} changed between reads`, async () => {
    const get = f.objects.hold({ method: "GET", matches: key => key.includes(run), when: "before" });
    const cmd = f.start(args);
    try {
      await cmd.reached(get.reached);
      if (change === "run") await f.db.execute(sql`update heartbeat_runs set error='amended' where id=${run}`);
      if (change === "rows") await f.db.execute(sql`update heartbeat_run_events set message='amended' where run_id=${run}`);
      if (change === "note") await f.db.execute(reset);
    } finally { get.release(); }
    await cmd.done;
    expect((await f.note(run))!.state).not.toBe("verified");
    expect(f.objects.versions(run)).toHaveLength(1);
    expect((await f.putBack(run)).code).not.toBe(0);
  }, 180_000);
}

it("a short file on read-back is reported, not erased or verified", async () => {
  f.objects.damage(key => key.includes(run), bytes => bytes.subarray(0, -1));
  const result = await f.copy(...args);
  expect(f.objects.requestsFor(run)).toEqual(["PUT", "GET"]);
  expect(result.summary).toMatchObject({ reported: 1, withCopy: 0, byReason: { file_unreadable: 1 } });
  expect(f.objects.versions(run)).toHaveLength(1);
}, 180_000);
