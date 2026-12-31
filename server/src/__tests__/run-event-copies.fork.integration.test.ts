// Fork-only. The command and the scratch restore both run as separate processes.
import { sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { plainRows, reset, startRunEventCopyFixture, type RunEventCopyFixture } from "./helpers/run-event-copies.fork.js";

function scenario(name: string, check: (fixture: RunEventCopyFixture) => Promise<void>, versions = true) {
  it(name, async () => {
    const fixture = await startRunEventCopyFixture(versions);
    try { await check(fixture); } finally { await fixture.close(); }
  }, 240_000);
}

for (const versions of [true, false]) {
  scenario(`copies once, calls again and restores all columns (versions: ${versions})`, async f => {
    const owner = await f.company();
    const run = await f.finishedRun(owner, [...plainRows(510),
      { seq: 900, eventType: "log", message: "a\nβ\u2028💡", payload: { nested: [0, null, ""] } }]);
    await f.db.execute(sql`update heartbeat_run_events set created_at='2025-01-01 12:00:00.123456+00' where seq=900`);
    const original = await f.rowTexts(run);
    const first = await f.copy(owner.companyId, run);
    expect(first.code).toBe(0);
    const again = await f.copy(owner.companyId, run);
    expect(again.code).toBe(0);
    expect((await f.putBack(run)).summary).toMatchObject({ equal: true, rowsInFile: original.length });
    expect(await f.rowTexts(run)).toEqual(original);
    if (versions) expect((await f.file(run)).rows.map(({ row }) => row)).toEqual(original);
    expect(f.objects.requestsFor(run).filter(m => m !== "GET")).toEqual(["PUT"]);
    expect(f.objects.writtenKeys(run)[0]).toMatch(new RegExp(`^main/${owner.companyId}/run-event-copies/sealed/${run}/[0-9]+-[0-9a-f-]+\\.jsonl\\.gz\\.sealed$`));
    expect(first.summary).toMatchObject({ tries: 1, withCopy: 1, withoutCopy: 0 });
    expect(again.summary).toMatchObject({ tries: 0, withCopy: 1 });
  }, versions);
}

scenario("a replacement under the same id and seq is lost, even alongside genuine growth", async f => {
  const { companyId, agentId } = await f.company();
  const run = await f.finishedRun({ companyId, agentId }, plainRows(3));
  expect((await f.copy(companyId, run)).code).toBe(0);
  const original = await f.file(run);
  await f.db.execute(sql`update heartbeat_run_events set message='different' where run_id=${run} and seq=2`);
  await f.db.execute(sql`insert into heartbeat_run_events(company_id,agent_id,run_id,seq,event_type)
    values(${companyId},${agentId},${run},4,'more')`);
  await f.db.execute(sql`update heartbeat_runs set next_event_seq=5 where id=${run}`);
  await f.age(run);
  const result = await f.copy(companyId, run);
  expect(await f.note(run)).toMatchObject({ state: "mismatch", reason: "rows_lost" });
  expect(result.summary).toMatchObject({ withCopy: 0, withoutCopy: 1, reported: 1, byReason: { rows_lost: 1 } });
  expect(await f.file(run)).toEqual(original);
  await f.age(run);
  expect((await f.copy()).summary).toMatchObject({ tries: 0, reported: 1 });
  expect((await f.copy(companyId, run)).summary).toMatchObject({ tries: 1, reported: 1 });
});

scenario("real growth keeps the old file and writes beside it, never overwriting", async f => {
  const owner = await f.company();
  const run = await f.finishedRun(owner, plainRows(1));
  expect((await f.copy(owner.companyId, run)).code).toBe(0);
  const original = f.objects.versions(run)[0]!;
  await f.db.execute(sql`insert into heartbeat_run_events(company_id,agent_id,run_id,seq,event_type)
    values(${owner.companyId},${owner.agentId},${run},2,'next')`);
  await f.db.execute(sql`update heartbeat_runs set next_event_seq=3 where id=${run}`);
  await f.age(run);
  expect((await f.copy(owner.companyId, run)).code).toBe(0);
  expect((await f.putBack(run)).summary).toMatchObject({ equal: true, rowsInFile: 2 });
  expect(f.objects.versions(run)).toContainEqual(original);
  expect(new Set(f.objects.writtenKeys(run)).size).toBe(2);
  expect(f.objects.requestsFor(run)).not.toContain("DELETE");
});

for (const mode of ["added", "type", "removed", "truncated", "another form"] as const) {
  scenario(`reads to EOF and checks the projection: ${mode}`, async f => {
    const owner = await f.company();
    const run = await f.finishedRun(owner, plainRows(2));
    const args = [owner.companyId, run];
    expect((await f.copy(...args)).code).toBe(0);
    const original = await f.file(run);
    if (mode === "truncated") f.objects.changeVersion(original.version, bytes => bytes.subarray(0, -4));
    if (mode === "another form") f.objects.changeVersion(original.version, () => Buffer.from("future"));
    if (mode === "added") await f.db.execute(sql`alter table heartbeat_run_events add column extra text default 'new'`);
    if (mode === "type") await f.db.execute(sql`alter table heartbeat_run_events alter column message type varchar(50)`);
    if (mode === "removed") await f.db.execute(sql`alter table heartbeat_run_events drop column color`);
    await f.age(run);
    await f.db.execute(reset);
    await f.copy(...args);
    if (mode === "added") {
      expect(f.objects.versions(run)).toHaveLength(2);
      expect((await f.putBack(run)).summary).toMatchObject({ equal: true });
    } else {
      const reason = mode === "type" || mode === "removed" ? "columns_differ" : "file_unreadable";
      expect(await f.note(run)).toMatchObject({ state: "mismatch", reason });
      expect(f.objects.versions(run)).toHaveLength(1);
    }
    expect(f.objects.requestsFor(run)).not.toContain("DELETE");
  });
}

scenario("checks the keyed file across pages, ignores orphans, and distinguishes failed listing or GET from absence", async f => {
  const owner = await f.company();
  const run = await f.finishedRun(owner, plainRows(2));
  const args = [owner.companyId, run];
  expect((await f.copy(...args)).code).toBe(0);
  const first = await f.file(run);
  const second = first.key.replace(/[^/]+$/, "999-aaa.jsonl.gz.sealed");
  const response = await fetch(`${f.objects.endpoint}/run-event-copies/${second}`,
    { method: "PUT", body: new Uint8Array(f.objects.versions(run)[0]!.bytes) });
  expect(response.ok).toBe(true);
  await f.db.execute(reset);
  f.objects.paginate(1, true);
  await f.age(run);
  const failed = await f.copy(...args);
  expect(f.objects.continuations()).toBe(1);
  expect(failed.summary).toMatchObject({ errors: 1, withCopy: 0 });
  f.objects.paginate(1);
  const refusal = f.objects.refuse({ method: "GET", matches: k => k === first.key });
  await f.age(run);
  expect((await f.copy(...args)).summary).toMatchObject({ errors: 1, withCopy: 0 });
  refusal.lift();
  f.objects.changeVersion(f.objects.versions(run).find(v => v.key === second)!.id, bytes => bytes.subarray(0, -1));
  await f.age(run);
  expect((await f.copy(...args)).summary).toMatchObject({ reported: 0, reused: 1 });
  expect(f.objects.requestsFor(second)).toEqual(["PUT"]);
  await f.db.execute(reset);
  f.objects.changeVersion(first.version, bytes => bytes.subarray(0, -1));
  await f.age(run);
  expect((await f.copy(...args)).summary).toMatchObject({ reported: 1, byReason: { file_unreadable: 1 } });
  expect(f.objects.versions(run)).toHaveLength(2);
  expect(f.objects.writes(run)).toBe(2);
});

scenario("reset preserves the key and reuses the noted file, but a lost note requires a fresh object", async f => {
  const owner = await f.company();
  const run = await f.finishedRun(owner, plainRows(2));
  const args = [owner.companyId, run];
  expect((await f.copy(...args)).code).toBe(0);
  const first = await f.file(run);
  await f.age(run);
  const before = await f.note(run);
  await f.db.execute(reset);
  expect(await f.note(run)).toEqual({ ...before, state: "waiting", reason: null });
  const other = await f.start(args, { PAPERCLIP_STORAGE_S3_PREFIX: "other" }).done;
  expect(f.objects.writes(run)).toBe(1);
  const recheck = await f.copy(...args);
  expect.soft(recheck.summary).toMatchObject({ reused: 1, withCopy: 1 });
  await f.db.execute(sql`delete from heartbeat_run_event_copies where run_id=${run}`);
  await f.db.execute(reset);
  const orphan = await f.copy(...args);
  expect(f.objects.writes(run)).toBe(2);
  const replacement = await f.file(run);
  expect(replacement.key).not.toBe(first.key);
  expect(replacement.content).toBe(first.content);
  expect(orphan.summary).toMatchObject({ copied: 1, reused: 0, withCopy: 1 });
  expect(other.summary).toMatchObject({ tries: 0, passedOver: 1, byReason: { other_store: 1 } });
});

scenario("the same question decides age, counts, store, end instant, kind, next number and order across skipped notes", async f => {
  const owner = await f.company();
  const make = (days: number, logStore?: string) => f.finishedRun(owner, plainRows(1),
    { finishedAt: new Date(Date.now() - days * 86_400_000), logStore });
  const otherLog = await make(14, "future");
  const young = await make(2.5);
  const recent = await make(11), other = await make(10), mismatch = await make(9), kind = await make(8);
  const retry = await make(7), olderRetry = await make(6);
  const first = await make(5), last = await make(4);
  for (const run of [recent, other, mismatch, kind, retry, olderRetry]) expect((await f.copy(owner.companyId, run)).code).toBe(0);
  await f.db.execute(sql`update heartbeat_runs set finished_at=finished_at+interval '1 microsecond' where id in (${recent},${retry})`);
  await f.db.execute(sql`update heartbeat_runs set next_event_seq=33 where id=${olderRetry}`);
  await f.db.execute(sql`update heartbeat_run_event_copies set store_id='away' where run_id=${other}`);
  await f.db.execute(sql`update heartbeat_run_event_copies set state='mismatch', reason='rows_lost' where run_id=${mismatch}`);
  await f.db.execute(sql`update heartbeat_run_event_copies set kind='future' where run_id=${kind}`);
  await f.age(retry, 15);
  await f.age(olderRetry, 20);
  await f.age(mismatch);
  expect((await f.copy("--days", "1")).code).not.toBe(0);
  const call = await f.copy("--tries", "3", "--minutes", "5");
  expect(call.summary).toMatchObject({ tries: 3, copied: 2, reused: 1, withCopy: 3, withoutCopy: 7, reported: 1,
    passedOver: 5, byReason: { recent: 1, other_store: 1, other_log: 1, other_kind: 1, too_young: 1, rows_lost: 1, changed: 1 } });
  expect(f.objects.writtenKeys("").slice(-2)).toEqual([expect.stringContaining(first), expect.stringContaining(last)]);
  expect((await f.note(olderRetry))!.nextEventSeq).toBe(33);
  expect((await f.copy("--days", "2", "--tries", "1")).summary).toMatchObject({ tries: 1, copied: 1 });
  expect(f.objects.writes(young)).toBe(1);
  expect((await f.copy()).summary).toMatchObject({ tries: 1, reused: 1 });
  expect(await f.note(otherLog)).toBeUndefined();
});

scenario("walks past a full page of equal timestamps without taking a new oldest run or revisiting one", async f => {
  const owner = await f.company();
  await f.db.execute(sql`insert into heartbeat_runs(company_id, agent_id, status, finished_at)
    select ${owner.companyId},${owner.agentId},'succeeded',now()-interval '4 days' from generate_series(1,102)`);
  const order = await f.db.execute<{ id: string }>(sql`select id from heartbeat_runs order by finished_at,id`);
  const hold = f.objects.hold({ method: "PUT", matches: () => true, when: "after" });
  const cmd = f.start(["--tries", "101"]);
  let oldest: string;
  try {
    await cmd.reached(hold.reached);
    oldest = await f.finishedRun(owner, [], { finishedAt: new Date(Date.now() - 10 * 86_400_000) });
  } finally { hold.release(); }
  expect((await cmd.done).summary).toMatchObject({ tries: 101, withCopy: 101, withoutCopy: 2 });
  expect(f.objects.writtenKeys("").map(name => name.split("/").at(-2))).toEqual(order.slice(0, 101).map(row => row.id));
  expect((await f.copy("--tries", "1")).summary).toMatchObject({ tries: 1, withCopy: 102 });
  expect(f.objects.writes(oldest)).toBe(1);
});

scenario("a file download finishes before the first row snapshot, and even a matching file cannot hide a lost row", async f => {
  const owner = await f.company();
  const run = await f.finishedRun(owner, plainRows(2));
  const args = [owner.companyId, run];
  expect((await f.copy(...args)).code).toBe(0);
  const original = await f.file(run);
  await f.age(run);
  await f.db.execute(reset);
  const hold = f.objects.hold({ method: "GET", matches: key => key === original.key, when: "before" });
  const cmd = f.start(args);
  try {
    await cmd.reached(hold.reached);
    await f.db.execute(sql`update heartbeat_run_events set message='replacement' where run_id=${run} and seq=1`);
  } finally { hold.release(); }
  expect((await cmd.done).summary).toMatchObject({ reported: 1, byReason: { rows_lost: 1 } });
  expect(await f.file(run)).toEqual(original);
  await f.age(run);
  await f.db.execute(reset);
  expect((await f.copy()).summary).toMatchObject({ tries: 1, reported: 1 });
  expect(f.objects.writes(run)).toBe(1);
});
