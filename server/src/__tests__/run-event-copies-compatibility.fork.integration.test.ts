import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { heartbeatRunEvents, issues } from "@paperclipai/db";
import { reset, startRunEventCopyFixture, type RunEventCopyFixture } from "./helpers/run-event-copies.fork.js";

let f: RunEventCopyFixture;
beforeAll(async () => { f = await startRunEventCopyFixture(); }, 180_000);
afterAll(async () => { await f?.close(); }, 60_000);

async function conversation(box = f) {
  const owner = await box.company();
  const { companyId } = owner;
  const issueId = randomUUID(), nativeSessionId = randomUUID();
  await box.db.insert(issues).values({ id: issueId, companyId, title: "Completed work", status: "done" });
  const turn = (days = 5) => {
    const finishedAt = new Date(Date.now() - days * 86400_000);
    return box.finishedRun(owner, [
      { seq: 1, eventType: "turn.submitted", message: "opening" },
      { seq: 2, eventType: "item.delta", sourceInstanceId: "runner", sourceEventId: "draft", sourceSeq: 12,
        payload: { prpEvent: { payload: { kind: "reasoning", text: "first draft" } } } },
      { seq: 3, eventType: "tool.execution.completed", payload: { prpEvent: { payload: { output: "x".repeat(450) } } } },
    ], { issueId, nativeSessionId, createdAt: finishedAt, startedAt: finishedAt, finishedAt });
  };
  const shorten = (...args: string[]) => box.command("run-event-copy.ts", ["shorten", companyId, "--days", "3", ...args]).done;
  const restore = (run: string) => box.command("run-event-copy.ts", ["put-back", companyId, run]).done;
  async function copy(...ids: string[]) {
    for (const id of ids) expect((await box.copy(companyId, id)).summary).toMatchObject({ copied: 1 });
    return box.archiveCheck(companyId, ...ids);
  }
  return { owner, nativeSessionId, turn, shorten, restore, copy };
}

it("reads a file predating a mapped column and restores new columns with defaults, without resetting retained values", async () => {
  const box = await startRunEventCopyFixture();
  try {
    const c = await conversation(box);
    const run = await c.turn();
    // Model a previous server without one of today's mapped columns.
    await box.db.execute(sql`alter table heartbeat_run_events drop column color`);
    const proof = await c.copy(run);
    await box.db.execute(sql`alter table heartbeat_run_events add column color text not null default 'blue'`);
    expect((await box.putBack(run)).summary).toMatchObject({ equal: true });
    expect((await c.shorten(run, "--apply", "--archive-check", proof)).summary).toMatchObject({ results: [{ outcome: "shortened" }] });
    await box.db.execute(sql`alter table heartbeat_run_events add column future_column integer not null default 7`);
    await box.db.execute(sql`update heartbeat_run_events set future_column=9 where run_id=${run} and seq=3`);
    const server = await box.startServer();
    const page = await fetch(`${server.origin}/api/heartbeat-runs/${run}/events`);
    expect(page.status).toBe(200);
    expect(await page.text()).toContain("first draft");
    await box.db.execute(reset);
    await box.age(run);
    expect((await box.copy()).summary).toMatchObject({ reused: 1, errors: 0 });
    expect((await c.restore(run)).summary).toMatchObject({ restored: 3 });
    const data = await box.db.execute(sql`select seq::int, color, future_column, payload from heartbeat_run_events
      where run_id=${run} order by seq`);
    expect(data).toMatchObject([{ seq: 1, color: "blue", future_column: 7 }, { seq: 2, color: "blue", future_column: 7 },
      { seq: 3, color: "blue", future_column: 9, payload: { prpEvent: { payload: { output: "x".repeat(450) } } } }]);
  } finally { await box.close(); }
}, 240_000);

it("protects a session active or recently used on a different task", async () => {
  const c = await conversation(), run = await c.turn();
  const proof = await c.copy(run);
  const issueId = randomUUID();
  await f.db.insert(issues).values({ id: issueId, companyId: c.owner.companyId, title: "Other work", status: "in_progress" });
  const other = await f.finishedRun(c.owner, [], {
    issueId, nativeSessionId: c.nativeSessionId, status: "running", finishedAt: null,
  });
  expect((await c.shorten(run, "--apply", "--archive-check", proof)).summary).toEqual({ apply: true, results: [] });
  await f.db.execute(sql`update heartbeat_runs set status='succeeded', finished_at=now() where id=${other}`);
  expect((await c.shorten(run)).summary).toMatchObject({ results: [] });
  await f.db.execute(sql`update heartbeat_runs set native_session_id=gen_random_uuid() where id=${other}`);
  expect((await c.shorten(run)).summary).toMatchObject({ results: [{ outcome: "preview" }] });
}, 90_000);

it("reports an individual refusal, preserves the earlier success and continues past the bad file", async () => {
  const c = await conversation();
  const ids = [await c.turn(7), await c.turn(6), await c.turn(5)];
  const proof = await c.copy(...ids);
  const fail = f.objects.refuse({ method: "GET", matches: key => key.includes(ids[1]!) });
  try {
    const result = await c.shorten(...ids, "--apply", "--archive-check", proof);
    expect(result.code).toBe(1);
    expect(result.summary).toMatchObject({ results: [
      { runId: ids[0], outcome: "shortened" }, { runId: ids[1], outcome: "refused", reason: "download_failed" },
      { runId: ids[2], outcome: "shortened" },
    ] });
    expect(await Promise.all(ids.map(async id => (await f.rowTexts(id)).length))).toEqual([2, 3, 2]);
  } finally { fail.lift(); }
}, 120_000);

it.each([false, true])("restores only identical retransmissions, changed=%s", async changed => {
  const c = await conversation(), run = await c.turn();
  const original = await f.rowTexts(run);
  const proof = await c.copy(run);
  expect((await c.shorten(run, "--apply", "--archive-check", proof)).code).toBe(0);
  await f.db.insert(heartbeatRunEvents).values({ ...c.owner, runId: run, seq: 4, sourceInstanceId: "runner",
    sourceEventId: "draft", sourceSeq: 12, eventType: "item.delta",
    payload: { prpEvent: { payload: { kind: "reasoning", text: changed ? "changed" : "first draft" } } } });
  await f.db.execute(sql`update heartbeat_runs set next_event_seq=5 where id=${run}`);
  const before = await f.rowTexts(run);
  const restored = await c.restore(run);
  if (changed) {
    expect(restored.code).toBe(1);
    expect(restored.summary).toMatchObject({ reason: "replay_conflict" });
    expect(await f.rowTexts(run)).toEqual(before);
    expect(await f.db.execute(sql`select 1 from heartbeat_run_event_shortenings where run_id=${run}`)).toHaveLength(1);
  } else {
    expect(restored.summary).toEqual({ restored: 3 });
    expect(await f.rowTexts(run)).toEqual(original);
  }
}, 90_000);

it("applies the default and override to uncompressed content before taking the batch limit", async () => {
  const c = await conversation(), large = await c.turn(6), small = await c.turn(5);
  await f.db.execute(sql`update heartbeat_run_events set message=repeat('z',31000000) where run_id=${large} and seq=1`);
  for (const id of [large, small]) expect((await f.copy(c.owner.companyId, id)).summary).toMatchObject({ copied: 1 });
  const count = f.objects.requests(large);
  expect((await c.shorten("--limit", "1")).summary).toMatchObject({ results: [{ runId: small }] });
  expect(f.objects.requests(large)).toBe(count);
  expect((await c.shorten(large, "--max-content-mb", "32")).summary).toMatchObject({ results: [{ runId: large, outcome: "preview" }] });
  expect((await c.shorten(large, "--max-content-mb", "0")).code).toBe(1);
}, 240_000);
