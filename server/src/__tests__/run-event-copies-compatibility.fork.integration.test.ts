import { randomUUID } from "node:crypto";
import { readdir, readFile, readlink, writeFile } from "node:fs/promises";
import { gunzipSync } from "node:zlib";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { heartbeatRunEvents, issues } from "@paperclipai/db";
import { atVerification } from "./helpers/run-event-copy-gate.fork.js";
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

it("never shortens from a copy that predates a column, then uses a fresh copy and restores newer defaults", async () => {
  const box = await startRunEventCopyFixture();
  try {
    const c = await conversation(box);
    const run = await c.turn();
    // Model a previous server without one of today's mapped columns.
    await box.db.execute(sql`alter table heartbeat_run_events drop column color`);
    const proof = await c.copy(run);
    await box.db.execute(sql`alter table heartbeat_run_events add column color text not null default 'blue'`);
    expect((await box.putBack(run)).summary).toMatchObject({ equal: true });
    await box.db.execute(sql`update heartbeat_run_events set color='red' where run_id=${run} and seq=2`);
    const original = await box.rowTexts(run);
    for (const flags of [[], ["--apply"]]) {
      const refused = await c.shorten(run, ...flags, "--archive-check", proof);
      expect(refused.code).toBe(1);
      expect(refused.summary).toMatchObject({ results: [{ runId: run, outcome: "refused", reason: "copy_missing_columns" }] });
      expect(await box.rowTexts(run)).toEqual(original);
      expect((await box.note(run))?.state).toBe(flags.length ? "waiting" : "verified");
    }
    await box.age(run);
    const fresh = await c.copy(run);
    expect((await c.shorten(run, "--apply", "--archive-check", fresh)).summary).toMatchObject({ results: [{ outcome: "shortened" }] });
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
    expect(data).toMatchObject([{ seq: 1, color: "blue", future_column: 7 }, { seq: 2, color: "red", future_column: 7 },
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
  const busy = await c.shorten(run, "--apply", "--archive-check", proof);
  expect(busy.code).toBe(1);
  expect(busy.summary).toMatchObject({ results: [{ runId: run, outcome: "refused", reason: "session_running" }] });
  await f.db.execute(sql`update heartbeat_runs set status='succeeded', finished_at=now() where id=${other}`);
  expect((await c.shorten(run)).summary).toMatchObject({ results: [{ runId: run, reason: "conversation_recent" }] });
  await f.db.execute(sql`update heartbeat_runs set native_session_id=gen_random_uuid() where id=${other}`);
  expect((await c.shorten(run)).summary).toMatchObject({ results: [{ outcome: "preview" }] });
}, 90_000);

it("uses the manifest even for preview and reports all unavailable names without exposing another company", async () => {
  const c = await conversation(), other = await conversation();
  const oldest = await c.turn(7), listed = await c.turn(6), foreign = await other.turn();
  await c.copy(oldest);
  const proof = await c.copy(listed);
  const preview = await c.shorten("--limit", "1", "--archive-check", proof);
  expect(preview.summary).toMatchObject({ results: [{ runId: listed, checked: true }] });
  const unknown = randomUUID();
  const call = await c.shorten(listed, foreign, unknown);
  expect(call.code).toBe(1);
  expect(call.summary).toMatchObject({ results: expect.arrayContaining([
    expect.objectContaining({ runId: listed, outcome: "preview" }),
    { runId: foreign, outcome: "refused", reason: "run_unavailable" },
    { runId: unknown, outcome: "refused", reason: "run_unavailable" },
  ]) });
}, 120_000);

it("reports every manifest entry with a limit, including held, missing and over-limit turns", async () => {
  const c = await conversation();
  const held = await c.turn(9), big = await c.turn(8), missing = await c.turn(7);
  const first = await c.turn(6), second = await c.turn(5);
  const proof = await c.copy(second, missing, held, first, big);
  // Match the canonical database UUID even if the manifest used capitals.
  await writeFile(proof, (await readFile(proof, "utf8")).replace(first, first.toUpperCase()));
  await f.db.execute(sql`update heartbeat_run_event_copies set state='waiting' where run_id=${held}`);
  await f.db.execute(sql`update heartbeat_run_event_copies set content_bytes=31000000 where run_id=${big}`);
  await f.db.execute(sql`delete from heartbeat_run_event_copies where run_id=${missing}`);
  const skipped = [
    { runId: held, outcome: "refused", reason: "no_verified_copy" },
    { runId: big, outcome: "refused", reason: "content_too_large" },
    { runId: missing, outcome: "refused", reason: "no_verified_copy" },
  ];
  const preview = await c.shorten("--limit", "5", "--archive-check", proof);
  expect(preview.code).toBe(1);
  expect(preview.summary).toMatchObject({ results: [...skipped,
    { runId: first, outcome: "preview" }, { runId: second, outcome: "preview" }] });
  const applied = await c.shorten("--limit", "1", "--archive-check", proof, "--apply");
  expect(applied.code).toBe(1);
  expect(applied.summary).toMatchObject({ results: [...skipped, { runId: first, outcome: "shortened" },
    { runId: second, outcome: "refused", reason: "limit_reached" }] });
  expect(await f.rowTexts(first)).toHaveLength(2);
  for (const id of [held, big, missing, second]) expect(await f.rowTexts(id)).toHaveLength(3);
}, 150_000);

it("writes only the sealed upload and read-back to anonymous disk spools", async () => {
  const c = await conversation(), run = await c.turn();
  const gate = await atVerification(f);
  try {
    const cmd = f.start([c.owner.companyId, run], { DATABASE_URL: gate.url });
    await cmd.reached(gate.reached(false));
    const object = f.objects.versions(run)[0]!.bytes;
    // Inspect only this synthetic child while it waits for publication.
    // Linux exposes the unlinked files; both must be ciphertext.
    if (process.platform === "linux") {
      const directory = `/proc/${cmd.pid}/fd`;
      const matches = [];
      for (const entry of await readdir(directory)) {
        const path = directory + "/" + entry;
        const target = await readlink(path).catch(() => "");
        if (!target.includes("/paperclip-run-events-")) continue;
        const bytes = await readFile(path);
        matches.push(bytes.equals(object) ? "download" : bytes.equals(object.subarray(28)) ? "upload" : "unexpected");
      }
      expect(matches.sort()).toEqual(["download", "upload"]);
    }
    await gate.release();
    expect((await cmd.done).code).toBe(0);
  } finally { await gate.close(); }
}, 120_000);

it("seals packed events and refuses a different run's file", async () => {
  const c = await conversation(), a = await c.turn(7), b = await c.turn(6);
  const password = randomUUID();
  await f.db.execute(sql`update heartbeat_run_events set message=${password} where run_id=${a} and seq=1`);
  const proof = await c.copy(a, b);
  const first = f.objects.versions(a)[0]!, other = f.objects.versions(b)[0]!;
  expect(first.bytes.includes(Buffer.from(password))).toBe(false);
  expect(() => gunzipSync(first.bytes)).toThrow();
  expect(first.key).toMatch(/\/sealed\/.*\.sealed$/);
  f.objects.changeVersion(first.id, () => other.bytes);
  const call = await c.shorten(a, "--apply", "--archive-check", proof);
  expect(call.code).toBe(1);
  expect(call.summary).toMatchObject({ results: [{ runId: a, reason: "file_unreadable" }] });
  expect(await f.rowTexts(a)).toHaveLength(3);
}, 120_000);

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
  const blocked = await c.shorten(large, small);
  expect(blocked.code).toBe(1);
  expect(blocked.summary).toMatchObject({ results: [
    { runId: large, outcome: "refused", reason: "content_too_large" }, { runId: small, outcome: "preview" },
  ] });
  expect(f.objects.requests(large)).toBe(count);
  expect((await c.shorten(large, "--max-content-mb", "32")).summary).toMatchObject({ results: [{ runId: large, outcome: "preview" }] });
  expect((await c.shorten(large, "--max-content-mb", "0")).code).toBe(1);
}, 240_000);
