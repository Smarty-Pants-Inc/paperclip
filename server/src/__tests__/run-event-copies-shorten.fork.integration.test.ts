import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { issues, issueRecoveryActions } from "@paperclipai/db";
import { atVerification } from "./helpers/run-event-copy-gate.fork.js";
import { reset, startRunEventCopyFixture, type EventRow, type RunEventCopyFixture } from "./helpers/run-event-copies.fork.js";

let f: RunEventCopyFixture;
beforeAll(async () => { f = await startRunEventCopyFixture(); }, 180_000);
afterAll(async () => { await f?.close(); }, 60_000);

const long = "🌦".repeat(301) + " last character";
function seedRows(): EventRow[] {
  const rows: EventRow[] = [];
  const add = (eventType: string, payload: object) => rows.push({ eventType, seq: rows.length + 1,
    payload: { prpEvent: { eventType, schema: "paperclip.prp.event.v1", payload } } });
  const tool = (step: string, executionId: string, output?: string) =>
    add("tool.execution." + step, { schema: "paperclip.tool.execution.v1", name: "lookup", executionId, output });
  add("turn.submitted", { text: long });
  add("session.started", { context: { baseInstructions: long, instructions: long } });
  tool("started", "both");
  tool("progressed", "both");
  tool("completed", "both", long);
  tool("progressed", "no start");
  tool("completed", "no start");
  tool("started", "no end");
  tool("progressed", "no end");
  tool("started", "zero", long + "\0");
  add("item.delta", { kind: "reasoning", text: "draft" });
  add("item.delta", { kind: "reasoning", text: "draft\0" });
  add("item.completed", { kind: "reasoning", text: long });
  add("item.completed", { kind: "tool_use", item: { input: { query: long, list: [long, 5, null] } } });
  add("item.completed", { kind: "commandExecution", item: { result: long } });
  add("item.completed", { kind: "agentMessage", text: long });
  rows.push({ eventType: "run.performance.span", seq: 17, payload: { outcome: "ok" } },
    { eventType: "run.performance.span", seq: 18, payload: { outcome: "error" } });
  return rows;
}

async function prepare() {
  const owner = await f.company();
  const { companyId } = owner, issueId = randomUUID();
  await f.db.insert(issues).values({ companyId, id: issueId, title: "Past work", status: "done" });
  const finishedAt = new Date(Date.now() - 20 * 86400_000);
  const run = await f.finishedRun(owner, seedRows(), { issueId, createdAt: finishedAt, finishedAt, startedAt: finishedAt });
  const recent = new Date(Date.now() - 16 * 86400_000);
  const latest = await f.finishedRun(owner, seedRows(), { issueId, createdAt: recent, finishedAt: recent, startedAt: recent });
  await f.finishedRun(owner, seedRows(), { issueId });
  expect((await f.copy(companyId, run)).summary).toMatchObject({ copied: 1 });
  const proof = await f.archiveCheck(companyId, run);
  const args = ["shorten", companyId, run];
  const apply = () => f.command("run-event-copy.ts", [...args, "--apply", "--archive-check", proof]);
  const mark = () => f.db.execute(sql`select * from heartbeat_run_event_shortenings where run_id=${run}`);
  return { companyId, issueId, run, latest, args, proof, apply, mark, before: await f.rowTexts(run) };
}

it("requires a bound and independent confirmation, previews without writing, and preserves every protected field", async () => {
  const { companyId, issueId, run, latest, args, proof, apply, before, mark } = await prepare();
  const cmd = async (...argv: string[]) => (await f.command("run-event-copy.ts", argv).done).summary;
  expect((await f.copy(companyId, latest)).summary).toMatchObject({ copied: 1 });
  expect(await cmd("shorten", companyId, latest)).toMatchObject({ results: [{ runId: latest, reason: "conversation_recent" }] }); // still one of the last two
  expect(await cmd("shorten", companyId)).toMatchObject({ reason: "usage" });
  expect(await cmd(...args, "--apply")).toMatchObject({ reason: "archive_check_required" });
  expect(await cmd("shorten", companyId, "--limit", "1")).toMatchObject({
    apply: false, results: [{ runId: run, outcome: "preview", removed: 3, clipped: 4, checked: false }],
  });
  expect(await f.rowTexts(run)).toEqual(before);
  expect(await mark()).toHaveLength(0);
  const [hold] = await f.db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
    cause: "retry", fingerprint: randomUUID(), nextAction: "retry" }).returning();
  expect((await apply().done).summary).toMatchObject({ results: [{ runId: run, reason: "recovery_open" }] });
  await f.db.update(issueRecoveryActions).set({ status: "resolved", resolvedAt: new Date() }).where(eq(issueRecoveryActions.id, hold!.id));
  expect(await cmd("shorten", companyId, "--limit", "1", "--archive-check", proof, "--apply")).toMatchObject({
    apply: true, results: [{ runId: run, outcome: "shortened", removed: 3, clipped: 4 }],
  });
  expect(await mark()).toHaveLength(1);
  const after = await f.rowTexts(run);
  const columns = (await f.file(run)).head.columns as { name: string }[];
  const seq = columns.findIndex(c => c.name === "seq"), payload = columns.findIndex(c => c.name === "payload");
  const expected = before.filter(row => ![4, 11, 17].includes(Number(row[seq]))).map(row => {
    if ([2, 5, 14, 15].includes(Number(row[seq]))) {
      const clone = [...row];
      clone[payload] = row[payload]!.replaceAll(long, "🌦".repeat(300));
      if (Number(row[seq]) === 2) clone[payload] = clone[payload]!.replace('"instructions": "' + "🌦".repeat(300), '"instructions": "' + long);
      return clone;
    }
    return row;
  });
  expect(after).toEqual(expected);
  await f.db.execute(reset);
  await f.age(run);
  expect((await f.copy(companyId, run)).summary).toMatchObject({ reused: 1, errors: 0, reported: 0 });
  expect(await cmd("put-back", companyId, run)).toMatchObject({ restored: before.length });
  expect(await f.rowTexts(run)).toEqual(before);
}, 180_000);

it("takes younger runs only when told how many days to keep, and never fewer than three", async () => {
  const owner = await f.company(), { companyId } = owner, issueId = randomUUID();
  await f.db.insert(issues).values({ companyId, id: issueId, title: "Past work", status: "done" });
  const ended = (days: number) => { const at = new Date(Date.now() - days * 86400_000); return { issueId, createdAt: at, startedAt: at, finishedAt: at }; };
  const run = await f.finishedRun(owner, seedRows(), ended(5));
  expect((await f.copy(companyId, run)).summary).toMatchObject({ copied: 1 });
  const cmd = async (...argv: string[]) => (await f.command("run-event-copy.ts", ["shorten", companyId, "--limit", "9", ...argv]).done).summary;
  const taken = { results: [{ runId: run, outcome: "preview" }] };
  expect(await cmd()).toMatchObject({ results: [] });
  expect(await cmd("--days", "6")).toMatchObject({ results: [] });
  expect(await cmd("--days", "4")).toMatchObject(taken);
  for (const days of ["2", "0", "3.5", "-4", "soon"]) expect(await cmd(`--days=${days}`)).toMatchObject({ reason: "usage" });
  // The conversation has to be quiet for as long: its last two turns wait for a later one, too.
  await f.finishedRun(owner, seedRows(), ended(3.5));
  expect(await cmd("--days", "4")).toMatchObject({ results: [] });
  expect(await cmd("--days", "3")).toMatchObject(taken);
}, 120_000);

it("never overwrites a changed retained row, and restores underneath later receipts", async () => {
  const { companyId, run, apply, before } = await prepare();
  expect((await apply().done).summary).toMatchObject({ results: [{ outcome: "shortened" }] });
  const restore = () => f.command("run-event-copy.ts", ["put-back", companyId, run]).done;
  await f.db.execute(sql`update heartbeat_run_events set message='later edit' where run_id=${run} and seq=1`);
  expect((await restore()).summary).toMatchObject({ reason: "remaining_rows_changed" });
  await f.db.execute(sql`update heartbeat_run_events set message=null where run_id=${run} and seq=1`);
  await f.db.execute(sql`with appended as (update heartbeat_runs set next_event_seq=next_event_seq+1 where id=${run} returning *)
    insert into heartbeat_run_events(company_id,agent_id,run_id,seq,event_type,message)
    select company_id,agent_id,id,next_event_seq-1,'lifecycle','New receipt' from appended`);
  const tail = (await f.rowTexts(run)).at(-1);
  expect((await f.copy(companyId, run)).summary).toMatchObject({ tries: 0 });
  expect((await restore()).summary).toEqual({ restored: before.length });
  expect(await f.rowTexts(run)).toEqual([...before, tail]);
}, 120_000);

it("rejects a changed row even with the same sequence counter, and a bad file", async () => {
  const { run, apply, mark } = await prepare();
  const file = f.objects.versions(run)[0]!;
  f.objects.changeVersion(file.id, b => b.subarray(0, -2));
  expect((await apply().done).code).toBe(1);
  f.objects.changeVersion(file.id, () => file.bytes);
  await f.db.execute(sql`update heartbeat_run_events set message='changed' where run_id=${run} and seq=1`);
  const altered = await f.rowTexts(run);
  expect((await apply().done).summary).toMatchObject({ reason: "rows_changed" });
  expect(await f.rowTexts(run)).toEqual(altered);
  expect(await mark()).toHaveLength(0);
}, 90_000);

it("refuses if recovery opened while the file was in transit", async () => {
  const { companyId, issueId, run, before, apply, mark } = await prepare();
  const hold = f.objects.hold({ method: "GET", matches: key => key.includes(run), when: "before" });
  const pending = apply();
  try {
    await pending.reached(hold.reached);
    await f.db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "retry", fingerprint: randomUUID(), nextAction: "retry" });
  } finally { hold.release(); }
  expect((await pending.done).summary).toMatchObject({ reason: "eligibility_changed" });
  expect(await mark()).toHaveLength(0);
  expect(await f.rowTexts(run)).toEqual(before);
}, 90_000);

it("recovers a lost shortening commit reply without shortening twice", async () => {
  const { args, run, proof, apply, mark, before, companyId } = await prepare();
  const gate = await atVerification(f, true);
  try {
    const cmd = f.command("run-event-copy.ts", [...args, "--apply", "--archive-check", proof], { DATABASE_URL: gate.url });
    await cmd.reached(gate.reached(true));
    await cmd.done;
    expect(gate.withheld()).toBe(true);
  } finally { await gate.close(); }
  expect(await mark()).toHaveLength(1);
  expect((await apply().done).summary).toMatchObject({ results: [{ runId: run, reason: "already_shortened" }] });
  expect((await f.command("run-event-copy.ts", ["put-back", companyId, run]).done).code).toBe(0);
  expect(await f.rowTexts(run)).toEqual(before);
}, 120_000);

it("survives a kill during download, deletion, clipping or mark publication without a partial commit", async () => {
  const { run, apply, before, mark } = await prepare();
  const hold = f.objects.hold({ method: "GET", matches: key => key.includes(run), when: "before" });
  const reading = apply();
  try { await reading.reached(hold.reached); expect((await reading.kill()).signal).toBe("SIGKILL"); }
  finally { hold.release(); }
  const lock = await f.db.$client.reserve();
  await f.db.execute(sql`create function stop_shortening() returns trigger language plpgsql as $$
    begin perform pg_advisory_xact_lock(879122); return null; end $$`);
  try {
    for (const [step, table] of [["delete", "heartbeat_run_events"], ["update", "heartbeat_run_events"],
      ["insert", "heartbeat_run_event_shortenings"]] as const) {
      await lock`select pg_advisory_lock(879122)`;
      await f.db.execute(sql.raw(`create trigger pause after ${step} on ${table} for each statement execute function stop_shortening()`));
      const cmd = apply();
      try {
        await cmd.reached(expect.poll(async () => (await f.db.execute(sql`select 1 from pg_locks
          where locktype='advisory' and objid=879122 and not granted`)).length, { timeout: 30_000 }).toBe(1));
        expect((await cmd.kill()).signal).toBe("SIGKILL");
      } finally {
        await lock`select pg_advisory_unlock(879122)`;
        await f.db.execute(sql.raw(`drop trigger pause on ${table}`));
      }
      expect(await mark()).toHaveLength(0);
      expect(await f.rowTexts(run)).toEqual(before);
    }
  } finally { lock.release(); }
  expect((await apply().done).summary).toMatchObject({ results: [{ outcome: "shortened" }] });
  expect(await mark()).toHaveLength(1);
}, 180_000);
