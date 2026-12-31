import { mkdir, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { heartbeatRuns, issueConnectionContentDeletions as jobs, toolApplications, toolConnections,
  toolConnectionContentDeletions, toolInvocations } from "@paperclipai/db";
import { plainRows, startRunEventCopyFixture, type RunEventCopyFixture } from "./helpers/run-event-copies.fork.js";

let f: RunEventCopyFixture;
const enabled = { PAPERCLIP_CONNECTION_CONTENT_DELETION: "on" };
beforeAll(async () => { f = await startRunEventCopyFixture(); }, 180_000);
afterAll(async () => { await f?.close(); }, 90_000);

it("refuses copy before touching either store or notes with content deletion enabled", async () => {
  const owner = await f.company();
  const run = await f.finishedRun(owner, plainRows(2));
  const before = f.objects.requestsFor("");
  expect((await f.start([owner.companyId, run], enabled).done).summary).toEqual({
    outcome: "error", reason: "content_deletion_enabled",
  });
  expect(await f.note(run)).toBeUndefined();
  expect(f.objects.requestsFor("")).toEqual(before);
}, 30_000);

async function seed(log = false) {
  const owner = await f.company();
  const { companyId } = owner;
  const [app] = await f.db.insert(toolApplications).values({ companyId, name: "Documents", type: "mcp_http" }).returning();
  const [conn] = await f.db.insert(toolConnections).values({ companyId, applicationId: app!.id, name: "Docs",
    uid: randomUUID(), transport: "mcp_remote", status: "active" }).returning();
  const connectionId = conn!.id;
  const run = await f.finishedRun(owner, plainRows(3));
  const logRef = `${companyId}/${owner.agentId}/${run}.ndjson`;
  const path = join(f.logBase, logRef);
  if (log) {
    await mkdir(dirname(path), { recursive: true });
    await writeFile(path, "record");
    await f.db.update(heartbeatRuns).set({ logStore: "local_file", logRef }).where(eq(heartbeatRuns.id, run));
  }
  const [call] = await f.db.insert(toolInvocations).values({ companyId, connectionId, runId: run,
    toolName: "read_doc", status: "succeeded", resultSummary: { summary: "paragraph", sizeBytes: 9, sha256: "read", redactedFields: [] },
    createdAt: new Date(Date.now() - 3600_000) }).returning();
  const issue = async () => {
    const [job] = await f.db.insert(jobs).values({ companyId, issueId: randomUUID(), requestedByActorType: "system",
      requestedAt: new Date(), updatedAt: new Date(), scope: { runIds: [run], invocationIds: [call!.id] } }).returning();
    return job!.id;
  };
  const rows = await f.rowTexts(run);
  async function unchanged(server: Awaited<ReturnType<RunEventCopyFixture["startServer"]>>) {
    expect(await f.rowTexts(run)).toEqual(rows);
    if (log) {
      // The independent log migrator may already have moved it to segments.
      const response = await server.api("GET", `/heartbeat-runs/${run}/log`);
      expect(response.status).toBe(200);
      expect(response.body?.content).toBe("record");
    }
    expect((await f.db.select().from(toolInvocations).where(eq(toolInvocations.id, call!.id)))[0]?.resultSummary?.summary).toBe("paragraph");
  }
  return { companyId, run, issue, connectionId, unchanged };
}

const status = async (id: string) => (await f.db.select().from(jobs).where(eq(jobs.id, id)))[0]!;
const held = (row: Pick<typeof jobs.$inferSelect, "status" | "lastError" | "notBefore">, reason = "run_event_copies_present") => {
  expect(row).toMatchObject({ status: "pending", lastError: reason });
  expect(row.notBefore.getTime() - Date.now()).toBeGreaterThan(3_300_000);
  expect(row.notBefore.getTime() - Date.now()).toBeLessThanOrEqual(3_601_000);
};
async function settled(id: string) {
  await expect.poll(async () => { const r = await status(id); return Boolean(r.lastError || r.status === "completed"); },
    { timeout: 45_000 }).toBe(true);
  return status(id);
}

it("holds both kinds, also with only the file left, and reaches the next company after eleven holds", async () => {
  const a = await seed(true), b = await seed(true), free = await seed();
  for (const s of [a, b]) expect((await f.copy(s.companyId, s.run)).summary).toMatchObject({ copied: 1 });
  const original = await f.file(a.run);
  await f.db.execute(sql`delete from heartbeat_run_event_copies where run_id=${b.run}`);
  await f.db.insert(toolConnectionContentDeletions).values({ companyId: a.companyId, connectionId: a.connectionId,
    requestedByActorType: "system", updatedAt: new Date() });
  const ids = [];
  for (let i = 0; i < 11; i++) ids.push(await (i ? a : b).issue());
  const last = await free.issue();
  const server = await f.startServer(enabled);
  try {
    expect((await settled(last)).status).toBe("completed");
    for (const id of ids) held(await settled(id));
    const [conn] = await f.db.select().from(toolConnectionContentDeletions).where(eq(toolConnectionContentDeletions.companyId, a.companyId));
    held({ ...conn!, notBefore: conn!.notBefore! });
    await a.unchanged(server);
    await b.unchanged(server);
    expect(await f.file(a.run)).toEqual(original);
    expect(f.objects.versions(`/run-event-copies/sealed/${b.run}/`)).toHaveLength(1);
  } finally { await server.kill(); }
}, 240_000);

it("does not treat a failed listing as empty", async () => {
  const s = await seed(true), id = await s.issue();
  const fail = f.objects.refuse({ method: "GET", matches: key => !key });
  const server = await f.startServer(enabled);
  try {
    held(await settled(id), "run_event_copy_listing_failed");
    await s.unchanged(server);
  } finally { fail.lift(); await server.kill(); }
}, 240_000);

it("checks a new note between steps and in the completion statement", async () => {
  const a = await seed(), b = await seed();
  const first = await a.issue(), last = await b.issue();
  // A note commits with the first progress save, or with the very last one.
  await f.db.execute(sql.raw(`create function late_note() returns trigger language plpgsql as $$
    begin
      insert into heartbeat_run_event_copies(company_id,run_id,state,started_at,run_finished_at,store_id)
        values(new.company_id,gen_random_uuid(),'waiting',now(),now(),'unavailable');
      return new;
    end $$;
    create trigger late_note after update of progress on issue_connection_content_deletions for each row
      when ((new.id='${first}' and new.progress->>'phase'='events') or
        (new.id='${last}' and new.progress->>'phase'='done')) execute function late_note()`));
  const server = await f.startServer(enabled);
  try {
    held(await settled(first));
    held(await settled(last));
    expect((await status(first)).progress.phase).toBe("events");
    expect((await status(last)).progress.phase).toBe("done");
  } finally { await server.kill(); }
}, 240_000);

it("local disk still checks notes without listing objects", async () => {
  const a = await seed(), b = await seed();
  expect((await f.copy(a.companyId, a.run)).summary).toMatchObject({ copied: 1 });
  const first = await a.issue(), last = await b.issue();
  const before = f.objects.requestsFor("");
  const server = await f.startServer({ ...enabled, PAPERCLIP_STORAGE_PROVIDER: "local_disk" });
  try {
    held(await settled(first));
    expect((await settled(last)).status).toBe("completed");
    expect(f.objects.requestsFor("")).toEqual(before);
  } finally { await server.kill(); }
}, 240_000);

it("an upload that is on its way is broken off at ten minutes from the start", async () => {
  const f = await startRunEventCopyFixture();
  try {
    const owner = await f.company();
    const run = await f.finishedRun(owner, plainRows(3));
    // Eight seconds are left of the ten minutes when the note is made.
    await f.db.execute(sql.raw(`create function old_start() returns trigger language plpgsql as $$
      begin new.started_at := clock_timestamp()-interval '9 minutes 52 seconds'; return new; end $$`));
    await f.db.execute(sql`create trigger old_start before insert or update on heartbeat_run_event_copies
      for each row when (new.state='copying') execute function old_start()`);
    const hold = f.objects.hold({ method: "PUT", matches: () => true, when: "publish" });
    const cmd = f.start([owner.companyId, run]);
    await cmd.reached(hold.reached);
    const out = await cmd.done;
    expect(out.summary).toMatchObject({ errors: 1, withCopy: 0, failures: { upload_expired: 1 } });
    // A late file has no committed key. Write beside it on the next attempt.
    hold.release();
    await expect.poll(() => f.objects.versions(run).length, { timeout: 10_000 }).toBe(1);
    await f.db.execute(sql`drop trigger old_start on heartbeat_run_event_copies`);
    await f.age(run);
    const next = await f.copy(owner.companyId, run);
    expect(next.summary).toMatchObject({ copied: 1, reused: 0, withCopy: 1 });
    expect(f.objects.writes(run)).toBe(2);
  } finally { await f.close(); }
}, 240_000);
