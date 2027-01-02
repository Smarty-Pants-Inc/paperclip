import { spawn } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { join, resolve } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, describe, expect, it, vi } from "vitest";
import { agents, heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { candidate, moveCheckpoint } from "./checkpoint-move.fork.js";
import { bounded } from "./checkpoint-restore.fork.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { startRunEventCopyFixture } from "../../__tests__/helpers/run-event-copies.fork.js";
import { objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";

type Entry = { companyId: string; runId: string; contentSha256: string };
type Point = "upload" | "download";
describe("manual checkpoint movement", () => {
  const fixture = nativeRestartFixture();
  let t: Awaited<ReturnType<typeof sandboxConversation>>;
  let intercept: ((point: Point, key: string) => Promise<void>) | undefined;
  const store = objectStorage(fixture, {
    beforePutReply: async key => { if (key.includes("/runner-checkpoints/")) await intercept?.("upload", key); },
    beforeGet: async key => { if (key.includes("/runner-checkpoints/")) await intercept?.("download", key); },
  });
  afterEach(async () => { intercept = undefined; await t?.close(); });

  function launch(...args: string[]) {
    const child = spawn(process.execPath, ["--import", createRequire(import.meta.url).resolve("tsx"),
      resolve(import.meta.dirname, "../../../scripts/checkpoint-files.ts"), ...args], { stdio: ["ignore", "pipe", "pipe"] });
    let output = "";
    child.stdout.on("data", b => { output += b; });
    child.stderr.on("data", b => { output += b; });
    const done = new Promise<{ code: number | null; signal: string | null; output: string }>((ok, fail) => {
      child.once("error", fail);
      child.once("close", (code, signal) => ok({ code, signal, output }));
    });
    return { child, done };
  }
  async function move(entries: Entry[], apply = true) {
    const manifest = join(fixture.current.runtimeRoot, randomUUID() + ".json");
    await writeFile(manifest, JSON.stringify(entries));
    return launch("move", t.companyId, "--archive-check", manifest, ...apply ? ["--apply"] : []);
  }
  // Independent encoding of every column, taken from the pre-move copy,
  // including the header. The product never issues its own archive proof.
  async function comparison(id: string): Promise<Entry> {
    const rows = await t.db.execute<{company: string; issue: string; id: string; part: string; stamp: string; payload: string}>(sql`
      select company_id as company, issue_id as issue, run_id as id, part,
        to_char(updated_at at time zone 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US') as stamp, material::text as payload
      from native_runner_checkpoints where run_id=${id}::uuid order by part collate "C"`);
    const hash = createHash("sha256");
    for (const r of rows) hash.update(JSON.stringify([r.company, r.issue, r.id, r.part, r.stamp, r.payload]) + "\n");
    return { companyId: t.companyId, runId: id, contentSha256: hash.digest("hex") };
  }
  // The independent attestation covers the original stored text. A
  // round trip preserves bytes and timestamps, not the old encryption.
  async function contents(id: string, includeHeader = true) {
    const rows = await t.db.execute<{ part: string; stamp: string; material: Record<string, unknown> }>(sql`
      select part, updated_at::text as stamp, material from native_runner_checkpoints
      where run_id=${id}::uuid order by part collate "C"`);
    const reader = createLocalEncryptedCipher("read");
    return rows.filter(row => includeHeader || row.part !== "header").map(({ part, stamp, material }) => {
      const plain = reader.decryptBytes(material);
      try {
        return { part, stamp, opened: createHash("sha256").update(plain).digest("hex"),
          sealed: createHash("sha256").update(String(material.ciphertext)).digest("hex") };
      } finally { plain.fill(0); }
    });
  }
  async function expectResealed(id: string, before: Awaited<ReturnType<typeof contents>>) {
    const after = await contents(id, before.some(row => row.part === "header"));
    expect(after.length).toBeGreaterThan(0);
    expect(after.length).toBe(before.length);
    for (const [n, row] of after.entries()) {
      const prior = before[n]!;
      expect(row.part).toBe(prior.part);
      expect(row.stamp).toBe(prior.stamp);
      expect(row.opened === prior.opened).toBe(true);
      expect(row.sealed === prior.sealed, row.part === "header" ? "header changed" : "old ciphertext copied").toBe(row.part === "header");
    }
  }
  async function close(id: string, task: string) {
    await t.db.execute(sql`update issues set status='done', completed_at=now()-interval '4 days' where id=${task}::uuid`);
    await t.db.execute(sql`update heartbeat_runs set finished_at=now()-interval '4 days' where id=${id}::uuid`);
  }
  async function saved(server: Awaited<ReturnType<typeof t.startController>>, task: string) {
    // A per-turn controller cannot retain an idle warm writer. Do not
    // synthesize a closure receipt for a controller that did not give one.
    await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"lifecycleMode":"per_turn"}'::jsonb` })
      .where(eq(agents.id,t.agentId));
    const first = await server.wake(task);
    expect(first.status).toBe("succeeded");
    expect(await server.pause()).toMatchObject({ failed: 0 });
    await close(first.id, task);
    // The lightweight controller does not run server startup.
    const name = createHash("sha256").update(Buffer.from(process.env.PAPERCLIP_SECRETS_MASTER_KEY!, "hex")).digest("hex").slice(0, 12);
    await t.db.execute(sql`insert into secrets_master_keys(key_id) values (${name}) on conflict do nothing`);
    return comparison(first.id);
  }
  const parts = async (id: string) => (await t.db.select({ part: nativeRunnerCheckpoints.part }).from(nativeRunnerCheckpoints)
    .where(eq(nativeRunnerCheckpoints.runId, id))).map(r => r.part).sort();

  it("refuses a stale mover before upload, even when it can open the entire journal", async () => {
    t = await sandboxConversation(fixture);
    const controller = await t.startController();
    const entry = await saved(controller, t.issueId);
    await controller.kill();
    const before = await contents(entry.runId, false);
    const old = process.env.PAPERCLIP_SECRETS_MASTER_KEY!;
    const next = randomBytes(32).toString("hex");
    const servers = await startRunEventCopyFixture(true, fixture.current.temporary.connectionString, Buffer.from(old, "hex"), false);
    const use = (writing: string, reading = "") => {
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", writing);
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY", reading);
    };
    const uploads = () => store.snapshot().requests.filter(r => r.path.includes("/runner-checkpoints/")).length;
    const refuse = async (reason: string) => {
      const count = uploads();
      const result = await (await move([entry])).done;
      expect(result.code).toBe(1);
      expect(result.output).toContain(reason);
      expect(uploads()).toBe(count);
      expect(await comparison(entry.runId)).toEqual(entry);
    };
    try {
      await t.db.execute(sql`delete from secrets_master_keys`);
      await refuse("master_key_unverified");
      const first = await servers.startServer();
      const second = await servers.startServer({ PAPERCLIP_SECRETS_MASTER_KEY: next, PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY: old });
      use(next, old);
      await refuse("server_key_mismatch");
      await first.stop();
      use(old);
      await refuse("master_key_unverified");
      use(next, old);
      const idle = await t.db.$client.reserve();
      try {
        await idle`select set_config('application_name', ${"paperclip:" + randomUUID()}, false)`;
        await refuse("server_key_mismatch");
      } finally { await idle`reset application_name`; idle.release(); }
      expect((await (await move([entry])).done).code).toBe(0);
      expect(await parts(entry.runId)).toEqual(["header", "moved"]);
      use(next);
      expect((await launch("restore", t.companyId).done).code).toBe(0);
      await expectResealed(entry.runId, before);
      await second.stop();
    } finally {
      use(old);
      await servers.close();
      await t.db.execute(sql`delete from secrets_master_key_servers`);
      await t.db.execute(sql`delete from secrets_master_keys`);
    }
  }, 240_000);

  it("previews without writes, refuses a different digest, and resumes ten independently checked conversations", async () => {
    t = await sandboxConversation(fixture);
    const server = await t.startController(), entries: Entry[] = [], tasks: string[] = [];
    for (let i = 0; i < 10; i++) {
      const task = i ? randomUUID() : t.issueId;
      if (i) await t.db.insert(issues).values({ id: task, companyId: t.companyId, title: "Check a month", status: "in_progress",
        priority: "medium", assigneeAgentId: t.agentId, responsibleUserId: t.owner, createdByUserId: t.owner });
      entries.push(await saved(server, task));
      tasks.push(task);
    }
    const original = await t.turns();
    const journals = await Promise.all(entries.map(e => contents(e.runId)));
    const dry = await launch("dry", t.companyId).done;
    expect(dry.output).toContain('"eligible":10');
    expect((await (await move(entries, false)).done).code).toBe(0);
    expect(store.snapshot().requests.some(r => r.path.includes("runner-checkpoints/"))).toBe(false);
    const bad = { ...entries[0]!, contentSha256: "0".repeat(64) };
    const rejected = await (await move([bad, ...entries.slice(1)])).done;
    expect(rejected.code).toBe(1);
    expect(rejected.output).toContain(bad.runId + " archive comparison mismatch");
    expect(await comparison(bad.runId)).toEqual(entries[0]);
    const accepted = await (await move([entries[0]!])).done;
    expect(accepted.code, accepted.output).toBe(0);
    for (const entry of entries) expect(await parts(entry.runId)).toEqual(["header","moved"]);
    for (const [i, task] of tasks.entries()) {
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, task));
      expect((await server.wake(task)).status).toBe("succeeded");
      expect((await t.turns()).at(-1)).toMatchObject({ thread: original[i]!.thread, before: 1 });
      await expectResealed(entries[i]!.runId, journals[i]!);
      await server.pause();
    }
  }, 600_000);

  it("restores every archived part in a process with only the new write key", async () => {
    t = await sandboxConversation(fixture);
    const server = await t.startController();
    const entry = await saved(server, t.issueId);
    const before = await contents(entry.runId, false);
    const run = await bounded(t.db, tx => candidate(tx, entry.companyId, entry.runId, 3));
    // This fixture's reader was created with the first synthetic key. Hold
    // the header until preflight has finished, then change the writer before
    // the first piece is sealed. No replacement provider or test hook.
    const previous = process.env.PAPERCLIP_SECRETS_MASTER_KEY;
    let moving!: Promise<number>;
    try {
      await t.db.transaction(async tx => {
        await tx.execute(sql`select 1 from native_runner_checkpoints where run_id=${entry.runId}::uuid and part='header' for update`);
        moving = moveCheckpoint(t.db, run, 3, entry.contentSha256, true);
        await Promise.race([
          expect.poll(async () => (await tx.execute(sql`select 1 from pg_stat_activity
            where pg_backend_pid()=any(pg_blocking_pids(pid))`)).length, { timeout: 30_000, interval: 25 }).toBeGreaterThan(0),
          moving.then(() => { throw new Error("move did not wait for the header"); }),
        ]);
        vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
      });
      expect(await moving).toBe(before.length);
      expect(await parts(entry.runId)).toEqual(["header", "moved"]);
      // The retained header is deliberately still sealed with the old key.
      const restored = await launch("restore", t.companyId).done;
      expect(restored.code, restored.output).toBe(0);
      await expectResealed(entry.runId, before);
    } finally {
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", previous);
    }
  }, 240_000);

  it("survives sender termination, a later save, reopening and deletion while storage is busy", async () => {
    t = await sandboxConversation(fixture);
    const server = await t.startController();
    const entry = await saved(server, t.issueId);
    const { runId } = entry;
    const pause = async (point: Point) => {
      let ready!: () => void, resume!: () => void;
      const seen = new Promise<void>(accept => { ready = accept; });
      const go = new Promise<void>(accept => { resume = accept; });
      intercept = async at => { if (at === point) { ready(); await go; } };
      const job = await move([await comparison(runId)]);
      await Promise.race([seen, job.done.then(out => { throw new Error("ended before " + point + ": " + out.output); })]);
      return { ...job, resume };
    };
    for (const point of ["upload", "download"] as const) {
      const job = await pause(point);
      try {
        job.child.kill("SIGKILL");
        expect((await job.done).signal).toBe("SIGKILL");
      } finally { job.resume(); }
      expect(await comparison(runId)).toEqual(entry);
    }

    // Hold an INSERT after the DELETE in the final transaction. Loss of
    // the client must roll the entire swap back, never expose either half.
    intercept = undefined;
    await t.db.execute(sql`create function block_checkpoint_marker() returns trigger language plpgsql as $$
      begin perform pg_advisory_xact_lock(17138, 33123); return new; end $$`);
    await t.db.execute(sql`create trigger hold_marker before insert on native_runner_checkpoints
      for each row when (new.part='moved') execute function block_checkpoint_marker()`);
    try {
      await t.db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(17138, 33123)`);
        const job = await move([entry]);
        try {
          await expect.poll(async () => (await t.db.execute(sql`select 1 from pg_locks
            where locktype='advisory' and classid=17138 and objid=33123 and not granted`)).length,
            { timeout: 90_000, interval: 50 }).toBe(1);
          expect(await comparison(runId)).toEqual(entry);
        } finally { job.child.kill("SIGKILL"); await job.done; }
      });
    } finally {
      await t.db.execute(sql`drop trigger hold_marker on native_runner_checkpoints`);
      await t.db.execute(sql`drop function block_checkpoint_marker()`);
    }
    expect(await comparison(runId)).toEqual(entry);

    const rewrite = await pause("download");
    try {
      await t.db.execute(sql`update native_runner_checkpoints set updated_at=updated_at+interval '1 microsecond'
        where run_id=${runId}::uuid and part<>'header'`);
    } finally { rewrite.resume(); }
    expect((await rewrite.done).code).toBe(1);
    const latest = await comparison(runId);
    expect(latest).not.toEqual(entry);
    const reopen = await pause("download");
    try { await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId)); }
    finally { reopen.resume(); }
    expect((await reopen.done).code).toBe(1);
    expect(await comparison(runId)).toEqual(latest);
    await close(runId, t.issueId);
    const deletion = await pause("upload");
    try {
      await t.db.transaction(async tx => {
        await tx.execute(sql`set local lock_timeout='2s'`);
        await tx.delete(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, runId));
      });
    } finally { deletion.resume(); }
    expect((await deletion.done).code).toBe(1);
    expect(await parts(runId)).toEqual([]);
  }, 600_000);

  it("refuses an unproved recovery or a late writer, then moves only the original closed, settled snapshot", async () => {
    t = await sandboxConversation(fixture);
    const server = await t.startController();
    const entry = await saved(server, t.issueId);
    const { runId } = entry;
    const [source] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect((source!.runnerProfileJson!.nativeExecutionInput as any).session.lifecyclePolicy.mode).toBe("per_turn");
    await t.db.execute(sql`update heartbeat_runs set runner_profile_json=runner_profile_json-'nativeControllerRecovery'
      where id=${runId}::uuid`);
    const unproved = await (await move([entry])).done;
    expect(unproved.output).toContain("unproved recovery");
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: source!.runnerProfileJson }).where(eq(heartbeatRuns.id, runId));
    await t.db.execute(sql`update heartbeat_runs set runner_profile_json=jsonb_set(runner_profile_json,
      '{nativeExecutionInput,session,lifecyclePolicy,mode}', '"warm"') where id=${runId}::uuid`);
    const unclosed = await (await move([entry], false)).done;
    expect(unclosed.output).toContain("possible late save");
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: source!.runnerProfileJson }).where(eq(heartbeatRuns.id, runId));
    await t.db.execute(sql`update heartbeat_runs set result_json=coalesce(result_json,'{}'::jsonb) ||
      '{"recoveredExecutionFailure":{}}'::jsonb where id=${runId}::uuid`);
    expect((await (await move([entry])).done).output).toContain("recovered or failed execution");
    await t.db.update(heartbeatRuns).set({ resultJson: source!.resultJson }).where(eq(heartbeatRuns.id, runId));
    await t.db.update(nativeRunFinalizations).set({ failureCode: "earlier_failure" }).where(eq(nativeRunFinalizations.runId, runId));
    expect((await (await move([entry])).done).output).toContain("recovered or failed execution");
    await t.db.update(nativeRunFinalizations).set({ failureCode: null }).where(eq(nativeRunFinalizations.runId, runId));
    const [header] = await t.db.execute(sql`select material, updated_at::text, xmin::text from native_runner_checkpoints
      where run_id=${runId}::uuid and part='header'`);
    const original = await contents(runId);
    const preview = await (await move([entry], false)).done;
    expect(preview.code, preview.output).toBe(0);
    expect(await comparison(runId)).toEqual(entry);
    const moved = await (await move([entry])).done;
    expect(moved.code, moved.output).toBe(0);
    expect(await parts(runId)).toEqual(["header","moved"]);
    const [after] = await t.db.execute(sql`select material, updated_at::text, xmin::text from native_runner_checkpoints
      where run_id=${runId}::uuid and part='header'`);
    expect(JSON.stringify(after) === JSON.stringify(header)).toBe(true);
    const restored = await launch("restore", t.companyId).done;
    expect(restored.code, restored.output).toBe(0);
    await expectResealed(runId, original);
  }, 240_000);
});
