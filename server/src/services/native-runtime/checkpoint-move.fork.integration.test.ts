import { spawn } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { join, resolve } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, describe, expect, it, vi } from "vitest";
import { agents, createDb, heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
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
  let intercept: ((point: Point, key: string) => Promise<number | void>) | undefined;
  const store = objectStorage(fixture, {
    beforePutReply: async key => { if (key.includes("/runner-checkpoints/")) await intercept?.("upload", key); },
    beforeGet: async key => { if (key.includes("/runner-checkpoints/")) return intercept?.("download", key); },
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
  async function archiveCheck(entries: Entry[]) {
    const manifest = join(fixture.current.runtimeRoot, randomUUID() + ".json");
    await writeFile(manifest, JSON.stringify(entries));
    return manifest;
  }
  async function move(entries: Entry[], apply = true, ...options: string[]) {
    return launch("move", t.companyId, "--archive-check", await archiveCheck(entries), ...options, ...apply ? ["--apply"] : []);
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
    await registerWriter();
    return comparison(first.id);
  }
  async function registerWriter() {
    // The lightweight controller does not run server startup.
    const name = createHash("sha256").update(Buffer.from(process.env.PAPERCLIP_SECRETS_MASTER_KEY!, "hex")).digest("hex").slice(0, 12);
    await t.db.execute(sql`insert into secrets_master_keys(key_id) values (${name}) on conflict do nothing`);
  }
  const parts = async (id: string) => (await t.db.select({ part: nativeRunnerCheckpoints.part }).from(nativeRunnerCheckpoints)
    .where(eq(nativeRunnerCheckpoints.runId, id))).map(r => r.part).sort();

  async function anotherTask() {
    const id = randomUUID();
    await t.db.insert(issues).values({ id, companyId: t.companyId, title: "Check a month", status: "in_progress",
      priority: "medium", assigneeAgentId: t.agentId, responsibleUserId: t.owner, createdByUserId: t.owner });
    return id;
  }

  it("reports a database timeout, not bad arguments, when the dry scan cannot acquire its lock", async () => {
    t = await sandboxConversation(fixture);
    const result = await t.db.transaction(async tx => {
      await tx.execute(sql`lock table native_runner_checkpoints in access exclusive mode`);
      return launch("dry", t.companyId).done;
    });
    expect(result.code, result.output).toBe(1);
    expect(result.output).toContain("timed out");
    expect(result.output).not.toContain("check arguments");
  }, 60_000);

  it("bounds the writer proof when the registry is locked, without contacting the store", async () => {
    t = await sandboxConversation(fixture);
    const count = store.snapshot().requests.length;
    const manifest = await archiveCheck([{ companyId: t.companyId, runId: randomUUID(), contentSha256: "0".repeat(64) }]);
    const result = await t.db.transaction(async tx => {
      await tx.execute(sql`lock table secrets_master_keys in access exclusive mode`);
      return launch("move", t.companyId, "--archive-check", manifest, "--apply").done;
    });
    expect(result.code).toBe(1);
    expect(result.output).toContain("master_key_unverified");
    expect(store.snapshot().requests).toHaveLength(count);
  }, 60_000);

  const checkpointRequests = () => store.snapshot().requests.filter(r => r.path.includes("runner-checkpoints/")).length;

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
    const refuse = async (reason: string) => {
      const count = checkpointRequests();
      const result = await (await move([entry])).done;
      expect(result.code).toBe(1);
      expect(result.output).toContain(reason);
      expect(checkpointRequests()).toBe(count);
      expect(await comparison(entry.runId)).toEqual(entry);
    };
    try {
      await t.db.execute(sql`delete from secrets_master_keys`);
      await refuse("master_key_unverified");
      const first = await servers.startServer({ PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY: next });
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
      const task = i ? await anotherTask() : t.issueId;
      entries.push(await saved(server, task));
      tasks.push(task);
    }
    const original = await t.turns();
    const journals = await Promise.all(entries.map(e => contents(e.runId)));
    const requests = checkpointRequests();
    const dry = await launch("dry", t.companyId).done;
    expect(dry.output).toContain('"eligible":10');
    expect((await (await move(entries, false)).done).code).toBe(0);
    expect(checkpointRequests()).toBe(requests);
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

  async function endedWarmTurn() {
    t = await sandboxConversation(fixture);
    const server = await t.startController();
    const first = await server.wake();
    expect(first.status).toBe("succeeded");
    expect(await server.pause()).toMatchObject({ closed: 1, failed: 0 });
    await server.kill();
    await close(first.id, t.issueId);
    await registerWriter();
    // Model the older rows that never recorded the warm close.
    await t.db.execute(sql`update native_run_finalizations set failure_detail=failure_detail-'warmSessionClosed',
      controller_process_started_at=now()-interval '5 days'
      where run_id=${first.id}::uuid`);
    return first.id;
  }

  it("needs an explicit past cutoff, checks even non-header writes, and resumes the same warm thread", async () => {
    const id = await endedWarmTurn();
    const thread = (await t.turns())[0]!.thread;
    const entry = await comparison(id);
    const flag = "--servers-ended-before";
    const old = await (await move([entry])).done;
    expect(old.code).toBe(1);
    expect(old.output).toContain("possible late save");
    const future = await (await move([entry], true, flag, new Date(Date.now() + 86_400_000).toISOString())).done;
    expect(future.code).toBe(1);
    expect(future.output).toContain("future");
    expect(await comparison(id)).toEqual(entry);

    const boundary = new Date().toISOString();
    await t.db.execute(sql`update native_runner_checkpoints set updated_at=${boundary}::timestamptz + interval '1 microsecond'
      where run_id=${id}::uuid and part=(select min(part) from native_runner_checkpoints where run_id=${id}::uuid and part<>'header')`);
    const latest = await comparison(id);
    expect(latest).not.toEqual(entry);
    expect((await (await move([latest], true, flag, boundary)).done).code).toBe(1);
    expect(await comparison(id)).toEqual(latest);
    const past = new Date().toISOString();
    const preview = await (await move([latest], false, flag, past)).done;
    expect(preview.code, preview.output).toBe(0);
    expect(preview.output).toContain("Operator confirms");
    expect(await comparison(id)).toEqual(latest);
    const accepted = await (await move([latest], true, flag, past)).done;
    expect(accepted.code, accepted.output).toBe(0);
    expect(accepted.output).toContain(`"serversEndedBefore":"${past}"`);
    expect(await parts(id)).toEqual(["header", "moved"]);
    const next = await t.startController();
    expect((await next.say("And the next month?")).status).toBe("succeeded");
    expect(await t.turns()).toEqual([{ thread, before: 0 }, { thread, before: 1 }]);
    expect(await parts(id)).not.toContain("moved");
  }, 240_000);

  it("counts an idle boot without a registration before storage and again before the swap", async () => {
    const id = await endedWarmTurn(), entry = await comparison(id);
    const idle = await t.db.$client.reserve();
    const name = "paperclip:" + randomUUID();
    const identify = () => idle`select set_config('application_name', ${name}, false)`;
    try {
      await identify();
      const [stamp] = await idle`select to_char(clock_timestamp() at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') as cutoff`;
      const boundary = String(stamp!.cutoff);
      const attempt = async () => (await move([entry], true, "--servers-ended-before", boundary)).done;
      const count = store.snapshot().requests.length;
      const early = await attempt();
      expect.soft(early.code, early.output).toBe(1);
      expect.soft(early.output).toContain("1 live server");
      expect(store.snapshot().requests).toHaveLength(count);
      expect(await comparison(id)).toEqual(entry);

      await idle`reset application_name`;
      let appeared = false;
      intercept = async point => {
        if (point !== "upload" || appeared) return;
        await identify();
        appeared = true;
      };
      const late = await attempt();
      expect(appeared).toBe(true);
      expect(late.code, late.output).toBe(1);
      expect(late.output).toContain("1 live server");
      expect(await comparison(id)).toEqual(entry);
    } finally {
      await idle`reset application_name`;
      idle.release();
    }
  }, 240_000);

  it("stops the swap when an unregistered boot reconnects after the cutoff during upload", async () => {
    const id = await endedWarmTurn(), entry = await comparison(id);
    const applicationName = "paperclip:" + randomUUID();
    const connect = () => createDb(fixture.current.temporary.connectionString, { applicationName, maxConnections: 1 });
    const first = connect();
    const [stamp] = await first.execute<{ cutoff: string }>(sql`
      select to_char(clock_timestamp() at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') as cutoff`)
      .finally(() => first.$client.end());
    // No connection from this boot at preflight. Its new backend is too
    // young to reveal the process start and it has no registration or run.
    const replacement = connect();
    let reconnected = false;
    try {
      intercept = async point => {
        if (point !== "upload" || reconnected) return;
        const [row] = await replacement.execute<{ newer: boolean }>(sql`
          select backend_start > ${stamp!.cutoff}::timestamptz as newer from pg_stat_activity
          where pid=pg_backend_pid() and application_name=${applicationName}`);
        reconnected = row?.newer === true;
      };
      const attempt = async () => (await move([entry], true, "--servers-ended-before", stamp!.cutoff)).done;
      const result = await attempt();
      expect(reconnected).toBe(true);
      expect(result.code, result.output).toBe(1);
      expect(result.output).toContain("unverified server start");
      expect(await comparison(id)).toEqual(entry);

      const requests = store.snapshot().requests.length;
      const preflight = await attempt();
      expect(preflight.code, preflight.output).toBe(1);
      expect(preflight.output).toContain("unverified server start");
      expect(store.snapshot().requests).toHaveLength(requests);
      expect(await comparison(id)).toEqual(entry);
    } finally { await replacement.$client.end(); }
  }, 240_000);

  it("refuses two live older servers before storage and stops a batch on renewal during upload", async () => {
    t = await sandboxConversation(fixture);
    const first = await t.startController(), second = await t.startController();
    const a = await saved(first, t.issueId), b = await saved(second, await anotherTask());
    // The test controllers run without the background lease worker. Give
    // their actual boots live leases on the disposable database clock.
    const boots = await t.db.execute<{ id: string }>(sql`
      insert into controller_instances(boot_id, process_space, pid, started_at, lease_expires_at)
      select controller_boot_id, 'test', controller_pid, now()-interval '1 minute', now()+interval '1 hour'
      from native_run_finalizations where run_id in (${a.runId}::uuid,${b.runId}::uuid)
      returning boot_id as id`);
    expect(boots).toHaveLength(2);
    const boundary = new Date().toISOString(), expired = randomUUID(), current = randomUUID();
    const attempt = async (apply: boolean) => (await move([a, b], apply, "--servers-ended-before", boundary)).done;
    try {
      const requests = store.snapshot().requests.length;
      for (const apply of [false, true]) {
        const result = await attempt(apply);
        expect(result.code, result.output).toBe(1);
        expect(result.output).toContain("2 live server");
      }
      expect(store.snapshot().requests).toHaveLength(requests);
      expect(await comparison(a.runId)).toEqual(a);
      expect(await comparison(b.runId)).toEqual(b);
      await first.kill();
      await second.kill();
      await t.db.execute(sql`update controller_instances set stopped_at=now() where boot_id=${boots[0]!.id}`);
      await t.db.execute(sql`update controller_instances set fenced_at=now() where boot_id=${boots[1]!.id}`);
      await t.db.execute(sql`insert into controller_instances(boot_id, process_space, pid, started_at, lease_expires_at)
        values (${expired}, 'test', 1, ${boundary}::timestamptz-interval '1 microsecond', now()-interval '1 day'),
               (${current}, 'test', 2, ${boundary}::timestamptz, now()+interval '1 hour')`);
      // This current boot writes with the command's key. It starts
      // exactly at the boundary; an unregistered writer would fail preflight.
      await t.db.execute(sql`insert into secrets_master_key_servers (boot_id, key_id, started_at)
        select ${current}, key_id, ${boundary}::timestamptz from secrets_master_keys`);
      const uploads = new Set<string>();
      intercept = async (point, key) => {
        if (point !== "upload") return;
        uploads.add(key.split("/").at(-2)!);
        await t.db.execute(sql`update controller_instances set lease_expires_at=now()+interval '1 hour' where boot_id=${expired}`);
      };
      const raced = await attempt(true);
      expect(raced.code, raced.output).toBe(1);
      expect(raced.output).toContain("1 live server");
      expect([...uploads]).toEqual([a.runId]);
      expect(await comparison(a.runId)).toEqual(a);
      expect(await comparison(b.runId)).toEqual(b);
    } finally {
      await t.db.execute(sql`delete from secrets_master_key_servers where boot_id=${current}`);
      await t.db.execute(sql`delete from controller_instances where boot_id in ${[...boots.map(row => row.id), expired, current]}`);
    }
  }, 240_000);

  it("rejects a dispatch-only lease and a live older process registered after the cutoff", async () => {
    t = await sandboxConversation(fixture);
    const server = await t.startController();
    const entry = await saved(server, t.issueId);
    const time = new Date().toISOString();
    const attempt = async () => (await move([entry], false, "--servers-ended-before", time)).done;
    const [owner] = await t.db.execute<{ boot: string }>(sql`update native_run_finalizations
      set controller_process_started_at=${time}::timestamptz - interval '1 microsecond'
      where run_id=${entry.runId}::uuid returning controller_boot_id as boot`);
    const boot = owner!.boot;
    try {
      await t.db.execute(sql`insert into controller_instances
        (boot_id, process_space, pid, started_at, lease_expires_at, dispatching_at, dispatch_lease_expires_at)
        values (${boot}, 'test', 1, ${time}::timestamptz - interval '1 second', now()-interval '1 day',
          now(), now()+interval '1 hour')`);
      const dispatch = await attempt();
      expect.soft(dispatch.code, dispatch.output).toBe(1);
      expect.soft(dispatch.output).toContain("1 live server");
      await t.db.execute(sql`update controller_instances set dispatching_at=null where boot_id=${boot}`);
      const idle = await attempt();
      expect(idle.code, idle.output).toBe(0);
      await t.db.execute(sql`update controller_instances set started_at=${time}::timestamptz + interval '1 second',
        lease_expires_at=now()+interval '1 hour' where boot_id=${boot}`);
      const late = await attempt();
      expect(late.code, late.output).toBe(1);
      expect(late.output).toContain("1 live server");
      expect(await comparison(entry.runId)).toEqual(entry);
    } finally {
      await t.db.execute(sql`delete from controller_instances where boot_id=${boot}`);
    }
  }, 240_000);

  it("checks the successor's server again after upload, including a newly recorded boot", async () => {
    const id = await endedWarmTurn();
    const flag = "--servers-ended-before", boundary = new Date().toISOString();
    const other = await t.startController();
    const later = await other.say("Next month.");
    expect(later.status).toBe("succeeded");
    expect(await other.pause()).toMatchObject({ closed: 1, failed: 0 });
    await other.kill();
    await close(later.id, t.issueId);
    // Process-start probes vary by platform. Set the successor's recorded
    // start explicitly, one microsecond on the unsafe side of the boundary.
    const [owner] = await t.db.execute<{ boot: string }>(sql`update native_run_finalizations g
      set controller_process_started_at=${boundary}::timestamptz + interval '1 microsecond'
      from heartbeat_runs o join heartbeat_runs r on r.id=${id}::uuid
      where g.run_id=o.id and o.id=${later.id}::uuid and o.native_session_id=r.native_session_id
      returning g.controller_boot_id as boot`);
    expect(owner?.boot).toBeTruthy();
    // Isolate the boot check from the last-write check.
    await t.db.execute(sql`update native_runner_checkpoints set updated_at=now()-interval '4 days' where run_id=${id}::uuid`);
    const entry = await comparison(id);
    const attempt = async (apply = false) => (await move([entry], apply, flag, boundary)).done;
    expect((await attempt()).code).toBe(1);
    await t.db.execute(sql`delete from controller_instances where boot_id=${owner!.boot}`);
    await t.db.execute(sql`update native_run_finalizations
      set controller_process_started_at=${boundary}::timestamptz - interval '5 seconds' + interval '1 microsecond'
      where run_id=${later.id}::uuid`);
    expect((await attempt()).code).toBe(1);
    await t.db.execute(sql`update native_run_finalizations
      set controller_process_started_at=${boundary}::timestamptz - interval '5 seconds' where run_id=${later.id}::uuid`);
    const exact = await attempt();
    expect(exact.code, exact.output).toBe(0);
    await t.db.execute(sql`update native_run_finalizations set controller_process_started_at=null where run_id=${later.id}::uuid`);
    await t.db.execute(sql`update heartbeat_runs set finished_at=null where id=${later.id}::uuid`);
    expect((await attempt()).output).toContain("recent or unfinished work");
    await close(later.id, t.issueId);
    const missing = await attempt();
    expect(missing.code, missing.output).toBe(0);
    let changed = false;
    intercept = async point => {
      if (changed || point !== "download") return;
      await t.db.execute(sql`insert into controller_instances(boot_id, process_space, pid, started_at, lease_expires_at)
        values (${owner!.boot}, 'test', 1, ${boundary}::timestamptz, now()-interval '1 day')`);
      changed = true;
    };
    const raced = await attempt(true);
    expect(changed).toBe(true);
    expect(raced.code, raced.output).toBe(1);
    expect(await comparison(id)).toEqual(entry);
  }, 240_000);

  it("restores only the named batch, reports a failed read and counts only its remaining markers", async () => {
    t = await sandboxConversation(fixture);
    const server = await t.startController();
    const first = await saved(server, t.issueId);
    const second = await saved(server, await anotherTask()), other = await saved(server, await anotherTask());
    const original = await contents(first.runId), next = await contents(second.runId);
    const moved = await (await move([first, second, other])).done;
    expect(moved.code, moved.output).toBe(0);
    const untouched = await comparison(other.runId);
    const file = await archiveCheck([first, second]);
    const restore = () => launch("restore", t.companyId, "--archive-check", file).done;

    expect((await launch("restore", t.companyId, "--archive-check").done).code).not.toBe(0);
    const invalid = await archiveCheck([{ ...other, companyId: randomUUID() }, { ...second, contentSha256: "bad" }]);
    const denied = await launch("restore", t.companyId, "--archive-check", invalid).done;
    expect(denied.code).toBe(1);
    expect(denied.output).toContain(other.runId);
    expect(denied.output).toContain(second.runId);
    for (const e of [first, second, other]) expect(await parts(e.runId)).toEqual(["header", "moved"]);

    intercept = async (at, key) => { if (at === "download" && key.includes(first.runId)) return 404; };
    const interrupted = await restore();
    expect(interrupted.code).toBe(1);
    expect(interrupted.output).toContain(first.runId + " still moved");
    expect(interrupted.output).toContain("stillMoved: 1");
    await expectResealed(second.runId, next);
    intercept = undefined;
    const restored = await restore();
    expect(restored.code, restored.output).toBe(0);
    expect(restored.output).toContain("stillMoved: 0");
    await expectResealed(first.runId, original);
    await expectResealed(second.runId, next);
    expect(await comparison(other.runId)).toEqual(untouched);
    // Later cases restore the entire fixture company under a different key.
    const cleanup = await launch("restore", t.companyId, "--archive-check", await archiveCheck([other])).done;
    expect(cleanup.code, cleanup.output).toBe(0);
    expect(await parts(other.runId)).not.toContain("moved");
  }, 240_000);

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
