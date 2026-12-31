// Opt-in local play, not part of the Vitest clock budget. Run from server/ with
// node --import tsx scripts/sandbox-program-play.mts. No external credentials or database.
import assert from "node:assert/strict";
import { fork, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import path from "node:path";
import os from "node:os";
import { setTimeout as sleep } from "node:timers/promises";
import { eq } from "drizzle-orm";
import { agentWakeupRequests, closeRegisteredClients, createDb, environmentLeases, heartbeatRuns, sandboxPrograms, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { fixtureAccess, receiver, restoreSaved, startTurn } from "../src/__tests__/helpers/sandbox-program.fork.js";
import { heartbeatService, type HeartbeatEnvironmentRuntime } from "../src/services/heartbeat.js";
import { issueTreeControlService } from "../src/services/issue-tree-control.js";
import { checkSandboxPrograms } from "../src/services/sandbox-program-checks.fork.js";
import { stopWarmSandboxesPastWindow } from "../src/services/warm-sandbox-expiry.js";

const seconds = Number(process.argv[2] ?? 300), real = seconds === 300;
const log = (...args: unknown[]) => console.log(new Date().toISOString(), ...args);
if (process.send && process.argv[3] === "worker") {
  const root = process.env.PAPERCLIP_HOME!, db = createDb(process.env.DATABASE_URL!);
  const heartbeat = receiver(db, root);
  process.on("message", async ({ at, crash }) => {
    const access = fixtureAccess(db, root, async id => {
      log("look", process.pid, id);
      if (id === crash) process.kill(process.pid, "SIGKILL");
    });
    await checkSandboxPrograms(db, access, new Date(at));
    const result = await heartbeat.tickIssueMonitors(new Date());
    await heartbeat.drainActiveRunExecutions();
    const warm = await stopWarmSandboxesPastWindow(db);
    process.send!({ pid: process.pid, triggered: result.triggered, stopping: warm.stopping });
  });
  process.send({ pid: process.pid });
} else {
  assert.equal(process.env.DATABASE_URL, undefined);
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "detached-play-"));
  const database = await startEmbeddedPostgresTestDatabase("play-");
  Object.assign(process.env, { PAPERCLIP_HOME: root, DATABASE_URL: database.connectionString,
    PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"), PAPERCLIP_STILL_RUNNING: "on" });
  const db = createDb(database.connectionString), workers: ChildProcess[] = [];
  const make = async () => {
    const child = fork(import.meta.filename, [String(seconds), "worker"]);
    workers.push(child);
    log("started", ...(await once(child, "message")));
    return child;
  };
  const sweep = async (child: ChildProcess, at = Date.now(), crash?: string) => {
    const result = once(child, crash ? "exit" : "message");
    child.send({ at, crash });
    const answer = await result;
    if (crash) assert.equal(answer[1], "SIGKILL");
    log("sweep", ...answer);
  };
  try {
    const [a, b] = await Promise.all([make(), make()]);
    const trials = await Promise.all(["plain", "message", "death", "stop"].map(async name => {
      const turn = await startTurn(db, root);
      await fs.writeFile(path.join(turn.workspaceRoot, `${name}.sh`), `echo $$ > shell\necho working\nsleep ${seconds}\necho ${name}-finished\nexit 7\n`);
      const reply = await turn.declare(name) as { programStarted: boolean };
      assert.equal(reply.programStarted, true);
      const [job] = await db.select().from(sandboxPrograms).where(eq(sandboxPrograms.issueId, turn.box.issueId));
      const shell = async () => Number(await fs.readFile(path.join(root, turn.box.providerLeaseId, "scratch", name, job!.id, "shell"), "utf8"));
      log("launch", name, turn.box.providerLeaseId, turn.runId);
      return { name, turn, job: job!, shell };
    }));
    const [, message, death, stop] = trials;
    const start = Date.now(), at = (n: number) => start + n * 1000;
    const until = (n: number) => sleep(Math.max(0, at(n) - Date.now()));
    await until(real ? 10 : .25);
    await Promise.all(trials.map(async t => { await t.turn.finish(); process.kill(await t.shell(), 0); log("released", t.name); }));
    const sealed = await db.select().from(heartbeatRuns);
    const actor = { actorType: "system" as const, actorId: "play" };
    await issueTreeControlService(db).createHold(stop!.job.companyId, stop!.job.issueId, { mode: "pause", actor });
    await sweep(b!);
    const lease = async (id: string) => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]!;
    assert.equal((await lease(stop!.turn.leaseId)).status, "pending_cleanup");
    // Let ordinary cleanup dispatch the stop, rather than treating intent as success.
    const stopped = new Set<string>();
    const cleanup = heartbeatService(db, { environmentRuntime: { async retryPendingSandboxTeardown({ lease }: { lease: { providerLeaseId: string } }) {
      const id = lease.providerLeaseId;
      assert.ok(trials.some(t => t.job.providerLeaseId === id));
      if (id === stop!.job.providerLeaseId) {
        const pid = await stop!.shell();
        assert.equal(await fs.realpath(`/proc/${pid}/cwd`), path.join(root, id, "scratch", "stop", stop!.job.id));
        process.kill(-pid, "SIGKILL");
      }
      stopped.add(id);
      log("provider stop", id);
      return { providerLeaseId: id, state: "stopped" };
    } } as unknown as HeartbeatEnvironmentRuntime });
    await cleanup.sweepPendingCleanupLeases({ backoffMs: 300000 });
    assert.deepEqual([...stopped], [stop!.job.providerLeaseId]);
    assert.equal((await lease(stop!.turn.leaseId)).status, "released");
    if (real) await until(61);
    await sweep(a!, Math.max(Date.now(), at(61)), death!.job.providerLeaseId);
    assert.ok((await db.select().from(sandboxPrograms).where(eq(sandboxPrograms.id, death!.job.id)))[0]?.claim);
    await sweep(b!, Math.max(Date.now(), at(61)));
    const c = await make();
    if (real) await until(90);
    const follow = await startTurn(db, root, message!.turn.box);
    assert.equal(follow.workspaceRoot, message!.turn.workspaceRoot);
    process.kill(await message!.shell(), 0);
    log("message turn", follow.runId, "same folder, program alive");
    if (real) await until(100);
    await follow.finish();
    process.kill(await message!.shell(), 0);
    log("message turn released, program alive");
    if (real) {
      for (const n of [122, 183, 244]) {
        await until(n);
        await Promise.all([sweep(b!), sweep(c)]);
      }
      await until(299);
      for (const t of trials.slice(0, 3)) {
        assert.equal((await lease(t === message ? follow.leaseId : t.turn.leaseId)).status, "retained");
        process.kill(await t.shell(), 0);
        log("minute 5 alive", t.name);
      }
      await until(306);
    } else await until(seconds + 1);
    await Promise.all([sweep(b!, Math.max(at(306), Date.now())), sweep(c, Math.max(at(306), Date.now()))]);
    for (const t of trials) {
      const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.job.agentId));
      assert.equal(wakes.length, t === stop ? 0 : 1);
      if (t === stop) continue;
      assert.equal(await fs.readFile(path.join(root, `${t.job.agentId}.calls`), "utf8"), `Your program ${t.name} ended, exit code 7, result in ${t.name}.log.\n`);
      const restored = await restoreSaved(db, root, t.job.workspaceId);
      const result = await fs.readFile(path.join(restored.targetDir, `${t.name}.log`), "utf8");
      assert.equal(result, `working\n${t.name}-finished\n`);
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, t.turn.runId));
      assert.deepEqual(run, sealed.find(r => r.id === t.turn.runId));
      log("one call, restored result, unchanged sealed run", t.name, result.trim());
    }
    assert.equal((await db.select().from(sandboxPrograms)).length, 0);
    if (real) {
      await cleanup.sweepPendingCleanupLeases({ backoffMs: 300000 });
      assert.equal(stopped.size, trials.length);
    }
    log("PASS", seconds, "seconds", workers.map(w => w.pid));
  } finally {
    for (const w of workers) if (w.exitCode === null && !w.signalCode) w.kill();
    await closeRegisteredClients(database.connectionString);
    await database.cleanup();
    await fs.rm(root, { recursive: true, force: true });
  }
}
