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
import { eq, isNotNull } from "drizzle-orm";
import { agentWakeupRequests, closeRegisteredClients, createDb, environmentLeases, heartbeatRuns, sandboxPrograms, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { fixtureAccess, openProgramController, receiver, restoreSaved, startTurn, stopProvider } from "../src/__tests__/helpers/sandbox-program.fork.js";
import { heartbeatService, type HeartbeatEnvironmentRuntime } from "../src/services/heartbeat.js";
import { emergencyStopCompany } from "../src/services/company-emergency-stop.js";
import { createDeliveryWorkCoordinator } from "../src/services/delivery-work-coordinator.js";
import { environmentRuntimeService, type EnvironmentDriverExecuteInput } from "../src/services/environment-runtime.js";
import type { PluginWorkerManager } from "../src/services/plugin-worker-manager.js";
import { registerSandboxProgramStops } from "../src/services/sandbox-program-work.fork.js";
import { issueTreeControlService } from "../src/services/issue-tree-control.js";
import { stopRunPrograms } from "../src/services/sandbox-program-stop.fork.js";
import { checkSandboxPrograms } from "../src/services/sandbox-program-checks.fork.js";
import { stopWarmSandboxesPastWindow } from "../src/services/warm-sandbox-expiry.js";

const seconds = Number(process.argv[2] ?? 300), real = seconds === 300;
const log = (...args: unknown[]) => console.log(new Date().toISOString(), ...args);
if (process.send && process.argv[3] === "worker") {
  const root = process.env.PAPERCLIP_HOME!, db = createDb(process.env.DATABASE_URL!);
  await openProgramController(db);
  const heartbeat = receiver(db, root);
  process.on("message", async ({ at, crash, personal, emergency, recover }) => {
    if (recover) {
      // The press controller is dead. Only the durable stop worker is
      // registered here: no scan of pending cleanups or cancellation queue.
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { throw error; } });
      const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, recover.leaseId));
      const target = await fixtureAccess(db, root).target(lease!);
      const runtime = environmentRuntimeService(db, { pluginWorkerManager: {
        isRunning: () => true, getWorker: () => ({ supportedMethods: ["environmentExecute", "environmentStopLease"] }),
        async call(_id: string, method: string, input: EnvironmentDriverExecuteInput & { providerLeaseId: string }) {
          if (method === "environmentExecute") {
            assert.equal(input.lease.providerLeaseId, lease!.providerLeaseId);
            log("emergency exec on surviving controller", process.pid);
            return target.runner!.execute({ command: input.command, args: input.args, cwd: input.cwd, timeoutMs: input.timeoutMs, bypassSession: input.bypassSession });
          }
          assert.equal(method, "environmentStopLease");
          assert.equal(input.providerLeaseId, lease!.providerLeaseId);
          assert.equal(await fs.stat(`/proc/${recover.shell}`).catch(() => null), null);
          await fs.stat(recover.marker);
          log("emergency reaped before sleep", process.pid);
          return { providerLeaseId: input.providerLeaseId, state: "stopped" };
        },
      } as unknown as PluginWorkerManager });
      await registerSandboxProgramStops(db, coordinator, runtime)!.ready;
      await coordinator.stop();
      process.send!({ pid: process.pid });
      return;
    }
    if (personal) {
      const now = await heartbeat.reconcileStrandedAssignedIssues({ ...personal, skipRelatedRecovery: true });
      assert.equal(now.operatorCancelExempted, 1);
      const later = await heartbeat.checkAssignedWorkInvariant(personal);
      assert.equal(later?.verdict.kind === "ok" && later.verdict.clause === "waiting" && later.verdict.reason, "user_stop");
      process.send!({ pid: process.pid, recovery: "both left it to the person" });
      return;
    }
    const access = fixtureAccess(db, root, async id => {
      log("look", process.pid, id);
      if (id === crash) {
        const pressed = Date.now();
        await emergencyStopCompany(db, emergency, { actor: { actorType: "system", actorId: "play" } });
        log("emergency acknowledged, killing press controller", process.pid, Date.now() - pressed, "ms");
        process.kill(process.pid, "SIGKILL");
      }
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
  const sweep = async (child: ChildProcess, at = Date.now(), crash?: string, emergency?: string) => {
    const result = once(child, crash ? "exit" : "message");
    child.send({ at, crash, emergency });
    const answer = await result;
    if (crash) assert.equal(answer[1], "SIGKILL");
    log("sweep", ...answer);
  };
  try {
    const [a, b] = await Promise.all([make(), make()]);
    const provider = await stopProvider(db);
    const trials = await Promise.all(["plain", "message", "death", "stop", "personal", "emergency"].map(async name => {
      const turn = await startTurn(db, root);
      if (name === "emergency") await provider.bind(turn);
      await fs.writeFile(path.join(turn.workspaceRoot, `${name}.sh`), `echo $$ > shell\necho working\nsleep ${seconds}\necho ${name}-finished\nexit 7\n`);
      const reply = await turn.declare(name) as { programStarted: boolean };
      assert.equal(reply.programStarted, true);
      const [job] = await db.select().from(sandboxPrograms).where(eq(sandboxPrograms.issueId, turn.box.issueId));
      const shell = async () => Number(await fs.readFile(path.join(root, turn.box.providerLeaseId, "scratch", name, job!.id, "shell"), "utf8"));
      log("launch", name, turn.box.providerLeaseId, turn.runId);
      return { name, turn, job: job!, shell };
    }));
    const [, message, death, stop, personal, emergency] = trials;
    const start = Date.now(), at = (n: number) => start + n * 1000;
    const until = (n: number) => sleep(Math.max(0, at(n) - Date.now()));
    await until(real ? 10 : .25);
    await Promise.all(trials.map(async t => { await t.turn.finish(); process.kill(await t.shell(), 0); log("released", t.name); }));
    await provider.recordClose(emergency!.turn);
    const sealed = await db.select().from(heartbeatRuns);
    const actor = { actorType: "system" as const, actorId: "play" };
    await issueTreeControlService(db).createHold(stop!.job.companyId, stop!.job.issueId, { mode: "pause", actor });
    const pressed = Date.now();
    const source = sealed.find(r => r.id === personal!.turn.runId)!;
    await db.update(heartbeatRuns).set({ livenessState: "advanced", issueId: personal!.job.issueId }).where(eq(heartbeatRuns.id, source.id));
    assert.equal(await stopRunPrograms(db, source, personal!.job.issueId, null), 1);
    await sweep(b!);
    const lease = async (id: string) => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]!;
    assert.equal((await lease(stop!.turn.leaseId)).status, "pending_cleanup");
    // Let ordinary cleanup dispatch the stop, rather than treating intent as success.
    const stopped = new Set<string>();
    const cleanup = heartbeatService(db, { environmentRuntime: { async retryPendingSandboxTeardown({ lease }: { lease: { providerLeaseId: string } }) {
      const id = lease.providerLeaseId;
      assert.ok(trials.some(t => t.job.providerLeaseId === id));
      const trial = trials.find(t => t.job.providerLeaseId === id)!;
      if (trial === stop || trial === personal) {
        assert.equal(await fs.stat(`/proc/${await trial.shell()}`).catch(() => null), null);
        await fs.stat(path.join(root, id, "scratch", trial.name, trial.job.id, "exit"));
        log("already reaped before provider stop", trial.name, Date.now() - pressed, "ms");
      }
      stopped.add(id);
      log("provider stop", id);
      return { providerLeaseId: id, state: "stopped" };
    } } as unknown as HeartbeatEnvironmentRuntime });
    await cleanup.sweepPendingCleanupLeases({ backoffMs: 300000 });
    assert.deepEqual(stopped, new Set([stop!.job.providerLeaseId, personal!.job.providerLeaseId]));
    assert.equal((await lease(stop!.turn.leaseId)).status, "released");
    if (real) await until(61);
    const requested = Date.now();
    await sweep(a!, Math.max(Date.now(), at(61)), death!.job.providerLeaseId, emergency!.job.companyId);
    const recovered = once(b!, "message", { signal: AbortSignal.timeout(10000) });
    b!.send({ recover: { leaseId: emergency!.turn.leaseId, shell: await emergency!.shell(),
      marker: path.join(root, emergency!.turn.box.providerLeaseId, "scratch/emergency", emergency!.job.id, "exit") } });
    await recovered;
    while ((await lease(emergency!.turn.leaseId)).status !== "released" && Date.now() - requested < 10000) await sleep(25);
    assert.equal((await lease(emergency!.turn.leaseId)).status, "released");
    assert.ok(Date.now() - requested < 10000);
    stopped.add(emergency!.job.providerLeaseId);
    log("emergency including SIGKILL, peer, exit proof and provider stop receipt", Date.now() - requested, "ms");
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
        if (n === 122) {
          assert.ok(Date.now() - pressed > 90_000);
          for (const worker of [b!, c]) {
            const proof = once(worker, "message");
            worker.send({ personal: { companyId: source.companyId, issueId: personal!.job.issueId } });
            log("personal Stop", Date.now() - pressed, "ms later", ...(await proof));
          }
        }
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
      const cancelled = t === stop || t === personal || t === emergency;
      assert.equal(wakes.length, cancelled ? 0 : 1);
      if (cancelled) continue;
      assert.equal(await fs.readFile(path.join(root, `${t.job.agentId}.calls`), "utf8"), `Your program ${t.name} ended, exit code 7, result in ${t.name}.log.\n`);
      const restored = await restoreSaved(db, root, t.job.workspaceId);
      const result = await fs.readFile(path.join(restored.targetDir, `${t.name}.log`), "utf8");
      assert.equal(result, `working\n${t.name}-finished\n`);
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, t.turn.runId));
      assert.deepEqual(run, sealed.find(r => r.id === t.turn.runId));
      log("one call, restored result, unchanged sealed run", t.name, result.trim());
    }
    assert.equal((await db.select().from(sandboxPrograms).where(isNotNull(sandboxPrograms.checkAt))).length, 0);
    const history = await db.select().from(sandboxPrograms);
    assert.equal(history.length, trials.length);
    assert.ok(history.every(job => job.heldFrom && job.releasedAt && job.heldFrom <= job.releasedAt));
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
