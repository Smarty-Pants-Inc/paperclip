// test-budget:allow-standalone-db: one real monitor queue, tool ledger, lease and snapshot history across concurrent controllers.
import { randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import express from "express";
import request from "supertest";
import { agentRoutes } from "../routes/agents.js";
import path from "node:path";
import { and, eq, isNotNull, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agentWakeupRequests, agents, closeRegisteredClients, companies, createDb, environmentLeases, environments, heartbeatRuns, issueComments, issues, nativeRunFinalizations, personStopReceipts, sandboxPrograms } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { replacementPlay } from "./helpers/sandbox-program-replacement.fork.js";
import { daemonScript, finishWriter, fixtureAccess, openProgramController, receiver, restoreSaved, startTurn, stopProvider } from "./helpers/sandbox-program.fork.js";
import { checkSandboxPrograms } from "../services/sandbox-program-checks.fork.js";
import { nextProgramAt, cancelPrograms } from "../services/sandbox-program-stop.fork.js";
import { heartbeatService, type HeartbeatEnvironmentRuntime } from "../services/heartbeat.js";
import { environmentService, toEnvironmentLease } from "../services/environments.js";
import { environmentRuntimeService, type EnvironmentDriverExecuteInput } from "../services/environment-runtime.js";
import { selectNativeSessionResumeRun } from "../services/native-runtime/native-session-resume.js";
import type { PluginWorkerManager } from "../services/plugin-worker-manager.js";
import { emergencyResumeCompany, emergencyStopCompany } from "../services/company-emergency-stop.js";
import { issueService } from "../services/issues.js";
import { createAgentLifecycleEffects } from "../services/agent-lifecycle.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { crossProcessWorkEnabled, startCrossProcessWork } from "../services/cross-process-work.js";
import { deploymentNotifications } from "../services/deployment-notifications.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { registerEnvironmentCleanupWork } from "../services/environment-cleanup-work.js";
import { nextEnvironmentCleanupAt } from "../services/environment-cleanup-state.js";
import { stopWarmSandboxesPastWindow } from "../services/warm-sandbox-expiry.js";

describe.skipIf(process.platform !== "linux")("detached task monitor", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, root: string, db: ReturnType<typeof createDb>;
  let stopController: (() => Promise<void>) | undefined;
  beforeAll(async () => {
    root = await fs.mkdtemp(path.join(os.tmpdir(), "program-"));
    vi.stubEnv("PAPERCLIP_HOME", root);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    vi.stubEnv("PAPERCLIP_STILL_RUNNING", "3:32");
    database = await startEmbeddedPostgresTestDatabase("detached-test-");
    vi.stubEnv("DATABASE_URL", database.connectionString);
    db = createDb(database.connectionString);
    stopController = await openProgramController(db);
  }, 60000);
  afterAll(async () => {
    await stopController?.();
    if (database) await closeRegisteredClients(database.connectionString);
    await database?.cleanup();
    vi.unstubAllEnvs();
    if (root) await fs.rm(root, { recursive: true, force: true });
  });
  const jobs = (issueId: string) => db.select().from(sandboxPrograms).where(and(eq(sandboxPrograms.issueId, issueId), isNotNull(sandboxPrograms.checkAt)));
  const calls = (agentId: string) => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.reason, "issue_monitor_due")));
  const sweep = async (minutes = 1) => checkSandboxPrograms(db, fixtureAccess(db, root), new Date(Date.now() + minutes * 60000));

  it("keeps a held box, publishes bounded output before the extra save and queues one wake on two controllers", async () => {
    const turn = await startTurn(db, root);
    const { issueId, agentId } = turn.box;
    await fs.writeFile(path.join(turn.workspaceRoot, "build.sh"), "printf 'before'; head -c 200000 /dev/zero | tr '\\000' X; echo sentinel; exit 7\n");
    await expect(turn.declare("build")).resolves.toMatchObject({ programStarted: true, replayed: false });
    await expect(turn.declare("build")).resolves.toMatchObject({ replayed: true });
    const [job] = await jobs(issueId);
    expect(job!.deadline.getTime() - job!.createdAt.getTime()).toBe(10800000);
    expect(await nextProgramAt(db)).toBe(job!.checkAt!.getTime());
    await turn.finish();
    const run = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, turn.runId));
    const sealed = await run();
    const a = receiver(db, root), b = receiver(db, root);
    expect(await a.nextIssueMonitorAt()).toBeNull();
    expect((await a.tickIssueMonitors(new Date())).triggered).toBe(0);
    expect((await stopWarmSandboxesPastWindow(db, new Date(Date.now() + 600000))).stopping).toBe(0);
    await Promise.all([sweep(), sweep()]);
    expect((await jobs(issueId))[0]?.outcome).toContain("exit code 7");
    expect(await a.nextIssueMonitorAt()).toBeLessThanOrEqual(Date.now());
    expect(await run()).toEqual(sealed);
    const restored = await restoreSaved(db, root, turn.workspaceId);
    expect(restored.saved).toMatchObject({ dirty: false, writerRunId: null });
    expect(await fs.readFile(path.join(restored.targetDir, "build.log"), "utf8")).toBe("X".repeat(23) + "sentinel\n");
    const [armed] = await jobs(issueId);
    const [scheduled] = await db.select().from(issues).where(eq(issues.id, issueId));
    await Promise.all([a.tickIssueMonitors(new Date()), b.tickIssueMonitors(new Date())]);
    expect(await calls(agentId)).toMatchObject([{ payload: { monitorNotes: "Your program build ended, exit code 7, result in build.log." } }]);
    expect(await jobs(issueId)).toHaveLength(0);
    expect(await nextProgramAt(db)).toBeNull();
    await a.drainActiveRunExecutions();
    const [wake] = await calls(agentId);
    const [received] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake!.runId!));
    expect(received?.contextSnapshot).toMatchObject({ source: "issue.monitor", wakeReason: "issue_monitor_due", serviceName: `still-running:${job!.id}` });
    // Reconstruct a crash immediately after the queue commit, before consumption.
    await db.update(sandboxPrograms).set({ checkAt: armed!.checkAt }).where(eq(sandboxPrograms.id, armed!.id));
    await db.update(issues).set({ executionPolicy: scheduled!.executionPolicy, executionState: scheduled!.executionState,
      monitorNextCheckAt: scheduled!.monitorNextCheckAt, monitorNotes: scheduled!.monitorNotes,
      monitorWakeRequestedAt: new Date(Date.now() - 360000) }).where(eq(issues.id, issueId));
    await b.tickIssueMonitors(new Date());
    await b.drainActiveRunExecutions();
    expect(await jobs(issueId)).toHaveLength(0);
    expect(await calls(agentId)).toHaveLength(1);
    expect(await fs.readFile(path.join(root, `${agentId}.calls`), "utf8")).toBe("Your program build ended, exit code 7, result in build.log.\n");
  }, 20000);

  async function deliver() {
    const queue = receiver(db, root);
    await queue.tickIssueMonitors(new Date());
    await queue.drainActiveRunExecutions();
  }
  it.each(["exit", "timeout", "stop"])("reaps a double-forked daemon on %s", async mode => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "tree.sh"), daemonScript(mode === "exit" ? "exit" : "wait", .05));
    await t.declare("tree", new Date(Date.now() + (mode === "timeout" ? 850 : 5000)).toISOString());
    const [job] = await jobs(t.box.issueId);
    const scratch = path.join(root, t.box.providerLeaseId, "scratch/tree", job!.id);
    const pid = await vi.waitFor(async () => {
      const child = Number(await fs.readFile(path.join(scratch, "daemon"), "utf8"));
      expect(child).toBeGreaterThan(1); return child;
    });
    try {
      if (mode === "stop") {
        const [wrapper] = JSON.parse(await fs.readFile(path.join(scratch, "pid"), "utf8"));
        expect(await fs.realpath(`/proc/${wrapper}/cwd`)).toBe(t.workspaceRoot);
        process.kill(wrapper, "SIGTERM");
      }
      await vi.waitFor(async () => expect(await fs.stat(`/proc/${pid}`).catch(() => null)).toBeNull(), { timeout: 2000 });
      expect(await fs.readFile(path.join(scratch, "exit"), "utf8")).toBe(mode === "exit" ? "7" : mode === "timeout" ? '"timeout"' : '"lost"');
    } finally { await fs.rm(path.join(scratch, "daemon"), { force: true }); }
    await t.finish(); await sweep(); await deliver();
  });
  it.each([true, false])("a changing writer yields on the first refusal for a waiting person, otherwise the second (waiting: %s)", async waiting => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "writer.sh"), daemonScript("write"));
    await Promise.all(Array.from({ length: 180 }, (_, i) => fs.writeFile(path.join(t.workspaceRoot, `file${i}`), "keep")));
    await t.declare("writer", new Date(Date.now() + 10000).toISOString());
    const [job] = await jobs(t.box.issueId);
    const wakeId = randomUUID();
    const { companyId, issueId, agentId } = t.box;
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "automation", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: waiting ? "user" : "agent", requestedByActorId: randomUUID(),
      payload: { issueId, commentId: randomUUID() } });
    await finishWriter(db, t, waiting);
    expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId)))[0]?.status).toBe("deferred_issue_execution");
    const child = Number(await fs.readFile(path.join(root, t.box.providerLeaseId, "scratch/writer", job!.id, "daemon"), "utf8"));
    expect(await fs.stat(`/proc/${child}`).catch(() => null)).toBeNull();
    const saved = await restoreSaved(db, root, t.workspaceId);
    expect(await fs.readFile(path.join(saved.targetDir, "changes"), "utf8")).toContain("changing");
    expect(await calls(t.box.agentId)).toHaveLength(0);
    await sweep(); await deliver();
    expect(await calls(t.box.agentId)).toMatchObject([{ payload: { monitorNotes: expect.stringContaining("task folder while it was being saved") } }]);
  }, 15000);
  it.each(["blocked", "todo"])("keeps a running program through a failed opening and waits while %s", async status => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "later.sh"), 'while [ ! -f go ]; do sleep .02; done; echo complete');
    await t.declare("later", new Date(Date.now() + 10000).toISOString());
    const [job] = await jobs(t.box.issueId);
    const scratch = path.join(root, t.box.providerLeaseId, "scratch", "later", job!.id);
    await t.finish();
    const message = await startTurn(db, root, t.box);
    await message.finish(true);
    await issueService(db).update(t.box.issueId, { status });
    await sweep();
    expect((await jobs(t.box.issueId))[0]?.outcome).toBeNull();
    await stopWarmSandboxesPastWindow(db, new Date(Date.now() + 600000));
    const [held] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, message.leaseId));
    expect(held?.status).toBe("retained");
    await fs.writeFile(path.join(scratch, "go"), "");
    await vi.waitFor(async () => expect(await fs.readFile(path.join(scratch, "exit"), "utf8")).toBe("0"));
    await sweep(3); await deliver();
    expect((await jobs(t.box.issueId))[0]?.outcome).toContain("exit code 0");
    expect(await calls(t.box.agentId)).toHaveLength(0);
    await issueService(db).update(t.box.issueId, { status: "in_progress" });
    await sweep(5); await deliver();
    expect(await calls(t.box.agentId)).toMatchObject([{ payload: { monitorNotes: expect.stringContaining("exit code 0") } }]);
  }, 15000);
  it.each([false, true])("keeps the exact sealed save proof on a replacement computer (extra save: %s)", async extra => {
    expect(await replacementPlay(db, root, extra)).toEqual({
      evidence: { workspacePreserved: true, providerStopped: true }, preserved: true,
    });
  }, 15000);
  it("does not replace a log written by a subsequent turn", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "test.sh"), 'while [ ! -f go ]; do sleep .02; done; echo output');
    await t.declare("test", new Date(Date.now() + 10000).toISOString());
    const [job] = await jobs(t.box.issueId);
    const scratch = path.join(root, t.box.providerLeaseId, "scratch", "test", job!.id);
    await t.finish();
    const message = await startTurn(db, root, t.box);
    await fs.writeFile(path.join(message.workspaceRoot, "test.log"), "newer");
    await fs.writeFile(path.join(scratch, "go"), "");
    await vi.waitFor(async () => expect(await fs.stat(path.join(scratch, "exit"))).toBeTruthy());
    await message.finish(); await sweep(2); await deliver();
    const saved = await restoreSaved(db, root, t.workspaceId);
    expect(await fs.readFile(path.join(saved.targetDir, "test.log"), "utf8")).toBe("newer");
    expect(await calls(t.box.agentId)).toMatchObject([{ payload: { monitorNotes: expect.stringContaining("not replaced") } }]);
  }, 15000);
  it("closes trial admission before the start and at and after the UTC end, without interrupting a prior program", async () => {
    const t = await startTurn(db, root);
    const iso = (time: number) => new Date(time).toISOString().replace(/\.\d{3}Z$/, "Z");
    const now = Date.now(), since = iso(now - 60000), later = iso(now + 60000);
    try {
      process.env.PAPERCLIP_STILL_RUNNING = `3:32:15,since=${later},until=${iso(now+120000)}`;
      await expect(t.declare("early")).resolves.toMatchObject({ programStarted: false, message: expect.stringContaining("not available") });
      process.env.PAPERCLIP_STILL_RUNNING = `3:32:15,since=${since},until=${later}`;
      await fs.writeFile(path.join(t.workspaceRoot, "trial.sh"), "echo trial; exit 7");
      await expect(t.declare("trial")).resolves.toMatchObject({ programStarted: true });
      for (const [i, end] of [iso(Date.now()), iso(now-10000), "2027-02-30T00:00:00Z", "not-a-time"].entries()) {
        process.env.PAPERCLIP_STILL_RUNNING = `3:32:15,until=${end}`;
        await expect(t.declare(`late${i}`)).resolves.toMatchObject({ programStarted: false, message: expect.stringContaining("not available") });
      }
      process.env.PAPERCLIP_STILL_RUNNING = `3:32:15,until=${iso(now-10000)}`;
      await t.finish(); await sweep(); await deliver();
      expect(await calls(t.box.agentId)).toMatchObject([{ payload: { monitorNotes: expect.stringContaining("exit code 7") } }]);
    } finally { process.env.PAPERCLIP_STILL_RUNNING = "3:32"; }
  });
  it("refuses new programs and leaves ordinary monitors and warm expiry unchanged with the switch off", async () => {
    const turn = await startTurn(db, root);
    delete process.env.PAPERCLIP_STILL_RUNNING;
    try {
      await expect(turn.declare("ordinary")).resolves.toMatchObject({ programStarted: false, message: expect.stringContaining("not available") });
      const monitor = { notes: "ordinary", serviceName: "regular", nextCheckAt: new Date(Date.now() + 3600000).toISOString() };
      await expect(turn.authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: { idempotencyKey: "normal", monitor } }))
        .resolves.toMatchObject({ monitor });
      await turn.finish();
      expect(await jobs(turn.box.issueId)).toHaveLength(0);
      await stopWarmSandboxesPastWindow(db, new Date(Date.now() + 600000));
      const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, turn.leaseId));
      expect(lease?.status).toBe("pending_cleanup");
    } finally { process.env.PAPERCLIP_STILL_RUNNING = "3:32"; }
  });
  it.each(["provider", "missing script"])("returns a plain refusal for %s with the ordinary command still usable", async reason => {
    const t = await startTurn(db, root, undefined, true, reason === "provider" ? "refused" : undefined);
    if (reason === "provider") await fs.writeFile(path.join(t.workspaceRoot, "declined.sh"), "echo must-not-run");
    const response = await t.declare("declined");
    expect(response).toMatchObject({ programStarted: false, message: expect.stringMatching(/^[^.]+ordinary command[^.]*\.$/) });
    expect(await jobs(t.box.issueId)).toHaveLength(0);
    const [task] = await db.select().from(issues).where(eq(issues.id, t.box.issueId));
    expect(task?.monitorNextCheckAt).toBeNull();
    expect(task?.executionRunId).toBe(t.runId);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, t.runId));
    expect(run?.status).toBe("running");
    expect(await t.runner.execute({ cwd: t.workspaceRoot, command: "/bin/sh", args: ["-c", "echo ordinary"] }))
      .toMatchObject({ exitCode: 0, stdout: "ordinary\n" });
    await t.finish(); await sweep(); await deliver();
    expect(await calls(t.box.agentId)).toHaveLength(0);
  });
  it("a reply lost after launch is not permission to start another copy", async () => {
    const t = await startTurn(db, root, undefined, true, "lost");
    await fs.writeFile(path.join(t.workspaceRoot, "missing.sh"), "echo finished; exit 7");
    await expect(t.declare("missing")).resolves.toMatchObject({ programStarted: false, message: expect.stringMatching(/do not start another copy/i) });
    expect(await jobs(t.box.issueId)).toHaveLength(1);
    await t.finish(); await sweep(); await deliver();
    expect(await calls(t.box.agentId)).toMatchObject([{ payload: { monitorNotes: expect.stringContaining("exit code 7") } }]);
  });
  it("starts nothing in a sandbox that can't keep the test apart, and leaves no monitor", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "apart.sh"), "echo ran > ran");
    process.env.SANDBOX_PROGRAM_WALL = "impossible";
    try {
      await expect(t.declare("apart")).resolves.toMatchObject({ programStarted: false, message: expect.stringMatching(/apart.*ordinary command/) });
    } finally { delete process.env.SANDBOX_PROGRAM_WALL; }
    expect(await jobs(t.box.issueId)).toHaveLength(0);
    const [job] = await db.select().from(sandboxPrograms).where(eq(sandboxPrograms.issueId, t.box.issueId));
    expect(job).toMatchObject({ outcome: "refused" });
    await expect(fs.stat(path.join(root, t.box.providerLeaseId, "scratch/apart", job!.id, "ran"))).rejects.toMatchObject({ code: "ENOENT" });
    const [task] = await db.select().from(issues).where(eq(issues.id, t.box.issueId));
    expect(task!.monitorNextCheckAt).toBeNull();
    await t.finish();
  });
  it("rejects per-turn, bad names, other tasks and deadlines in the past without registering a program", async () => {
    const cold = await startTurn(db, root, undefined, false);
    await expect(cold.declare("test")).resolves.toMatchObject({ programStarted: false, message: expect.stringMatching(/warm sandbox.*ordinary command/) });
    await cold.finish();
    const turn = await startTurn(db, root);
    for (const name of ["../f", "a/other", "a b", "-c", "a;x", "f.sh", "a\nb", "a$()", "f".repeat(49)]) {
      await expect(turn.declare(name)).resolves.toMatchObject({ programStarted: false, message: expect.stringMatching(/name/) });
    }
    await expect(turn.declare("smoke", new Date(1).toISOString())).resolves.toMatchObject({ programStarted: false, message: expect.stringMatching(/future/) });
    await expect(turn.authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: { taskId: cold.box.issueId,
      idempotencyKey: "other", monitor: { serviceName: "still-running", notes: "test", nextCheckAt: new Date(Date.now() + 60000).toISOString() } } })).resolves.toMatchObject({ programStarted: false });
    expect(await jobs(turn.box.issueId)).toHaveLength(0);
    expect(await jobs(cold.box.issueId)).toHaveLength(0);
    await turn.finish();
  });
  it("invalid limits never run a script or leave a timer", async () => {
    const t = await startTurn(db, root);
    try {
      for (const [i, setting] of ["off", "0", "yes", "", "0:10", "4:2", "1:0", "1:1048577", "1:10.1", "01:1"].entries()) {
        process.env.PAPERCLIP_STILL_RUNNING = setting;
        const name = `disabled${i}`;
        await fs.writeFile(path.join(t.workspaceRoot, `${name}.sh`), "echo unauthorized");
        await expect(t.declare(name)).resolves.toMatchObject({ programStarted: false, message: expect.stringContaining("not available") });
      }
      await t.finish();
      expect(await jobs(t.box.issueId)).toHaveLength(0);
      await expect(fs.stat(path.join(root, t.box.providerLeaseId, "scratch"))).rejects.toMatchObject({ code: "ENOENT" });
    } finally { process.env.PAPERCLIP_STILL_RUNNING = "3:32"; }
  });
  it("starts nothing in an environment that isn't named, and lets an admitted program end", async () => {
    const t = await startTurn(db, root), named = process.env.PAPERCLIP_STILL_RUNNING_ENVIRONMENTS!;
    try {
      const others = named.split(",").filter(id => id !== t.box.environmentId);
      for (const [i, list] of [undefined, "", randomUUID(), others.join(","), `${named},*`, "*"].entries()) {
        if (list === undefined) delete process.env.PAPERCLIP_STILL_RUNNING_ENVIRONMENTS; else process.env.PAPERCLIP_STILL_RUNNING_ENVIRONMENTS = list;
        await fs.writeFile(path.join(t.workspaceRoot, `unnamed${i}.sh`), "echo unauthorized");
        await expect(t.declare(`unnamed${i}`)).resolves.toMatchObject({ programStarted: false, message: expect.stringContaining("not available in this environment") });
      }
      expect(await jobs(t.box.issueId)).toHaveLength(0);
      process.env.PAPERCLIP_STILL_RUNNING_ENVIRONMENTS = ` ${t.box.environmentId.toUpperCase()} , ${randomUUID()}`;
      await fs.writeFile(path.join(t.workspaceRoot, "named.sh"), "echo authorized");
      await expect(t.declare("named")).resolves.toMatchObject({ programStarted: true });
      // Taken off the list afterwards: the result still comes.
      delete process.env.PAPERCLIP_STILL_RUNNING_ENVIRONMENTS;
      await t.finish(); await sweep(); await deliver();
      const saved = await restoreSaved(db, root, t.workspaceId);
      expect(await fs.readFile(path.join(saved.targetDir, "named.log"), "utf8")).toContain("authorized");
      await issueService(db).update(t.box.issueId, { status: "done" }); await sweep(3);
    } finally { process.env.PAPERCLIP_STILL_RUNNING_ENVIRONMENTS = named; }
  });
  it("enforces both configured limits through the tool and saved file", async () => {
    const t = await startTurn(db, root);
    try {
      process.env.PAPERCLIP_STILL_RUNNING = "1:4096";
      await fs.writeFile(path.join(t.workspaceRoot, "test_v2-1.sh"), "head -c 5000 /dev/zero");
      await expect(t.declare("test_v2-1")).resolves.toMatchObject({ programStarted: true });
      await expect(t.declare("next")).resolves.toMatchObject({ programStarted: false, message: expect.stringMatching(/limit/) });
      await t.finish(); await sweep(); await deliver();
      const saved = await restoreSaved(db, root, t.workspaceId);
      expect((await fs.stat(path.join(saved.targetDir, "test_v2-1.log"))).size).toBe(4096);
    } finally { process.env.PAPERCLIP_STILL_RUNNING = "3:32"; }
  });
  it("serializes three finished results through the single monitor and enforces the per-agent bound", async () => {
    const turn = await startTurn(db, root);
    for (const name of ["one", "two", "three"]) {
      await fs.writeFile(path.join(turn.workspaceRoot, `${name}.sh`), `echo ${name}\n`);
      await expect(turn.declare(name)).resolves.toMatchObject({ programStarted: true });
    }
    await expect(turn.declare("four")).resolves.toMatchObject({ programStarted: false, message: expect.stringMatching(/limit/) });
    await sweep(); // a check during the turn cannot save or wake
    expect(await calls(turn.box.agentId)).toHaveLength(0);
    expect((await jobs(turn.box.issueId)).map(j => j.outcome)).toEqual([null, null, null]);
    await turn.finish();
    for (const minutes of [3, 5, 7, 9]) { await sweep(minutes); await deliver(); }
    expect((await calls(turn.box.agentId)).map(w => w.payload?.monitorNotes).sort()).toEqual(["one", "three", "two"].map(n => `Your program ${n} ended, exit code 0, result in ${n}.log.`));
    expect(await jobs(turn.box.issueId)).toHaveLength(0);
  }, 20000);
  it("a new turn during a probe fences the old save, never delaying the new writer", async () => {
    const turn = await startTurn(db, root);
    await fs.writeFile(path.join(turn.workspaceRoot, "fast.sh"), "echo proof\n");
    await turn.declare("fast");
    await turn.finish();
    let next: Awaited<ReturnType<typeof startTurn>> | undefined;
    await checkSandboxPrograms(db, fixtureAccess(db, root, async () => { next = await startTurn(db, root, turn.box); }), new Date(Date.now() + 65000));
    expect(next?.workspaceRoot).toBe(turn.workspaceRoot);
    expect((await jobs(turn.box.issueId))[0]?.outcome).toBeNull();
    await next!.finish();
    await sweep(3);
    await deliver();
    expect(await calls(turn.box.agentId)).toHaveLength(1);
    const restored = await restoreSaved(db, root, turn.workspaceId);
    expect(await fs.readFile(path.join(restored.targetDir, "fast.log"), "utf8")).toBe("proof\n");
  }, 20000);
  it("meters a hold only after the launching turn ends and keeps its history after delivery", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "meter.sh"), "true");
    await t.declare("meter");
    const row = async () => (await db.select().from(sandboxPrograms).where(eq(sandboxPrograms.issueId, t.box.issueId)))[0]!;
    expect((await row()).heldFrom).toBeNull();
    await t.finish();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, t.runId));
    const held = await row();
    expect(held.heldFrom).toEqual(run!.finishedAt);
    expect(held.releasedAt).toBeNull();
    await sweep();
    const ended = await row();
    expect(ended.releasedAt!.getTime()).toBeGreaterThanOrEqual(held.heldFrom!.getTime());
    await deliver();
    expect(await row()).toMatchObject({ heldFrom: held.heldFrom, releasedAt: ended.releasedAt, checkAt: null, claim: null });
    expect(await calls(t.box.agentId)).toHaveLength(1);
  });
  it("trial reservation includes launch time, grace, and concurrent grants on another server, merging one box", async () => {
    const a = await startTurn(db, root);
    const { companyId } = a.box;
    const other = { ...a.box, agentId: randomUUID(), issueId: randomUUID(), providerLeaseId: randomUUID() };
    await db.insert(agents).values({ companyId, id: other.agentId, name: "second", status: "active", adapterType: "process" });
    await db.insert(issues).values({ companyId, id: other.issueId, title: "Second", status: "in_progress", assigneeAgentId: other.agentId });
    await fs.mkdir(path.join(root, other.providerLeaseId, "task"), { recursive: true });
    const b = await startTurn(createDb(database.connectionString), root, other);
    const at = (minutes: number) => new Date(Date.now() + minutes * 60000).toISOString().replace(/\.\d{3}Z$/, "Z");
    try {
      process.env.PAPERCLIP_STILL_RUNNING = `3:64:15,since=${at(-1)},hours=1`;
      for (const t of [a,b]) for (const name of ["tooLong", "one", "two"]) await fs.writeFile(path.join(t.workspaceRoot, `${name}.sh`), "true");
      const replies = await Promise.all([a.declare("one", at(21)), b.declare("one", at(21))]) as { programStarted: boolean }[];
      expect(replies.map(r => r.programStarted).sort()).toEqual([false, true]);
      const winner = replies[0]!.programStarted ? a : b;
      await expect(winner.declare("two", at(45))).resolves.toMatchObject({ programStarted: true });
      await expect(winner.declare("tooLong", at(51))).resolves.toMatchObject({ programStarted: false });
    } finally {
      process.env.PAPERCLIP_STILL_RUNNING = "3:32";
      await a.finish(); await b.finish(); await sweep(); await deliver(); await sweep(3); await deliver();
    }
  });
  it("trial reservation never bills an outage past the provider's last possible end", async () => {
    const t = await startTurn(db, root), now = Date.now(), hour = 3600000;
    const ago = (h: number) => new Date(now - h * hour);
    const since = ago(48).toISOString().replace(/\.\d{3}Z$/, "Z");
    try {
      process.env.PAPERCLIP_STILL_RUNNING = `3:64:15,since=${since},hours=55`;
      await db.insert(sandboxPrograms).values(Array.from({ length: 15 }, (_, i) => ({ ...t.box, workspaceId: randomUUID(),
        provider: "test", pluginId: "stand-in", agentId: randomUUID(), providerLeaseId: randomUUID(), name: `outage${i}`,
        runId: randomUUID(), heldFrom: ago(40), createdAt: ago(40), deadline: ago(37), releasedAt: i % 2 ? ago(1) : null })));
      await fs.writeFile(path.join(t.workspaceRoot, "back.sh"), "true");
      await expect(t.declare("back")).resolves.toMatchObject({ programStarted: true });
    } finally { process.env.PAPERCLIP_STILL_RUNNING = "3:32"; await t.finish(); await sweep(); await deliver(); }
  });
  it("trial hours stop new starts across servers, merging overlapping holds on one computer", async () => {
    const t = await startTurn(db, root);
    const { companyId, issueId, environmentId } = t.box;
    const now = Date.now(), minute = 60000, shared = randomUUID();
    const history = (name: string, providerLeaseId: string, from: number, to?: number) => ({
      companyId, issueId, environmentId, workspaceId: randomUUID(), agentId: randomUUID(), provider: "test", providerLeaseId,
      pluginId: "stand-in", name, runId: randomUUID(), createdAt: new Date(now - (from+1)*minute), heldFrom: new Date(now - from*minute),
      releasedAt: to === undefined ? null : new Date(now - to*minute), outcome: to === undefined ? null : "done",
      deadline: new Date(now + 600000), checkAt: to === undefined ? new Date(now + 1200000) : null });
    const peer = createDb(database.connectionString);
    try {
      // Starts before the trial are clipped. 90m + 60m on one computer
      // overlap and cost 90m, not 150. The second computer adds 35m.
      const since = new Date(now - 90*minute).toISOString().replace(/\.\d{3}Z$/, "Z");
      process.env.PAPERCLIP_STILL_RUNNING = `3:64:15,since=${since},hours=3`;
      await db.insert(sandboxPrograms).values([history("old", shared, 110, 10), history("running", shared, 60)]);
      await fs.writeFile(path.join(t.workspaceRoot, "allowed.sh"), "echo allowed");
      await fs.writeFile(path.join(t.workspaceRoot, "closed.sh"), "true");
      // Includes 20m to the running box's outer bound and 60m for the new grant.
      const request = new Date(now + 50*minute).toISOString();
      await expect(t.declare("allowed", request)).resolves.toMatchObject({ programStarted: true });
      await t.finish();
      await peer.insert(sandboxPrograms).values(history("other", randomUUID(), 35));
      const next = await startTurn(peer, root, t.box);
      await expect(next.declare("closed", request)).resolves.toMatchObject({ programStarted: false, message: expect.stringContaining("not available") });
      await next.finish();
      await sweep(); await deliver();
      expect(await calls(t.box.agentId)).toMatchObject([{ payload: { monitorNotes: expect.stringContaining("exit code 0") } }]);
    } finally {
      process.env.PAPERCLIP_STILL_RUNNING = "3:32";
      await db.delete(sandboxPrograms).where(eq(sandboxPrograms.companyId, companyId));
      await peer.$client.end();
    }
  }, 15000);
  it("serializes the last company place on two connections and counts computers, not scripts", async () => {
    const a = await startTurn(db, root);
    const { companyId } = a.box;
    const other = { ...a.box, agentId: randomUUID(), issueId: randomUUID(), providerLeaseId: randomUUID() };
    await db.insert(agents).values({ companyId, id: other.agentId, name: "second", status: "active", adapterType: "process" });
    await db.insert(issues).values({ companyId, id: other.issueId, title: "Second", status: "in_progress", assigneeAgentId: other.agentId });
    await fs.mkdir(path.join(root, other.providerLeaseId, "task"), { recursive: true });
    const peer = createDb(database.connectionString);
    try {
      const b = await startTurn(peer, root, other);
      process.env.PAPERCLIP_STILL_RUNNING = "3:64:1";
      for (const t of [a,b]) for (const name of ["start", "another"]) await fs.writeFile(path.join(t.workspaceRoot, `${name}.sh`), "true");
      const replies = await Promise.all([a.declare("start"), b.declare("start")]) as { programStarted: boolean; message?: string }[];
      expect(replies.map(r => r.programStarted).sort()).toEqual([false, true]);
      const [winner, refused] = replies[0]!.programStarted ? [a,b] as const : [b,a] as const;
      expect(replies.find(r => !r.programStarted)?.message).toMatch(/run it in your turn, or try again later/i);
      expect(await jobs(refused.box.issueId)).toHaveLength(0);
      await expect(winner.declare("another")).resolves.toMatchObject({ programStarted: true });
      await winner.finish(); await sweep();
      await expect(refused.declare("another")).resolves.toMatchObject({ programStarted: true });
      await refused.finish();
      for (const minute of [3, 5, 7]) { await sweep(minute); await deliver(); }
    } finally { process.env.PAPERCLIP_STILL_RUNNING = "3:32"; await peer.$client.end(); }
  }, 15000);
  it("defaults to fifteen distinct held computers, scoped to the company", async () => {
    const t = await startTurn(db, root), other = await startTurn(db, root);
    const { companyId, issueId, environmentId } = t.box;
    const holds = Array.from({ length: 15 }, (_, i) => ({ companyId, issueId, environmentId, workspaceId: randomUUID(), agentId: randomUUID(),
      provider: "test", providerLeaseId: randomUUID(), pluginId: "stand-in", name: `case${i}`, runId: randomUUID(),
      deadline: new Date(Date.now() + 600000), checkAt: new Date(Date.now() + 60000) }));
    await db.insert(sandboxPrograms).values(holds);
    try {
      for (const turn of [t, other]) await fs.writeFile(path.join(turn.workspaceRoot, "next.sh"), "true");
      await expect(t.declare("next")).resolves.toMatchObject({ programStarted: false, message: expect.stringContaining("run it in your turn") });
      await expect(other.declare("next")).resolves.toMatchObject({ programStarted: true });
    } finally { await db.delete(sandboxPrograms).where(eq(sandboxPrograms.companyId, companyId)); }
    await t.finish(); await other.finish(); await sweep(); await deliver();
  });
  it("caps every later deadline at three hours from the first extension in that turn", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "early.sh"), "true");
    await fs.writeFile(path.join(t.workspaceRoot, "later.sh"), "true");
    await t.declare("early"); await t.declare("later");
    const holds = await jobs(t.box.issueId);
    expect(holds).toHaveLength(2);
    expect(new Set(holds.map(p => p.deadline.getTime())).size).toBe(1);
    await t.finish(); await sweep(); await deliver(); await sweep(3); await deliver();
  });
  it.each([
    { starts: [0, 3, 6, 9], spent: 3, now: 12, first: 24 },
    { starts: [0, 0, 0, 3], spent: 3, now: 4, first: 24 },
    { starts: [0, 0, 0, 1], spent: 2.5, now: 10, first: 22 },
  ])("gives the first fitting hour for $starts without a new launch", async ({ starts, spent, now, first }) => {
    const t = await startTurn(db, root);
    const { companyId, issueId, agentId } = t.box;
    const h = 3600000, origin = Date.now() - now * h;
    for (const start of starts) {
      const at = origin + start*h;
      await db.insert(activityLog).values({ companyId, actorType: "agent", actorId: agentId, entityType: "issue", entityId: issueId,
        action: "issue.monitor_scheduled", createdAt: new Date(at), details: { serviceName: `still-running:${randomUUID()}`,
          programStartMs: at, programDeadline: new Date(at + spent*h).toISOString() } });
    }
    await expect(t.declare("bounded")).resolves.toMatchObject({ programStarted: false, message: expect.stringContaining(new Date(origin + first*h).toISOString()) });
    expect(await jobs(issueId)).toHaveLength(0);
    await t.finish();
  });
  it("charges overlapping programs and earlier turns on the task even after delivery, with a rolling retry hour", async () => {
    const t = await startTurn(db, root);
    const { companyId, issueId, agentId } = t.box;
    const hour = 3600000, now = Math.floor(Date.now() / 1000) * 1000;
    // Nine hours charged by three concurrent programs. Two hours ending
    // 23 hours ago contribute only the hour still in the rolling window.
    for (const [start, end] of [[-4,-1],[-4,-1],[-4,-1],[-25,-23]] as const) {
      await db.insert(activityLog).values({ companyId, actorType: "agent", actorId: agentId, entityType: "issue", entityId: issueId,
        action: "issue.monitor_scheduled", createdAt: new Date(now + start * hour), details: {
          serviceName: `still-running:${randomUUID()}`, programStartMs: now + start * hour, programDeadline: new Date(now + end * hour).toISOString() } });
    }
    // The old hour drops away as this 3h request runs. No midnight reset.
    await fs.writeFile(path.join(t.workspaceRoot, "fourth.sh"), "true");
    await expect(t.declare("fourth")).resolves.toMatchObject({ programStarted: true });
    await expect(t.declare("fifth")).resolves.toMatchObject({ programStarted: false, message: expect.stringMatching(/12 hours.*24.*try.*\d{4}-\d\d-\d\dT/i) });
    expect(await jobs(issueId)).toHaveLength(1);
    await t.finish(); await sweep(); await deliver();
    // A confirmed early exit returns the unused reservation. Agent notes
    // and guest-supplied timestamps cannot shorten the charge.
    const next = await startTurn(db, root, t.box);
    await fs.writeFile(path.join(next.workspaceRoot, "short.sh"), "true");
    await expect(next.declare("short", new Date(Date.now() + hour).toISOString())).resolves.toMatchObject({ programStarted: true });
    await next.finish(); await sweep(3); await deliver();
  }, 15000);
  it("admits a person's ordinary comment while a program holds the box", async () => {
    const t = await startTurn(db, root);
    const { companyId, issueId, agentId } = t.box;
    await fs.writeFile(path.join(t.workspaceRoot, "note.sh"), 'while [ ! -f go ]; do sleep .02; done; echo done');
    await t.declare("note", new Date(Date.now() + 20000).toISOString()); await t.finish();
    const [company] = await db.select().from(companies).where(eq(companies.id, companyId));
    const user = company!.defaultResponsibleUserId!, commentId = randomUUID();
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorUserId: user, body: "A message" });
    const h = receiver(db, root);
    const follow = await h.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId, commentId }, contextSnapshot: { issueId, taskId: issueId, commentId, wakeReason: "issue_commented" },
      requestedByActorType: "user", requestedByActorId: user });
    await h.drainActiveRunExecutions();
    expect(follow?.id).toBeTruthy();
    const [job] = await jobs(issueId);
    expect(job?.outcome).toBeNull();
    const scratch = path.join(root, t.box.providerLeaseId, "scratch/note", job!.id);
    await fs.writeFile(path.join(scratch, "go"), "");
    await vi.waitFor(async () => expect(await fs.stat(path.join(scratch, "exit"))).toBeTruthy());
    await sweep(); await deliver();
    expect(await calls(agentId)).toHaveLength(1);
  });
  it("cannot publish a superseded claim after another controller saved and queued", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "once.sh"), "echo once");
    await t.declare("once"); await t.finish();
    let reclaimed = false;
    await checkSandboxPrograms(db, fixtureAccess(db, root, async () => {
      await sweep(3); await deliver(); reclaimed = true;
    }), new Date(Date.now() + 61000));
    expect(reclaimed).toBe(true);
    await deliver();
    expect(await calls(t.box.agentId)).toHaveLength(1);
    expect(await jobs(t.box.issueId)).toHaveLength(0);
  });
  it("releases a finished program without stealing an unrelated timer's place", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "timer.sh"), "echo ready");
    await t.declare("timer");
    await t.authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: { idempotencyKey: "other-timer",
      monitor: { serviceName: "other", notes: "another obligation", nextCheckAt: new Date(Date.now() + 7200000).toISOString() } } });
    await t.finish(); await sweep();
    expect((await jobs(t.box.issueId))[0]?.outcome).toContain("exit code 0");
    const [task] = await db.select().from(issues).where(eq(issues.id, t.box.issueId));
    expect(task?.monitorNotes).toBe("another obligation");
    // One page at a time, oldest first: the cases before this one left idle boxes behind.
    for (let page = 0; page < 3; page++) await stopWarmSandboxesPastWindow(db, new Date(Date.now() + 600000));
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, t.leaseId));
    expect(lease?.status).toBe("pending_cleanup");
    await issueService(db).update(t.box.issueId, { status: "done" }); await sweep(3);
  });
  it.each([false, true])("shared folder gives way to the second task's save, takeover already reported: %s", async reported => {
    const a = await startTurn(db, root);
    await fs.writeFile(path.join(a.workspaceRoot, "busy.sh"), `while [ ! -f go ]; do sleep .02; done\n${daemonScript("write")}`);
    await a.declare("busy"); await a.finish();
    const [job] = await jobs(a.box.issueId);
    const scratch = path.join(root, a.box.providerLeaseId, "scratch/busy", job!.id);
    try {
      const [task] = await db.insert(issues).values({ companyId: a.box.companyId, title: "B", status: "in_progress",
        assigneeAgentId: a.box.agentId, executionWorkspaceId: a.workspaceId }).returning();
      const b = await startTurn(db, root, { ...a.box, issueId: task!.id });
      expect(b.workspaceId).toBe(a.workspaceId);
      await Promise.all(Array.from({ length: 180 }, (_, i) => fs.writeFile(path.join(b.workspaceRoot, `file${i}`), "keep")));
      if (reported) { await sweep(); await deliver(); }
      await fs.writeFile(path.join(scratch, "go"), "");
      await vi.waitFor(async () => expect((await fs.stat(path.join(b.workspaceRoot, "changes"))).size).toBeGreaterThan(0));
      await finishWriter(db, b);
      expect(await fs.readFile(path.join(scratch, "exit"), "utf8")).toBe('"changed"');
      const restored = await restoreSaved(db, root, b.workspaceId);
      expect(await fs.readFile(path.join(restored.targetDir, "changes"), "utf8")).toContain("line changing");
      await sweep(3); await deliver();
    } finally { await fs.writeFile(path.join(scratch, "yield"), ""); }
  }, 20000);
  it("never claims a program stopped when another task took over its computer", async () => {
    const t = await startTurn(db, root);
    const { companyId, agentId, environmentId, providerLeaseId } = t.box;
    await fs.writeFile(path.join(t.workspaceRoot, "taken.sh"), 'echo $$ > shell; while [ ! -f go ]; do sleep .02; done');
    await t.declare("taken", new Date(Date.now() + 10000).toISOString()); await t.finish();
    const [job] = await jobs(t.box.issueId);
    const scratch = path.join(root, providerLeaseId, "scratch/taken", job!.id);
    const [task] = await db.insert(issues).values({ companyId, title: "Another", status: "in_progress", assigneeAgentId: agentId,
      executionWorkspaceId: t.workspaceId }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, nativeIssueId: task!.id, status: "running" }).returning();
    const next = await environmentService(db).acquireLease({ companyId, issueId: task!.id, environmentId, heartbeatRunId: run!.id,
      provider: "test", providerLeaseId, executionWorkspaceId: t.workspaceId, replacesReusableLeaseId: t.leaseId, leasePolicy: "reuse_by_environment",
      metadata: { agentId, driver: "sandbox", pluginId: "stand-in", provider: "test" } });
    try {
      const target = vi.fn(async () => null);
      await checkSandboxPrograms(db, { target }, new Date(Date.now() + 61000)); await deliver();
      process.kill(Number(await fs.readFile(path.join(scratch, "shell"), "utf8")), 0);
      expect(target).not.toHaveBeenCalled();
      expect(await calls(agentId)).toMatchObject([{ payload: { monitorNotes: expect.stringContaining("another task") } }]);
      expect((await environmentService(db).getLeaseById(next.id))?.status).toBe("active");
    } finally {
      await fs.writeFile(path.join(scratch, "go"), "");
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
      await environmentService(db).releaseLease(next.id, "retained", { cleanupStatus: "success" });
    }
  });
  it.each(["task", "agent", "company"])("a %s pause cancels the result but Resume gets a named interruption", async scope => {
    const t = await startTurn(db, root);
    const { companyId, agentId, issueId } = t.box;
    await fs.writeFile(path.join(t.workspaceRoot, "held.sh"), "echo ready");
    await t.declare("held"); await t.finish();
    const actor = { actorType: "system" as const, actorId: "fixture" };
    const tree = issueTreeControlService(db);
    const hold = scope === "task" ? await tree.createHold(companyId, issueId, { mode: "pause", actor }) : null;
    if (scope === "agent") await db.transaction(async tx => {
      await createAgentLifecycleEffects().beforeStatusChange(tx as unknown as typeof db, companyId, agentId, "active", "paused");
      await tx.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
    });
    if (scope === "company") await emergencyStopCompany(db, companyId, { actor });
    await sweep(); await deliver();
    expect(await calls(agentId)).toHaveLength(0);
    if (hold) await tree.releaseHold(companyId, issueId, hold.hold.id, { actor });
    if (scope === "agent") await db.update(agents).set({ status: "active" }).where(eq(agents.id, agentId));
    if (scope === "company") await emergencyResumeCompany(db, companyId, { actor });
    await deliver(); await deliver();
    expect(await calls(agentId)).toMatchObject([{ payload: { monitorNotes: expect.stringMatching(/held.*pause/) } }]);
  }, 15000);
  it("pause names all three, preserves saved evidence and ends the writer even under a new turn", async () => {
    const t = await startTurn(db, root);
    for (const name of ["saved", "pending", "slow"]) {
      await fs.writeFile(path.join(t.workspaceRoot, `${name}.sh`), name === "saved" ? "exit 7" : "sleep 60");
      await t.declare(name);
    }
    await t.finish(); await sweep();
    const { companyId, issueId, agentId, providerLeaseId } = t.box;
    const rows = await jobs(issueId);
    expect(rows.find(r => r.name === "saved")?.outcome).toContain("exit code 7");
    const tree = issueTreeControlService(db), actor = { actorType: "system" as const, actorId: "fixture" };
    const hold = await tree.createHold(companyId, issueId, { mode: "pause", actor });
    await tree.releaseHold(companyId, issueId, hold.hold.id, { actor });
    const next = await startTurn(db, root, t.box);
    await sweep();
    for (const row of rows) expect(await fs.stat(path.join(root, providerLeaseId, "scratch", row.name, row.id, "exit"))).toBeTruthy();
    await next.finish(); await sweep(3); await deliver(); await deliver();
    const notices = await calls(agentId);
    expect(notices).toHaveLength(1);
    for (const text of ["saved.log", "exit code 7", "pending", "slow"]) expect(notices[0]?.payload?.monitorNotes).toContain(text);
  }, 15000);
  it("a pause during switch-off leaves a resume notice rather than an unmonitored task", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "hold.sh"), "true");
    await t.declare("hold"); await t.finish();
    const { companyId, issueId, agentId } = t.box;
    const tree = issueTreeControlService(db), actor = { actorType: "system" as const, actorId: "fixture" };
    delete process.env.PAPERCLIP_STILL_RUNNING;
    try {
      const hold = await tree.createHold(companyId, issueId, { mode: "pause", actor });
      await sweep(); await deliver();
      expect(await calls(agentId)).toHaveLength(0);
      await tree.releaseHold(companyId, issueId, hold.hold.id, { actor });
      await deliver(); await deliver();
      expect(await calls(agentId)).toMatchObject([{ payload: { monitorNotes: expect.stringMatching(/hold.*pause/) } }]);
    } finally { process.env.PAPERCLIP_STILL_RUNNING = "3:32"; }
  });
  it("switch-off keeps an already saved result", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "saved.sh"), "exit 7");
    await t.declare("saved"); await t.finish(); await sweep();
    expect((await jobs(t.box.issueId))[0]?.outcome).toContain("exit code 7");
    delete process.env.PAPERCLIP_STILL_RUNNING;
    try {
      await sweep(); await deliver(); await deliver();
      expect(await calls(t.box.agentId)).toMatchObject([{ payload: { monitorNotes: expect.stringContaining("exit code 7, result in saved.log") } }]);
    } finally { process.env.PAPERCLIP_STILL_RUNNING = "3:32"; }
  });
  it("a person clearing the program monitor cancels the test without offering automatic recovery", async () => {
    const t = await startTurn(db, root);
    const { companyId, issueId } = t.box;
    await fs.writeFile(path.join(t.workspaceRoot, "clear.sh"), "true");
    await t.declare("clear"); await t.finish();
    const [company] = await db.select().from(companies).where(eq(companies.id, companyId));
    await issueService(db).update(issueId, { actorUserId: company!.defaultResponsibleUserId!, executionPolicy: null,
      monitorNextCheckAt: null, monitorNotes: null });
    await sweep();
    expect(await jobs(issueId)).toHaveLength(0);
    expect(await receiver(db, root).reconcileStrandedAssignedIssues({ companyId, issueId, skipRelatedRecovery: true }))
      .toMatchObject({ operatorCancelExempted: 1 });
  });
  async function press(t: Awaited<ReturnType<typeof startTurn>>) {
    const { companyId } = t.box;
    const [company] = await db.select().from(companies).where(eq(companies.id, companyId));
    const userId = company!.defaultResponsibleUserId!;
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: true };
      next();
    });
    app.use("/api", agentRoutes(db, {}));
    await request(app).post(`/api/heartbeat-runs/${t.runId}/cancel`).send({}).expect(200);
    return userId;
  }
  it.each(["productive", "assigned"])("personal Stop leaves no %s recovery wake when cleanup removes the monitor", async lane => {
    const t = await startTurn(db, root);
    const { companyId, issueId, agentId } = t.box;
    await fs.writeFile(path.join(t.workspaceRoot, "cancel.sh"), "true");
    await t.declare("cancel"); await t.finish();
    // Productive recovery runs immediately. Independently exercise assigned
    // work with a finish older than its 90s grace (also clocked in the play).
    const ended = new Date(Date.now() - (lane === "assigned" ? 95000 : 0));
    await db.update(heartbeatRuns).set({ createdAt: ended, startedAt: ended, finishedAt: ended, issueId,
      livenessState: "advanced" }).where(eq(heartbeatRuns.id, t.runId));
    const other = createDb(database.connectionString);
    const h = receiver(other, root);
    const scope = { companyId, issueId };
    const wakes = () => other.select({ reason: agentWakeupRequests.reason }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.companyId, companyId));
    const recover = async () => {
      const result = lane === "productive"
        ? await h.reconcileStrandedAssignedIssues({ ...scope, skipRelatedRecovery: true })
        : (await h.checkAssignedWorkInvariant(scope))?.verdict;
      await h.drainActiveRunExecutions();
      expect(await wakes()).toEqual([]);
      return result;
    };
    expect(await recover()).toMatchObject(lane === "productive" ? { continuationRequeued: 0 } : { intent: "scheduled_monitor" });
    const user = await press(t);
    await sweep();
    const [task] = await other.select().from(issues).where(eq(issues.id, issueId));
    expect(task).toMatchObject({ status: "in_progress", monitorNextCheckAt: null });
    expect(await wakes()).toEqual([]);
    expect(await recover()).toMatchObject(lane === "productive" ? { operatorCancelExempted: 1 } : { reason: "user_stop" });
    const commentId = randomUUID();
    await other.insert(issueComments).values({ id: commentId, companyId, issueId, authorUserId: user, body: "Continue" });
    await h.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId, commentId }, contextSnapshot: { issueId, taskId: issueId, commentId, wakeReason: "issue_commented" },
      requestedByActorType: "user", requestedByActorId: user });
    await h.drainActiveRunExecutions();
    expect(await wakes()).toEqual([{ reason: "issue_commented" }]);
  });
  it("Stop on the launching turn after a message fences the last finished borrower too", async () => {
    const t = await startTurn(db, root);
    const { companyId, issueId } = t.box;
    await fs.writeFile(path.join(t.workspaceRoot, "between.sh"), "true");
    await t.declare("between"); await t.finish();
    const latest = await startTurn(db, root, t.box);
    await latest.finish();
    await db.update(heartbeatRuns).set({ livenessState: "advanced", issueId }).where(eq(heartbeatRuns.id, latest.runId));
    await press(t); await sweep();
    const h = receiver(db, root);
    const recovered = await h.reconcileStrandedAssignedIssues({ companyId, issueId, skipRelatedRecovery: true });
    await h.drainActiveRunExecutions();
    expect(recovered).toMatchObject({ operatorCancelExempted: 1, continuationRequeued: 0 });
  });
  it.each(["person", "task", "agent", "cancel", "reassign"])("%s Stop reaps the whole tree before sleep", async scope => {
    const t = await startTurn(db, root);
    const { companyId, agentId, issueId } = t.box;
    await fs.writeFile(path.join(t.workspaceRoot, "tree.sh"), daemonScript("wait", .05));
    await t.declare("tree"); await t.finish();
    const [job] = await jobs(issueId);
    const scratch = path.join(root, t.box.providerLeaseId, "scratch/tree", job!.id);
    const daemon = await vi.waitFor(async () => Number(await fs.readFile(path.join(scratch, "daemon"), "utf8")));
    const [wrapper] = JSON.parse(await fs.readFile(path.join(scratch, "pid"), "utf8"));
    const actor = { actorType: "system" as const, actorId: "fixture" };
    try {
      process.kill(daemon, 0);
      const at = Date.now();
      if (scope === "person") await press(t);
      if (scope === "task" || scope === "cancel") await issueTreeControlService(db).createHold(companyId, issueId, { mode: scope === "task" ? "pause" : "cancel", actor });
      if (scope === "agent") await db.transaction(async tx => {
        await createAgentLifecycleEffects().beforeStatusChange(tx as unknown as typeof db, companyId, agentId, "active", "paused");
        await tx.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
      });
      if (scope === "reassign") await issueService(db).update(issueId, { assigneeAgentId: null, status: "todo" });
      const other = createDb(database.connectionString);
      await Promise.all([sweep(), checkSandboxPrograms(other, fixtureAccess(other, root))]);
      const [lease] = await other.select().from(environmentLeases).where(eq(environmentLeases.id, t.leaseId));
      expect(lease?.status).toBe("pending_cleanup");
      expect(await fs.stat(`/proc/${daemon}`).catch(() => null)).toBeNull();
      expect(await fs.stat(`/proc/${wrapper}`).catch(() => null)).toBeNull();
      expect(await fs.stat(path.join(scratch, "exit"))).toBeTruthy();
      console.info(`Stop ${scope} to reaped tree and stop-only handoff: ${Date.now() - at}ms`);
    } finally {
      await fs.rm(path.join(scratch, "daemon"), { force: true });
      await fs.writeFile(path.join(scratch, "yield"), "");
    }
  });
  it.each(["not sent", "reboot", "killed", "exit"])("a message after personal Stop: %s", async mode => {
    const provider = await stopProvider(db);
    const created: string[] = [], resumed: string[] = [], stopped: string[] = [], looks: string[] = [];
    let original = "";
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: {
      isRunning: (id: string) => id === provider.pluginId,
      getWorker: () => ({ supportedMethods: ["environmentAcquireLease", "environmentResumeLease", "environmentExecute",
        "environmentStopLease", "environmentDestroyLease", "environmentReleaseLease"] }),
      async call(_id: string, method: string, input: EnvironmentDriverExecuteInput & { providerLeaseId: string }) {
        if (method === "environmentExecute") {
          looks.push(input.lease.providerLeaseId!);
          const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, input.lease.providerLeaseId!));
          const target = await fixtureAccess(db, root).target(lease!);
          return target.runner!.execute({ command: input.command, args: input.args, cwd: input.cwd, bypassSession: input.bypassSession, timeoutMs: input.timeoutMs });
        }
        if (method === "environmentStopLease") { stopped.push(input.providerLeaseId); return { providerLeaseId: input.providerLeaseId, state: "stopped" }; }
        if (!["environmentAcquireLease", "environmentResumeLease"].includes(method)) throw new Error(method);
        const id = method === "environmentAcquireLease" ? created.length ? randomUUID() : original : input.providerLeaseId;
        (method === "environmentAcquireLease" ? created : resumed).push(id);
        const remoteCwd = path.join(root, id, "task");
        await fs.mkdir(remoteCwd, { recursive: true });
        return { providerLeaseId: id, metadata: { remoteCwd, provider: "test" } };
      },
    } as unknown as PluginWorkerManager });
    const t = await startTurn(db, root, undefined, true, mode === "not sent" ? "notSent" : undefined,
      box => { original = box.providerLeaseId; return runtime; });
    const { companyId, issueId, agentId, environmentId } = t.box;
    const environment = (await environmentService(db).getById(environmentId))!;
    await fs.writeFile(path.join(t.workspaceRoot, "work.sh"), mode === "killed" ? "while [ ! -e finish ]; do sleep .05; done" : "true");
    await t.declare("work"); await t.finish();
    const [job] = await jobs(issueId);
    const dir = path.join(root, original, "scratch/work", job!.id);
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, t.runId));
    const session = randomUUID(), checkpoint = { fixture: randomUUID() };
    await db.update(heartbeatRuns).set({ nativeSessionId: session, runnerProfileJson: { ...source!.runnerProfileJson, sessionCheckpoint: checkpoint } })
      .where(eq(heartbeatRuns.id, t.runId));
    if (mode === "not sent") expect(await fs.stat(dir).catch(() => null)).toBeNull();
    else if (mode === "killed") {
      const [pid] = JSON.parse(await fs.readFile(path.join(dir, "pid"), "utf8"));
      process.kill(pid, "SIGKILL");
      await vi.waitFor(async () => expect(await fs.stat(`/proc/${pid}`).catch(() => null)).toBeNull());
    } else {
      await vi.waitFor(async () => expect(await fs.stat(path.join(dir, "exit"))).toBeTruthy());
      if (mode === "reboot") await fs.rm(path.join(dir, "exit"));
    }
    try {
      const user = await press(t);
      // Lose the first exec reply, not its side effects. A second look must
      // recognize the never-launched tombstone or the old boot again.
      const first: string[] = [];
      await checkSandboxPrograms(db, { async target(row) {
        const target = await fixtureAccess(db, root).target(row);
        return { ...target, runner: { ...target.runner!, async execute(input) {
          first.push((await target.runner!.execute(input)).stdout.trim());
          throw new Error("lost interrupt reply");
        } } };
      } });
      const claim = await runtime.claimPredecessorStopOnly({ companyId, leaseId: t.leaseId, heartbeatRunId: t.runId });
      expect(claim).toBeTruthy();
      expect(await runtime.confirmClaimedStopOnly(claim!, { deadlineAt: Date.now() + 10000 })).toBe(true);
      expect(stopped).toEqual([original]);
      if (mode === "reboot") {
        // Now restore the same disk (still no exit) under a different boot.
        const saved = JSON.parse(await fs.readFile(path.join(dir, "pid"), "utf8"));
        saved[2] = randomUUID();
        await fs.writeFile(path.join(dir, "pid"), JSON.stringify(saved));
      }
      const received: unknown[] = [], failures: string[] = [];
      const h = heartbeatService(db, { async beforeRunAttempt(id) {
        try {
          const { lease } = await runtime.acquireRunLease({ companyId, issueId, agentId, heartbeatRunId: id, environment,
            adapterType: "paperclip_runner", warmRunnerIdleTimeoutMs: 60000,
            persistedExecutionWorkspace: { id: t.workspaceId, mode: "isolated_workspace" } });
          const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, t.runId));
          const previous = selectNativeSessionResumeRun({ companyId, issueId, agentId, currentRunId: id, normalizedSessionId: session,
            beforeCreatedAt: new Date(), providerEvidenceRunIds: new Set([t.runId]), runs });
          const [message] = await db.select({ body: issueComments.body }).from(heartbeatRuns).innerJoin(issueComments,
            eq(issueComments.id, sql`(${heartbeatRuns.contextSnapshot}->>'commentId')::uuid`)).where(eq(heartbeatRuns.id, id));
          received.push({ body: message?.body, computer: lease.providerLeaseId, checkpoint: previous?.runnerProfileJson?.sessionCheckpoint });
          await environmentService(db).releaseLease(lease.id, "retained", { cleanupStatus: "success" });
        } catch (error) { failures.push(String(error)); }
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, id));
        await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.executionRunId, id));
      } });
      for (const body of ["Are you there?", "Continue"]) {
        const commentId = randomUUID();
        await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorUserId: user, body });
        await h.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user",
          requestedByActorId: user, payload: { issueId, commentId }, contextSnapshot: { issueId, taskId: issueId, commentId, wakeReason: "issue_commented" } });
        await h.drainActiveRunExecutions();
        if (body === "Are you there?" && mode === "killed" && !failures.length) {
          // The earlier stop receipt is stale. Exercise the pending stop
          // between messages, without destroying the old harness disk.
          const old = await environmentService(db).getLeaseById(t.leaseId);
          expect(old).toMatchObject({ status: "pending_cleanup", metadata: { sandboxStopAndRetain: { sandboxProgramCancelled: true } } });
          const again = await runtime.claimPredecessorStopOnly({ companyId, leaseId: t.leaseId, heartbeatRunId: t.runId });
          expect(await runtime.confirmClaimedStopOnly(again!, { deadlineAt: Date.now() + 10000 })).toBe(true);
          expect(stopped).toEqual([original, original]);
        }
      }
      console.info("after Stop", mode, { first, failures, created, resumed, looks });
      expect(failures).toEqual([]);
      expect(created).toHaveLength(mode === "killed" ? 2 : 1);
      expect(resumed).toEqual([original, created.at(-1)]);
      expect(received).toEqual(["Are you there?", "Continue"].map(body => ({ body, computer: created.at(-1), checkpoint })));
      expect(looks).toEqual(mode === "killed" ? [original, original] : [original]);
      expect(first).toEqual([mode === "killed" || mode === "reboot" ? "orphaned" : "ended"]);
    } finally {
      if (mode === "killed") await fs.writeFile(path.join(dir, "finish"), "");
    }
  }, 20000);
  it("an unconfirmed Stop blocks reuse until the first provider exec on resume proves exit", async () => {
    const t = await startTurn(db, root);
    const { issueId, providerLeaseId, environmentId } = t.box;
    await fs.writeFile(path.join(t.workspaceRoot, "left.sh"), "echo $$ > shell; sleep 60");
    await t.declare("left"); await t.finish();
    const [job] = await jobs(issueId);
    const scratch = path.join(root, providerLeaseId, "scratch/left", job!.id);
    const shell = Number(await fs.readFile(path.join(scratch, "shell"), "utf8"));
    const other = createDb(database.connectionString);
    const history = async () => (await other.select().from(sandboxPrograms).where(eq(sandboxPrograms.id, job!.id)))[0]!;
    try {
      await press(t);
      const at = Date.now();
      await checkSandboxPrograms(other, { target: () => new Promise(() => {}) });
      expect(Date.now() - at).toBeLessThan(4000);
      expect(await history()).toMatchObject({ checkAt: null, outcome: "cancelled: exit unconfirmed" });
      process.kill(shell, 0);
      const [pending] = await other.select().from(environmentLeases).where(eq(environmentLeases.id, t.leaseId));
      const environment = (await environmentService(other).getById(environmentId))!;
      const target = await fixtureAccess(other, root).target(pending!);
      const steps: string[] = [];
      let available = false;
      const runtime = environmentRuntimeService(other, { pluginWorkerManager: {
        isRunning: () => true, getWorker: () => ({ supportedMethods: ["environmentResumeLease", "environmentStopLease", "environmentExecute"] }),
        async call(id: string, method: string, input: Parameters<typeof t.runner.execute>[0]) {
          expect(id).toBe("stand-in"); steps.push(method);
          if (method === "environmentResumeLease") return { providerLeaseId };
          if (!available) throw new Error("offline");
          return target.runner!.execute(input);
        },
      } as unknown as PluginWorkerManager });
      const resume = () => runtime.resumeRunLease({ environment, lease: toEnvironmentLease(pending!) });
      await expect(resume()).rejects.toThrow(/exit unconfirmed/);
      expect((await history()).outcome).toContain("unconfirmed");
      available = true;
      await expect(resume()).resolves.toMatchObject({ providerLeaseId });
      expect(steps).toEqual(["environmentResumeLease", "environmentExecute", "environmentResumeLease", "environmentExecute"]);
      expect((await history()).outcome).toBe("cancelled");
      expect(await fs.stat(`/proc/${shell}`).catch(() => null)).toBeNull();
    } finally { await fs.writeFile(path.join(scratch, "yield"), ""); }
  }, 10000);
  it("a repeated emergency press also revokes a hold missed by the first server", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "press.sh"), "true");
    await t.declare("press"); await t.finish();
    await db.update(companies).set({ status: "paused", pauseReason: "emergency_stop", stoppedAt: new Date() })
      .where(eq(companies.id, t.box.companyId));
    await emergencyStopCompany(db, t.box.companyId, { actor: { actorType: "system", actorId: "fixture" } });
    expect((await jobs(t.box.issueId))[0]?.outcome).toBe("paused");
    await sweep();
  });
  it("does not stop a computer while it is being handed over; stops at release", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "hand.sh"), "true");
    await t.declare("hand"); await t.finish();
    const { companyId, issueId, agentId } = t.box;
    const [opening] = await db.insert(heartbeatRuns).values({ companyId, agentId, nativeIssueId: issueId, status: "running" }).returning();
    await db.transaction(tx => cancelPrograms(tx as unknown as typeof db, companyId, { issueId, agentId, runId: t.runId }));
    await sweep();
    const [held] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, t.leaseId));
    expect(held?.status).toBe("retained");
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, opening!.id));
    const next = await startTurn(db, root, t.box);
    await sweep(3);
    const [interrupted] = await jobs(issueId);
    expect(interrupted!.outcome).toMatch(/^cancelled: ended /);
    expect(JSON.parse(interrupted!.outcome!.slice("cancelled: ended ".length))).toMatchObject({
      programId: interrupted!.id, leaseId: next.leaseId, ownerRunId: next.runId, exitProved: expect.any(Number),
    });
    await next.finish();
    await sweep(5);
    expect(await jobs(issueId)).toHaveLength(0);
    const [stopped] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, next.leaseId));
    expect(stopped?.status).toBe("pending_cleanup");
  });
  it("Emergency hands a proved exit to the holder without asking the same wrapper again", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "peer.sh"), "sleep 60");
    await t.declare("peer"); await t.finish();
    // The peer that wins the interruption has no authority to shut down a
    // different controller's warm session. Only its close receipt arrives later.
    const boot = randomUUID();
    await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ leaseController: { bootId: boot } })}::jsonb` })
      .where(eq(environmentLeases.id, t.leaseId));
    const other = createDb(database.connectionString);
    let calls = 0;
    const look = (after: number) => checkSandboxPrograms(other, { async target(row) {
      const target = await fixtureAccess(other, root).target(row);
      return { ...target, runner: { ...target.runner!, async execute(input) { calls++; return target.runner!.execute(input); } } };
    } }, new Date(Date.now() + after), true);
    await emergencyStopCompany(db, t.box.companyId, { actor: { actorType: "system", actorId: "fixture" } });
    await look(0); await look(4100);
    expect((await environmentService(db).getLeaseById(t.leaseId))?.status).toBe("retained");
    await db.insert(nativeRunFinalizations).values({ companyId: t.box.companyId, issueId: t.box.issueId, runId: t.runId,
      phase: "committed", controllerBootId: boot, failureDetail: { warmSessionClosed: { controllerBootId: boot } } });
    await look(8200);
    expect((await environmentService(db).getLeaseById(t.leaseId))?.status).toBe("pending_cleanup");
    expect(calls).toBe(1);
  });
  it.each(["busy", "lost server"])("Emergency ends held tests independently of cleanup and run cancellations: %s", async mode => {
    const first = await startTurn(db, root), { companyId } = first.box;
    const peer = createDb(database.connectionString), provider = await stopProvider(db);
    const boxes = mode === "busy" ? 15 : 1;
    const turns = [first];
    for (let i = 1; i < boxes; i++) {
      const box = { ...first.box, agentId: randomUUID(), issueId: randomUUID(), providerLeaseId: randomUUID() };
      await db.insert(agents).values({ companyId, id: box.agentId, name: `helper${i}`, status: "active", adapterType: "process" });
      await db.insert(issues).values({ companyId, id: box.issueId, title: "Test", status: "in_progress", assigneeAgentId: box.agentId });
      await fs.mkdir(path.join(root, box.providerLeaseId, "task"), { recursive: true });
      turns.push(await startTurn(db, root, box));
    }
    const wrappers = new Map<string, string>();
    await Promise.all(turns.map(async t => {
      await provider.bind(t);
      await fs.writeFile(path.join(t.workspaceRoot, "hold.sh"), "sleep 60");
      await expect(t.declare("hold")).resolves.toMatchObject({ programStarted: true });
      await t.finish();
      const [job] = await jobs(t.box.issueId);
      wrappers.set(t.box.providerLeaseId, path.join(root, t.box.providerLeaseId, "scratch/hold", job!.id));
      await provider.recordClose(t);
    }));
    function gate() {
      let resolve!: () => void;
      const promise = new Promise<void>(done => { resolve = done; });
      return { promise, resolve };
    }
    const cancellations = gate(), release = gate();
    const opened = new Set<string>(), slept: string[] = [], errors: unknown[] = [];
    const shared = crossProcessWorkEnabled();
    const connect = async (owner: typeof db) => {
      const coordinator = createDeliveryWorkCoordinator({ owner, crossProcessQueues: shared, canRun: () => true, onError: error => errors.push(error) });
      const overlap = shared ? null : deploymentNotifications(owner, coordinator, { directDatabaseUrl: database.connectionString });
      await overlap?.ready();
      const disconnect = shared ? await startCrossProcessWork(owner, database.connectionString) : () => overlap!.stop();
      return { coordinator, stop: async () => { await disconnect(); await coordinator.stop(); } };
    };
    const writer = await connect(db), reader = await connect(peer);
    const { coordinator } = reader;
    const runtime = environmentRuntimeService(peer, { pluginWorkerManager: {
      isRunning: () => true, getWorker: () => ({ supportedMethods: ["environmentExecute", "environmentStopLease"] }),
      async call(_id: string, method: string, input: Parameters<typeof first.runner.execute>[0] & { lease?: { providerLeaseId: string }; providerLeaseId: string }) {
        const id = input.lease?.providerLeaseId ?? input.providerLeaseId;
        const t = turns.find(t => t.box.providerLeaseId === id)!;
        if (method === "environmentExecute") {
          opened.add(id); await release.promise;
          return t.runner.execute(input);
        }
        if (method !== "environmentStopLease" || !await fs.stat(path.join(wrappers.get(id)!, "exit"))) throw new Error("sleep before reap");
        slept.push(id);
        return { providerLeaseId: id, state: "stopped" };
      },
    } as unknown as PluginWorkerManager });
    const start = () => heartbeatService(peer, { environmentRuntime: runtime }).registerResidualRecoveryWork(coordinator, () => true).ready;
    // No environment cleanup worker. Neither the cancellation line nor an
    // unresponsive exec may hold back the press or any of the other boxes.
    try {
      if (mode === "busy") {
        await start();
        await db.insert(heartbeatRuns).values({ companyId, agentId: first.box.agentId, status: "running" });
      }
      const at = Date.now();
      let cancelling = false;
      const press = emergencyStopCompany(db, companyId, { actor: { actorType: "system", actorId: "fixture" } }, {
        cancelRun: async () => { cancelling = true; await cancellations.promise; },
      }).then(() => Date.now() - at);
      // A press with no turns returns before ANY guest call. Recover solely
      // from committed work, with no signal delivered to the new worker.
      if (mode === "lost server") { await press; await start(); }
      await vi.waitFor(() => expect(opened.size).toBe(boxes), { timeout: 3000 });
      const execMs = Date.now() - at;
      release.resolve();
      await vi.waitFor(() => expect(slept.length).toBe(boxes), { timeout: 3000 });
      const sentMs = Date.now() - at;
      expect(new Set(slept).size).toBe(boxes);
      expect(errors).toEqual([]);
      if (mode === "busy") expect(cancelling).toBe(true);
      cancellations.resolve();
      console.info(`Emergency ${mode}: ${boxes} boxes, ack ${await press}ms, all exec ${execMs}ms, all reaped and stop sent ${sentMs}ms`);
    } finally {
      cancellations.resolve(); release.resolve(); await reader.stop(); await writer.stop();
      await Promise.all(Array.from(wrappers.values(), dir => fs.writeFile(path.join(dir, "yield"), "")));
      await peer.$client.end();
    }
  }, 30000);
  it("a company press wakes the registered cleanup worker and sends the stop without waiting for its next round", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "press.sh"), "true");
    await t.declare("press"); await t.finish();
    const sent: string[] = [], errors: unknown[] = [];
    const h = heartbeatService(db, { environmentRuntime: {
      async retryPendingSandboxTeardown({ lease }: { lease: { id: string; providerLeaseId: string } }) {
        if (lease.id === t.leaseId) sent.push(lease.id);
        return { providerLeaseId: lease.providerLeaseId, state: "stopped" };
      },
    } as unknown as HeartbeatEnvironmentRuntime });
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    const cleanup = registerEnvironmentCleanupWork(db, coordinator, { canRun: () => true,
      sweepPending: backoffMs => h.sweepPendingCleanupLeases({ backoffMs }) });
    try {
      await cleanup.ready;
      expect(sent).toEqual([]);
      await emergencyStopCompany(db, t.box.companyId, { actor: { actorType: "system", actorId: "fixture" } });
      await vi.waitFor(() => expect(sent).toEqual([t.leaseId]), { timeout: 2000 });
      expect(errors).toEqual([]);
    } finally { cleanup.stop(); await coordinator.stop(); }
  });
  it.each(["company", "agent", "task"])("brings the %s stop forward through the normal sweep spacing", async scope => {
    const t = await startTurn(db, root);
    const { companyId, agentId, issueId } = t.box;
    await fs.writeFile(path.join(t.workspaceRoot, "urgent.sh"), "true");
    await t.declare("urgent"); await t.finish();
    const ordinary = Date.now() + 30000;
    expect(await nextEnvironmentCleanupAt(db, 300000, ordinary)).toBeGreaterThanOrEqual(ordinary);
    if (scope === "company") await emergencyStopCompany(db, companyId, { actor: { actorType: "system", actorId: "fixture" } });
    else await db.transaction(async tx => {
      if (scope === "agent") await createAgentLifecycleEffects().beforeStatusChange(tx as unknown as typeof db, companyId, agentId, "active", "paused");
      else await cancelPrograms(tx as unknown as typeof db, companyId, { issueId, agentId, runId: t.runId });
    });
    expect((await jobs(issueId))[0]?.outcome).toBe(scope === "task" ? "cancelled" : "paused");
    expect(await nextEnvironmentCleanupAt(db, 300000, ordinary)).toBeLessThanOrEqual(Date.now());
    await sweep();
  });
  it("sends owed stops before unrelated slow observations", async () => {
    const t = await startTurn(db, root), urgent = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "long.sh"), "true");
    await t.declare("long"); await t.finish();
    await fs.writeFile(path.join(urgent.workspaceRoot, "end.sh"), "true");
    await urgent.declare("end"); await urgent.finish();
    await db.update(sandboxPrograms).set({ checkAt: new Date(0) }).where(eq(sandboxPrograms.issueId, t.box.issueId));
    await db.transaction(tx => cancelPrograms(tx as unknown as typeof db, urgent.box.companyId, { issueId: urgent.box.issueId }));
    const order: string[] = [];
    const cleanup = heartbeatService(db, { environmentRuntime: {
      supportsSync: () => true,
      async execute({ lease }: { lease: { id: string } }) {
        if (lease.id === t.leaseId) order.push("probe");
        return { stdout: "running\n", stderr: "", exitCode: 0 };
      },
      async retryPendingSandboxTeardown({ lease }: { lease: { id: string; providerLeaseId: string } }) {
        if (lease.id === urgent.leaseId) order.push("stop");
        return { providerLeaseId: lease.providerLeaseId, state: "stopped" };
      },
    } as unknown as HeartbeatEnvironmentRuntime });
    await cleanup.sweepPendingCleanupLeases({ backoffMs: 300000 });
    expect(order).toEqual(["stop", "probe"]);
    await sweep(2); await deliver();
  });
  it("does not make a person's continuation wait during a program upload", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "copy.sh"), 'while [ ! -e go ]; do sleep .02; done; echo copy');
    await t.declare("copy", new Date(Date.now() + 10000).toISOString());
    const [job] = await jobs(t.box.issueId);
    const scratch = path.join(root, t.box.providerLeaseId, "scratch/copy", job!.id);
    await t.finish();
    await fs.writeFile(path.join(scratch, "go"), "");
    await vi.waitFor(async () => expect(await fs.stat(path.join(scratch, "exit"))).toBeTruthy());
    const access = fixtureAccess(db, root);
    let next: Awaited<ReturnType<typeof startTurn>> | undefined;
    const put = access.storage.putFile;
    access.storage.putFile = async (...args) => {
      next = await startTurn(db, root, t.box);
      await fs.writeFile(path.join(next.workspaceRoot, "person"), "new data");
      return put(...args);
    };
    await checkSandboxPrograms(db, access, new Date(Date.now() + 61000));
    expect(next?.workspaceRoot).toBe(t.workspaceRoot);
    expect((await jobs(t.box.issueId))[0]?.outcome).toBeNull();
    await next!.finish();
    await sweep(3); await deliver();
    const restored = await restoreSaved(db, root, t.workspaceId);
    expect(await fs.readFile(path.join(restored.targetDir, "person"), "utf8")).toBe("new data");
    expect(await calls(t.box.agentId)).toHaveLength(1);
  });
  it.each(["receipt", "personStopHeld", "pauseTurnStop", "treeHoldTurnStop"])("respects a late %s before queue admission", async mark => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "late.sh"), "echo late");
    await t.declare("late"); await t.finish(); await sweep();
    expect((await jobs(t.box.issueId))[0]?.outcome).toContain("exit code");
    if (mark === "receipt") await db.insert(personStopReceipts).values({ runId: t.runId });
    else await db.update(heartbeatRuns).set({ resultJson: { [mark]: { pressedAt: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, t.runId));
    await deliver(); await sweep(3); await deliver();
    expect(await calls(t.box.agentId)).toHaveLength(0);
    expect(await jobs(t.box.issueId)).toHaveLength(0);
  });
  it("refuses a new launch after a Stop already held on the opening run", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "after.sh"), "echo after");
    await db.insert(personStopReceipts).values({ runId: t.runId });
    await expect(t.declare("after")).resolves.toMatchObject({ programStarted: false });
    expect(await jobs(t.box.issueId)).toHaveLength(0);
    await t.finish();
  });
  it("switching off resets the end hour, interrupts once, then allows ordinary expiry", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "off.sh"), "sleep 20");
    await t.declare("off"); await t.finish();
    const [job] = await jobs(t.box.issueId);
    delete process.env.PAPERCLIP_STILL_RUNNING;
    try {
      const deadlines: number[] = [];
      const access = fixtureAccess(db, root, undefined, deadline => deadlines.push(deadline));
      const h = receiver(db, root);
      await h.tickIssueMonitors(new Date(Date.now() + 4 * 3600000));
      await h.drainActiveRunExecutions();
      expect(await calls(t.box.agentId)).toHaveLength(0);
      await Promise.all([checkSandboxPrograms(db, access), checkSandboxPrograms(db, access)]);
      expect(deadlines).toEqual([0]);
      expect(await fs.readFile(path.join(root, t.box.providerLeaseId, "scratch/off", job!.id, "exit"), "utf8")).toBe('"changed"');
      const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, t.leaseId));
      expect(lease?.metadata?.sandboxProgramUntil).toBeUndefined();
      expect(lease?.status).toBe("retained");
      await deliver(); await deliver();
      expect(await jobs(t.box.issueId)).toHaveLength(0);
      await stopWarmSandboxesPastWindow(db, new Date(Date.now() + 600000));
      const [expired] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, t.leaseId));
      expect(expired?.status).toBe("pending_cleanup");
    } finally { process.env.PAPERCLIP_STILL_RUNNING = "3:32"; }
    await sweep(3); await deliver();
    expect(await calls(t.box.agentId)).toMatchObject([{ payload: { monitorNotes: expect.stringContaining("interrupted, switched off") } }]);
  });
  it("does not hold an idle computer for a parked result that was already saved", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "park.sh"), "echo parked");
    await t.declare("park"); await t.finish();
    await issueService(db).update(t.box.issueId, { status: "blocked" });
    await sweep();
    expect((await jobs(t.box.issueId))[0]?.outcome).toContain("exit code");
    await stopWarmSandboxesPastWindow(db, new Date(Date.now() + 600000));
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, t.leaseId));
    expect(lease?.status).toBe("pending_cleanup");
    await issueService(db).update(t.box.issueId, { status: "in_progress" });
    await sweep(3); await deliver();
    expect(await calls(t.box.agentId)).toHaveLength(1);
  });
  it.each(["computer lost", "file missing", "save never confirmed", "table row stuck", "server replaced"])(
    "no result by fifteen minutes after the deadline: %s", async fault => {
      const t = await startTurn(db, root);
      await fs.writeFile(path.join(t.workspaceRoot, "bounded.sh"), 'while [ ! -f go ]; do sleep .02; done; echo proof');
      const deadline = new Date(Date.now() + 20000);
      await t.declare("bounded", deadline.toISOString());
      const [job] = await jobs(t.box.issueId);
      const scratch = path.join(root, t.box.providerLeaseId, "scratch/bounded", job!.id);
      await t.finish();
      await fs.writeFile(path.join(scratch, "go"), "");
      await vi.waitFor(async () => expect(await fs.stat(path.join(scratch, "exit"))).toBeTruthy());
      const access = fixtureAccess(db, root);
      let why = /check|controller|deadline/i;
      if (fault === "computer lost") {
        await db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.id, t.leaseId));
        why = /sandbox was lost/;
      }
      if (fault === "file missing") {
        await fs.unlink(path.join(t.workspaceRoot, "bounded.log"));
        why = /file.*missing/i;
      }
      if (fault === "save never confirmed") {
        access.storage.putFile = async () => { throw new Error("store unreachable"); };
        why = /save unconfirmed/i;
      }
      if (fault === "table row stuck" || fault === "server replaced") {
        // A dead controller lost the exit evidence before it could publish.
        await fs.rm(path.join(scratch, "exit"));
        // Dead owner with either a bad next-check date or an expired claim.
        await db.update(sandboxPrograms).set({ checkAt: new Date(deadline.getTime() + (fault === "table row stuck" ? 7200000 : 60000)),
          claim: randomUUID() }).where(eq(sandboxPrograms.id, job!.id));
        expect(await nextProgramAt(db)).toBeLessThanOrEqual(deadline.getTime() + 10 * 60000);
      } else {
        for (const minute of [1, 3]) await checkSandboxPrograms(db, access, new Date(deadline.getTime() + minute * 60000));
      }
      const peer = createDb(database.connectionString);
      try {
        const at = new Date(deadline.getTime() + 11 * 60000);
        await Promise.all([checkSandboxPrograms(db, access, at), checkSandboxPrograms(peer, access, at)]);
        await deliver(); await sweep(16); await deliver();
        const wakes = await calls(t.box.agentId);
        expect(wakes).toHaveLength(1);
        expect(wakes[0]!.payload?.monitorNotes).toMatch(/no result/i);
        expect(wakes[0]!.payload?.monitorNotes).toMatch(why);
      } finally { await peer.$client.end(); }
    }, 15000);
  it("reports a dead provider after two failed observations and does not poll faster than a minute", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "gone.sh"), "exit 0");
    await t.declare("gone");
    await t.finish();
    const target = vi.fn(async () => { throw new Error("provider unreachable"); });
    const at = Date.now() + 61000;
    for (const extra of [0, 5000, 59999, 61000]) await checkSandboxPrograms(db, { target }, new Date(at + extra));
    expect(target).toHaveBeenCalledTimes(2);
    await deliver();
    expect(await calls(t.box.agentId)).toMatchObject([{ payload: { monitorNotes: expect.stringContaining("sandbox was lost") } }]);
  });
  it.each(["old server stop", "signal", "forged exit", "forged number", "timeout"])("reports %s once", async reason => {
    const turn = await startTurn(db, root);
    const script = reason === "signal" ? "kill -9 $$" : reason === "timeout" ? "sleep 10" : "echo result";
    await fs.writeFile(path.join(turn.workspaceRoot, "caseX.sh"), script);
    const deadline = reason === "timeout" ? new Date(Date.now() + 450).toISOString() : undefined;
    const result = await turn.declare("caseX", deadline);
    expect(result).toMatchObject({ programStarted: true });
    await turn.finish();
    const [job] = await jobs(turn.box.issueId);
    const marker = path.join(root, turn.box.providerLeaseId, "scratch", "caseX", job!.id, "exit");
    if (reason === "forged exit") await fs.writeFile(marker, JSON.stringify("0\nrun something"));
    if (reason === "forged number") await fs.writeFile(marker, "999");
    if (reason === "timeout") await vi.waitFor(async () => expect(await fs.readFile(marker, "utf8")).toBe('"timeout"'));
    if (reason === "old server stop") {
      delete process.env.PAPERCLIP_STILL_RUNNING;
      try { await stopWarmSandboxesPastWindow(db, new Date(Date.now() + 600000)); }
      finally { process.env.PAPERCLIP_STILL_RUNNING = "3:32"; }
      const [old] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, turn.leaseId));
      expect(old!.status).toBe("pending_cleanup");
    }
    await sweep(); await deliver(); await sweep(3); await deliver();
    const wakes = await calls(turn.box.agentId);
    expect(wakes).toHaveLength(1);
    expect(wakes[0]!.payload?.monitorNotes).toContain(reason === "signal" ? "signal 9" : reason === "timeout" ? "didn't finish by" : "was stopped");
  }, 15000);
  it.each(["pause", "cancel", "person Stop", "emergency", "archive", "done", "paused agent", "terminated", "reassigned"])("%s wins even after the result was armed", async reason => {
    const turn = await startTurn(db, root);
    const { agentId, issueId, companyId, environmentId } = turn.box;
    await fs.writeFile(path.join(turn.workspaceRoot, "quiet.sh"), "echo done");
    await turn.declare("quiet");
    await turn.finish(); await sweep();
    expect((await jobs(issueId))[0]?.outcome).toContain("exit code");
    const actor = { actorType: "system" as const, actorId: "fixture" };
    if (reason === "pause" || reason === "cancel") await issueTreeControlService(db).createHold(companyId, issueId, { mode: reason, actor });
    if (reason === "person Stop") {
      expect(await cancelPrograms(db, randomUUID(), { issueId })).toBe(0);
      await db.transaction(tx => cancelPrograms(tx as unknown as typeof db, companyId, { issueId, agentId, runId: turn.runId }));
    }
    if (reason === "emergency") await emergencyStopCompany(db, companyId, { actor });
    if (reason === "archive") await db.update(environments).set({ status: "archived" }).where(eq(environments.id, environmentId));
    if (reason === "done") await db.update(issues).set({ status: "done" }).where(eq(issues.id, issueId));
    if (reason === "paused agent" || reason === "terminated") {
      await db.update(agents).set({ status: reason === "terminated" ? "terminated" : "paused" }).where(eq(agents.id, agentId));
    }
    if (reason === "reassigned") {
      const [owner] = await db.insert(agents).values({ companyId, name: "other", status: "active", adapterType: "process" }).returning();
      await issueService(db).update(issueId, { assigneeAgentId: owner!.id });
      expect((await jobs(issueId))[0]?.outcome).toBe("cancelled");
    }
    if (["person Stop", "pause", "cancel", "emergency"].includes(reason)) {
      expect((await jobs(issueId))[0]?.outcome).toBe(reason === "pause" || reason === "emergency"
        ? "paused: Your program quiet ended, exit code 0, result in quiet.log." : "cancelled");
      await deliver();
    }
    await sweep(3); await deliver();
    expect(await calls(agentId)).toHaveLength(0);
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, turn.leaseId));
    expect(lease!.status).toBe("pending_cleanup");
    expect(await nextEnvironmentCleanupAt(db)).toBeLessThanOrEqual(Date.now());
    expect(await jobs(issueId)).toHaveLength(0);
  }, 15000);
});
