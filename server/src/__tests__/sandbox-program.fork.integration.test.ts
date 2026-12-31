// test-budget:allow-standalone-db: one real monitor queue, tool ledger, lease and snapshot history across concurrent controllers.
import { randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agentWakeupRequests, agents, closeRegisteredClients, companies, createDb, environmentLeases, environments, heartbeatRuns, issueComments, issues, personStopReceipts, sandboxPrograms } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { replacementPlay } from "./helpers/sandbox-program-replacement.fork.js";
import { daemonScript, finishWriter, fixtureAccess, receiver, restoreSaved, startTurn } from "./helpers/sandbox-program.fork.js";
import { checkSandboxPrograms } from "../services/sandbox-program-checks.fork.js";
import { nextProgramAt, cancelPrograms } from "../services/sandbox-program-stop.fork.js";
import { heartbeatService, type HeartbeatEnvironmentRuntime } from "../services/heartbeat.js";
import { emergencyStopCompany } from "../services/company-emergency-stop.js";
import { issueService } from "../services/issues.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { nextEnvironmentCleanupAt } from "../services/environment-cleanup-state.js";
import { stopWarmSandboxesPastWindow } from "../services/warm-sandbox-expiry.js";

describe.skipIf(process.platform !== "linux")("detached task monitor", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, root: string, db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    root = await fs.mkdtemp(path.join(os.tmpdir(), "program-"));
    vi.stubEnv("PAPERCLIP_HOME", root);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    vi.stubEnv("PAPERCLIP_STILL_RUNNING", "3:32");
    database = await startEmbeddedPostgresTestDatabase("detached-test-");
    vi.stubEnv("DATABASE_URL", database.connectionString);
    db = createDb(database.connectionString);
  }, 60000);
  afterAll(async () => {
    if (database) await closeRegisteredClients(database.connectionString);
    await database?.cleanup();
    vi.unstubAllEnvs();
    if (root) await fs.rm(root, { recursive: true, force: true });
  });
  const jobs = (issueId: string) => db.select().from(sandboxPrograms).where(eq(sandboxPrograms.issueId, issueId));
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
    expect(await nextProgramAt(db)).toBe(job!.checkAt.getTime());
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
    await db.insert(sandboxPrograms).values(armed!);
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
  it("ends a writer that changes the folder during capture and saves the turn before sending the reason", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "writer.sh"), daemonScript("write"));
    await Promise.all(Array.from({ length: 180 }, (_, i) => fs.writeFile(path.join(t.workspaceRoot, `file${i}`), "keep")));
    await t.declare("writer", new Date(Date.now() + 10000).toISOString());
    const [job] = await jobs(t.box.issueId);
    await finishWriter(db, t);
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
  it("leaves an ordinary monitor and warm expiry unchanged with the switch off", async () => {
    const turn = await startTurn(db, root);
    delete process.env.PAPERCLIP_STILL_RUNNING;
    try {
      await expect(turn.declare("ordinary")).resolves.toMatchObject({ monitor: { notes: "ordinary", serviceName: "still-running" } });
      await turn.finish();
      expect(await jobs(turn.box.issueId)).toHaveLength(0);
      await stopWarmSandboxesPastWindow(db, new Date(Date.now() + 600000));
      const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, turn.leaseId));
      expect(lease?.status).toBe("pending_cleanup");
    } finally { process.env.PAPERCLIP_STILL_RUNNING = "3:32"; }
  });
  it("rejects per-turn, bad names, other tasks and deadlines in the past without registering a program", async () => {
    const cold = await startTurn(db, root, undefined, false);
    await expect(cold.declare("test")).rejects.toThrow(/warm sandbox/);
    await cold.finish();
    const turn = await startTurn(db, root);
    await expect(turn.declare("a/other")).rejects.toThrow(/name/);
    await expect(turn.declare("smoke", new Date(1).toISOString())).rejects.toThrow(/future/);
    await expect(turn.authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: { taskId: cold.box.issueId,
      idempotencyKey: "other", monitor: { serviceName: "still-running", notes: "test", nextCheckAt: new Date(Date.now() + 60000).toISOString() } } })).rejects.toThrow();
    expect(await jobs(turn.box.issueId)).toHaveLength(0);
    expect(await jobs(cold.box.issueId)).toHaveLength(0);
    await turn.finish();
  });
  it("serializes three finished results through the single monitor and enforces the per-agent bound", async () => {
    const turn = await startTurn(db, root);
    for (const name of ["one", "two", "three"]) {
      await fs.writeFile(path.join(turn.workspaceRoot, `${name}.sh`), `echo ${name}\n`);
      await expect(turn.declare(name)).resolves.toMatchObject({ programStarted: true });
    }
    await expect(turn.declare("four")).rejects.toThrow(/limit/);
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
    await expect(t.declare("fifth")).rejects.toThrow(/12 hours.*24.*try.*\d{4}-\d\d-\d\dT/i);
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
  it("a repeated emergency press also revokes a hold missed by the first server", async () => {
    const t = await startTurn(db, root);
    await fs.writeFile(path.join(t.workspaceRoot, "press.sh"), "true");
    await t.declare("press"); await t.finish();
    await db.update(companies).set({ status: "paused", pauseReason: "emergency_stop", stoppedAt: new Date() })
      .where(eq(companies.id, t.box.companyId));
    await emergencyStopCompany(db, t.box.companyId, { actor: { actorType: "system", actorId: "fixture" } });
    expect((await jobs(t.box.issueId))[0]?.outcome).toBe("cancelled");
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
    expect((await jobs(issueId))[0]?.outcome).toBe("cancelled");
    await next.finish();
    await sweep(5);
    expect(await jobs(issueId)).toHaveLength(0);
    const [stopped] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, next.leaseId));
    expect(stopped?.status).toBe("pending_cleanup");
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
    await expect(t.declare("after")).rejects.toThrow();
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
  it.each(["old server stop", "signal", "forged exit", "timeout", "unacknowledged launch"])("reports %s once", async reason => {
    const turn = await startTurn(db, root);
    const script = reason === "signal" ? "kill -9 $$" : reason === "timeout" ? "sleep 10" : "echo result";
    if (reason !== "unacknowledged launch") await fs.writeFile(path.join(turn.workspaceRoot, "caseX.sh"), script);
    const deadline = reason === "timeout" ? new Date(Date.now() + 450).toISOString() : undefined;
    const result = await turn.declare("caseX", deadline);
    expect(result).toMatchObject({ programStarted: reason !== "unacknowledged launch" });
    await turn.finish();
    const [job] = await jobs(turn.box.issueId);
    const marker = path.join(root, turn.box.providerLeaseId, "scratch", "caseX", job!.id, "exit");
    if (reason === "forged exit") await fs.writeFile(marker, '"some command"');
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
      expect((await jobs(issueId))[0]?.outcome).toBe("cancelled");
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
