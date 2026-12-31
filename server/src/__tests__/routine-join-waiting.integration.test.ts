import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import {
  agents, authUsers, companyMemberships, createDb, executionWorkspaces, heartbeatRuns, issues, projects,
  projectWorkspaces, routineRuns, routines,
} from "@paperclipai/db";
import { createRoutineSchema, syncRoutineVariablesWithTemplate } from "@paperclipai/shared";
import { afterEach, describe, expect, it, vi } from "vitest";
import { issueService } from "../services/issues.js";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { routineService } from "../services/routines.js";
import { completingBackend } from "./helpers/completing-native-backend.js";
import { nativeRestartFixture } from "./helpers/native-restart-fixture.js";

describe("routine notices before the first claim", () => {
  afterEach(async () => {
    vi.unstubAllEnvs();
    await closeIdleWarmNativeSessionsForRestart();
  });
  const fixture = nativeRestartFixture();

  async function setup(policy = "join_waiting") {
    const { companyId, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    const [agent] = await db.insert(agents).values({ companyId, name: randomUUID(), role: "engineer",
      status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).returning();
    await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true });

    // The dispatch server is yielding starts. Another server claims real queued runs;
    // only the provider is replaced. Capture the native model envelope at its boundary.
    const dispatch = heartbeatService(db, { runStartHandover: { isYielding: () => true, refreshIfStale: () => null } });
    const svc = routineService(db, { heartbeat: dispatch });
    const prompts: string[] = [];
    const complete = completingBackend(db, { finishesTask: true });
    let afterClaim: (() => Promise<void>) | undefined;
    const worker = heartbeatService(db, {
      beforeRunAttempt: async () => { const action = afterClaim; afterClaim = undefined; await action?.(); },
      nativeSessionBackendFactory: execution => {
        prompts.push(execution.task.prompt);
        return complete(execution);
      },
    });
    const start = () => worker.resumeQueuedRunsForAgent(companyId, agent.id);
    const drain = async () => { await start(); await worker.drainActiveRunExecutions(); };
    const tasks = () => db.select().from(issues).where(eq(issues.assigneeAgentId, agent.id));
    const turns = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agent.id));
    const title = "Monitor {{site}}", description = "Investigate {{notice}}";
    const spec = { assigneeAgentId: agent.id, title, description,
      variables: syncRoutineVariablesWithTemplate([title, description], []) };
    // Seed directly to test dispatch independently of the public validator on the old build.
    const [routine] = await db.insert(routines).values({ ...spec, companyId, responsibleUserId: userId,
      concurrencyPolicy: policy }).returning();
    const send = (notice: string, idempotencyKey?: string, site = "north", assigneeAgentId = agent.id) =>
      svc.runRoutine(routine.id, { source: "manual", variables: { notice, site }, idempotencyKey, assigneeAgentId,
        payload: idempotencyKey ? { detail: { receipt: idempotencyKey } } : null }, { userId });
    return { db, agent, userId, routine, svc, tasks, turns, send, start, drain, prompts, onClaim: (fn: () => Promise<void>) => { afterClaim = fn; },
      create: () => svc.create(companyId, createRoutineSchema.parse({ ...spec, concurrencyPolicy: policy }), { userId }) };
  }

  it("delivers three different notices intact in a single native prompt; replay adds nothing", async () => {
    const f = await setup();
    const first = await f.send("alpha-marker");
    const body = "beta-marker\n" + "🌡".repeat(2100) + "\nend-marker";
    const second = await f.send(body, "delivery", "south");
    const replay = await f.send(body, "delivery", "south");
    const third = await f.send("gamma-marker");
    expect(replay.id).toBe(second.id);
    for (const run of [second, third]) expect(run).toMatchObject({ status: "coalesced",
      linkedIssueId: first.linkedIssueId, coalescedIntoRunId: first.id, completedAt: expect.any(Date) });
    expect(await f.tasks()).toHaveLength(1);
    expect(await f.turns()).toHaveLength(1);
    await f.drain();
    expect(f.prompts).toHaveLength(1);
    for (const value of ["alpha-marker", "Monitor south", body, '"receipt":"delivery"', second.triggeredAt.toISOString(), "gamma-marker"]) {
      expect(f.prompts[0].split(value).length - 1, value.slice(0, 28)).toBe(1);
    }
    expect(await f.turns()).toMatchObject([{ status: "succeeded" }]);
  }, 90_000);

  it("races dispatch against claim 50 times; every notice reaches exactly one turn", async () => {
    const f = await setup();
    let joined = 0;
    for (let i = 0; i < 50; i++) {
      const a = `<a-${i}>`, b = `<b-${i}>`;
      const first = await f.send(a);
      const receipt = `<delivery-${i}>`;
      // On alternate rounds put claim first in the lock queue, so the join
      // must recheck a row that was queued when its SELECT began.
      const { pair } = await f.db.transaction(async tx => {
        const gate = i % 2 === 1;
        // Stop the first claim at its read-tracking insert, after its status
        // update but before commit. Both rows are still locked by the worker.
        if (gate) await tx.execute(sql`lock table person_read_tracked_runs in share mode`);
        const waiting = async () => (await tx.execute(sql`
          with recursive behind(pid) as (
            select pid from pg_locks where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))
            union select l.pid from pg_locks l join behind b on b.pid = any(pg_blocking_pids(l.pid)) where not l.granted
          ) select pid from behind`)).length;
        const start = f.start();
        if (gate) await expect.poll(waiting, { timeout: 10_000, interval: 5 }).toBe(1);
        const pair = Promise.all([f.send(b, receipt), start]);
        if (gate) await expect.poll(waiting, { timeout: 10_000, interval: 5 }).toBe(2);
        return { pair };
      });
      const [next] = await pair;
      await f.drain();
      if (i % 2 === 1) expect(next.status).toBe("issue_created");
      if (next.status === "coalesced") joined++;
      expect(next.linkedIssueId === first.linkedIssueId).toBe(next.status === "coalesced");
      for (const marker of [a, b, receipt]) expect(f.prompts.join("\n").split(marker).length - 1, marker).toBe(1);
      expect(f.prompts.some(p => p.includes(a) && p.includes(b))).toBe(next.status === "coalesced");
    }
    console.log("50 claim races:", { joined, separate: 50 - joined, prompts: f.prompts.length });
    expect(f.prompts).toHaveLength(100 - joined);
    expect(await f.turns()).toHaveLength(f.prompts.length);
  }, 600_000);

  it("starts another task even for identical content after claim and before the first prompt", async () => {
    const f = await setup();
    const first = await f.send("repeat-marker");
    let other: string | null = null;
    f.onClaim(async () => { other = (await f.send("repeat-marker")).linkedIssueId; });
    await f.drain();
    expect(other).toBeTruthy();
    expect(other).not.toBe(first.linkedIssueId);
    expect(f.prompts.filter(prompt => prompt.includes("repeat-marker"))).toHaveLength(2);
  }, 90_000);

  it("rolls over rather than clipping, and never joins another agent's task", async () => {
    const f = await setup();
    const text = "x".repeat(6100);
    const first = await f.send(text);
    const second = await f.send(text);
    expect(second.status).toBe("issue_created");
    expect(second.linkedIssueId).not.toBe(first.linkedIssueId);
    const other = await f.send("foreign", undefined, "north", fixture.current.agentId);
    expect(other.status).toBe("issue_created");
    const last = await f.send("tail");
    expect(last.linkedIssueId).toBe(second.linkedIssueId);
    await f.drain();
    expect(f.prompts.filter(prompt => prompt.includes(text))).toHaveLength(2);
    expect(f.prompts.some(prompt => prompt.includes("foreign"))).toBe(false);
  }, 90_000);

  it.each(["done", "cancelled"])("does not join a %s task still linked to a queued run", async status => {
    const f = await setup();
    const first = await f.send("closed");
    await f.db.update(issues).set({ status }).where(eq(issues.id, first.linkedIssueId!));
    const next = await f.send("new");
    expect(next.status).toBe("issue_created");
    expect(next.linkedIssueId).not.toBe(first.linkedIssueId);
    expect((await f.send("another")).linkedIssueId).toBe(next.linkedIssueId);
  });

  it("keeps separate tasks rather than claiming a paused agent has a queued turn", async () => {
    const f = await setup();
    await f.db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agent.id));
    for (const key of ["one", "two"]) expect((await f.send("same", key)).status).toBe("issue_created");
    const kept = await f.tasks();
    expect(kept).toHaveLength(2);
    expect(kept.map(task => task.description).join(" ")).toContain('"receipt":"two"');
    expect(await f.turns()).toHaveLength(0);
  });

  it("leaves Backlog parked and runs a fresh delivery once even on replay", async () => {
    const f = await setup();
    const first = await f.send("parked-marker");
    await issueService(f.db).update(first.linkedIssueId!, { status: "backlog", actorUserId: f.userId });
    const fresh = await f.send("fresh-marker", "fresh-key");
    await f.drain();
    const replay = await f.send("fresh-marker", "fresh-key");
    await f.drain();
    expect(replay.id).toBe(fresh.id);
    expect(f.prompts.map(p => p.match(/(?:parked|fresh)-marker/g))).toEqual([["fresh-marker"]]);
    expect(fresh.status).toBe("issue_created");
    expect(fresh.linkedIssueId).not.toBe(first.linkedIssueId);
    expect((await f.tasks()).find(t => t.id === first.linkedIssueId)?.status).toBe("backlog");
  }, 90_000);

  it("keeps distinct worktrees separate and still joins the same selection", async () => {
    const { db, agent, userId, routine, svc, tasks } = await setup();
    const { companyId } = agent;
    await instanceSettingsService(db).updateExperimental({ enableIsolatedWorkspaces: true });
    const [project] = await db.insert(projects).values({ companyId, name: "Monitors",
      executionWorkspacePolicy: { enabled: true, defaultMode: "shared_workspace" } }).returning();
    const [source] = await db.insert(projectWorkspaces).values({ companyId, projectId: project.id, name: "Source",
      isPrimary: true, sharedWorkspaceKey: randomUUID() }).returning();
    const [a, b] = await db.insert(executionWorkspaces).values(["A", "B"].map(name => ({
      companyId, projectId: project.id, projectWorkspaceId: source.id, mode: "isolated_workspace",
      strategyType: "git_worktree", name, status: "active", providerType: "git_worktree",
    }))).returning();
    const sendTo = (executionWorkspaceId: string, notice: string) => svc.runRoutine(routine.id, {
      source: "manual", projectId: project.id, variables: { site: "north", notice },
      executionWorkspacePreference: "reuse_existing", executionWorkspaceId,
    }, { userId });
    const first = await sendTo(a.id, "worktree-A");
    const second = await sendTo(b.id, "worktree-B");
    const again = await sendTo(a.id, "another-A");
    expect(second.status).toBe("issue_created");
    expect(again.status).toBe("coalesced");
    expect(again.linkedIssueId).toBe(first.linkedIssueId);
    const rows = await tasks();
    expect(rows).toHaveLength(2);
    const onA = rows.find(t => t.executionWorkspaceId === a.id)?.description;
    expect(onA).toContain("another-A");
    expect(onA).not.toContain("worktree-B");
    expect(rows.find(t => t.executionWorkspaceId === b.id)?.description).toContain("worktree-B");
  });

  async function setupWebhook() {
    const f = await setup();
    vi.stubEnv("PAPERCLIP_API_URL", "http://localhost:3100");
    const { trigger, secretMaterial } = await f.svc.createTrigger(f.routine.id, {
      kind: "webhook", enabled: true, signingMode: "app_webhook", replayWindowSec: 300,
    }, { requester: null, userId: f.userId });
    const deliver = async (payload: Record<string, unknown>, idempotencyKey?: string) => {
      const run = await f.svc.firePublicTrigger(trigger.publicId!, {
        authorizationHeader: `Bearer ${secretMaterial!.webhookSecret}`, payload, idempotencyKey,
      });
      if (!("id" in run)) throw new Error("Expected a dispatched routine run");
      return run;
    };
    return { f, deliver };
  }

  it("renders app webhook values once and retains untemplated fields on both notices", async () => {
    const { f, deliver } = await setupWebhook();
    const first = await deliver({ site: "east", notice: "webhook-one", extra: { tag: "detail-one" } });
    const next = await deliver({ site: "west", notice: "webhook-two", variables: { tag: "detail-two" } });
    expect(next.status).toBe("coalesced");
    expect(next.linkedIssueId).toBe(first.linkedIssueId);
    await f.drain();
    expect(f.prompts).toHaveLength(1);
    for (const marker of ["webhook-one", "webhook-two", "detail-one", "detail-two"]) {
      expect(f.prompts[0].split(marker).length - 1, marker).toBe(1);
    }
  }, 90_000);

  it.each([
    {
      shape: "array-valued variables",
      payload: { site: "west", notice: "incident-two",
        variables: [{ name: "alert", value: "disk-limit-marker" }], extra: { site: "keep-extra" } },
      markers: ["incident-two", "disk-limit-marker", "keep-extra"],
    },
    {
      shape: "object-valued notice",
      payload: { site: "west", notice: { message: "object-marker" }, extra: { notice: "other-marker" } },
      markers: ["object-marker", "other-marker"],
    },
    {
      shape: "nested override",
      payload: { site: "west", notice: "original-marker",
        variables: { notice: { message: "override-marker" }, other: "nested-extra" } },
      markers: ["override-marker", "original-marker", "nested-extra"],
    },
  ])("retains sender JSON on webhook replay: $shape", async ({ payload, markers }) => {
    const { f, deliver } = await setupWebhook();
    const first = await deliver({ site: "west", notice: "seed-one" }, "seed");
    const next = await deliver(payload, "second");
    expect(next.status).toBe("coalesced");
    expect(next.linkedIssueId).toBe(first.linkedIssueId);
    await f.drain();
    expect((await deliver(payload, "second")).id).toBe(next.id);
    await f.drain();
    const tasks = await f.tasks();
    expect(tasks).toHaveLength(1);
    expect(f.prompts).toHaveLength(1);
    expect(await f.turns()).toHaveLength(1);
    for (const marker of ["seed-one", ...markers]) {
      expect.soft(tasks[0].description!.split(marker).length - 1, "task: " + marker).toBe(1);
      expect.soft(f.prompts[0].split(marker).length - 1, "prompt: " + marker).toBe(1);
    }
    const [saved] = await f.db.select({ payload: routineRuns.triggerPayload }).from(routineRuns)
      .where(eq(routineRuns.id, next.id));
    expect(saved.payload).toEqual(payload);
  }, 90_000);

  it("accepts the new policy on create and preserves the three existing policies", async () => {
    for (const [policy, status] of [["coalesce_if_active", "coalesced"], ["skip_if_active", "skipped"],
      ["always_enqueue", "issue_created"], ["join_waiting", "coalesced"]] as const) {
      const f = await setup(policy);
      expect((await f.create()).concurrencyPolicy).toBe(policy);
      await f.send("one");
      expect((await f.send("one")).status, policy).toBe(status);
      expect((await f.send("different")).status, policy).toBe(policy === "join_waiting" ? "coalesced" : "issue_created");
    }
  }, 60_000);
});
