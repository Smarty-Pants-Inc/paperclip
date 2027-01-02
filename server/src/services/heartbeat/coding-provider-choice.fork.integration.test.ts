import { randomUUID } from "node:crypto";
import { activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environments, executionWorkspaces, heartbeatRuns, issueRelations, issues, projects, userCompanyPreferences, type Db } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../../__tests__/helpers/heartbeat-queue.js";
import { instanceSettingsService } from "../instance-settings.js";
import { projectPaperclipRunnerTaskConfig } from "../native-runtime/provider-profile.js";
import { createHeartbeatQueue } from "./queue.js";
import { passOver, readRunsWaitingForSlot, runSlotMemory } from "./run-slot-priority.js";

const claude = "example/claude-sonnet", gpt = "example/gpt-test", gemini = "gemini-3.7-flash-high", user = "operator";
const enabled = "PAPERCLIP_CODING_PROVIDER_CHOICE";
describe("coding provider choice at slot admission", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  let companyId: string, age: number;
  const numbers = (values: { gpt?: number; gptHelpers?: number; claude?: number; claudeHelpers?: number }) => instanceSettingsService(db).updateGeneral({
    runSlotsByModel: { gpt: null, gptHelpers: null, claude: null, claudeHelpers: null, ...values },
  });
  const limits = (gpt: number, claude: number, claudeHelpers: number) => numbers({ gpt, claude, claudeHelpers });
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("coding-choice");
    db = createDb(database.connectionString, { maxConnections: 8 });
    await db.insert(authUsers).values({ id: user, name: user, email: "operator@example.test", createdAt: new Date(), updatedAt: new Date() });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });
  beforeEach(async () => {
    await db.execute(sql`truncate table companies restart identity cascade`);
    companyId = (await db.insert(companies).values({ name: "Example", issuePrefix: "EX", defaultResponsibleUserId: user }).returning())[0]!.id;
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: user, status: "active", membershipRole: "operator" });
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "10");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "20");
    vi.stubEnv(enabled, "true");
    runSlotMemory(db).given.clear();
    age = 120;
    await limits(1, 2, 1);
  });
  afterEach(() => {
    clearTimeout(runSlotMemory(db).again);
    runSlotMemory(db).again = undefined;
    vi.useRealTimers();
    vi.unstubAllEnvs();
  });

  async function agent(model: string, patch: Partial<typeof agents.$inferInsert> = {}) {
    return (await db.insert(agents).values({ companyId, name: randomUUID(), role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: { command: "true", model, piRpcThinkingLevel: "high" },
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, metadata: { codingGroup: "build" }, ...patch }).returning())[0]!;
  }
  async function queue(owner: typeof agents.$inferSelect, patch: Partial<typeof issues.$inferInsert> = {}, person = false) {
    const issueId = randomUUID(), id = randomUUID(), wakeupRequestId = randomUUID(), agentId = owner.id;
    const createdAt = new Date(Date.now() - age-- * 60_000);
    await db.insert(issues).values({ companyId, id: issueId, title: "Implement a feature", status: "todo", assigneeAgentId: agentId,
      assigneeAdapterOverrides: { adapterConfig: { model: owner.adapterConfig.model, piRpcThinkingLevel: "low" } }, ...patch });
    await db.insert(agentWakeupRequests).values({ id: wakeupRequestId, companyId, agentId, runId: id, source: "assignment",
      reason: "issue_assigned", status: "queued", requestedByActorType: person ? "user" : "system",
      requestedByActorId: person ? user : "scheduler", payload: { issueId } });
    await db.insert(heartbeatRuns).values({ id, agentId, issueId, companyId, wakeupRequestId, createdAt, invocationSource: "assignment",
      status: "queued", responsibleUserId: user, sessionIdBefore: "owner-session", contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" } });
    return { id, issueId, createdAt, agentId };
  }
  const run = async (id: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!;
  const task = async (id: string) => (await db.select().from(issues).where(eq(issues.id, id)))[0]!;
  // Use the real queue, claims and database. Stop at provider launch.
  function server(pool = db) {
    const deps = createHeartbeatQueueTestDependencies(pool), started: string[] = [];
    deps.getAgent.mockImplementation(async id => (await pool.select().from(agents).where(eq(agents.id, id)))[0] ?? null);
    deps.instanceSettings.getExperimental.mockResolvedValue({} as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
    deps.executeRun.mockImplementation(async id => { started.push(id); });
    const queue = createHeartbeatQueue(pool, deps);
    return { started, queue, async drain() {
      await queue.resumeQueuedRunsAfterDrain();
      while (deps.activeRunExecutionPromises.size) await Promise.allSettled([...deps.activeRunExecutionPromises]);
    } };
  }

  it("starts the same turn on GPT, carrying all receipts, attribution and age but not the old session", async () => {
    const owner = await agent(claude), target = await agent(gpt);
    const first = await queue(owner, { kvLabels: { model: "claude" } });
    await db.insert(agentWakeupRequests).values({ companyId, agentId: owner.id, runId: first.id, source: "automation", status: "coalesced" });
    const s = server();
    await s.drain();
    expect(s.started).toEqual([first.id]);
    expect(await run(first.id)).toMatchObject({ agentId: target.id, createdAt: first.createdAt, status: "running",
      responsibleUserId: user, sessionIdBefore: null, contextSnapshot: { forceFreshSession: true, codingProviderChoice: first.id } });
    expect((await db.select().from(agentWakeupRequests)).map(w => w.agentId)).toEqual([target.id, target.id]);
    expect(await task(first.issueId)).toMatchObject({ assigneeAgentId: target.id, executionRunId: first.id,
      assigneeAdapterOverrides: { adapterConfig: { model: gpt, piRpcThinkingLevel: "high" } } });
    expect(await db.select().from(activityLog).where(eq(activityLog.entityId, first.issueId))).toMatchObject([
      { details: { fromAgentId: owner.id, toAgentId: target.id, reason: "model_capacity" } },
    ]);
  });

  it("moves an agent's actual assignment wake and refuses an old owner's stale claim", async () => {
    const owner = await agent(claude), creator = await agent(claude, { role: "manager" }), peer = await agent(gpt);
    const [issue] = await db.insert(issues).values({ companyId, title: "Write a change", status: "todo",
      assigneeAgentId: owner.id, createdByAgentId: creator.id, responsibleUserId: user }).returning();
    const issueId = issue!.id, s = server();
    await limits(0, 0, 0);
    const pending = await s.queue.enqueueWakeup(owner.id, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      requestedByActorType: "agent", requestedByActorId: creator.id, payload: { issueId }, contextSnapshot: { issueId } });
    await s.drain();
    expect(pending?.status).toBe("queued");
    await limits(1, 0, 0);
    await s.drain();
    expect(s.started).toEqual([pending!.id]);
    expect(await run(pending!.id)).toMatchObject({ agentId: peer.id, responsibleUserId: user, createdAt: pending!.createdAt });
    expect(await s.queue.claimQueuedRun(pending!)).toBeNull();
  });

  it("fills GPT then Claude in one look, including a GPT waiter, and keeps the next turn's age", async () => {
    const first = await queue(await agent(gpt)), second = await queue(await agent(gpt)), last = await queue(await agent(claude));
    const target = await agent(claude), s = server();
    await s.drain();
    expect(s.started).toEqual([first.id, second.id]);
    expect(await run(second.id)).toMatchObject({ agentId: target.id, status: "running" });
    expect(await run(last.id)).toMatchObject({ ...last, status: "queued" });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, first.id));
    await s.drain();
    expect(await run(last.id)).toMatchObject({ status: "running", createdAt: last.createdAt });
  });

  it("moves a boosted second run when its original agent just filled its only place", async () => {
    const owner = await agent(gpt), peer = await agent(claude), s = server();
    const first = await queue(owner, { priority: "critical" });
    const older = await queue(peer, { priority: "high" });
    const low = await queue(owner, { priority: "low" });
    const [waiter] = await db.insert(issues).values({ companyId, title: "Waiting", status: "blocked", priority: "critical" }).returning();
    await db.insert(issueRelations).values({ companyId, type: "blocks", issueId: low.issueId, relatedIssueId: waiter!.id });
    await s.drain();
    expect(s.started).toEqual([first.id, low.id]);
    expect(await run(low.id)).toMatchObject({ agentId: peer.id, status: "running" });
    expect(await run(older.id)).toMatchObject({ status: "queued" });
  });

  it("sees a waiter from a full provider and chooses the least loaded ready peer", async () => {
    await limits(0, 5, 4);
    const first = await queue(await agent(gpt));
    await agent(claude, { status: "paused" });
    const busy = await queue(await agent(claude));
    await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, busy.id));
    await queue(await agent(claude));
    const idle = await agent(claude);
    await server().drain();
    expect(await run(first.id)).toMatchObject({ agentId: idle.id, status: "running" });
  });

  it.each(["started", "role", "person", "creator", "chat", "own", "project", "private", "ungrouped", "different group",
    "other company", "target paused", "target full", "target own", "assignment disabled", "private project", "outside boundary"])("does not move: %s", async why => {
    const owner = await agent(claude, why === "role" ? { role: "designer", metadata: null } : why === "ungrouped" ? { metadata: null } : {});
    const peer = await agent(gpt, why === "different group" ? { metadata: { codingGroup: "review" } } :
      why === "target paused" ? { status: "paused" } :
      why === "assignment disabled" ? { permissions: { interactions: { canReceiveAssignmentsFromAgents: false } } } :
      why === "other company" ? { companyId: (await db.insert(companies).values({ name: "Other", issuePrefix: "OTH" }).returning())[0]!.id } :
      why === "outside boundary" ? { permissions: { authorizationPolicy: { trustPreset: "low_trust_review",
        trustBoundary: { mode: "low_trust_review", companyId, projectIds: [randomUUID()] } } } } : {});
    if (why === "target full") {
      await db.insert(heartbeatRuns).values({ agentId: peer.id, companyId, status: "running", startedAt: new Date(), invocationSource: "timer" });
      await limits(2, 2, 1);
    }
    if (why === "own" || why === "target own") await db.insert(userCompanyPreferences).values({
      companyId, userId: user, primaryAgentId: why === "own" ? owner.id : peer.id, primaryAgentInitialized: true });
    const projectId = (await db.insert(projects).values({ companyId, name: "Example",
      ...(why === "private project" ? { visibility: "private", privacyOwnerUserId: user } : {}) }).returning())[0]!.id;
    if (why === "project") vi.stubEnv("PAPERCLIP_CODING_EXCLUDED_PROJECT_IDS", projectId);
    const first = await queue(owner, { projectId, ...(why === "creator" ? { createdByUserId: user } : {}),
      ...(why === "private" ? { visibility: "private", responsibleUserId: user } : {}),
      ...(why === "chat" ? { conversationUserId: user, conversationAgentId: owner.id, conversationState: "active" } : {}) }, why === "person");
    if (why === "started") await db.insert(heartbeatRuns).values({ companyId, agentId: owner.id, status: "failed", invocationSource: "automation",
      startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { taskId: first.issueId } });
    await server().drain();
    expect((await task(first.issueId)).assigneeAgentId).toBe(owner.id);
    expect((await run(first.id)).agentId).toBe(owner.id);
  });

  it.each(["claimed", "completed", "coalesced", "deferred_issue_execution", "different agent"])(
    "claims in place when a receipt prevents transfer: %s", async status => {
      const owner = await agent(claude), first = await queue(owner);
      await agent(gpt);
      if (status === "different agent") {
        await db.insert(agentWakeupRequests).values({ companyId, agentId: (await agent(claude)).id,
          runId: first.id, source: "automation", status: "coalesced", reason: "issue_execution_same_name" });
      } else {
        await db.update(agentWakeupRequests).set({ status }).where(eq(agentWakeupRequests.runId, first.id));
      }
      const s = server();
      await s.drain();
      expect(s.started).toEqual([first.id]);
      expect(await run(first.id)).toMatchObject({ ...first, status: "running" });
      expect((await task(first.issueId)).assigneeAgentId).toBe(owner.id);
      expect(runSlotMemory(db).missed).toBe(false);
    });

  it("skips a locked request, then transfers it once the lock is gone", async () => {
    const first = await queue(await agent(claude)), peer = await agent(gpt), s = server();
    await db.transaction(async tx => {
      await tx.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.runId, first.id)).for("update");
      await s.drain();
      expect(s.started).toEqual([]);
      expect(runSlotMemory(db).missed).toBe(true);
    });
    await s.drain();
    expect(s.started).toEqual([first.id]);
    expect((await run(first.id)).agentId).toBe(peer.id);
  });

  const refuses = { permissions: { interactions: { canReceiveAssignmentsFromAgents: false } } };
  it("tries at most three peers, rests, then reaches the next peer", async () => {
    await limits(1, 0, 0);
    const first = await queue(await agent(claude)), s = server();
    const peers = await Promise.all(Array.from({ length: 4 }, () => agent(gpt, refuses)));
    const last = peers.sort((a, b) => a.id.localeCompare(b.id))[3]!;
    await db.update(agents).set({ permissions: {} }).where(eq(agents.id, last.id));
    await s.drain();
    expect(s.started).toEqual([]);
    await s.drain();
    expect(s.started).toEqual([]);
    vi.setSystemTime(Date.now() + 65_000);
    await s.drain();
    expect(s.started).toEqual([first.id]);
    expect((await run(first.id)).agentId).toBe(last.id);
  });

  it.each([true, false])("does not delay the original coder after a refusal (already free: %s)", async free => {
    if (!free) await limits(1, 0, 0);
    const first = await queue(await agent(claude)), peer = await agent(gpt, refuses), s = server();
    await s.drain();
    if (!free) {
      expect(s.started).toEqual([]);
      await db.update(agents).set({ permissions: {} }).where(eq(agents.id, peer.id));
      await limits(1, 1, 1);
      await s.drain();
    }
    expect(s.started).toEqual([first.id]);
    expect(await run(first.id)).toMatchObject({ ...first, status: "running" });
  });

  it.each([false, true])("still chooses a provider when spare places reach a resting turn (mixed queue: %s)", async mixed => {
    const owner = await agent(claude), peer = await agent(gpt), s = server();
    const first = await queue(owner), ungrouped = mixed ? await queue(owner, { createdByUserId: user }) : null;
    for (const row of await readRunsWaitingForSlot(db, { cutoff: null })) passOver(runSlotMemory(db), row);
    await s.drain();
    expect(await run(first.id)).toMatchObject({ status: "running", agentId: peer.id });
    if (ungrouped) expect(await run(ungrouped.id)).toMatchObject({ status: "running", agentId: owner.id });
  });

  it("leaves existing priority and model assignments alone by default", async () => {
    vi.stubEnv(enabled, undefined);
    await agent(gpt);
    const low = await queue(await agent(claude)), high = await queue(await agent(claude), { priority: "critical" });
    const s = server();
    await s.drain();
    expect(s.started).toEqual([high.id]);
    expect(await run(high.id)).toMatchObject(high);
    expect(await run(low.id)).toMatchObject({ ...low, status: "queued" });
  });

  const wide = { runtimeConfig: { heartbeat: { maxConcurrentRuns: 9 } } };
  it.each([
    ["no number", {}, 0],
    ["only Claude's numbers", { claude: 9, claudeHelpers: 9 }, 0],
    ["a number for GPT", { gpt: 2 }, 2],
    ["zero for GPT", { gpt: 0 }, 0],
  ])("sends as many turns to GPT as its number allows: %s", async (_why, values, onGpt) => {
    await numbers(values);
    const owner = await agent(claude, wide), peer = await agent(gpt, wide), s = server();
    for (let n = 0; n < 5; n++) await queue(owner);
    await s.drain();
    expect(s.started).toHaveLength(5);
    expect(await db.$count(heartbeatRuns, eq(heartbeatRuns.agentId, peer.id))).toBe(onGpt);
  });

  it("moves nothing in either direction once GPT's number is taken out, and still chooses at zero", async () => {
    await limits(0, 0, 0);
    const busy = await agent(gpt), idle = await agent(claude), s = server();
    const atWork = await queue(busy), held = await queue(busy), first = await queue(idle), next = await queue(await agent(claude));
    await agent(gpt);
    await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, atWork.id));
    await s.drain();
    expect(s.started).toEqual([]);
    await numbers({ claude: 9 });
    await s.drain();
    expect(s.started).toEqual([first.id, next.id]);
    for (const { id, agentId } of [first, next]) expect(await run(id)).toMatchObject({ agentId, status: "running" });
    expect(await run(held.id)).toMatchObject({ agentId: busy.id, status: "queued" });
    await numbers({ gpt: 0, claude: 9 });
    const spare = await agent(claude);
    await s.drain();
    expect(await run(held.id)).toMatchObject({ agentId: spare.id, status: "running" });
  });

  it("chooses for a grouped agent of any role, and goes to Claude while GPT has room but no place for coders", async () => {
    await numbers({ gpt: 9, gptHelpers: 1 });
    const owner = await agent(claude, { role: "qa" }), peer = await agent(gpt, { role: "qa" }), s = server();
    const first = await queue(owner);
    await s.drain();
    expect(await run(first.id)).toMatchObject({ agentId: peer.id, status: "running" });
    const second = await queue(owner), held = await queue(await agent(gpt)), spare = await agent(claude);
    await s.drain();
    expect(await run(second.id)).toMatchObject({ agentId: owner.id, status: "running" });
    expect(await run(held.id)).toMatchObject({ agentId: spare.id, status: "running" });
  });

  it("counts an engineer without a group as a coder, but never moves the turn", async () => {
    await numbers({ gpt: 9, gptHelpers: 1 });
    const alone = { metadata: null }, s = server();
    const first = await queue(await agent(gpt, alone)), held = await queue(await agent(gpt, alone)), grouped = await queue(await agent(gpt));
    const spare = await agent(claude);
    await s.drain();
    expect(await run(first.id)).toMatchObject({ agentId: first.agentId, status: "running" });
    expect(await run(held.id)).toMatchObject({ agentId: held.agentId, status: "queued" });
    expect(await run(grouped.id)).toMatchObject({ agentId: spare.id, status: "running" });
  });

  describe("with a Gemini coder on a computer of its own", () => {
    const small = { kvLabels: { "coding.size": "small" } };
    async function geminiCoder(patch: Partial<typeof agents.$inferInsert> = {}) {
      const [computer] = await db.insert(environments).values({ name: randomUUID(), driver: "ssh", config: { host: "computer.example.test" } }).returning();
      return agent(gemini, { role: "general", adapterType: "paperclip_runner", defaultEnvironmentId: computer!.id,
        adapterConfig: { provider: "acpx", acpxAgent: "antigravity", model: gemini }, ...patch });
    }
    const start = (id: string) => db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, id));

    it("gives it only a marked task, with its model and no other provider's settings", async () => {
      const peer = await agent(gpt), coder = await geminiCoder(), s = server();
      const other = await queue(await agent(claude)), marked = await queue(await agent(claude), small);
      await s.drain();
      expect(s.started).toEqual([other.id, marked.id]);
      expect(await run(other.id)).toMatchObject({ agentId: peer.id, status: "running" });
      expect(await run(marked.id)).toMatchObject({ agentId: coder.id, status: "running", createdAt: marked.createdAt });
      const moved = await task(marked.issueId);
      expect(moved).toMatchObject({ assigneeAgentId: coder.id, assigneeAdapterOverrides: { adapterConfig: { model: gemini } } });
      expect(Object.keys(moved.assigneeAdapterOverrides!.adapterConfig as object)).toEqual(["model"]);
      expect(projectPaperclipRunnerTaskConfig("acpx_runtime", coder.adapterConfig, moved.assigneeAdapterOverrides!.adapterConfig))
        .toEqual(coder.adapterConfig);
    });

    it("goes on to GPT and then to Claude once it is at work", async () => {
      const coder = await geminiCoder(), peer = await agent(gpt), s = server();
      const waiting = [];
      for (let n = 0; n < 3; n++) waiting.push(await queue(await agent(claude), small));
      await s.drain();
      expect(s.started).toEqual(waiting.map(({ id }) => id));
      expect((await Promise.all(waiting.map(({ id }) => run(id)))).map(row => row.agentId)).toEqual([coder.id, peer.id, waiting[2]!.agentId]);
    });

    it("offers it a marked task while both other providers are full", async () => {
      await limits(0, 0, 0);
      const coder = await geminiCoder(), s = server();
      const other = await queue(await agent(claude)), marked = await queue(await agent(gpt), small);
      await s.drain();
      expect(s.started).toEqual([marked.id]);
      expect((await run(marked.id)).agentId).toBe(coder.id);
      expect(await run(other.id)).toMatchObject({ agentId: other.agentId, status: "queued" });
    });

    it.each([true, false])("moves what waits with it to GPT, then Claude, only while it is busy (marked: %s)", async marked => {
      const coder = await geminiCoder(), peer = await agent(gpt), spare = await agent(claude), s = server(), label = marked ? small : {};
      const first = await queue(coder, label);
      await s.drain();
      expect(await run(first.id)).toMatchObject({ agentId: coder.id, status: "running" });
      const second = await queue(coder, label), third = await queue(coder, label);
      await s.drain();
      expect(s.started).toEqual([first.id, second.id, third.id]);
      expect(await run(second.id)).toMatchObject({ agentId: peer.id, status: "running", createdAt: second.createdAt });
      expect(await run(third.id)).toMatchObject({ agentId: spare.id, status: "running" });
      expect((await task(second.issueId)).assigneeAdapterOverrides).toEqual({ adapterConfig: { model: gpt, piRpcThinkingLevel: "high" } });
    });

    it.each(["saved folder", "chosen folder", "computer", "size of computer", "network rules", "settings"])(
      "leaves a marked task with its own %s where it is, in both directions", async own => {
        await limits(0, 9, 9);
        const coder = await geminiCoder(), owner = await agent(claude), s = server();
        const [folder] = await db.insert(executionWorkspaces).values({ companyId, name: "Saved", mode: "isolated_workspace", strategyType: "project_primary",
          projectId: (await db.insert(projects).values({ companyId, name: "Example" }).returning())[0]!.id }).returning();
        const place = {
          "saved folder": { executionWorkspaceId: folder!.id },
          "chosen folder": { workspaceSelection: { version: 1 as const, source: "explicit" as const, selection: { kind: "existing" as const, workspaceId: folder!.id } } },
          "computer": { executionWorkspaceSettings: { environmentId: randomUUID() } },
          "size of computer": { executionWorkspaceSettings: { sandboxSize: "large" } },
          "network rules": { executionWorkspaceSettings: { networkEgress: { allowFqdns: ["example.test"] } } },
          "settings": { assigneeAdapterOverrides: { adapterConfig: { model: claude, cwd: "/work/example" } } },
        }[own]!;
        const first = await queue(owner, { ...small, ...place });
        await s.drain();
        expect(await run(first.id)).toMatchObject({ agentId: owner.id, status: "running" });
        const busy = await queue(coder), held = await queue(coder, { ...small, ...place });
        await start(busy.id);
        await agent(claude);
        await s.drain();
        expect(await run(held.id)).toMatchObject({ agentId: coder.id, status: "queued" });
      });

    it("leaves a marked task of a project whose folders are with another computer's provider", async () => {
      await limits(0, 9, 9);
      await geminiCoder();
      const [project] = await db.insert(projects).values({ companyId, name: "Example",
        executionWorkspacePolicy: { enabled: true, storageProviderPluginId: randomUUID() } }).returning();
      const first = await queue(await agent(claude), { ...small, projectId: project!.id });
      await server().drain();
      expect(await run(first.id)).toMatchObject({ agentId: first.agentId, status: "running" });
    });

    it("lets two controllers compete for its one place without losing or duplicating a turn", async () => {
      await limits(0, 0, 0);
      vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "2");
      const coder = await geminiCoder();
      const a = await queue(await agent(claude), small), b = await queue(await agent(claude), { ...small, priority: "critical" });
      const other = createDb(database.connectionString, { maxConnections: 6 });
      runSlotMemory(other).given.add(randomUUID()); // oldest vs highest priority
      let drains: Promise<void[]> | undefined;
      try {
        const one = server(), two = server(other);
        await db.transaction(async tx => {
          await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('paperclip:heartbeat:server-run-slot-admission', 0))`);
          drains = Promise.all([one.drain(), two.drain()]);
          // The second may wait for the first one's hold on the agent instead.
          await vi.waitFor(async () => {
            const [row] = await tx.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_locks
              where locktype = 'advisory' and not granted`);
            expect(row!.waiting).toBeGreaterThan(0);
          }, { timeout: 1_800, interval: 10 });
        });
        await drains;
        expect([...one.started, ...two.started]).toHaveLength(1);
        expect(await db.$count(heartbeatRuns, eq(heartbeatRuns.status, "running"))).toBe(1);
        expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.status, "running")))[0]!.agentId).toBe(coder.id);
        await limits(0, 1, 1);
        await two.drain();
        expect([...one.started, ...two.started].sort()).toEqual([a.id, b.id].sort());
        expect(await db.$count(heartbeatRuns)).toBe(2);
        for (const original of [a, b]) expect(await run(original.id)).toMatchObject({ status: "running", createdAt: original.createdAt });
      } finally {
        await drains;
        clearTimeout(runSlotMemory(other).again);
        await other.$client.end();
      }
    });
  });

  it("lets two controllers compete for one place without losing or duplicating a turn", async () => {
    await limits(1, 0, 0);
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "2");
    const secondGroup = { metadata: { codingGroup: "review" } };
    const a = await queue(await agent(claude)), b = await queue(await agent(claude, secondGroup), { priority: "critical" });
    await agent(gpt);
    await agent(gpt, secondGroup);
    const other = createDb(database.connectionString, { maxConnections: 6 });
    runSlotMemory(other).given.add(randomUUID()); // oldest vs highest priority
    let drains: Promise<void[]> | undefined;
    try {
      const one = server(), two = server(other);
      await db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('paperclip:heartbeat:server-run-slot-admission', 0))`);
        drains = Promise.all([one.drain(), two.drain()]);
        await vi.waitFor(async () => {
          const [row] = await tx.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_locks
            where locktype = 'advisory' and not granted`);
          expect(row!.waiting).toBe(2);
        }, { timeout: 1_800, interval: 10 });
      });
      await drains;
      expect([...one.started, ...two.started]).toHaveLength(1);
      expect([(await run(a.id)).status, (await run(b.id)).status].sort()).toEqual(["queued", "running"]);
      await limits(0, 1, 1);
      await two.drain();
      expect([...one.started, ...two.started].sort()).toEqual([a.id, b.id].sort());
      expect(await db.$count(heartbeatRuns)).toBe(2);
      for (const original of [a, b]) expect((await run(original.id)).createdAt).toEqual(original.createdAt);
    } finally {
      await drains;
      clearTimeout(runSlotMemory(other).again);
      await other.$client.end();
    }
  });
});
