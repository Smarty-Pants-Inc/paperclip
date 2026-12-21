/**
 * A run that was never prepared takes its task's project when its first preparation starts. This file holds the edges
 * of that write, each compared with "the run after an idle move": the run made when the same task is moved while it
 * has no run, and is then woken.
 *
 *  - D: a successor of a run that worked in the old project keeps none of the old project's values.
 *  - H: a start that handed its run to the next server at shutdown writes nothing.
 *  - S: a start whose run has a Stop writes nothing.
 *  - W: a task that goes back and forth while its run prepares does not get the old project's cached guidance.
 *
 * Real Postgres, real wakes, claims and preparation, the real tool gateway with real connection guidance, and a real
 * adapter dispatch. The seams only act at a moment: they move the task, or read the stored run, and then call through.
 */
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, budgetReservations, companies, companyMemberships, connectionGrants, createDb, heartbeatRuns, issues,
  nativeRunFinalizations, projects, projectWorkspaces, toolApplications, toolCatalogEntries, toolConnections, toolPolicies, type Db } from "@paperclipai/db";
import { recoveryPostgresSupport, startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { createTestToolGatewayService } from "../../__tests__/helpers/tool-gateway-service-harness.js";
import { registerServerAdapter, unregisterServerAdapter, type AdapterExecutionContext } from "../../adapters/index.js";
import { heartbeatService } from "../heartbeat.js";
import { registerAssignedMcpGateway } from "../native-runtime/assigned-mcp-tools.js";
import { materializeNativeProviderCapacityRetry } from "../native-runtime/native-provider-capacity-retry.js";
import { reconcileSafeNativeReplacements } from "../native-runtime/native-safe-replacement.js";
import { toolAccessService } from "../tool-access.js";

type Moment = (runId: string) => Promise<void>;
/** By task: right after a run was claimed and before its start reads the task. */
const beforeTaskRead = vi.hoisted(() => new Map<string, (runId: string) => Promise<void>>());
vi.mock("../execution-workspaces.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../execution-workspaces.js")>();
  return { ...actual, executionWorkspaceService: (...args: Parameters<typeof actual.executionWorkspaceService>) => {
    const service = actual.executionWorkspaceService(...args);
    return { ...service, applyPendingTaskWorkspaceSelection: async (...input: Parameters<typeof service.applyPendingTaskWorkspaceSelection>) => {
      if (input[0].runId) await beforeTaskRead.get(input[0].issueId)?.(input[0].runId);
      return service.applyPendingTaskWorkspaceSelection(...input);
    } };
  } };
});
/** By task, once: around the check of a warm entry against the live task. */
const aroundWarmCheck = vi.hoisted(() => new Map<string, { before: () => Promise<void>; after: () => Promise<void> }>());
vi.mock("../heartbeat/warm-turn-prepare-fingerprint.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../heartbeat/warm-turn-prepare-fingerprint.js")>();
  return { ...actual, readWarmTurnPrepareRevisionFingerprintDetailed: async (...input: Parameters<typeof actual.readWarmTurnPrepareRevisionFingerprintDetailed>) => {
    const hook = aroundWarmCheck.get(input[1].issueId);
    aroundWarmCheck.delete(input[1].issueId);
    await hook?.before();
    try { return await actual.readWarmTurnPrepareRevisionFingerprintDetailed(...input); } finally { await hook?.after(); }
  } };
});

const run = promisify(execFile);
/** A checkout with one commit, on this branch. */
async function checkout(directory: string, branch: string, repoUrl: string) {
  await mkdir(directory, { recursive: true });
  const git = (...args: string[]) => run("git", ["-C", directory, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", ...args]);
  await git("init", "-q", "-b", branch);
  await git("commit", "-q", "--allow-empty", "-m", "Fixture");
  await git("remote", "add", "origin", repoUrl);
}

const describePostgres = recoveryPostgresSupport.supported ? describe : describe.skip;
const guidanceOf = (input: AdapterExecutionContext | undefined) =>
  String((input?.context as { connectionInstructions?: { text?: string } } | undefined)?.connectionInstructions?.text ?? "");

describePostgres("a run takes its task's project before its first preparation: the edges", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: Db & ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let home: string;
  const adapterType = "codex_local";
  const saved = { home: process.env.PAPERCLIP_HOME, api: process.env.PAPERCLIP_API_URL, shared: process.env.PAPERCLIP_CROSS_PROCESS_WORK };
  const seen = new Map<string, AdapterExecutionContext>();
  /** By run: the setup's read of its connection guidance. It is after the write, and before the run has a workspace. */
  const atGuidanceRead = new Map<string, Moment>();
  /** By task: what the agent does in its turn. The default leaves the task in review, so nothing follows the run. */
  const turn = new Map<string, Moment>();

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("moved-task-first-preparation-");
    db = createDb(temporary.connectionString) as typeof db;
    home = await mkdtemp(path.join(tmpdir(), "paperclip-moved-task-first-preparation-"));
    process.env.PAPERCLIP_HOME = home;
    process.env.PAPERCLIP_API_URL = "http://127.0.0.1:3100";
    heartbeat = heartbeatService(db);
    const gateway = createTestToolGatewayService(db);
    registerAssignedMcpGateway(db, { ...gateway, resolveConnectionInstructionsForRun: async (...input: Parameters<typeof gateway.resolveConnectionInstructionsForRun>) => {
      const hook = atGuidanceRead.get(input[0].runId);
      atGuidanceRead.delete(input[0].runId);
      await hook?.(input[0].runId);
      return gateway.resolveConnectionInstructionsForRun(...input);
    } });
    registerServerAdapter({
      type: adapterType, supportsLocalAgentJwt: false,
      execute: async input => {
        seen.set(input.runId, input);
        const issueId = String(input.context.issueId);
        const act = turn.get(issueId);
        turn.delete(issueId);
        if (act) await act(input.runId);
        else await db.update(issues).set({ status: "in_review" }).where(eq(issues.id, issueId));
        return { exitCode: 0, signal: null, timedOut: false, resultJson: {} };
      },
      testEnvironment: async () => ({ adapterType, status: "pass", checks: [], testedAt: new Date().toISOString() }),
    });
  }, 60_000);
  afterEach(() => {
    beforeTaskRead.clear(); aroundWarmCheck.clear(); atGuidanceRead.clear(); turn.clear();
    if (saved.shared === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK; else process.env.PAPERCLIP_CROSS_PROCESS_WORK = saved.shared;
  });
  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    unregisterServerAdapter(adapterType);
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (saved.home === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = saved.home;
    if (saved.api === undefined) delete process.env.PAPERCLIP_API_URL; else process.env.PAPERCLIP_API_URL = saved.api;
    if (home) await rm(home, { recursive: true, force: true });
  });

  /**
   * One agent and two projects. Each project has guidance that the other blocks. With `workspaces`, each also has its
   * own directory, repository and branch; without them the cache's other inputs are the same for both projects.
   */
  async function seed(options: { workspaces?: boolean } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), oldProject = randomUUID(), newProject = randomUUID();
    const userId = `moved-task-user-${companyId}`;
    await db.insert(authUsers).values({ id: userId, name: "Moved task user", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Moved task fixture", issuePrefix: `M${companyId.slice(0, 6)}` });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
    await db.insert(projects).values([{ id: oldProject, companyId, name: "Old project" }, { id: newProject, companyId, name: "New project" }]);
    const old = { project: oldProject, workspace: randomUUID(), path: path.join(home, `old-${companyId}`), repository: `old-repository-${companyId}`, branch: `old-branch-${companyId}`, guidance: "GUIDANCE-OLD" };
    if (options.workspaces) {
      const next = { workspace: randomUUID(), path: path.join(home, `new-${companyId}`) };
      await checkout(old.path, old.branch, `https://example.test/${old.repository}.git`);
      await checkout(next.path, `new-branch-${companyId}`, `https://example.test/new-repository-${companyId}.git`);
      await db.insert(projectWorkspaces).values([
        { id: old.workspace, companyId, projectId: oldProject, name: "Old checkout", cwd: old.path, isPrimary: true,
          repoUrl: `https://example.test/${old.repository}.git`, repoRef: old.branch },
        { id: next.workspace, companyId, projectId: newProject, name: "New checkout", cwd: next.path, isPrimary: true,
          repoUrl: `https://example.test/new-repository-${companyId}.git`, repoRef: `new-branch-${companyId}` },
      ]);
    }
    await db.insert(agents).values({ id: agentId, companyId, name: "Moved task reader", adapterType, status: "idle",
      adapterConfig: { model: "agent-model" }, runtimeConfig: {} });
    const access = toolAccessService(db);
    for (const [label, blockedIn] of [["OLD", newProject], ["NEW", oldProject]] as const) {
      const key = `moved-${label.toLowerCase()}-${randomUUID().slice(0, 8)}`;
      const [application] = await db.insert(toolApplications).values({ companyId, applicationKey: key, name: `Guidance ${label}`, type: "mcp_http", status: "active" }).returning();
      const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application!.id, name: `${label} only`, uid: `test/${randomUUID()}`,
        transport: "mcp_remote", status: "active", enabled: true, healthStatus: "ok", credentialPolicy: "shared", config: { url: "https://8.8.8.8/mcp" } }).returning();
      await db.insert(connectionGrants).values({ companyId, connectionId: connection!.id, kind: "organization", credentialSecretRefs: [], status: "active", isDefault: true });
      const [entry] = await db.insert(toolCatalogEntries).values({ companyId, applicationId: application!.id, connectionId: connection!.id, entryKind: "tool",
        name: `read_${label.toLowerCase()}`, toolName: `read_${label.toLowerCase()}`, title: `Read ${label}`, riskLevel: "read", isReadOnly: true, status: "active",
        versionHash: randomUUID(), schemaHash: randomUUID() }).returning();
      await access.updateConnection(connection!.id, { agentInstructions: { enabled: true, text: `GUIDANCE-${label}: use this connection here.` } });
      await access.finishGalleryAppConnection(companyId, connection!.id, { enabledCatalogEntryIds: [entry!.id], askFirstCatalogEntryIds: [], access: { agentIds: [agentId] } });
      await db.insert(toolPolicies).values({ companyId, name: `${label} guidance blocked elsewhere`, policyType: "block", priority: 0,
        selectors: { connectionId: connection!.id, projectIds: [blockedIn] } });
    }
    let number = 0;
    const task = async () => {
      const issueId = randomUUID();
      await db.insert(issues).values({ id: issueId, companyId, projectId: oldProject, title: `Moved task ${++number}`, status: "todo",
        assigneeAgentId: agentId, responsibleUserId: userId, issueNumber: number });
      return { issueId, moveTo: async (projectId: string | null) => { await db.update(issues).set({ projectId }).where(eq(issues.id, issueId)); } };
    };
    return { companyId, agentId, oldProject, newProject, old, task };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;
  type Task = Awaited<ReturnType<Fixture["task"]>>;

  const rowOf = async (runId: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
  const contextOf = (row: { contextSnapshot: unknown }) => (row.contextSnapshot ?? {}) as Record<string, unknown>;
  const manual = { source: "on_demand", triggerDetail: "manual", reason: "manual" } as const;
  const assigned = { source: "assignment", triggerDetail: "system", reason: "issue_assigned" } as const;
  const wake = async (f: Fixture, t: Task, by: typeof manual | typeof assigned = manual) => {
    const run = await heartbeat.wakeup(f.agentId, { ...by, payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId } });
    expect(run).not.toBeNull();
    await heartbeat.drainActiveRunExecutions();
    return run!;
  };
  /** Which of the old project's values the whole stored run holds, and where. */
  const oldValuesIn = (row: Record<string, unknown>, old: Record<string, string>) => {
    const found = new Set<string>();
    const walk = (value: unknown, at: string): void => {
      if (typeof value === "string") { for (const [label, text] of Object.entries(old)) if (value.includes(text)) found.add(`${at}: ${label}`); }
      else if (value && typeof value === "object" && !(value instanceof Date))
        for (const [key, inner] of Object.entries(value)) walk(inner, at ? `${at}.${key}` : key);
    };
    walk(row, "");
    return [...found].sort();
  };

  /** A run that worked in the old project, with that project's workspace in its stored context. */
  async function workedInOldProject(f: Fixture, t: Task) {
    const run = await wake(f, t);
    const row = await rowOf(run.id);
    expect(row.status).toBe("succeeded");
    const [task] = await db.select().from(issues).where(eq(issues.id, t.issueId));
    const old = { ...f.old, ...(task!.executionWorkspaceId ? { executionWorkspace: task!.executionWorkspaceId } : {}) };
    expect(oldValuesIn(row, old).join("\n"), "the run worked in the old project's directory").toMatch(/paperclipWorkspace[^\n]*: path/);
    // What a preparation also stores, and this fixture's agent and projects do not have: services, app guidance, the
    // branch pin and an earlier attempt's directory. In base's shape, with this project's values.
    const service = { serviceName: "preview", cwd: f.old.path, projectId: f.old.project, url: `http://127.0.0.1/${f.old.repository}` };
    const context = contextOf(row), wakeInput = (context.paperclipWake ?? {}) as Record<string, unknown>;
    const priorWorkspace = { path: f.old.path, branchName: f.old.branch };
    await db.update(heartbeatRuns).set({ contextSnapshot: { ...context, paperclipRuntimeServices: [service], paperclipRuntimeServiceIntents: [{ name: "preview", cwd: f.old.path }],
      paperclipRuntimePrimaryUrl: service.url, priorWorkspace,
      executionContinuation: { ...(context.executionContinuation as object), priorWorkspace },
      paperclipWake: { ...wakeInput, executionWorkspace: { branchName: f.old.branch }, connectorSkillInstructions: f.old.guidance, mcpAppContext: { app: f.old.repository },
        executionContinuation: { ...(wakeInput.executionContinuation as object), priorWorkspace } } } }).where(eq(heartbeatRuns.id, row.id));
    return { run: await rowOf(row.id), old };
  }
  /** Makes that row the failed native run its real successor lanes start from: one that reached its first turn. */
  async function asFailedNativeRun(f: Fixture, t: Task, runId: string) {
    const context = contextOf(await rowOf(runId));
    await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: t.issueId, status: "failed", driverKind: "codex_app_server",
      contextSnapshot: { ...context, firstTurnQueuedInput: { schema: "paperclip.first-turn-queued-input.v1", runId, claimedAt: new Date().toISOString() } },
      runnerProfileJson: { recoveryEventInventoryVersion: 1, nativeExecutionInput: { provider: { kind: "codex" }, workspace: { cwd: f.old.path } } },
    }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ status: "in_progress", executionRunId: null, checkoutRunId: null }).where(eq(issues.id, t.issueId));
  }
  const successorOf = async (runId: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, runId)))[0];

  /** Each real lane that makes a run from another run's stored context. It returns the successor, not started. */
  const carriers: Record<string, (f: Fixture, t: Task, runId: string) => Promise<void>> = {
    "the ordinary retry": async (f, t, runId) => {
      await db.update(heartbeatRuns).set({ status: "failed", error: "runner exited", errorCode: "native_runner_process_exited",
        resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).where(eq(heartbeatRuns.id, runId));
      await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, t.issueId));
      expect(await heartbeat.scheduleBoundedRetry(runId, { random: () => 0 })).toMatchObject({ outcome: "scheduled" });
    },
    "the safe native replacement": async (f, t, runId) => {
      await asFailedNativeRun(f, t, runId);
      await db.insert(nativeRunFinalizations).values({ runId, companyId: f.companyId, issueId: t.issueId, phase: "terminal_failure", attempt: 1,
        failureCode: "native_session_cleanup_quarantined", failureDetail: {} });
      await reconcileSafeNativeReplacements(db, new Date(), { verifyStoppedSession: async run => run.id === runId ? { evidence: {}, retire: () => true } : null });
    },
    "the native retry after a provider overload": async (f, t, runId) => {
      await asFailedNativeRun(f, t, runId);
      await db.transaction(tx => materializeNativeProviderCapacityRetry({ tx: tx as unknown as Db, companyId: f.companyId, issueId: t.issueId, runId, agentId: f.agentId }));
    },
  };
  /** Starts the waiting successor, reads its stored row after the write and before it has a workspace, and lets it finish. */
  async function startAndRead(runId: string) {
    let stored: typeof heartbeatRuns.$inferSelect | undefined;
    atGuidanceRead.set(runId, async id => { stored = await rowOf(id); });
    if ((await rowOf(runId)).status === "scheduled_retry") await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 24 * 3_600_000));
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    return { stored: stored!, final: await rowOf(runId) };
  }
  /** The run after an idle move, read at the same point. */
  async function afterIdleMove(f: Fixture) {
    const t = await f.task();
    const { old } = await workedInOldProject(f, t);
    await t.moveTo(f.newProject);
    let stored: typeof heartbeatRuns.$inferSelect | undefined;
    beforeTaskRead.set(t.issueId, async runId => { atGuidanceRead.set(runId, async id => { stored = await rowOf(id); }); });
    await wake(f, t);
    beforeTaskRead.delete(t.issueId);
    expect(stored, "the run after an idle move read its guidance").toBeDefined();
    return oldValuesIn(stored!, old);
  }

  describe("D: a successor keeps nothing of the old project", () => {
    it.each(Object.keys(carriers))("%s", async carrier => {
      const f = await seed({ workspaces: true });
      const expected = await afterIdleMove(f);
      const t = await f.task();
      const { run, old } = await workedInOldProject(f, t);
      await carriers[carrier]!(f, t, run.id);
      const successor = await successorOf(run.id);
      expect(successor, "the lane made a successor").toBeDefined();
      expect(contextOf(successor!).projectId, "the successor was made with the old project").toBe(f.oldProject);
      await t.moveTo(f.newProject);

      const { stored, final } = await startAndRead(successor!.id);
      expect(contextOf(stored).projectId).toBe(f.newProject);
      expect(oldValuesIn(stored, old)).toEqual(expected);
      expect(final).toMatchObject({ status: "succeeded", errorCode: null });
      expect(guidanceOf(seen.get(final.id))).toContain("GUIDANCE-NEW");
      expect(guidanceOf(seen.get(final.id))).not.toContain("GUIDANCE-OLD");
      const holds = await db.select().from(budgetReservations).where(and(eq(budgetReservations.companyId, f.companyId), eq(budgetReservations.runId, final.id)));
      expect(holds.map(hold => hold.projectId)).toEqual([f.newProject]);
    }, 120_000);

    it("the retry for a missing comment, made by the run whose task moved while it worked", async () => {
      const f = await seed({ workspaces: true });
      const expected = await afterIdleMove(f);
      const t = await f.task();
      let stored: typeof heartbeatRuns.$inferSelect | undefined;
      // The agent's turn moves its own task and leaves it open without a comment.
      turn.set(t.issueId, async workingId => {
        await t.moveTo(f.newProject);
        beforeTaskRead.set(t.issueId, async runId => { if (runId !== workingId) atGuidanceRead.set(runId, async id => { stored = await rowOf(id); }); });
      });
      const first = await wake(f, t, assigned);
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      const successor = await successorOf(first.id);
      expect(contextOf(successor!)).toMatchObject({ retryReason: "missing_issue_comment", projectId: f.newProject });
      const [task] = await db.select().from(issues).where(eq(issues.id, t.issueId));
      expect(oldValuesIn(stored!, { ...f.old, executionWorkspace: task!.executionWorkspaceId! })).toEqual(expected);
      expect(successor).toMatchObject({ status: "succeeded", errorCode: null });
      expect(contextOf(await rowOf(first.id)).projectId, "the run that worked keeps its project").toBe(f.oldProject);
    }, 120_000);

    it("a task moved to no project", async () => {
      const f = await seed({ workspaces: true });
      const t = await f.task();
      const { run, old } = await workedInOldProject(f, t);
      await carriers["the ordinary retry"]!(f, t, run.id);
      await t.moveTo(null);
      const { stored, final } = await startAndRead((await successorOf(run.id))!.id);
      expect(contextOf(stored)).not.toHaveProperty("projectId");
      expect(oldValuesIn(stored, { project: old.project, workspace: old.workspace })).toEqual([]);
      expect(final).toMatchObject({ status: "succeeded", errorCode: null });
      expect((final.usageJson as { ledgerScope?: { projectId?: unknown } }).ledgerScope).toMatchObject({ projectId: null });
    }, 120_000);
  });

  it("H: a start that handed its run to the next server at shutdown leaves the run as it was", async () => {
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    const f = await seed();
    const t = await f.task();
    // The drain hands over only a Runner agent's setup.
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" } }).where(eq(agents.id, f.agentId));
    let handedOver: typeof heartbeatRuns.$inferSelect | undefined;
    beforeTaskRead.set(t.issueId, async runId => {
      beforeTaskRead.delete(t.issueId);
      await t.moveTo(f.newProject);
      const drained = await heartbeat.drainRunningRunsForShutdown("SIGTERM", new Date(), [runId]);
      expect(drained.restartSuspendedRunIds, "the drain handed the run over").toEqual([runId]);
      handedOver = await rowOf(runId);
    });
    const run = await wake(f, t);
    expect(handedOver, "the run was handed over before its start read the task").toBeDefined();
    expect(handedOver).toMatchObject({ status: "running", executionStage: "preparing", controllerBootId: expect.any(String) });
    expect(contextOf(handedOver!).projectId).toBe(f.oldProject);
    // A start can still add what it prepared; it takes nothing away and changes no project.
    expect(contextOf(await rowOf(run.id))).toMatchObject(contextOf(handedOver!));
  }, 90_000);

  it("S: a start whose run has a Stop leaves the run's project as it was", async () => {
    const f = await seed();
    const t = await f.task();
    beforeTaskRead.set(t.issueId, async runId => {
      beforeTaskRead.delete(t.issueId);
      await t.moveTo(f.newProject);
      // Base's first write of a Stop on a running run (run-control.ts).
      await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"executionCancellation":{"state":"requested"}}'::jsonb` })
        .where(eq(heartbeatRuns.id, runId));
    });
    const run = await wake(f, t);
    expect(contextOf(await rowOf(run.id)).projectId).toBe(f.oldProject);
    expect(seen.has(run.id)).toBe(false);
  }, 90_000);

  it("W: a task that goes back while its run prepares, and returns before the final check, does not give the run the old project's guidance", async () => {
    const f = await seed();
    const t = await f.task();
    // The first run stores its prepared setup, made in the old project, for the task's next run.
    const first = await wake(f, t);
    expect(guidanceOf(seen.get(first.id))).toContain("GUIDANCE-OLD");
    const steps: string[] = [];
    beforeTaskRead.set(t.issueId, async () => {
      beforeTaskRead.delete(t.issueId);
      await t.moveTo(f.newProject); steps.push("moved before the start read the task");
      aroundWarmCheck.set(t.issueId, {
        before: async () => { await t.moveTo(f.oldProject); steps.push("back in the old project for the warm check"); },
        after: async () => { await t.moveTo(f.newProject); steps.push("in the new project again"); },
      });
    });
    const run = await wake(f, t);
    expect(steps[0]).toBe("moved before the start read the task");
    expect(contextOf(await rowOf(run.id)).projectId).toBe(f.newProject);
    expect(seen.has(run.id), "the run reached its agent").toBe(true);
    expect(guidanceOf(seen.get(run.id))).not.toContain("GUIDANCE-OLD");
    expect(guidanceOf(seen.get(run.id))).toContain("GUIDANCE-NEW");
  }, 90_000);

  it("leaves the stored run alone when its task has not moved", async () => {
    const f = await seed({ workspaces: true });
    const t = await f.task();
    const { run } = await workedInOldProject(f, t);
    await carriers["the ordinary retry"]!(f, t, run.id);
    const waiting = (await successorOf(run.id))!;
    // An unmoved task's next run is prepared from the cache, so read the stored run at the cache's check.
    let stored: typeof heartbeatRuns.$inferSelect | undefined;
    aroundWarmCheck.set(t.issueId, { before: async () => { stored = await rowOf(waiting.id); }, after: async () => {} });
    const { final } = await startAndRead(waiting.id);
    const { projectId, paperclipWorkspace, connectionInstructions } = contextOf(waiting);
    expect(projectId).toBe(f.oldProject);
    expect(contextOf(stored!)).toMatchObject({ projectId, paperclipWorkspace, connectionInstructions });
    expect(final).toMatchObject({ status: "succeeded", errorCode: null });
  }, 90_000);
});
