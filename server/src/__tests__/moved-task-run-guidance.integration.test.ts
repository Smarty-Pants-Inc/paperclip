/**
 * What a moved task's run gets: its connection guidance, its environment and, for a task that already has a
 * workspace, its directory.
 *
 * 1. The warm prepare cache keeps a run's prepared configuration (environment, connection guidance, skills) for the
 *    task's next turn. Its key is company:agent:task, and its revision fingerprint watches the task's CURRENT project.
 *    A preparation runs under the project its run was ADMITTED under (admitted-project.ts). When the task moved while
 *    a run prepared, the fingerprint read the moved-to project while the guidance was resolved under the admitted one;
 *    the entry then served that guidance to the task's later runs in the moved-to project. The admitted project is now
 *    an input of the cache's digest.
 * 2. A task that already has a workspace keeps it across a project move (project-move-workspace-reconciliation.ts):
 *    a run queued before the move gets the same directory, environment and guidance as a run made after an idle move.
 *
 * Real wakes, real admission, real preparation with the real tool gateway and its connection guidance, and a real
 * adapter dispatch. The seams only move the task: right before a preparation's first fingerprint read, or while a
 * run is queued (when preparation applies a pending workspace move, as the heartbeat-admitted-project test does).
 */
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, connectionGrants, createDb, heartbeatRuns, issues, projects, projectWorkspaces,
  toolApplications, toolCatalogEntries, toolConnections, toolPolicies } from "@paperclipai/db";
import { registerServerAdapter, unregisterServerAdapter, type AdapterExecutionContext } from "../adapters/index.js";
import { heartbeatService } from "../services/heartbeat.js";
import { registerAssignedMcpGateway } from "../services/native-runtime/assigned-mcp-tools.js";
import { toolAccessService } from "../services/tool-access.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "./helpers/recovery-postgres.js";
import { createTestToolGatewayService } from "./helpers/tool-gateway-service-harness.js";

/** Runs once (by task), right before a preparation's first read of the warm cache's revision fingerprint. */
const beforeFingerprint = vi.hoisted(() => new Map<string, () => Promise<void>>());
vi.mock("../services/heartbeat/warm-turn-prepare-fingerprint.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../services/heartbeat/warm-turn-prepare-fingerprint.js")>();
  return { ...actual, readWarmTurnPrepareRevisionFingerprintDetailed: async (...input: Parameters<typeof actual.readWarmTurnPrepareRevisionFingerprintDetailed>) => {
    const hook = beforeFingerprint.get(input[1].issueId);
    if (hook) { beforeFingerprint.delete(input[1].issueId); await hook(); }
    return actual.readWarmTurnPrepareRevisionFingerprintDetailed(...input);
  } };
});

/** Called (by task) with the run id each time a pending workspace move is applied: at admission and in preparation. */
const beforePreparation = vi.hoisted(() => new Map<string, (runId: string | null) => Promise<void>>());
vi.mock("../services/execution-workspaces.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../services/execution-workspaces.js")>();
  return { ...actual, executionWorkspaceService: (...args: Parameters<typeof actual.executionWorkspaceService>) => {
    const service = actual.executionWorkspaceService(...args);
    return { ...service, applyPendingTaskWorkspaceSelection: async (...input: Parameters<typeof service.applyPendingTaskWorkspaceSelection>) => {
      await beforePreparation.get(input[0].issueId)?.(input[0].runId ?? null);
      return service.applyPendingTaskWorkspaceSelection(...input);
    } };
  } };
});

const describePostgres = recoveryPostgresSupport.supported ? describe : describe.skip;
const guidanceOf = (input: AdapterExecutionContext | undefined) =>
  String((input?.context as { connectionInstructions?: { text?: string } } | undefined)?.connectionInstructions?.text ?? "");
const directoryOf = (input: AdapterExecutionContext | undefined) =>
  (input?.context as { paperclipWorkspace?: { cwd?: string } } | undefined)?.paperclipWorkspace?.cwd ?? null;
const envOf = (input: AdapterExecutionContext | undefined) => {
  const env = (input?.config as { env?: Record<string, unknown> } | undefined)?.env ?? {};
  return Object.fromEntries(Object.entries(env).filter(([key]) => key.startsWith("PROBE_")).sort());
};

describePostgres("a moved task's run: guidance, environment and directory", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  const adapterType = "codex_local";
  const oldHome = process.env.PAPERCLIP_HOME, oldApiUrl = process.env.PAPERCLIP_API_URL;
  let home: string;
  const seen = new Map<string, AdapterExecutionContext>();

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("moved-task-run-guidance-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-moved-task-guidance-"));
    process.env.PAPERCLIP_HOME = home;
    // Runtime connection delivery names the server's API; nothing here calls it.
    process.env.PAPERCLIP_API_URL = "http://127.0.0.1:3100";
    heartbeat = heartbeatService(db);
    registerAssignedMcpGateway(db, createTestToolGatewayService(db));
    registerServerAdapter({
      type: adapterType, supportsLocalAgentJwt: false,
      execute: async input => {
        seen.set(input.runId, input);
        await db.update(issues).set({ status: "in_review" }).where(eq(issues.id, String(input.context.issueId)));
        return { exitCode: 0, signal: null, timedOut: false, resultJson: {} };
      },
      testEnvironment: async () => ({ adapterType, status: "pass", checks: [], testedAt: new Date().toISOString() }),
    });
  }, 60_000);
  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    unregisterServerAdapter(adapterType);
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    if (oldApiUrl === undefined) delete process.env.PAPERCLIP_API_URL; else process.env.PAPERCLIP_API_URL = oldApiUrl;
    if (home) await rm(home, { recursive: true, force: true });
  });

  /**
   * One agent, projects P1 and P2, and two connections with guidance: one blocked in P2 (P1's guidance only) and one
   * blocked in P1 (P2's guidance only). `withWorkspaces` gives each project its own directory and environment;
   * without it both projects have the same (empty) environment, so the cache's other inputs cannot tell them apart.
   */
  async function seed(options: { withWorkspaces?: boolean } = {}) {
    const companyId = randomUUID(), agentId = randomUUID();
    const [p1, p2] = [randomUUID(), randomUUID()];
    const userId = `moved-task-guidance-user-${companyId}`;
    await db.insert(authUsers).values({ id: userId, name: "Moved task user", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Moved task guidance fixture", issuePrefix: `M${companyId.slice(0, 6)}` });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
    await db.insert(projects).values([
      { id: p1, companyId, name: "Admitted project", ...(options.withWorkspaces ? { env: { PROBE_PROJECT: "P1", PROBE_P1_ONLY: "p1" } } : {}) },
      { id: p2, companyId, name: "Moved-to project", ...(options.withWorkspaces ? { env: { PROBE_PROJECT: "P2", PROBE_P2_ONLY: "p2" } } : {}) },
    ]);
    const directories: Record<string, string> = {};
    if (options.withWorkspaces) {
      for (const [label, projectId] of [["P1", p1], ["P2", p2]] as const) {
        directories[label] = path.join(home, `${label}-${companyId.slice(0, 8)}`);
        await mkdir(directories[label]!, { recursive: true });
        await db.insert(projectWorkspaces).values({ companyId, projectId, name: `${label} checkout`, cwd: directories[label]!, isPrimary: true });
      }
    }
    await db.insert(agents).values({ id: agentId, companyId, name: "Moved task reader", adapterType, status: "idle",
      adapterConfig: { model: "agent-model" }, runtimeConfig: {} });
    const access = toolAccessService(db);
    for (const [label, blockedIn] of [["P1", p2], ["P2", p1]] as const) {
      const key = `moved-${label.toLowerCase()}-${randomUUID().slice(0, 8)}`;
      const [application] = await db.insert(toolApplications).values({ companyId, applicationKey: key, name: `Guidance ${label}`, type: "mcp_http", status: "active" }).returning();
      const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application!.id, name: `${label} only`, uid: `test/${randomUUID()}`,
        transport: "mcp_remote", status: "active", enabled: true, healthStatus: "ok", credentialPolicy: "shared", config: { url: "https://8.8.8.8/mcp" } }).returning();
      await db.insert(connectionGrants).values({ companyId, connectionId: connection!.id, kind: "organization", credentialSecretRefs: [], status: "active", isDefault: true });
      const [entry] = await db.insert(toolCatalogEntries).values({ companyId, applicationId: application!.id, connectionId: connection!.id, entryKind: "tool",
        name: `read_${label.toLowerCase()}`, toolName: `read_${label.toLowerCase()}`, title: `Read ${label}`, riskLevel: "read", isReadOnly: true, status: "active",
        versionHash: randomUUID(), schemaHash: randomUUID() }).returning();
      await access.updateConnection(connection!.id, { agentInstructions: { enabled: true, text: `GUIDANCE-${label}-ONLY: use this connection in ${label}.` } });
      await access.finishGalleryAppConnection(companyId, connection!.id, { enabledCatalogEntryIds: [entry!.id], askFirstCatalogEntryIds: [], access: { agentIds: [agentId] } });
      await db.insert(toolPolicies).values({ companyId, name: `${label} guidance blocked outside ${label}`, policyType: "block", priority: 0,
        selectors: { connectionId: connection!.id, projectIds: [blockedIn] } });
    }
    let number = 0;
    const task = async () => {
      const issueId = randomUUID();
      await db.insert(issues).values({ id: issueId, companyId, projectId: p1, title: `Moved task fixture ${++number}`, status: "todo",
        assigneeAgentId: agentId, responsibleUserId: userId, issueNumber: number });
      return { issueId, moveTask: () => db.update(issues).set({ projectId: p2 }).where(eq(issues.id, issueId)) };
    };
    return { companyId, agentId, p1, p2, directories, task };
  }
  const snapshotOf = async (runId: string) =>
    ((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.contextSnapshot ?? {}) as Record<string, unknown>;
  const wake = async (agentId: string, issueId: string) => {
    const run = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId }, contextSnapshot: { issueId } });
    expect(run).not.toBeNull();
    await heartbeat.drainActiveRunExecutions();
    return run!;
  };

  it("gives P1's guidance to a run in P1 and P2's to a run in P2 (control: an idle move)", async () => {
    const f = await seed();
    const t = await f.task();
    const first = await wake(f.agentId, t.issueId);
    expect(guidanceOf(seen.get(first.id))).toContain("GUIDANCE-P1-ONLY");
    expect(guidanceOf(seen.get(first.id))).not.toContain("GUIDANCE-P2-ONLY");
    await t.moveTask();
    const next = await wake(f.agentId, t.issueId);
    expect(await snapshotOf(next.id)).toMatchObject({ admittedProjectId: f.p2 });
    expect(guidanceOf(seen.get(next.id))).toContain("GUIDANCE-P2-ONLY");
    expect(guidanceOf(seen.get(next.id))).not.toContain("GUIDANCE-P1-ONLY");
  }, 90_000);

  it("never serves what a preparation resolved under the admitted project to a later run of the project its task moved into", async () => {
    const f = await seed();
    const t = await f.task();
    // The run is admitted under P1; the task moves to P2 after that, before the preparation reads the fingerprint.
    let moved = false;
    beforeFingerprint.set(t.issueId, async () => { moved = true; await t.moveTask(); });
    const first = await wake(f.agentId, t.issueId);
    expect(moved, "the task moved while its run prepared").toBe(true);
    // Whatever project the first run ends under, its guidance holds nothing the other project blocks.
    const firstProject = (await snapshotOf(first.id)).admittedProjectId;
    if (firstProject === f.p2) expect(guidanceOf(seen.get(first.id))).not.toContain("GUIDANCE-P1-ONLY");
    else expect(guidanceOf(seen.get(first.id))).not.toContain("GUIDANCE-P2-ONLY");
    // The task's next run starts fresh in P2: it gets P2's own guidance, not the moved-from preparation's.
    const next = await wake(f.agentId, t.issueId);
    expect(await snapshotOf(next.id)).toMatchObject({ admittedProjectId: f.p2, projectId: f.p2 });
    expect(guidanceOf(seen.get(next.id))).not.toContain("GUIDANCE-P1-ONLY");
    expect(guidanceOf(seen.get(next.id))).toContain("GUIDANCE-P2-ONLY");
  }, 90_000);

  it("gives a task that already has a workspace the same directory, environment and guidance whether its run was queued at the move or made after an idle move", async () => {
    const f = await seed({ withWorkspaces: true });
    // Two tasks in P1, each bound to P1's workspace by a first run.
    const idle = await f.task(), queued = await f.task();
    for (const t of [idle, queued]) {
      const first = await wake(f.agentId, t.issueId);
      expect(directoryOf(seen.get(first.id))).toBe(f.directories.P1);
      expect(envOf(seen.get(first.id))).toEqual({ PROBE_P1_ONLY: "p1", PROBE_PROJECT: "P1" });
      const [row] = await db.select({ executionWorkspaceId: issues.executionWorkspaceId }).from(issues).where(eq(issues.id, t.issueId));
      expect(row!.executionWorkspaceId, "the first run bound the task to a workspace").not.toBeNull();
    }
    // An idle move, then a new run.
    await idle.moveTask();
    const afterIdleMove = await wake(f.agentId, idle.issueId);
    // A run queued before the move: the task moves once the run exists and before its preparation reads the task.
    let moved = false;
    beforePreparation.set(queued.issueId, async runId => {
      if (moved || !runId || (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).length === 0) return;
      moved = true; await queued.moveTask();
    });
    const queuedAtMove = await wake(f.agentId, queued.issueId);
    beforePreparation.delete(queued.issueId);
    expect(moved, "the task moved while its run was queued").toBe(true);

    for (const run of [afterIdleMove, queuedAtMove]) {
      const input = seen.get(run.id);
      expect(await snapshotOf(run.id)).toMatchObject({ admittedProjectId: f.p2, projectId: f.p2 });
      // The task keeps the workspace it already had (P1's directory) ...
      expect(directoryOf(input)).toBe(f.directories.P1);
      // ... and its run gets the moved-to project's environment and guidance, nothing of P1's.
      expect(envOf(input)).toEqual({ PROBE_P2_ONLY: "p2", PROBE_PROJECT: "P2" });
      expect(guidanceOf(input)).toContain("GUIDANCE-P2-ONLY");
      expect(guidanceOf(input)).not.toContain("GUIDANCE-P1-ONLY");
    }
    expect(directoryOf(seen.get(queuedAtMove.id))).toBe(directoryOf(seen.get(afterIdleMove.id)));
    expect(envOf(seen.get(queuedAtMove.id))).toEqual(envOf(seen.get(afterIdleMove.id)));
    expect(guidanceOf(seen.get(queuedAtMove.id))).toBe(guidanceOf(seen.get(afterIdleMove.id)));
  }, 120_000);
});
