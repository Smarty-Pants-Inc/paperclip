import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { and, eq, sql } from "drizzle-orm";
import request from "supertest";
import { afterAll, afterEach, beforeAll, expect, it } from "vitest";
import {
  agents,
  authUsers,
  companies,
  companyMemberships,
  environments,
  heartbeatRuns,
  issueComments,
  issueRelations,
  issues,
  projects,
  projectWorkspaces,
} from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { heartbeatService } from "../services/heartbeat.js";
import { drainHeartbeatRunsToQuiescence } from "./helpers/drain-heartbeat-runs.js";
import {
  describeEmbeddedPostgres,
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

// A task whose assignment run was refused because its shared sandbox workspace
// was held by another run gets a scheduled workspace-busy retry. If the board
// moves the task to Backlog while that retry waits, letting the retry come due
// must not start a new run, take a checkout, or pull the task out of Backlog.
// Control: without the board move the same retry starts once and succeeds.
describeEmbeddedPostgres("scheduled workspace-busy retry after a board decision", () => {
  const ctx = useEmbeddedPostgres("workspace-busy-retry-board-move-", {
    resetEach: async (db) => {
      await db.transaction(async (tx) => {
        await tx.execute(sql`SET LOCAL client_min_messages = warning`);
        await tx.execute(sql`TRUNCATE TABLE companies CASCADE`);
      });
    },
  });

  let root = "";

  beforeAll(async () => {
    root = await mkdtemp(path.join(os.tmpdir(), "workspace-busy-retry-board-move-"));
  });

  afterAll(async () => {
    if (root) await rm(root, { recursive: true, force: true });
  });

  const heartbeatServices: Array<ReturnType<typeof heartbeatService>> = [];
  afterEach(async () => {
    for (const heartbeat of heartbeatServices.splice(0)) {
      await drainHeartbeatRunsToQuiescence(ctx.db, heartbeat);
    }
  });

  function serviceWithLocalSandboxExecution() {
    const base = environmentRuntimeService(ctx.db);
    const heartbeat = heartbeatService(ctx.db, {
      environmentRuntime: {
        ...base,
        execute: async (input) => ({
          exitCode: 0,
          stdout: execFileSync(input.command, input.args ?? [], {
            cwd: root,
            input: input.stdin,
            encoding: "utf8",
            env: { ...process.env, ...input.env },
          }),
          stderr: "",
          signal: null,
          timedOut: false,
        }),
      },
    });
    heartbeatServices.push(heartbeat);
    return heartbeat;
  }

  async function seedFixture() {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Workspace busy retry");
    const workerAgentId = randomUUID();
    const holderAgentId = randomUUID();
    const projectId = randomUUID();
    const projectWorkspaceId = randomUUID();
    const environmentId = randomUUID();
    const issueId = randomUUID();
    const holderIssueId = randomUUID();
    const workspaceDir = await mkdtemp(path.join(root, "shared-"));

    await ctx.db
      .insert(authUsers)
      .values({
        id: userId,
        name: "Board owner",
        email: `${userId}@example.invalid`,
        createdAt: new Date(),
        updatedAt: new Date(),
      })
      .onConflictDoNothing();
    await ctx.db
      .insert(companyMemberships)
      .values([
        { companyId, principalType: "agent", principalId: workerAgentId, status: "active", membershipRole: "member" },
        { companyId, principalType: "agent", principalId: holderAgentId, status: "active", membershipRole: "member" },
      ])
      .onConflictDoNothing();
    await ctx.db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));

    await ctx.db.insert(projects).values({
      id: projectId,
      companyId,
      name: "Shared project",
    });
    await ctx.db.insert(projectWorkspaces).values({
      id: projectWorkspaceId,
      companyId,
      projectId,
      name: "Shared project workspace",
      sourceType: "local_path",
      cwd: workspaceDir,
      isPrimary: true,
    });
    await ctx.db.insert(environments).values({
      id: environmentId,
      name: `Sandbox ${environmentId}`,
      driver: "sandbox",
      status: "active",
      config: { provider: "fake", image: "fake:test" },
    });
    await ctx.db.insert(agents).values([
      {
        id: workerAgentId,
        companyId,
        name: "Workspace worker",
        role: "engineer",
        status: "idle",
        adapterType: "process",
        adapterConfig: {
          command: process.execPath,
          args: ["-e", "console.log('workspace-busy-control-ran')"],
          cwd: workspaceDir,
          timeoutSec: 10,
        },
        defaultEnvironmentId: environmentId,
        runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0, maxConcurrentRuns: 1 } },
        permissions: {},
      },
      {
        id: holderAgentId,
        companyId,
        name: "Workspace holder",
        role: "engineer",
        status: "idle",
        adapterType: "process",
        adapterConfig: {},
        runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0 } },
        permissions: {},
      },
    ]);
    await ctx.db.insert(issues).values([
      {
        id: issueId,
        companyId,
        identifier: "WB-1",
        title: "Task waiting for the shared workspace",
        status: "todo",
        priority: "medium",
        assigneeAgentId: workerAgentId,
        responsibleUserId: userId,
        projectId,
        projectWorkspaceId,
        executionWorkspaceSettings: { mode: "shared_workspace" },
      },
      {
        id: holderIssueId,
        companyId,
        identifier: "WB-2",
        title: "Task holding the shared workspace",
        status: "in_progress",
        priority: "medium",
        assigneeAgentId: holderAgentId,
        responsibleUserId: userId,
        projectId,
        projectWorkspaceId,
        executionWorkspaceSettings: { mode: "shared_workspace" },
      },
    ]);
    const now = new Date();
    const [holderRun] = await ctx.db
      .insert(heartbeatRuns)
      .values({
        companyId,
        agentId: holderAgentId,
        issueId: holderIssueId,
        status: "running",
        invocationSource: "assignment",
        triggerDetail: "system",
        startedAt: now,
        createdAt: now,
        contextSnapshot: { issueId: holderIssueId, taskId: holderIssueId },
      })
      .returning();
    await ctx.db
      .update(issues)
      .set({
        checkoutRunId: holderRun!.id,
        executionRunId: holderRun!.id,
        executionLockedAt: now,
      })
      .where(eq(issues.id, holderIssueId));

    return {
      companyId,
      userId,
      actor,
      workerAgentId,
      holderAgentId,
      projectId,
      projectWorkspaceId,
      issueId,
      holderIssueId,
      holderRunId: holderRun!.id,
    };
  }

  const taskRuns = (companyId: string, issueId: string) =>
    ctx.db
      .select()
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.companyId, companyId),
          sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${issueId}`,
        ),
      );

  async function initialRunRefusedAndRetryScheduled(
    f: Awaited<ReturnType<typeof seedFixture>>,
    heartbeat: ReturnType<typeof heartbeatService>,
    commentId?: string,
  ) {
    const reason = commentId ? "issue_commented" : "issue_assigned";
    const initial = await heartbeat.wakeup(f.workerAgentId, {
      source: commentId ? "automation" : "assignment",
      triggerDetail: "system",
      reason,
      requestedByActorType: "user",
      requestedByActorId: f.userId,
      payload: { issueId: f.issueId, ...(commentId && { commentId }) },
      contextSnapshot: {
        issueId: f.issueId,
        taskId: f.issueId,
        wakeReason: reason,
        source: commentId ? "issue.comment" : "issue.assignment",
        ...(commentId && { wakeCommentId: commentId }),
      },
    });
    expect(initial).not.toBeNull();
    await drainHeartbeatRunsToQuiescence(ctx.db, heartbeat);

    const runsAfterRefusal = await taskRuns(f.companyId, f.issueId);
    const refused = runsAfterRefusal.find((run) => run.id === initial!.id);
    expect(refused, "the initial run was recorded").toBeDefined();
    expect(
      {
        status: refused!.status,
        errorCode: refused!.errorCode,
        startedAt: refused!.startedAt !== null,
      },
      "the shared sandbox workspace holder refuses the initial run",
    ).toEqual({ status: "cancelled", errorCode: "workspace_busy", startedAt: true });

    const retry = runsAfterRefusal.find((run) => run.retryOfRunId === initial!.id);
    expect(retry, "one workspace-busy retry is scheduled after the refusal").toBeDefined();
    expect({
      status: retry!.status,
      scheduledRetryReason: retry!.scheduledRetryReason,
      wakeReason: retry!.contextSnapshot?.wakeReason,
      startedAt: retry!.startedAt,
    }).toEqual({
      status: "scheduled_retry",
      scheduledRetryReason: "workspace_busy",
      wakeReason: commentId ? "issue_commented" : "workspace_busy_retry",
      startedAt: null,
    });
    return { initial: refused!, retry: retry! };
  }

  async function releaseHolder(f: Awaited<ReturnType<typeof seedFixture>>) {
    await ctx.db
      .update(heartbeatRuns)
      .set({ status: "succeeded", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, f.holderRunId));
    await ctx.db
      .update(issues)
      .set({ checkoutRunId: null, executionRunId: null, executionLockedAt: null })
      .where(eq(issues.id, f.holderIssueId));
  }

  it("the due retry does not start, check out, or move a task the board moved to Backlog", async () => {
    const heartbeat = serviceWithLocalSandboxExecution();
    const f = await seedFixture();
    const { retry } = await initialRunRefusedAndRetryScheduled(f, heartbeat);

    const patch = await request(routeApp(ctx.db, f.actor, issueRoutes))
      .patch(`/api/issues/${f.issueId}`)
      .send({ status: "backlog" });
    expect(patch.status, JSON.stringify(patch.body)).toBe(200);
    const [moved] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(moved).toMatchObject({
      status: "backlog",
      checkoutRunId: null,
      executionRunId: null,
    });

    const startedBeforeRetry = new Set(
      (await taskRuns(f.companyId, f.issueId))
        .filter((run) => run.startedAt !== null)
        .map((run) => run.id),
    );
    await releaseHolder(f);
    await heartbeat.promoteDueScheduledRetries(retry.scheduledRetryAt!);
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.workerAgentId);
    await drainHeartbeatRunsToQuiescence(ctx.db, heartbeat);

    const [after] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const runsAfter = await taskRuns(f.companyId, f.issueId);
    const newlyStarted = runsAfter
      .filter((run) => run.startedAt !== null && !startedBeforeRetry.has(run.id))
      .map((run) => ({ id: run.id, status: run.status, errorCode: run.errorCode }));

    expect({
      status: after!.status,
      checkoutRunId: after!.checkoutRunId,
      executionRunId: after!.executionRunId,
      newlyStartedRuns: newlyStarted,
    }).toEqual({
      status: "backlog",
      checkoutRunId: null,
      executionRunId: null,
      newlyStartedRuns: [],
    });
  }, 60_000);

  it("cancels an assignment retry if the board blocked the task during the wait", async () => {
    const heartbeat = serviceWithLocalSandboxExecution();
    const f = await seedFixture();
    const { retry } = await initialRunRefusedAndRetryScheduled(f, heartbeat);
    const unblockDescriptor = { owner: "board", action: "Wait for sign-off." };
    await request(routeApp(ctx.db, f.actor, issueRoutes))
      .patch(`/api/issues/${f.issueId}`)
      .send({ status: "blocked", unblockDescriptor })
      .expect(200);

    await releaseHolder(f);
    await heartbeat.promoteDueScheduledRetries(retry.scheduledRetryAt!);
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.workerAgentId);
    await drainHeartbeatRunsToQuiescence(ctx.db, heartbeat);
    const runs = await taskRuns(f.companyId, f.issueId);
    expect(runs.find(run => run.id === retry.id)).toMatchObject({
      status: "cancelled", errorCode: "issue_blocked", startedAt: null,
    });
    const [after] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(after).toMatchObject({ status: "blocked", unblockDescriptor, checkoutRunId: null, executionRunId: null });
  }, 60_000);

  it("delivers a person's reply-only comment once without unblocking the task", async () => {
    const heartbeat = serviceWithLocalSandboxExecution();
    const f = await seedFixture();
    await ctx.db.update(issues).set({ status: "blocked" }).where(eq(issues.id, f.issueId));
    await ctx.db.insert(issueRelations).values({
      companyId: f.companyId, issueId: f.holderIssueId, relatedIssueId: f.issueId, type: "blocks",
    });
    const [comment] = await ctx.db.insert(issueComments).values({
      companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: f.userId,
      body: "Explain the dependency without starting blocked work.",
    }).returning();
    const { retry } = await initialRunRefusedAndRetryScheduled(f, heartbeat, comment!.id);
    expect(retry.contextSnapshot).toMatchObject({ dependencyBlockedInteraction: true, wakeCommentId: comment!.id });

    // The holder releases the workspace, not the dependency.
    await releaseHolder(f);
    expect((await heartbeat.promoteDueScheduledRetries(retry.scheduledRetryAt!)).runIds).toContain(retry.id);
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.workerAgentId);
    await drainHeartbeatRunsToQuiescence(ctx.db, heartbeat);
    const runs = await taskRuns(f.companyId, f.issueId);
    expect(runs.find(run => run.id === retry.id)).toMatchObject({
      status: "succeeded", errorCode: null, contextSnapshot: { dependencyBlockedInteraction: true, wakeCommentId: comment!.id },
    });
    expect(runs.filter(run => run.status === "succeeded").map(run => run.id)).toEqual([retry.id]);
    const [after] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(after).toMatchObject({ status: "blocked", checkoutRunId: null, executionRunId: null });
  }, 60_000);

  it("control: an unchanged task retries exactly once and succeeds", async () => {
    const heartbeat = serviceWithLocalSandboxExecution();
    const f = await seedFixture();
    const { initial, retry } = await initialRunRefusedAndRetryScheduled(f, heartbeat);

    await releaseHolder(f);
    await heartbeat.promoteDueScheduledRetries(retry.scheduledRetryAt!);
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.workerAgentId);
    await drainHeartbeatRunsToQuiescence(ctx.db, heartbeat);

    const runsAfter = await taskRuns(f.companyId, f.issueId);
    const retried = runsAfter.find((run) => run.id === retry.id);
    expect(retried).toMatchObject({
      status: "succeeded",
      retryOfRunId: initial.id,
      scheduledRetryReason: "workspace_busy",
    });
    expect(retried!.startedAt).not.toBeNull();
    expect(retried!.stdoutExcerpt ?? "").toContain("workspace-busy-control-ran");
    const workspaceBusyRetries = runsAfter.filter((run) => run.scheduledRetryReason === "workspace_busy");
    expect(workspaceBusyRetries.map((run) => run.id)).toEqual([retry.id]);
    expect(runsAfter.filter((run) => run.retryOfRunId === initial.id)).toHaveLength(1);
    expect(
      runsAfter.filter((run) => run.retryOfRunId === retry.id && run.scheduledRetryReason === "workspace_busy"),
    ).toHaveLength(0);
    const [after] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(after!.status).toBe("in_progress");
  }, 60_000);
});
