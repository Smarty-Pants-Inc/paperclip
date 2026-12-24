import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  agentWakeupRequests,
  companies,
  createDb,
  heartbeatRuns,
  issueComments,
  issueRelations,
  issues,
} from "@paperclipai/db";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { truncateTablesWithDeadlockRetry } from "./helpers/truncate-with-deadlock-retry.js";
import { heartbeatService } from "../services/heartbeat.ts";
import { issueTreeControlService } from "../services/issue-tree-control.ts";
import { createRunDispatch } from "../modules/run-dispatch/index.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

if (!embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres person-wake silent-drop tests (rows 2, 7, 8) on this host: ${embeddedPostgresSupport.reason ?? "unsupported environment"}`,
  );
}

const ACTIVE_WAKE_STATUSES = new Set(["queued", "deferred_issue_execution", "claimed"]);

describeEmbeddedPostgres("person comment wakes are never silently dropped by the pause, dependency or stale-run gates", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("person-wake-silent-drop-3-");
    db = createDb(tempDb.connectionString);
  }, 60_000);

  afterEach(async () => {
    await truncateTablesWithDeadlockRetry(
      db,
      `
        TRUNCATE TABLE
          "issue_relations",
          "issue_comments",
          "heartbeat_runs",
          "issues",
          "agent_wakeup_requests",
          "agents",
          "companies"
        RESTART IDENTITY CASCADE
      `,
      { attempts: 10, delayMs: () => 100 },
    );
  });

  afterAll(async () => {
    await tempDb?.cleanup();
  });

  type SeedAgentOptions = {
    companyId: string;
    name: string;
  };

  async function seedAgent({ companyId, name }: SeedAgentOptions) {
    const agentId = randomUUID();
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name,
      role: "engineer",
      status: "idle",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } },
      permissions: {},
    });
    return agentId;
  }

  async function seedCompanyAndPerson() {
    const companyId = randomUUID();
    const userId = "person-1";
    const prefix = `P${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`;
    await db.insert(companies).values({
      id: companyId,
      name: "Silent drop proof",
      issuePrefix: prefix,
      requireBoardApprovalForNewAgents: false,
      defaultResponsibleUserId: "responsible-user",
    });
    return { companyId, userId, prefix };
  }

  async function seedIssue(input: {
    companyId: string;
    prefix: string;
    issueNumber?: number;
    title: string;
    status?: string;
    assigneeAgentId: string;
  }) {
    const issueId = randomUUID();
    const issueNumber = input.issueNumber ?? 1;
    await db.insert(issues).values({
      id: issueId,
      companyId: input.companyId,
      title: input.title,
      status: input.status ?? "in_progress",
      priority: "medium",
      assigneeAgentId: input.assigneeAgentId,
      issueNumber,
      identifier: `${input.prefix}-${issueNumber}`,
    });
    return issueId;
  }

  async function seedPersonComment(input: {
    companyId: string;
    issueId: string;
    userId: string;
    body: string;
  }) {
    const commentId = randomUUID();
    await db.insert(issueComments).values({
      id: commentId,
      companyId: input.companyId,
      issueId: input.issueId,
      body: input.body,
      authorType: "user",
      authorUserId: input.userId,
    });
    return commentId;
  }

  async function seedPersonWake(input: {
    companyId: string;
    agentId: string;
    issueId: string;
    commentId: string;
    userId: string;
    status: "queued" | "deferred_issue_execution";
    wakeReason?: string;
    contextSource?: string | null;
  }) {
    const wakeId = randomUUID();
    const wakeReason = input.wakeReason ?? "issue_commented";
    const contextSource = input.contextSource === undefined ? "issue.comment" : input.contextSource;
    await db.insert(agentWakeupRequests).values({
      id: wakeId,
      companyId: input.companyId,
      agentId: input.agentId,
      source: "issue_comment",
      triggerDetail: "system",
      reason: wakeReason,
      status: input.status,
      requestedByActorType: "user",
      requestedByActorId: input.userId,
      payload: {
        issueId: input.issueId,
        commentId: input.commentId,
        _paperclipWakeContext: {
          issueId: input.issueId,
          wakeReason,
          ...(contextSource ? { source: contextSource } : {}),
          wakeCommentIds: [input.commentId],
        },
      },
    });
    return wakeId;
  }

  async function readWake(wakeId: string) {
    return db
      .select()
      .from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.id, wakeId))
      .then((rows) => rows[0]!);
  }

  async function readRun(runId: string) {
    return db
      .select()
      .from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, runId))
      .then((rows) => rows[0]!);
  }

  /**
   * A person's comment is still owed when an active (queued, deferred or
   * claimed) wake for the issue still carries its comment id. A cancelled or
   * skipped wake with no re-queued replacement is the silent drop this suite
   * proves.
   */
  async function personCommentStillOwed(input: {
    companyId: string;
    issueId: string;
    commentId: string;
  }) {
    const rows = await db
      .select()
      .from(agentWakeupRequests)
      .where(
        and(
          eq(agentWakeupRequests.companyId, input.companyId),
          sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
        ),
      );
    return rows.filter((row) => {
      if (!ACTIVE_WAKE_STATUSES.has(row.status)) return false;
      const context = (row.payload as Record<string, unknown> | null)?._paperclipWakeContext as
        | Record<string, unknown>
        | undefined;
      const ids = Array.isArray(context?.wakeCommentIds)
        ? context!.wakeCommentIds.filter((id): id is string => typeof id === "string")
        : [];
      const direct = (row.payload as Record<string, unknown> | null)?.commentId;
      return ids.includes(input.commentId) || direct === input.commentId;
    });
  }

  it("row 2: does not silently cancel a person's deferred comment wake for an active subtree pause hold (wake-queue pause gate)", async () => {
    const { companyId, userId, prefix } = await seedCompanyAndPerson();
    const finishingAgentId = await seedAgent({ companyId, name: "Finishing Agent" });
    const deferredAgentId = await seedAgent({ companyId, name: "Assignee" });
    const issueId = await seedIssue({
      companyId,
      prefix,
      title: "A person's comment waits behind a subtree pause hold",
      assigneeAgentId: deferredAgentId,
    });
    const commentId = await seedPersonComment({
      companyId,
      issueId,
      userId,
      body: "Please pick this up when the pause lifts.",
    });
    const wakeId = await seedPersonWake({
      companyId,
      agentId: deferredAgentId,
      issueId,
      commentId,
      userId,
      status: "deferred_issue_execution",
      // A deferred receipt for the person's comment that is not the verified
      // tree-hold interaction wake exempted by isVerifiedIssueTreeControlInteractionWake.
      contextSource: null,
    });

    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId: finishingAgentId,
      invocationSource: "assignment",
      triggerDetail: "system",
      status: "running",
      runtimeMode: "legacy",
      startedAt: new Date(),
      contextSnapshot: { issueId },
      responsibleUserId: "responsible-user",
    });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));

    const tree = issueTreeControlService(db);
    await tree.createHold(companyId, issueId, {
      mode: "pause",
      reason: "Investigating a regression",
      actor: { actorType: "user", actorId: userId, userId },
    });

    const heartbeat = heartbeatService(db);
    await heartbeat.cancelRun(runId, undefined, {
      errorCode: "workspace_busy",
      resultJson: {
        executionRecovery: { kind: "workspace_wait", providerWorkStarted: false },
      },
    });

    const wake = await readWake(wakeId);
    const owed = await personCommentStillOwed({ companyId, issueId, commentId });
    expect(
      owed.length,
      `person wake was dropped by the wake-queue pause gate: status=${wake.status} error=${wake.error ?? "none"}`,
    ).toBeGreaterThan(0);
  }, 30_000);

  it("row 7: does not silently skip a queued person-comment wake at the dependency gate without keeping the comment owed", async () => {
    const { companyId, userId, prefix } = await seedCompanyAndPerson();
    const agentId = await seedAgent({ companyId, name: "Assignee" });
    const blockerId = await seedIssue({
      companyId,
      prefix,
      issueNumber: 2,
      title: "Prerequisite still open",
      status: "todo",
      assigneeAgentId: agentId,
    });
    const issueId = await seedIssue({
      companyId,
      prefix,
      issueNumber: 1,
      title: "Task with a person's comment and an unresolved blocker",
      status: "blocked",
      assigneeAgentId: agentId,
    });
    await db.insert(issueRelations).values({
      companyId,
      issueId: blockerId,
      relatedIssueId: issueId,
      type: "blocks",
    });
    const commentId = await seedPersonComment({
      companyId,
      issueId,
      userId,
      body: "Please answer this once the blocker is gone.",
    });

    // The person's comment id is carried by the wake receipt and run context
    // while the wake reason is a plain assignment run (a person comment
    // coalesced into it). The dependency gate must still keep the comment owed.
    const wakeId = await seedPersonWake({
      companyId,
      agentId,
      issueId,
      commentId,
      userId,
      status: "queued",
      wakeReason: "issue_assigned",
    });
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      invocationSource: "automation",
      triggerDetail: "system",
      status: "queued",
      wakeupRequestId: wakeId,
      contextSnapshot: {
        issueId,
        taskId: issueId,
        wakeReason: "issue_assigned",
        wakeCommentIds: [commentId],
      },
    });
    await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wakeId));

    const heartbeat = heartbeatService(db, { runtimeEnv: {} });
    await heartbeat.resumeQueuedRuns();

    const deadline = Date.now() + 5_000;
    let wake = await readWake(wakeId);
    while (Date.now() < deadline && wake.status === "queued") {
      await new Promise((resolve) => setTimeout(resolve, 50));
      wake = await readWake(wakeId);
    }
    const run = await readRun(runId);
    const owed = await personCommentStillOwed({ companyId, issueId, commentId });
    expect(
      owed.length,
      `person comment wake was dropped at the dependency gate: wake status=${wake.status} error=${wake.error ?? "none"}; run status=${run.status} errorCode=${run.errorCode ?? "none"}`,
    ).toBeGreaterThan(0);
  }, 30_000);

  describe.skip("row 8a: closed-task stale queued run keeps the skipped outcome - upstream workspace-recovery-admission-part-2.test.ts requires \"skipped\"", () => {
    it("does not keep a closed-task stale queued run's person-comment wake owed", async () => {
      const { companyId, userId, prefix } = await seedCompanyAndPerson();
      const agentId = await seedAgent({ companyId, name: "Assignee" });
      const issueId = await seedIssue({
        companyId,
        prefix,
        title: "Closed task with a person's comment still waiting",
        status: "done",
        assigneeAgentId: agentId,
      });
      const commentId = await seedPersonComment({
        companyId,
        issueId,
        userId,
        body: "Please tell me whether this was delivered.",
      });
      const wakeId = await seedPersonWake({
        companyId,
        agentId,
        issueId,
        commentId,
        userId,
        status: "queued",
        wakeReason: "issue_commented",
      });
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({
        id: runId,
        companyId,
        agentId,
        invocationSource: "automation",
        triggerDetail: "system",
        status: "queued",
        wakeupRequestId: wakeId,
        contextSnapshot: {
          issueId,
          taskId: issueId,
          wakeReason: "issue_commented",
        },
      });
      await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wakeId));

      const outcome = await createRunDispatch(db).cancelStaleQueuedRun({
        companyId,
        runId,
        issueId,
        expectedStatus: "queued",
        now: new Date(),
      });

      const wake = await readWake(wakeId);
      const run = await readRun(runId);
      const owed = await personCommentStillOwed({ companyId, issueId, commentId });
      expect(
        owed.length,
        `person comment wake was dropped by stale queued-run cancel (issue closed): outcome=${outcome.outcome} wake status=${wake.status} error=${wake.error ?? "none"}; run status=${run.status} errorCode=${run.errorCode ?? "none"}`,
      ).toBeGreaterThan(0);
    }, 30_000);
  });

  it("row 8b: does not silently skip a person-comment wake when the issue was reassigned before the queued run started", async () => {
    const { companyId, userId, prefix } = await seedCompanyAndPerson();
    const previousAgentId = await seedAgent({ companyId, name: "Previous Assignee" });
    const newAgentId = await seedAgent({ companyId, name: "New Assignee" });
    const issueId = await seedIssue({
      companyId,
      prefix,
      title: "Reassigned task with a person's comment still waiting",
      status: "in_progress",
      assigneeAgentId: previousAgentId,
    });
    const commentId = await seedPersonComment({
      companyId,
      issueId,
      userId,
      body: "Please answer this after the reassignment.",
    });
    const wakeId = await seedPersonWake({
      companyId,
      agentId: previousAgentId,
      issueId,
      commentId,
      userId,
      status: "queued",
      wakeReason: "issue_commented",
    });
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId: previousAgentId,
      invocationSource: "automation",
      triggerDetail: "system",
      status: "queued",
      wakeupRequestId: wakeId,
      contextSnapshot: {
        issueId,
        taskId: issueId,
        wakeReason: "issue_commented",
      },
    });
    await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wakeId));
    await db.update(issues).set({ assigneeAgentId: newAgentId }).where(eq(issues.id, issueId));

    const outcome = await createRunDispatch(db).cancelStaleQueuedRun({
      companyId,
      runId,
      issueId,
      expectedStatus: "queued",
      now: new Date(),
    });

    const wake = await readWake(wakeId);
    const run = await readRun(runId);
    const owed = await personCommentStillOwed({ companyId, issueId, commentId });
    expect(
      owed.length,
      `person comment wake was dropped by stale queued-run cancel (reassigned): outcome=${outcome.outcome} wake status=${wake.status} error=${wake.error ?? "none"}; run status=${run.status} errorCode=${run.errorCode ?? "none"}`,
    ).toBeGreaterThan(0);
  }, 30_000);
});
