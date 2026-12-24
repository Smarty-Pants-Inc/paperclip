import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import {
  agents, authUsers, companyMemberships, heartbeatRunEvents, heartbeatRuns,
  issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";
import { createReleaseIssueExecution } from "../modules/wake-queue/application/use-cases.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { attentionService } from "../services/attention.js";
import { reconcileAbandonedExecutionControl } from "../services/execution-control-reconciliation.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createHeartbeatRunPreparation, type WakeupOptions } from "../services/heartbeat/run-preparation.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { requestedRunCancellation } from "../services/run-cancellation.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("who receives a native Stop hold", () => {
  const h = createAttentionServiceHarness();

  async function seed(options: { deadline?: boolean; blocked?: boolean; board?: boolean; interrupt?: boolean; running?: boolean } = {}) {
    const { db } = h;
    const { companyId, workerId } = await h.seedCompany();
    const creator = randomUUID(), presser = randomUUID(), reviewer = randomUUID();
    for (const id of [creator, presser, reviewer]) {
      await db.insert(authUsers).values({ id, name: "Member", email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "owner" });
    }
    const [task] = await db.insert(issues).values({
      companyId, title: "Draft", assigneeAgentId: workerId, originKind: "manual", createdByUserId: creator,
      status: options.blocked ? "blocked" : "in_progress",
      blockedTransitionAt: options.blocked ? new Date() : null,
      unblockDescriptor: options.board ? { owner: "board", action: "Check the result." } : null,
    }).returning();
    const issueId = task!.id, runId = randomUUID();
    const startedAt = new Date(Date.now() - 10000);
    const actor = { cancelledByActorType: "user", cancelledByUserId: presser,
      ...(options.interrupt ? { queuedCommentInterruptQueueId: randomUUID() } : {}) };
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, issueId, nativeIssueId: issueId, agentId: workerId, invocationSource: "automation",
      runtimeMode: "native", runnerInstanceId: randomUUID(), nativePhase: "observed", startedAt, createdAt: startedAt,
      status: options.deadline || options.running ? "running" : "cancelled", errorCode: options.deadline || options.running ? null : "cancelled",
      finishedAt: options.deadline || options.running ? null : new Date(), nextEventSeq: 2, contextSnapshot: { issueId },
      executionControlDeadlineAt: options.deadline ? new Date(Date.now() - 1000) : null,
      resultJson: options.running ? null : {
        ...actor, cancellation: requestedRunCancellation(actor, "Cancelled"),
        executionCancellation: { state: "requested", requestedAt: startedAt.toISOString() },
        nativeCancellation: {
          schema: "paperclip.native-cancellation.v1", companyId, issueId, runId, scope: "run", reasonCode: "cancellation_run_only",
          effects: ["release_run_resources"], intentAuditId: randomUUID(), dispatched: false,
          ...(options.deadline ? { dispatchState: "pending" } : { dispatchState: "acknowledged", acknowledgementAuditId: randomUUID() }),
        },
      },
    });
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId: workerId, eventType: "turn.completed", seq: 1 });
    const taskFilter = and(eq(issues.companyId, companyId), eq(issues.id, issueId));
    if (!options.blocked) {
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", attempt: 1, controllerGeneration: 1 });
      await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(taskFilter);
    }

    const cards = async (userId: string, view: "mine" | "all" = "mine") => {
      const feed = await attentionService(db).list(companyId, { userId, view });
      return feed.items.filter(item => item.subject.id === issueId).map(item => ({ source: item.sourceKind, ...item.audience }));
    };
    const check = async (recipient: string, reason: string, source = "blocker_attention") => {
      expect.soft(await cards(recipient)).toContainEqual({ source, kind: "user", userId: recipient, reason });
      for (const other of [creator, presser, reviewer].filter(id => id !== recipient)) {
        expect.soft(await cards(other)).toEqual([]);
        if (recipient === presser) expect.soft(await cards(other, "all")).toEqual([]);
      }
    };
    return { companyId, workerId, runId, issueId, creator, presser, reviewer, taskFilter, check, statusVersion: task!.statusVersion };
  }

  type Fixture = Awaited<ReturnType<typeof seed>>;
  async function releaseStoppedRun({ companyId, issueId, runId }: Fixture) {
    const { db } = h;
    const heartbeat = heartbeatService(db);
    const preparation = createHeartbeatRunPreparation(db);
    const state = createHeartbeatRunState(db);
    const recover = async () => { await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId }); };
    const release = createReleaseIssueExecution({
      issueLock: createPostgresWakeQueueAdapter(db, {
        getRoutineEnv: input => preparation.getRoutineEnvForExecutionIssue(input.companyId, input.issue),
        resolveResponsibleUserId: input => preparation.resolveResponsibleUserIdForRunSeed({
          ...input, issueContext: input.issue,
          routineEnvContext: input.routineEnvContext as Awaited<ReturnType<typeof preparation.getRoutineEnvForExecutionIssue>>,
          source: input.source as WakeupOptions["source"], triggerDetail: input.triggerDetail as WakeupOptions["triggerDetail"],
        }),
        resolveSessionBeforeForWakeup: async input => {
          const [agent] = await db.select().from(agents).where(and(eq(agents.companyId, input.companyId), eq(agents.id, input.agentId)));
          return agent ? state.resolveSessionBeforeForWakeup(agent, input.taskKey) : null;
        },
      }),
      recovery: { escalateStrandedAssignedIssue: recover, escalateStrandedRecoveryIssueInPlace: recover },
    });
    await release({ companyId, runId, now: new Date() });
  }

  // The same member ends the same run, once with Stop and once with a comment that interrupts it.
  it.each([["Stop", "presser"], ["an interrupting comment", "creator"]] as const)("after %s through its own route, the card goes to the %s", async (way, recipient) => {
    const { db } = h;
    const f = await seed({ running: true });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: f.presser, companyIds: [f.companyId], isInstanceAdmin: false,
        memberships: [{ companyId: f.companyId, membershipRole: "owner", status: "active" }] } as never;
      next();
    });
    app.use("/api", agentRoutes(db));
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    if (way === "Stop") await request(app).post(`/api/heartbeat-runs/${f.runId}/cancel`).send({}).expect(200);
    else await request(app).post(`/api/issues/${f.issueId}/comments`).send({ body: "Use the April figures.", interrupt: true }).expect(201);
    await heartbeatService(db).drainActiveRunExecutions();
    const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, f.runId)));
    expect(run).toMatchObject({ status: "cancelled", resultJson: { cancelledByActorType: "user", cancelledByUserId: f.presser,
      cancellation: { source: "operator" } } });
    await settle(f);
    await f.check(f[recipient], recipient === "presser" ? "addressee" : "instigator");
  });

  async function settle(f: Fixture) {
    await settleUnrecoverableExecutions(h.db, new Date(Date.now() + 2000));
    const [task] = await h.db.select().from(issues).where(f.taskFilter);
    const holds = await h.db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, f.companyId), eq(issueRecoveryActions.sourceIssueId, f.issueId)));
    expect(task?.status).toBe("blocked");
    expect(holds).toMatchObject([{ status: "resolved", outcome: "blocked", evidence: {
      runId: f.runId, nativeFailureBlock: { runId: f.runId, statusVersion: task!.statusVersion },
    } }]);
  }

  it("addresses only the Stop requester after recorded work, then only the reviewer", async () => {
    const f = await seed();
    await releaseStoppedRun(f);
    await settle(f);
    await f.check(f.presser, "addressee");
    await h.db.update(issues).set({
      status: "in_review", blockedTransitionAt: null, executionState: h.pendingUserExecutionState(f.reviewer),
    }).where(f.taskFilter);
    await f.check(f.reviewer, "reviewer", "review");
  });

  it("addresses the Stop requester when the deadline settles recorded work", async () => {
    const f = await seed({ deadline: true });
    await reconcileAbandonedExecutionControl(h.db);
    await settle(f);
    await f.check(f.presser, "addressee");
  });

  async function saveHold(f: Fixture, receipt: unknown) {
    await h.db.insert(issueRecoveryActions).values({
      companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog", status: "resolved",
      outcome: "blocked", ownerType: "board", returnOwnerAgentId: f.workerId, resolvedAt: new Date(),
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${f.runId}`,
      nextAction: "Check the result.", evidence: {
        runId: f.runId, stoppedOnRequestByUserId: f.presser, nativeFailureBlock: receipt, automaticRecovery: { runId: f.runId, replay: "blocked" },
      },
    });
  }

  it("addresses the board unblock card to the requester until membership ends", async () => {
    const f = await seed({ blocked: true, board: true });
    await saveHold(f, { runId: f.runId, statusVersion: f.statusVersion });
    await f.check(f.presser, "addressee");
    const elsewhere = await h.seedCompany("ALT");
    await h.db.insert(companyMemberships).values({ companyId: elsewhere.companyId, principalType: "user",
      principalId: f.presser, status: "active", membershipRole: "owner" });
    await h.db.update(companyMemberships).set({ status: "archived" }).where(and(
      eq(companyMemberships.companyId, f.companyId), eq(companyMemberships.principalId, f.presser)));
    await f.check(f.creator, "instigator");
  });

  it("returns the card to the creator when the active Stop requester loses task access", async () => {
    const previous = process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    try {
      const f = await seed();
      await releaseStoppedRun(f);
      await settle(f);
      const cards = async (userId: string, view: "mine" | "all") => {
        const feed = await attentionService(h.db).list(f.companyId, {
          userId, view,
          actor: { type: "board", source: "session", userId, companyIds: [f.companyId], isInstanceAdmin: false },
        });
        return feed.items.filter(item => item.subject.id === f.issueId && item.sourceKind === "blocker_attention")
          .map(item => item.audience);
      };
      const addressed = [{ kind: "user", userId: f.presser, reason: "addressee" }];
      expect(await cards(f.presser, "mine")).toEqual(addressed);
      expect(await cards(f.presser, "all")).toEqual(addressed);
      expect(await cards(f.creator, "mine")).toEqual([]);

      await h.db.update(issues).set({ visibility: "private", privacyRootIssueId: f.issueId }).where(f.taskFilter);
      const members = await h.db.select({ status: companyMemberships.status }).from(companyMemberships).where(and(
        eq(companyMemberships.companyId, f.companyId), eq(companyMemberships.principalType, "user"),
        eq(companyMemberships.principalId, f.presser)));
      expect(members).toEqual([{ status: "active" }]);
      expect(await cards(f.presser, "mine")).toEqual([]);
      expect(await cards(f.presser, "all")).toEqual([]);
      // The viewer filter alone can hide the card from both people. Check its new recipient.
      expect(await cards(f.creator, "mine")).toEqual([{ kind: "user", userId: f.creator, reason: "instigator" }]);
    } finally {
      if (previous === undefined) delete process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
      else process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = previous;
    }
  });

  it("does not carry the Stop audience to a later block", async () => {
    const f = await seed({ blocked: true });
    await saveHold(f, { runId: f.runId, statusVersion: f.statusVersion });
    await f.check(f.presser, "addressee");
    await h.db.update(issues).set({ status: "in_progress", blockedTransitionAt: null }).where(f.taskFilter);
    await h.db.update(issues).set({ status: "blocked", blockedTransitionAt: new Date() }).where(f.taskFilter);
    await f.check(f.creator, "instigator");
  });

  it.each(["missing", "different version", "different run", "steering"])("keeps the original audience: %s", async shape => {
    const f = await seed({ blocked: true, board: true, interrupt: shape === "steering" });
    await saveHold(f, shape === "missing" ? undefined : {
      runId: shape === "different run" ? randomUUID() : f.runId,
      statusVersion: shape === "different version" ? f.statusVersion + 1 : f.statusVersion,
    });
    await f.check(f.creator, "instigator");
  });
});
