import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  activityLog, agentWakeupRequests, agents, authUsers, companies, heartbeatRuns, issueComments, issueRecoveryActions, issues,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { issueRoutes } from "../routes/issues.js";
import { attentionService } from "../services/attention.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { assignedWorkSweep, ASSIGNED_WORK_CONTINUED_ACTION } from "../services/recovery/assigned-work-sweep.js";
import { CONTINUATION_CAP } from "../services/recovery/assigned-work-invariant.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

const HOUR = 60 * 60_000;
const raw = "Untrusted child text @reader [open](https://example.invalid)";

describe("automatic continuation refusal relay", () => {
  const ctx = useEmbeddedPostgres("ev-probe-refusal-parent");
  // Keep real admissions observable in the queue, without launching a provider.
  beforeEach(() => { closeProcessRunAdmission(); });
  afterEach(() => { resetProcessRunAdmissionForTests(); });

  async function seed(options: { parent?: boolean; admit?: boolean } = {}) {
    const db = ctx.db;
    const { companyId, actor, userId } = await seedCompanyWithBoardAccess(db, "Refusal relay");
    await db.insert(authUsers).values({ id: userId, name: "Reviewer", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId })
      .where(eq(companies.id, companyId));
    const childAgentId = randomUUID(), parentAgentId = randomUUID(), childId = randomUUID();
    const parentId = options.parent ? randomUUID() : null;
    const identifier = `T${companyId.slice(0, 7).toUpperCase()}-2`;
    const at = new Date(Date.now() - 3 * HOUR);
    const trustBoundary = { mode: LOW_TRUST_REVIEW_PRESET, companyId, rootIssueId: childId, issueIds: [childId] };
    await db.insert(agents).values([
      { id: childAgentId, companyId, name: "Builder", adapterType: "paperclip_runner", status: "idle",
        permissions: { trustPreset: LOW_TRUST_REVIEW_PRESET, authorizationPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET, trustBoundary } },
        runtimeConfig: { heartbeat: { wakeOnDemand: options.admit === true } } },
      { id: parentAgentId, companyId, name: "Lead", adapterType: "process", status: "idle", adapterConfig: { command: "true" } },
    ]);
    if (parentId) await db.insert(issues).values({ id: parentId, companyId, title: "Parent",
      status: "in_progress", assigneeAgentId: parentAgentId, responsibleUserId: userId });
    await db.insert(issues).values({ id: childId, parentId, companyId, title: raw, description: raw, identifier,
      status: "in_progress", assigneeAgentId: childAgentId, responsibleUserId: userId, createdAt: at, updatedAt: at });
    await db.insert(heartbeatRuns).values({ companyId, agentId: childAgentId, issueId: childId,
      invocationSource: "on_demand", status: "failed", error: raw, errorCode: "controller_lease_lost", livenessState: "failed",
      startedAt: at, finishedAt: at, contextSnapshot: { issueId: childId, taskId: childId }, createdAt: at });
    await db.insert(issueComments).values({ companyId, issueId: childId, authorType: "agent", authorAgentId: childAgentId,
      body: raw, createdAt: at });
    const priorAttempts = async (count: number, age: number, outcome = "not_started") => {
      for (let index = 0; index < count; index++) {
        const createdAt = new Date(Date.now() - age - index * 60_000);
        await db.insert(activityLog).values({ companyId, actorType: "system", actorId: "system", agentId: childAgentId,
          action: ASSIGNED_WORK_CONTINUED_ACTION, entityType: "issue", entityId: childId, createdAt,
          details: { outcome, ...(outcome === "not_started" ? { stateKey: `prior-${index}`, refusedAt: createdAt.toISOString() } : {}) } });
      }
    };
    const heartbeat = heartbeatService(db);
    const check = (now = new Date()) => assignedWorkSweep(db, { enqueueWakeup: heartbeat.wakeup, now: () => now })
      .checkIssue({ companyId, issueId: childId });
    const comments = () => db.select().from(issueComments).where(and(eq(issueComments.companyId, companyId),
      eq(issueComments.issueId, parentId!), eq(issueComments.authorType, "system")));
    const parentWakes = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, parentAgentId), eq(agentWakeupRequests.reason, "issue_commented")));
    const holds = () => db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, childId), eq(issueRecoveryActions.status, "active")));
    const dispatch = async () => {
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
      await heartbeat.drainActiveRunExecutions();
    };
    return { companyId, childId, parentId, parentAgentId, childAgentId, actor, identifier, priorAttempts, check, dispatch, comments, parentWakes, holds };
  }

  for (const [name, change] of [
    ["parent done", { status: "done" }],
    ["parent cancelled", { status: "cancelled" }],
    ["parent with no agent assignee", { assigneeAgentId: null }],
  ] as const) {
    it(`PROBE ${name}: a capped refusal still reaches someone`, async () => {
      const f = await seed({ parent: true });
      await ctx.db.update(issues).set(change as never).where(eq(issues.id, f.parentId!));
      await f.priorAttempts(CONTINUATION_CAP - 1, 20 * 60_000);
      expect(await f.check()).toMatchObject({ outcome: "enqueue_refused" });
      await f.check(new Date(Date.now() + 6 * 60_000));
      const comments = (await f.comments()).length, holds = (await f.holds()).length;
      const [child] = await ctx.db.select({ status: issues.status }).from(issues).where(eq(issues.id, f.childId));
      console.log(`PROBE ${name}: parentComments=${comments} boardHolds=${holds} childStatus=${child.status}`);
      expect(comments + holds).toBeGreaterThan(0);
    });
  }
});
