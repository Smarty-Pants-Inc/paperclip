import { once } from "node:events";
import { createServer } from "node:net";
import { eq, inArray } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import {
  activityLog, agents, authUsers, companies, companyMemberships, heartbeatRuns, issues,
} from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { approvalRoutes } from "../routes/approvals.js";
import { agentService } from "../services/agents.js";
import { boardAuthService } from "../services/board-auth.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("approval decision wakes", () => {
  const h = createAttentionServiceHarness();
  const userId = "decision-owner";
  const decisions = [
    ["reject", "rejected"],
    ["request-revision", "revision_requested"],
  ] as const;
  const note = "Please change the proposed date.";

  async function fixture(status: string | null, options: { otherAssignee?: boolean; chat?: boolean } = {}) {
    const { companyId, workerId, reviewerId } = await h.seedCompany("APR");
    await h.db.insert(authUsers).values({
      id: userId, name: "Owner", email: "owner@example.invalid", createdAt: new Date(), updatedAt: new Date(),
    }).onConflictDoNothing();
    await h.db.insert(companyMemberships).values({
      companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner",
    });
    await h.db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId })
      .where(eq(companies.id, companyId));
    const adapterConfig = { command: process.execPath, args: ["-e", "console.log('started')"], cwd: process.cwd() };
    await h.db.update(agents).set({
      adapterType: "process", adapterConfig, runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0 } },
    }).where(inArray(agents.id, [workerId, reviewerId]));

    const [issue] = status ? await h.db.insert(issues).values({
      companyId, title: "Check proposal", status,
      assigneeAgentId: options.otherAssignee ? reviewerId : workerId, responsibleUserId: userId,
      ...(options.chat ? {
        originKind: "agent_conversation", conversationAgentId: workerId, conversationUserId: userId,
        conversationState: "waiting" as const,
      } : {}),
    }).returning({ id: issues.id }) : [];
    const issueId = issue?.id ?? null;

    const board = await boardAuthService(h.db).createNamedBoardApiKey({ userId, name: "Board" });
    const agent = await agentService(h.db).createApiKey(workerId, "Requester", undefined, { responsibleUserId: userId });
    const app = express();
    app.use(express.json(), actorMiddleware(h.db, { deploymentMode: "authenticated" }));
    app.use("/api", approvalRoutes(h.db));
    app.use(errorHandler);
    const api = request(app);
    const created = await api.post(`/api/companies/${companyId}/approvals`).auth(agent.token, { type: "bearer" })
      .send({ type: "request_board_approval", payload: { title: "Proceed?" }, issueIds: issueId ? [issueId] : [] })
      .expect(201);
    const approvalId: string = created.body.id;
    const path = `/api/approvals/${approvalId}`;
    const decide = (action: string) => api.post(`${path}/${action}`).auth(board.token, { type: "bearer" })
      .send({ decisionNote: note }).expect(200);
    const read = () => api.get(path).auth(agent.token, { type: "bearer" }).expect(200);
    const resubmit = () => api.post(`${path}/resubmit`).auth(agent.token, { type: "bearer" }).send({}).expect(200);
    const heartbeat = heartbeatService(h.db);
    async function runs(result: string) {
      await heartbeat.drainActiveRunExecutions();
      const rows = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
      // Repair runs on the very same issue are not notifications of the decision.
      const matching = rows.filter(row => row.contextSnapshot?.wakeReason === `approval_${result}`);
      for (const row of matching) {
        expect(row.stdoutExcerpt, `${row.status}: ${row.error}`).toContain("started");
      }
      return matching;
    }
    const activity = () => h.db.select().from(activityLog).where(eq(activityLog.entityId, approvalId));
    return { workerId, reviewerId, issueId, approvalId, adapterConfig, heartbeat, decide, read, resubmit, runs, activity };
  }

  for (const [action, result] of [...decisions, ["approve", "approved"]] as const) {
    it.each(["backlog", "in_progress", "blocked", "in_review"])(`${action} wakes the requester once on %s`, async status => {
      const f = await fixture(status);
      await f.decide(action);
      expect((await f.read()).body).toMatchObject({ status: result, decisionNote: note });
      expect(await f.runs(result)).toMatchObject([{
        agentId: f.workerId,
        contextSnapshot: {
          source: `approval.${result}`, approvalId: f.approvalId, approvalStatus: result,
          issueId: f.issueId, issueIds: [f.issueId], taskId: f.issueId,
          ...(status === "in_review" && action !== "request-revision"
            ? { reviewPathLost: true, reviewPathConsumedRef: f.approvalId } : {}),
        },
      }]);
      const actions = (await f.activity()).map(a => a.action);
      expect(actions.filter(action => action === "approval.requester_wakeup_queued")).toHaveLength(1);
      expect(actions).not.toContain("approval.review_path_wakeup_queued");
    });

    it(`${action} wakes the requester without a linked issue`, async () => {
      const f = await fixture(null);
      await f.decide(action);
      expect(await f.runs(result)).toMatchObject([{
        agentId: f.workerId, contextSnapshot: { approvalId: f.approvalId, issueIds: [] },
      }]);
    });
  }

  it("notifies both the requester and a different assignee who lost the review path", async () => {
    const f = await fixture("in_review", { otherAssignee: true });
    await f.decide("reject");
    const runs = await f.runs("rejected");
    expect(runs.map(r => r.agentId).sort()).toEqual([f.workerId, f.reviewerId].sort());
    expect(runs.find(r => r.agentId === f.workerId)?.contextSnapshot)
      .toMatchObject({ approvalId: f.approvalId, issueIds: [f.issueId], issueId: null, taskId: null });
    expect(runs.find(r => r.agentId === f.reviewerId)?.contextSnapshot)
      .toMatchObject({ issueId: f.issueId, reviewPathLost: true, reviewPathConsumedRef: f.approvalId });
  });

  it("notifies on each revision request separated by resubmission", async () => {
    const f = await fixture("backlog");
    await f.decide("request-revision");
    expect(await f.runs("revision_requested")).toHaveLength(1);
    await f.resubmit();
    await f.decide("request-revision");
    expect(await f.runs("revision_requested")).toHaveLength(2);
  });

  it("does not wake again on replay of the rejection", async () => {
    const f = await fixture("backlog");
    await f.decide("reject");
    await f.heartbeat.drainActiveRunExecutions();
    await f.decide("reject");
    expect(await f.runs("rejected")).toHaveLength(1);
  });

  for (const [action, result] of decisions) {
    it(`${action} starts a waiting chat without a new comment`, async () => {
      const f = await fixture("in_review", { chat: true });
      await f.decide(action);
      expect(await f.runs(result)).toMatchObject([{ agentId: f.workerId, issueId: f.issueId }]);
    });

    it(`${action} is saved even when the requester is paused`, async () => {
      const f = await fixture("backlog");
      await h.db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.workerId));
      expect((await f.decide(action)).body.status).toBe(result);
      expect(await f.runs(result)).toHaveLength(0);
      expect((await f.activity()).map(a => a.action)).toContain("approval.requester_wakeup_failed");
      await h.db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.workerId));
      expect((await f.read()).body).toMatchObject({ status: result, decisionNote: note });
    });

    it(`${action} gets a separate turn after a running process releases the issue`, async () => {
      const f = await fixture("in_progress");
      // Hold just the first process at a real socket until the decision has returned.
      const gate = createServer();
      gate.listen(0, "127.0.0.1");
      await once(gate, "listening");
      const address = gate.address();
      if (!address || typeof address === "string") throw new Error("Missing test port");
      const script = `require("node:net").connect(${address.port}, "127.0.0.1").resume()`;
      await h.db.update(agents).set({ adapterConfig: { ...f.adapterConfig, args: ["-e", script] } })
        .where(eq(agents.id, f.workerId));
      try {
        const [[socket], first] = await Promise.all([
          once(gate, "connection", { signal: AbortSignal.timeout(15_000) }),
          f.heartbeat.wakeup(f.workerId, {
            source: "automation", reason: "issue_assigned", requestedByActorType: "user", requestedByActorId: userId,
            payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId, wakeReason: "issue_assigned" },
          }),
        ]);
        try {
          expect(first).toBeTruthy();
          await h.db.update(agents).set({ adapterConfig: f.adapterConfig }).where(eq(agents.id, f.workerId));
          await f.decide(action);
        } finally {
          socket.end();
        }
        const runs = await f.runs(result);
        const [previous] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first!.id));
        expect(previous?.finishedAt).toBeInstanceOf(Date);
        expect(runs).toMatchObject([{ agentId: f.workerId, contextSnapshot: { approvalId: f.approvalId } }]);
        expect(runs[0]!.startedAt!.getTime()).toBeGreaterThanOrEqual(previous!.finishedAt!.getTime());
      } finally {
        gate.close();
      }
    });
  }
});
