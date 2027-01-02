import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:net";
import { eq } from "drizzle-orm";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, authUsers, companies, companyMemberships, heartbeatRuns, issues,
} from "@paperclipai/db";
import { agentService } from "../services/agents.js";
import { boardAuthService } from "../services/board-auth.js";
import { heartbeatService } from "../services/heartbeat.js";
import { recoveryPostgresSupport } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

// The whole server, started on a port of its own, with a real database and real processes.
describe.skipIf(!recoveryPostgresSupport.supported)("approval decision wakes", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  beforeAll(async () => { server = await startRunnerApiTestServer(); }, 120_000);
  afterAll(async () => { await server?.close(); });
  const userId = "decision-owner";
  const decisions = [
    ["reject", "rejected"],
    ["request-revision", "revision_requested"],
  ] as const;
  const note = "Please change the proposed date.";

  /** A company whose agent asked for one approval, linked to one task of its own per status. */
  async function fixture(status: string | null | string[], options: { otherAssignee?: boolean; chat?: boolean } = {}) {
    const { db } = server;
    const companyId = randomUUID(), workerId = randomUUID(), reviewerId = randomUUID();
    await db.insert(authUsers).values({
      id: userId, name: "Owner", email: "owner@example.invalid", createdAt: new Date(), updatedAt: new Date(),
    }).onConflictDoNothing();
    await db.insert(companies).values({
      id: companyId, name: "Approval Co", issuePrefix: `A${companyId.replaceAll("-", "").slice(0, 8)}`,
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId,
    });
    await db.insert(companyMemberships).values({
      companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner",
    });
    const adapterConfig = { command: process.execPath, args: ["-e", "console.log('started')"], cwd: process.cwd() };
    await db.insert(agents).values([[workerId, "Worker"], [reviewerId, "Reviewer"]].map(([id, name]) => ({
      id, companyId, name: name!, role: "engineer", status: "idle",
      adapterType: "process", adapterConfig, runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0 } },
    })));

    const issueIds: string[] = [];
    for (const one of status === null ? [] : [status].flat()) {
      const [issue] = await db.insert(issues).values({
        companyId, title: "Check proposal", status: one,
        assigneeAgentId: options.otherAssignee ? reviewerId : workerId, responsibleUserId: userId,
        ...(options.chat ? {
          originKind: "agent_conversation", conversationAgentId: workerId, conversationUserId: userId,
          conversationState: "waiting" as const,
        } : {}),
      }).returning({ id: issues.id });
      issueIds.push(issue!.id);
    }
    const issueId = issueIds[0] ?? null;

    const board = await boardAuthService(db).createNamedBoardApiKey({ userId, name: "Board" });
    const agent = await agentService(db).createApiKey(workerId, "Requester", undefined, { responsibleUserId: userId });
    const api = request(server.apiUrl);
    const created = await api.post(`/api/companies/${companyId}/approvals`).auth(agent.token, { type: "bearer" })
      .send({ type: "request_board_approval", payload: { title: "Proceed?" }, issueIds })
      .expect(201);
    const approvalId: string = created.body.id;
    const path = `/api/approvals/${approvalId}`;
    const decide = (action: string) => api.post(`${path}/${action}`).auth(board.token, { type: "bearer" })
      .send({ decisionNote: note }).expect(200);
    const read = () => api.get(path).auth(agent.token, { type: "bearer" }).expect(200);
    const resubmit = () => api.post(`${path}/resubmit`).auth(agent.token, { type: "bearer" }).send({}).expect(200);
    const heartbeat = heartbeatService(db);
    async function runs(result: string) {
      await heartbeat.drainActiveRunExecutions();
      const rows = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
      // Repair runs on the very same issue are not notifications of the decision.
      const matching = rows.filter(row => row.contextSnapshot?.wakeReason === `approval_${result}`);
      for (const row of matching) {
        expect(row.stdoutExcerpt, `${row.status}: ${row.error}`).toContain("started");
      }
      return matching;
    }
    const activity = () => db.select().from(activityLog).where(eq(activityLog.entityId, approvalId));
    /** Plays `during` while a first process of the worker is at work, and ends that process afterwards. */
    async function whileAtWork(during: () => Promise<unknown>) {
      // Hold just the first process at a real socket until `during` has returned.
      const gate = createServer();
      gate.listen(0, "127.0.0.1");
      await once(gate, "listening");
      const address = gate.address();
      if (!address || typeof address === "string") throw new Error("Missing test port");
      const script = `require("node:net").connect(${address.port}, "127.0.0.1").resume()`;
      const setArgs = (args: string[]) => db.update(agents).set({ adapterConfig: { ...adapterConfig, args } }).where(eq(agents.id, workerId));
      await setArgs(["-e", script]);
      try {
        const [[socket], first] = await Promise.all([
          once(gate, "connection", { signal: AbortSignal.timeout(15_000) }),
          heartbeat.wakeup(workerId, {
            source: "automation", reason: "issue_assigned", requestedByActorType: "user", requestedByActorId: userId,
            payload: { issueId }, contextSnapshot: { issueId, wakeReason: "issue_assigned" },
          }),
        ]);
        try {
          expect(first).toBeTruthy();
          await setArgs(adapterConfig.args);
          await during();
        } finally {
          socket.end();
        }
        await heartbeat.drainActiveRunExecutions();
        const [previous] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first!.id));
        expect(previous?.finishedAt).toBeInstanceOf(Date);
        return previous!;
      } finally {
        gate.close();
      }
    }
    return { workerId, reviewerId, issueId, issueIds, approvalId, heartbeat, decide, read, resubmit, runs, activity, whileAtWork };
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
      await server.db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.workerId));
      expect((await f.decide(action)).body.status).toBe(result);
      expect(await f.runs(result)).toHaveLength(0);
      expect((await f.activity()).map(a => a.action)).toContain("approval.requester_wakeup_failed");
      await server.db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.workerId));
      expect((await f.read()).body).toMatchObject({ status: result, decisionNote: note });
    });

    it(`${action} gets a separate turn after a running process releases the issue`, async () => {
      const f = await fixture("in_progress");
      const previous = await f.whileAtWork(() => f.decide(action));
      const runs = await f.runs(result);
      expect(runs).toMatchObject([{ agentId: f.workerId, contextSnapshot: { approvalId: f.approvalId } }]);
      expect(runs[0]!.startedAt!.getTime()).toBeGreaterThanOrEqual(previous.finishedAt!.getTime());
    });

    it.each([["in_progress", "in_review"], ["in_review", "in_progress"]])(
      `${action} starts the requester once for two linked tasks, %s and %s`, async (...statuses) => {
        const f = await fixture(statuses);
        await f.decide(action);
        const runs = await f.runs(result);
        expect(runs).toHaveLength(1);
        // Only a rejection ends the wait of the task in review. That task then gets the start.
        if (action === "reject") expect(runs[0]!.contextSnapshot).toMatchObject({
          issueId: f.issueIds[statuses.indexOf("in_review")], reviewPathLost: true, reviewPathConsumedRef: f.approvalId,
        });
      });
  }

  it("reject starts each of two linked tasks in review, because each one lost its review path", async () => {
    const f = await fixture(["in_review", "in_review"]);
    await f.decide("reject");
    const runs = await f.runs("rejected");
    // Two runs for one decision are right here: without its own start, the second task would be left standing.
    expect(runs.map(run => run.issueId).sort()).toEqual([...f.issueIds].sort());
    for (const run of runs) expect(run).toMatchObject({
      agentId: f.workerId, contextSnapshot: { reviewPathLost: true, reviewPathConsumedRef: f.approvalId },
    });
  });

  it("request-revision starts the requester once for two linked tasks in review", async () => {
    const f = await fixture(["in_review", "in_review"]);
    await f.decide("request-revision");
    expect(await f.runs("revision_requested")).toHaveLength(1);
  });

  for (const [name, status] of [["on a linked task", "in_progress"], ["without a linked task", null]] as const) {
    it(`two send-backs while a run is at work get a turn each ${name}`, async () => {
      const f = await fixture(status);
      const previous = await f.whileAtWork(async () => {
        await f.decide("request-revision");
        await f.resubmit();
        await f.decide("request-revision");
      });
      const runs = await f.runs("revision_requested");
      expect(runs).toMatchObject([1, 2].map(() => ({
        agentId: f.workerId, issueId: f.issueId, contextSnapshot: { approvalId: f.approvalId, approvalStatus: "revision_requested" },
      })));
      // Only a linked task makes a decision wait for the run at work on it.
      if (status) for (const run of runs) expect(run.startedAt!.getTime()).toBeGreaterThanOrEqual(previous.finishedAt!.getTime());
    });

    it(`a send-back and a rejection while a run is at work get a turn each ${name}`, async () => {
      const f = await fixture(status);
      await f.whileAtWork(async () => {
        await f.decide("request-revision");
        await f.decide("reject");
      });
      expect(await f.runs("revision_requested")).toHaveLength(1);
      expect(await f.runs("rejected")).toHaveLength(1);
    });
  }
});
