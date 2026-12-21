import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, heartbeatRuns,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { createStorageService } from "../storage/service.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { deliveredQueuedCommentIds } from "../services/queued-comment-delivery.js";
import { waitForReal } from "./helpers/deferred-execution-receipt-harness.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a person's Stop keeps another person's queued message (fork)", () => {
  const h = createAttentionServiceHarness();

  type Person = "a" | "b" | "c";
  async function fixture() {
    const { companyId, workerId: agentId } = await h.seedCompany("STP");
    const now = new Date();
    const people = { a: randomUUID(), b: randomUUID(), c: randomUUID() };
    for (const id of Object.values(people)) {
      await h.db.insert(authUsers).values({ id, name: "Board", email: `${id}@example.test`, createdAt: now, updatedAt: now });
      await h.db.insert(companyMemberships).values({ companyId, principalId: id, principalType: "user", status: "active", membershipRole: "owner" });
    }
    await h.db.update(companies).set({ defaultResponsibleUserId: people.a, defaultDecisionOwnerUserId: people.a }).where(eq(companies.id, companyId));
    await h.db.update(agents).set({
      adapterType: "paperclip_runner",
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('continued')"], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { wakeOnDemand: true } },
    }).where(eq(agents.id, agentId));
    const issueId = await h.insertIssue({
      companyId, identifier: "STP-1", title: "Check the figures", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: people.a,
    });
    const heartbeat = heartbeatService(h.db);
    const board = (userId: string) => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
          memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
        next();
      });
      app.use("/api", issueRoutes(h.db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))));
      app.use(errorHandler);
      return request(app);
    };
    const stopRun = (userId: string, runId: string) => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId }; next(); });
      app.use("/api", agentRoutes(h.db));
      app.use(errorHandler);
      return request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).expect(200);
    };
    const send = async (person: Person, body: string) =>
      (await board(people[person]).post(`/api/issues/${issueId}/comments`).send({ body }).expect(201)).body.id as string;
    const wakes = () => h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    const runs = () => h.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId)));
    const queuedTurns = async () => (await runs()).filter(run => run.status === "queued");
    const receipt = async (commentId: string) => (await wakes()).find(wake =>
      wake.payload?.commentId === commentId && wake.status !== "cancelled");
    return { companyId, agentId, issueId, people, heartbeat, board, stopRun, send, wakes, runs, queuedTurns, receipt };
  }

  async function deliverNext(f: Awaited<ReturnType<typeof fixture>>, expected: string[]) {
    await waitForReal(async () => expect(await f.queuedTurns()).toHaveLength(1), { timeout: 5000 });
    const [fresh] = await f.queuedTurns();
    expect(fresh!.contextSnapshot?.wakeCommentIds).toEqual(expected);
    await h.db.update(agents).set({ adapterType: "process" }).where(eq(agents.id, f.agentId));
    resetProcessRunAdmissionForTests();
    await f.heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    await f.heartbeat.drainActiveRunExecutions();
    const ids = expected;
    await waitForReal(async () => expect(await deliveredQueuedCommentIds(h.db, {
      companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, commentIds: ids,
    })).toEqual(new Set(ids)), { timeout: 5000 });
    const openings = (await f.runs()).flatMap(turn =>
      (turn.contextSnapshot?.paperclipWake as { comments?: { id: string }[] } | undefined)?.comments ?? []);
    expect(openings.map(comment => comment.id).filter(id => ids.includes(id))).toEqual(ids);
    return { fresh: fresh!, openings };
  }

  it("B's Stop keeps A's queued message for the next Send, in order, and drops B's own", async () => {
    const f = await fixture();
    closeProcessRunAdmission();
    try {
      const first = await f.send("a", "A: check the figures.");
      await waitForReal(async () => {
        expect(await f.queuedTurns()).toMatchObject([{ status: "queued", contextSnapshot: { wakeCommentIds: [first] } }]);
      }, { timeout: 5000 });
      const [turn] = await f.queuedTurns();
      const stopped = await f.send("b", "B: stop this turn.");
      await waitForReal(async () => expect(await f.receipt(stopped)).toMatchObject({
        status: "coalesced", runId: turn!.id,
      }), { timeout: 5000 });
      expect((await f.runs()).find(run => run.id === turn!.id)?.contextSnapshot?.wakeCommentIds).toEqual([first, stopped]);
      await f.stopRun(f.people.b, turn!.id);
      const stoppedTurn = (await f.runs()).find(run => run.id === turn!.id)!;
      expect(stoppedTurn.status).toBe("cancelled");
      expect(stoppedTurn.resultJson?.cancelledByUserId).toBe(f.people.b);
      expect((stoppedTurn.resultJson?.personStop as { returned?: string[] } | undefined)?.returned ?? []).toEqual([stopped]);
      const next = await f.send("c", "C: please continue.");
      const { openings } = await deliverNext(f, [first, next]);
      expect(openings.some(comment => comment.id === stopped)).toBe(false);
      expect(await deliveredQueuedCommentIds(h.db, {
        companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, commentIds: [first, stopped, next],
      })).toEqual(new Set([first, next]));
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  it.each(["primary first", "rider first", "natural"])("keeps alternating authors in Send order, not UUID order (%s)", async order => {
    const f = await fixture();
    closeProcessRunAdmission();
    try {
      const a1 = await f.send("a", "Start with the list.");
      await waitForReal(async () => expect(await f.queuedTurns()).toHaveLength(1));
      const [run] = await f.queuedTurns();
      const join = async (person: Person, text: string) => {
        const id = await f.send(person, text);
        await waitForReal(async () => expect(await f.receipt(id)).toMatchObject({ runId: run!.id, status: "coalesced" }));
        return id;
      };
      const c1 = await join("c", "Use the second column.");
      const a2 = await join("a", "Correction: use the first column instead.");
      const b1 = await join("b", "Wait.");
      // Only vary the rider's lock position; keep the real receipt's author,
      // comment, binding and request timestamp and the original primary id.
      if (order !== "natural") {
        const receipt = (await f.receipt(a2))!;
        const key = order === "primary first" ? "ffffffff-ffff-ffff-ffff-ffffffffffff" : "00000000-0000-0000-0000-000000000001";
        await h.db.update(agentWakeupRequests).set({ id: key }).where(and(
          eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, receipt.id)));
      }
      const original = (await f.receipt(a2))!.id;
      await f.stopRun(f.people.b, run!.id);
      const next = await f.send("c", "Now finish.");
      const { fresh, openings } = await deliverNext(f, [a1, c1, a2, next]);
      expect(openings.some(comment => comment.id === b1)).toBe(false);
      expect((await f.wakes()).find(w => w.id === original)).toMatchObject({ runId: fresh.id, requestedByActorId: f.people.a });
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  it.each([true, false])("a stale Stop cannot return the old primary after adoption (presser sent input: %s)", async sent => {
    const f = await fixture();
    closeProcessRunAdmission();
    try {
      const a = await f.send("a", "Keep this.");
      await waitForReal(async () => expect(await f.queuedTurns()).toHaveLength(1));
      const [old] = await f.queuedTurns();
      const b = sent ? await f.send("b", "Withdraw this.") : null;
      if (b) await waitForReal(async () => expect(await f.receipt(b)).toMatchObject({ status: "coalesced" }));
      await f.stopRun(f.people.b, old!.id);
      const original = (await f.runs()).find(r => r.id === old!.id)!;
      if (b) expect(original.resultJson?.personStop).toMatchObject({ userId: f.people.b, returned: [b] });
      const c = await f.send("c", "Continue.");
      await waitForReal(async () => expect(await f.queuedTurns()).toMatchObject([{ contextSnapshot: { wakeCommentIds: [a, c] } }]));
      const [next] = await f.queuedTurns();
      await f.stopRun(f.people.a, old!.id);
      const ended = (await f.runs()).find(r => r.id === old!.id)!;
      expect(ended.resultJson?.personStop).toEqual(original.resultJson?.personStop);
      expect(ended.resultJson?.cancelledByUserId).toBe(f.people.b);
      expect(await f.receipt(a)).toMatchObject({ runId: next!.id, status: "coalesced" });
      await deliverNext(f, [a, c]);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  it("control: A's own Stop keeps B's queued message and drops A's", async () => {
    const f = await fixture();
    closeProcessRunAdmission();
    try {
      const first = await f.send("a", "A: check the figures.");
      await waitForReal(async () => expect(await f.queuedTurns()).toHaveLength(1), { timeout: 5000 });
      const [turn] = await f.queuedTurns();
      const second = await f.send("b", "B: keep this message.");
      await waitForReal(async () => expect(await f.receipt(second)).toMatchObject({
        status: "coalesced", runId: turn!.id,
      }), { timeout: 5000 });
      await f.stopRun(f.people.a, turn!.id);
      const stoppedTurn = (await f.runs()).find(run => run.id === turn!.id)!;
      expect(stoppedTurn.status).toBe("cancelled");
      expect((stoppedTurn.resultJson?.personStop as { returned?: string[] } | undefined)?.returned ?? []).toEqual([first]);
      const next = await f.send("c", "C: please continue.");
      await deliverNext(f, [second, next]);
      expect(await deliveredQueuedCommentIds(h.db, {
        companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, commentIds: [first, second, next],
      })).toEqual(new Set([second, next]));
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  it("control: one person's own Stop drops their own queued message", async () => {
    const f = await fixture();
    closeProcessRunAdmission();
    try {
      const first = await f.send("a", "A: check the figures.");
      await waitForReal(async () => expect(await f.queuedTurns()).toHaveLength(1), { timeout: 5000 });
      const [turn] = await f.queuedTurns();
      expect((await f.runs()).find(run => run.id === turn!.id)?.contextSnapshot?.wakeCommentIds).toEqual([first]);
      await f.stopRun(f.people.a, turn!.id);
      const stoppedTurn = (await f.runs()).find(run => run.id === turn!.id)!;
      expect(stoppedTurn.status).toBe("cancelled");
      expect((stoppedTurn.resultJson?.personStop as { returned?: string[] } | undefined)?.returned ?? []).toEqual([first]);
      const next = await f.send("b", "B: a new message.");
      await deliverNext(f, [next]);
      expect(await deliveredQueuedCommentIds(h.db, {
        companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, commentIds: [first, next],
      })).toEqual(new Set([next]));
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  it("stops an unstarted task run without a primary wake", async () => {
    const f = await fixture();
    closeProcessRunAdmission();
    try {
      const [run] = await h.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
        issueId: f.issueId, invocationSource: "automation", status: "queued", contextSnapshot: { issueId: f.issueId } }).returning();
      expect(run!.wakeupRequestId).toBeNull();
      await f.stopRun(f.people.b, run!.id);
      expect(await f.runs()).toMatchObject([{ status: "cancelled" }]);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  it("keeps the original receipt through two Stops and a drain; only a new Send takes it once", async () => {
    const f = await fixture();
    closeProcessRunAdmission();
    try {
      const a = await f.send("a", "A: check the figures.");
      await waitForReal(async () => expect(await f.queuedTurns()).toHaveLength(1));
      const [turn] = await f.queuedTurns();
      const b = await f.send("b", "B: hold this.");
      await waitForReal(async () => expect(await f.receipt(b)).toMatchObject({ status: "coalesced" }));
      await f.stopRun(f.people.b, turn!.id);
      const primary = { id: turn!.wakeupRequestId, requestedByActorId: f.people.a };
      const parked = { ...primary, status: "deferred_issue_execution", runId: null, payload: { preDispatchInputOnly: true } };
      expect(await f.receipt(a)).toMatchObject(parked);
      const c = await f.send("c", "C: continue.");
      await waitForReal(async () => expect(await f.queuedTurns()).toMatchObject([{ contextSnapshot: { wakeCommentIds: [a, c] } }]));
      const [adopter] = await f.queuedTurns();
      expect(await f.receipt(a)).toMatchObject({ ...primary, status: "coalesced", runId: adopter!.id });
      await f.stopRun(f.people.c, adopter!.id);
      await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, onError: e => { throw e; } });
      expect(await f.queuedTurns()).toEqual([]);
      expect(await f.receipt(a)).toMatchObject({ ...parked, payload: { ...parked.payload, preDispatchSourceRunId: adopter!.id } });
      const next = await f.send("b", "B: now continue.");
      const { openings } = await deliverNext(f, [a, next]);
      expect(openings.some(comment => [b, c].includes(comment.id))).toBe(false);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  it("control: a system cancellation leaves the coalesced peer receipt bound to the run", async () => {
    const f = await fixture();
    closeProcessRunAdmission();
    try {
      await f.send("a", "A: check the figures.");
      await waitForReal(async () => expect(await f.queuedTurns()).toHaveLength(1), { timeout: 5000 });
      const [turn] = await f.queuedTurns();
      const second = await f.send("b", "B: join this turn.");
      await waitForReal(async () => {
        const wake = (await f.wakes()).find(w => w.payload?.commentId === second);
        expect(wake).toMatchObject({ status: "coalesced", runId: turn!.id });
      }, { timeout: 5000 });
      await f.heartbeat.cancelRun(turn!.id, "Replaced by the controller", { suppressImmediateRecovery: true });
      const peer = (await f.wakes()).find(w => w.payload?.commentId === second);
      expect(peer).toMatchObject({ runId: turn!.id, status: "coalesced" });
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });
});
