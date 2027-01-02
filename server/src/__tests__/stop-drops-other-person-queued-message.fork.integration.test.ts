import { randomUUID } from "node:crypto";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, ne } from "drizzle-orm";
import { afterEach, expect, it, vi } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { issueTreeControlRoutes } from "../routes/issue-tree-control.js";
import { createStorageService } from "../storage/service.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { settleCancelledLegacyPreparation } from "../services/legacy-execution-recovery.js";
import { deliveredQueuedCommentIds } from "../services/queued-comment-delivery.js";
import { settleStartupStop, stopQueuedRun } from "../services/person-stop-before-turn.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { crossProcessWorkEnabled, startCrossProcessWork } from "../services/cross-process-work.js";
import { configureAgentLifecycle, createAgentLifecycle } from "../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { joinSplitServers } from "./helpers/split-server.fork.js";
import { waitForReal } from "./helpers/deferred-execution-receipt-harness.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a person's Stop keeps another person's queued message (fork)", () => {
  const h = createAttentionServiceHarness();

  type Person = "a" | "b" | "c";
  /** With PAPERCLIP_CROSS_PROCESS_WORK=true, as at HQ, this server has joined the others, or it may start no run. */
  async function fixture(joins = crossProcessWorkEnabled()) {
    if (joins) stops.push(await joinSplitServers(h.db, ownAddress()));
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
      app.use("/api", issueTreeControlRoutes(h.db));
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
    const lifecycle = configureAgentLifecycle(h.db, createLifecycleDriver(h.db, {} as never));
    const pause = async () => { await createAgentLifecycle(h.db).pauseAgent(agentId); await heartbeat.cancelActiveForAgent(agentId); await lifecycle.process(agentId); };
    const resume = async () => { await createAgentLifecycle(h.db).resumeAgent(agentId); await lifecycle.process(agentId); };
    /** What the server's own worker does as soon as it hears of a saved message. */
    const look = (server = heartbeat) => server.resumeDeferredExecutionReceipts({ companyId, onError: error => { throw error; } });
    return { companyId, agentId, issueId, people, heartbeat, board, stopRun, send, wakes, runs, queuedTurns, receipt, look, pause, resume };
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

  it("keeps the original receipt through two Stops and then starts it by itself once", async () => {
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
      const parked = { ...primary, status: "deferred_issue_execution", runId: null };
      expect(await f.receipt(a)).toMatchObject(parked);
      const c = await f.send("c", "C: continue.");
      await waitForReal(async () => expect(await f.queuedTurns()).toMatchObject([{ contextSnapshot: { wakeCommentIds: [a, c] } }]));
      const [adopter] = await f.queuedTurns();
      expect(await f.receipt(a)).toMatchObject({ ...primary, status: "coalesced", runId: adopter!.id });
      await f.stopRun(f.people.c, adopter!.id);
      expect(await f.receipt(a)).toMatchObject({ ...parked, payload: { preDispatchSourceRunId: adopter!.id } });
      await f.look();
      const { openings } = await deliverNext(f, [a]);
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

  const SEEN = { timeout: 15_000 };
  /** Sends into the start that waits in line, and waits until that start has it. */
  async function joinStart(f: Awaited<ReturnType<typeof fixture>>, person: Person, text: string) {
    const id = await f.send(person, text);
    await waitForReal(async () => expect((await f.queuedTurns()).map(run => run.contextSnapshot?.wakeCommentIds)).toEqual([expect.arrayContaining([id])]), SEEN);
    return id;
  }

  it.each([1, 2])("keeps the order that a person has set by hand through %i Stop(s)", async stops => {
    const f = await fixture();
    closeProcessRunAdmission();
    try {
      const a1 = await joinStart(f, "a", "First the list."), a2 = await joinStart(f, "a", "Then the sums."), c1 = await joinStart(f, "c", "Use column two.");
      const a3 = await joinStart(f, "a", "And the title."), b1 = await joinStart(f, "b", "Wait.");
      const path = `/api/issues/${f.issueId}/queued-comments`, queue = (await f.board(f.people.a).get(path).expect(200)).body;
      expect(queue.entries.map((entry: { comment: { id: string } }) => entry.comment.id)).toEqual([a1, a2, c1, a3, b1]);
      await f.board(f.people.a).put(`${path}/order`).send({ queueId: queue.queueId, revision: queue.revision, orderedCommentIds: [a1, a3, b1, c1, a2] }).expect(200);
      await f.stopRun(f.people.b, (await f.queuedTurns())[0]!.id);
      expect(await f.queuedTurns()).toEqual([]);
      // Everybody's waiting message stands on the task's page, in that order.
      const waiting = (await f.board(f.people.b).get(path).expect(200)).body;
      expect(waiting.entries.map((entry: { comment: { id: string }; heldForLaterWake?: true }) => [entry.comment.id, entry.heldForLaterWake === true]))
        .toEqual([[a1, false], [a3, true], [c1, true], [a2, true]]);
      if (stops === 2) {
        const b2 = await joinStart(f, "b", "Now go.");
        const [again] = await f.queuedTurns();
        expect(again!.contextSnapshot?.wakeCommentIds).toEqual([a1, a3, c1, a2, b2]);
        await f.stopRun(f.people.b, again!.id);
      }
      const next = await f.send("c", "Please go on.");
      const { openings } = await deliverNext(f, [a1, a3, c1, a2, next]);
      expect(openings.some(comment => comment.id === b1)).toBe(false);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  it.each(["a", "b"] as const)("keeps messages that waited together behind a turn, when %s wrote first and B stops the start they got", async first => {
    const f = await fixture(), done = join(await mkdtemp(join(tmpdir(), "stop-keeps-")), "done");
    // A turn that works until the file is there.
    const script = `const fs=require("fs");const t=setInterval(()=>{if(fs.existsSync(${JSON.stringify(done)}))clearInterval(t)},20)`;
    await h.db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", script], cwd: process.cwd() } })
      .where(eq(agents.id, f.agentId));
    try {
      const opening = await f.send("c", "Start with the figures.");
      await waitForReal(async () => expect((await f.runs()).map(run => run.status)).toEqual(["running"]), SEEN);
      const second = first === "a" ? "b" as const : "a" as const;
      const waiting = async () => (await f.wakes()).filter(wake => wake.status === "deferred_issue_execution")
        .map(wake => (wake.payload?._paperclipWakeContext as { wakeCommentIds: string[] }).wakeCommentIds);
      const one = await f.send(first, "Look at April too.");
      await waitForReal(async () => expect(await waiting()).toEqual([[one]]), SEEN);
      const two = await f.send(second, "And at May.");
      await waitForReal(async () => expect(await waiting()).toEqual([[one, two]]), SEEN);
      closeProcessRunAdmission();
      await writeFile(done, "");
      await waitForReal(async () => expect((await f.queuedTurns()).map(run => run.contextSnapshot?.wakeCommentIds)).toEqual([[one, two]]), SEEN);
      await f.heartbeat.drainActiveRunExecutions();
      const [turn] = await f.queuedTurns();
      await f.stopRun(f.people.b, turn!.id);
      const [annas, bens] = first === "a" ? [one, two] : [two, one];
      expect((await f.runs()).find(run => run.id === turn!.id)).toMatchObject({ status: "cancelled", resultJson: { personStop: { returned: [bens] } } });
      expect((await f.wakes()).filter(wake => wake.status === "deferred_issue_execution")).toMatchObject([{ requestedByActorType: "user", requestedByActorId: f.people.a, runId: null }]);
      // A Pause in between keeps it, and the Resume sends it.
      await f.pause();
      await f.look();
      expect(await f.queuedTurns()).toEqual([]);
      await f.resume();
      await f.look();
      const { openings } = await deliverNext(f, [annas]);
      expect(openings.filter(comment => comment.id === opening)).toHaveLength(1);
      expect(openings.some(comment => comment.id === bens)).toBe(false);
    } finally {
      await writeFile(done, "");
      resetProcessRunAdmissionForTests();
    }
  });

  it("keeps another agent's message, too, and starts nothing for it", async () => {
    const f = await fixture();
    closeProcessRunAdmission();
    try {
      const own = await joinStart(f, "b", "Only if it is approved."), [turn] = await f.queuedTurns();
      const [sender] = await h.db.select({ id: agents.id }).from(agents).where(and(eq(agents.companyId, f.companyId), ne(agents.id, f.agentId))).limit(1);
      const report = randomUUID();
      await h.db.insert(issueComments).values({ id: report, companyId: f.companyId, issueId: f.issueId, authorType: "agent", authorAgentId: sender!.id, body: "The check has passed." });
      await f.heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "agent", requestedByActorId: sender!.id,
        payload: { issueId: f.issueId, commentId: report, mutation: "comment" }, contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: report,
          wakeCommentId: report, wakeCommentIds: [report], source: "issue.comment" } });
      expect((await f.queuedTurns()).map(run => run.contextSnapshot?.wakeCommentIds)).toEqual([[own, report]]);
      await f.stopRun(f.people.b, turn!.id);
      await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, onError: error => { throw error; } });
      expect(await f.queuedTurns()).toEqual([]);
      const next = await f.send("b", "It is approved now.");
      const { openings } = await deliverNext(f, [report, next]);
      expect(openings.some(comment => comment.id === own)).toBe(false);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  // The message waited at a pause first, so the Resume had a claim on it. A start took it since, and B stopped that one.
  it.each(["the Resume had selected it before", "a later pass"])("a message that waited at a pause starts once by itself after B's Stop: %s", async order => {
    const f = await fixture();
    await h.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, invocationSource: "assignment", status: "succeeded",
      startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: f.issueId } });
    await h.db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
    closeProcessRunAdmission();
    try {
      const first = await f.send("a", "Please check the figures.");
      await waitForReal(async () => expect(await f.receipt(first)).toMatchObject({ status: "deferred_issue_execution", payload: { executionWait: { trigger: "pause_lifted" } } }), SEEN);
      const saved = (await f.receipt(first))!;
      await h.db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
      const own = await f.send("b", "Hold on.");
      await waitForReal(async () => expect((await f.queuedTurns()).map(run => run.contextSnapshot?.wakeCommentIds)).toEqual([[first, own]]), SEEN);
      await f.stopRun(f.people.b, (await f.queuedTurns())[0]!.id);
      if (order === "the Resume had selected it before") {
        const { executionWait: _wait, _paperclipWakeContext: context, ...payload } = saved.payload!;
        await f.heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", payload, contextSnapshot: context as Record<string, unknown>,
          requestedByActorType: "user", requestedByActorId: f.people.a, executionWaitRequestId: saved.id });
      }
      await f.look();
      const { openings } = await deliverNext(f, [first]);
      expect(openings.some(comment => comment.id === own)).toBe(false);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  /** Gives the waiting start its place: its machine is being prepared, and no turn has begun. */
  async function beginStart(f: Awaited<ReturnType<typeof fixture>>, runId: string, phase: "preparing" | "native") {
    await h.db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), runtimeMode: phase === "native" ? "native" : "legacy", executionStage: "preparing",
      nativeIssueId: phase === "native" ? f.issueId : null, driverKind: phase === "native" ? "pi_rpc" : null, nextEventSeq: 100,
      runnerProfileJson: phase === "native" ? { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } : { adapterDispatch: { adapterType: "paperclip_runner" } } })
      .where(eq(heartbeatRuns.id, runId));
    await h.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, f.issueId));
    if (phase === "native") await h.db.insert(nativeRunFinalizations).values({ runId, companyId: f.companyId, issueId: f.issueId, phase: "observed" });
  }

  it.each(["preparing", "native"] as const)("keeps A's message when B stops the start before its first turn: %s", async phase => {
    const f = await fixture();
    await h.db.update(agents).set({ adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } }).where(eq(agents.id, f.agentId));
    closeProcessRunAdmission();
    try {
      const first = await joinStart(f, "a", "Check the figures."), own = await joinStart(f, "b", "Only column two."), [turn] = await f.queuedTurns();
      await beginStart(f, turn!.id, phase);
      await f.stopRun(f.people.b, turn!.id);
      const stopped = (await f.runs()).find(run => run.id === turn!.id)!;
      expect(stopped).toMatchObject({ status: "cancelled", resultJson: { personStop: { returned: [own] } } });
      // What the preparer reports once it has put its machine away. Until then the task takes no start.
      if (phase === "preparing") await settleCancelledLegacyPreparation(h.db, { run: stopped, providerDispatchStarted: false });
      await h.db.update(agents).set({ adapterConfig: { command: process.execPath, args: ["-e", "console.log('continued')"], cwd: process.cwd() } }).where(eq(agents.id, f.agentId));
      await f.look();
      const { openings } = await deliverNext(f, [first]);
      expect(openings.some(comment => comment.id === own)).toBe(false);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  // Each press reads the start before the other one has ended it.
  it.each(["queued", "native"] as const)("gives every message to one place when B and then A press Stop on the same start: %s", async phase => {
    const f = await fixture();
    closeProcessRunAdmission();
    try {
      const a = await joinStart(f, "a", "Check the figures."), b = await joinStart(f, "b", "Only column two."), c = await joinStart(f, "c", "Use euros.");
      const [turn] = await f.queuedTurns();
      if (phase === "native") await beginStart(f, turn!.id, phase);
      const seen = (await f.runs()).find(run => run.id === turn!.id)!, pressedAt = () => new Date().toISOString();
      for (const userId of [f.people.b, f.people.b, f.people.a]) {
        if (phase === "queued") await stopQueuedRun(h.db, seen, { pressedAt: pressedAt(), userId });
        else await settleStartupStop(h.db, seen, { pressedAt: pressedAt(), userId });
      }
      await f.stopRun(f.people.b, turn!.id);
      const returned = ((await f.runs()).find(run => run.id === turn!.id)!.resultJson!.personStop as { returned: string[] }).returned;
      expect([...returned].sort(), "back in their authors' input boxes").toEqual([a, b].sort());
      expect((await f.wakes()).filter(wake => wake.status === "deferred_issue_execution").map(wake => queuedCommentIdsFromWakePayload(wake.payload)), "waiting").toEqual([[c]]);
      await f.look();
      const { openings } = await deliverNext(f, [c]);
      expect(openings.some(comment => [a, b].includes(comment.id))).toBe(false);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  /** The server's own worker, which hears of saved messages by itself. The test asks for nothing. */
  async function serverWorks(db: typeof h.db, server: ReturnType<typeof heartbeatService>, coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { throw error; } })) {
    await server.registerDeferredReceiptWork(coordinator, () => true).ready;
    stops.push(() => coordinator.stop());
  }
  const stops: Array<() => Promise<unknown>> = [];
  afterEach(async () => { for (const stop of stops.splice(0).reverse()) await stop(); vi.unstubAllEnvs(); });
  const ownAddress = () => (({ host, port, user, pass, database }) => `postgres://${user}:${pass}@${host[0]}:${port[0]}/${database}`)((h.db.$client as any).options);

  // Nobody writes again after B's Stop.
  it.each(["two people", "three people, in an order set by hand", "two people on two servers that share the work"])("starts the others' messages by itself after B's Stop: %s", async who => {
    const f = await fixture(crossProcessWorkEnabled() && !who.includes("two servers")), three = who.startsWith("three"), shared = who.includes("two servers");
    closeProcessRunAdmission();
    try {
      if (shared) {
        vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
        const other = createDb(ownAddress(), { maxConnections: 4 }), server = heartbeatService(other);
        const coordinator = createDeliveryWorkCoordinator({ owner: other, crossProcessQueues: true, canRun: () => true, onError: error => { throw error; } });
        stops.push(() => other.$client.end({ timeout: 5 }), await joinSplitServers(other, ownAddress(), server, coordinator));
        // The server of the page owns no runs: it only tells the other one.
        const page = createDeliveryWorkCoordinator({ owner: h.db, crossProcessQueues: true, canRun: () => false, onError: error => { throw error; } });
        stops.push(() => page.stop(), await startCrossProcessWork(h.db, ownAddress(), () => false));
        await serverWorks(other, server, coordinator);
      } else await serverWorks(h.db, f.heartbeat);
      const a = await joinStart(f, "a", "Check the figures."), c = three ? await joinStart(f, "c", "Use euros.") : null, b = await joinStart(f, "b", "Only column two.");
      const order = c ? [c, b, a] : [a, b], [turn] = await f.queuedTurns();
      if (c) {
        const path = `/api/issues/${f.issueId}/queued-comments`, queue = (await f.board(f.people.a).get(path).expect(200)).body;
        await f.board(f.people.a).put(`${path}/order`).send({ queueId: queue.queueId, revision: queue.revision, orderedCommentIds: order }).expect(200);
      }
      await f.stopRun(f.people.b, turn!.id);
      const waiting = order.filter(id => id !== b);
      await waitForReal(async () => expect((await f.queuedTurns()).map(run => run.contextSnapshot?.wakeCommentIds)).toEqual([waiting]), SEEN);
      expect((await f.runs()).find(run => run.id === turn!.id)).toMatchObject({ status: "cancelled", resultJson: { personStop: { returned: [b] } } });
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
      const { openings } = await deliverNext(f, waiting);
      expect(openings.some(comment => comment.id === b)).toBe(false);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  it("starts the messages once when two servers look at the same moment", async () => {
    const f = await fixture(), other = createDb(ownAddress(), { maxConnections: 4 });
    stops.push(() => other.$client.end({ timeout: 5 }));
    closeProcessRunAdmission();
    try {
      const a = await joinStart(f, "a", "Check the figures."), c = await joinStart(f, "c", "Use euros."), b = await joinStart(f, "b", "Wait.");
      await f.stopRun(f.people.b, (await f.queuedTurns())[0]!.id);
      await Promise.all([f.look(), f.look(heartbeatService(other)), f.look()]);
      const { openings } = await deliverNext(f, [a, c]);
      expect(openings.some(comment => comment.id === b)).toBe(false);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  // What holds the task, or keeps the agent, holds the message as well. Once that is over, it starts.
  it.each(["a paused agent", "a task a person set to Blocked", "a task in the backlog", "a held task"])("starts nothing after B's Stop for %s", async what => {
    const f = await fixture(), task = (data: object) => f.board(f.people.c).patch(`/api/issues/${f.issueId}`).send(data).expect(200);
    const hold = { companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation",
      fingerprint: randomUUID(), ownerType: "board", status: "active", nextAction: "Look first." };
    closeProcessRunAdmission();
    try {
      const a = await joinStart(f, "a", "Check the figures."), b = await joinStart(f, "b", "Wait.");
      await f.stopRun(f.people.b, (await f.queuedTurns())[0]!.id);
      if (what === "a paused agent") await f.pause();
      if (what === "a task a person set to Blocked") await task({ status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the bank." } });
      if (what === "a task in the backlog") await task({ status: "backlog" });
      if (what === "a held task") await h.db.insert(issueRecoveryActions).values(hold);
      for (let pass = 0; pass < 2; pass++) await f.look();
      expect(await f.queuedTurns()).toEqual([]);
      const queue = (await f.board(f.people.a).get(`/api/issues/${f.issueId}/queued-comments`).expect(200)).body;
      expect(queue.entries.map((entry: { comment: { id: string } }) => entry.comment.id)).toEqual([a]);
      if (what !== "a held task") expect(queue.executionWait?.message, "its page says why it waits").toEqual(expect.any(String));

      if (what === "a paused agent") await f.resume();
      // As the server itself moves a task: no start comes with it.
      if (what.includes("Blocked") || what.includes("backlog")) await h.db.update(issues).set({ status: "todo", blockedTransitionAt: null, unblockDescriptor: null }).where(eq(issues.id, f.issueId));
      if (what === "a held task") await h.db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date() }).where(eq(issueRecoveryActions.fingerprint, hold.fingerprint));
      await f.look();
      const { openings } = await deliverNext(f, [a]);
      expect(openings.some(comment => comment.id === b)).toBe(false);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  // A Pause of the task itself ends every request that waits on it, as it did before.
  it("starts nothing after B's Stop for a paused task", async () => {
    const f = await fixture();
    closeProcessRunAdmission();
    try {
      await joinStart(f, "a", "Check the figures.");
      await joinStart(f, "b", "Wait.");
      await f.stopRun(f.people.b, (await f.queuedTurns())[0]!.id);
      await f.board(f.people.c).post(`/api/issues/${f.issueId}/tree-holds`).send({ mode: "pause", reason: "Not yet" }).expect(201);
      for (let pass = 0; pass < 2; pass++) await f.look();
      expect(await f.queuedTurns()).toEqual([]);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  it("gives A's message back when A stops the same start after B, before the server has started it again", async () => {
    const f = await fixture();
    closeProcessRunAdmission();
    try {
      const a = await joinStart(f, "a", "Check the figures."), c = await joinStart(f, "c", "Use euros."), [turn] = await f.queuedTurns();
      await f.stopRun(f.people.b, turn!.id);
      await f.stopRun(f.people.a, turn!.id);
      expect((await f.runs()).find(run => run.id === turn!.id)?.resultJson?.personStop).toMatchObject({ returned: [a] });
      await f.look();
      const { openings } = await deliverNext(f, [c]);
      expect(openings.some(comment => comment.id === a)).toBe(false);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });
});
