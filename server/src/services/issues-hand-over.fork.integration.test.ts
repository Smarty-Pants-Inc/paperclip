// Fork: people write on a task whose agent is at work or has no place free, so their start waits. Before it begins, the task is handed on.
// The new holder starts at once for whoever answers for the task. Then he hears each person once, on that person's own access.
// Real routes, services, queue, tool and PostgreSQL; only the runs that keep an agent busy are rows without a program.
import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq, sql } from "drizzle-orm";
import request from "supertest";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, heartbeatRunEvents, heartbeatRuns, issueComments, issueQuestionResponseDeliveries, issueRecoveryActions, issues, issueThreadInteractions, runIdentityContexts } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport } from "../__tests__/helpers/embedded-postgres.js";
import { createIssueQueuedCommentsHarness } from "../__tests__/helpers/issue-queued-comments-harness.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import type { HeadlessActorContext } from "./headless-common.js";
import { assignTask, handoffTask } from "./headless-task-workflows.js";
import { createReassignmentStop } from "./heartbeat/runtime-execution.js";
import { heartbeatService } from "./heartbeat.js";
import { issueService } from "./issues.js";
import { PaperclipRunnerToolAuthority } from "./native-runtime/paperclip-runner-tool-authority.js";
import { buildExecutionContinuation } from "./execution-continuation.js";
import { joinsFirstTurn } from "./native-runtime/first-turn-queued-input.js";
import { answerCustody, questionResponseDeliveryService } from "./question-response-delivery.js";
import { createRunStartHandover, registerRunStartHandover } from "./run-start-handover.js";
import { secretService } from "./secrets.js";

const MARA = "mara", BEN = "ben", CLEO = "cleo";
/** Longer than any case needs. It ends by itself, so that a stop which falls between its preparation and its start can't leave it behind. */
const STAYS = "setTimeout(() => {}, 20_000)", WORKS = "setTimeout(() => {}, 1_000)";

describe.skipIf(!(await getEmbeddedPostgresTestSupport()).supported)("a task is handed on before a person's start began", () => {
  const open: Array<() => Promise<void>> = [];
  afterEach(async () => { for (const close of open.splice(0)) await close(); }, 60_000); // Before the harness empties the database.
  const harness = createIssueQueuedCommentsHarness("hand-over-");
  // The programs start in a plain folder of their own: the code's tree may have no git store.
  const folder = mkdtempSync(path.join(tmpdir(), "hand-over-programs-")), masterKey = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
  /** The nth program that starts in a scene with this one falls, the others work. */
  const falls = (nth: number) => { const count = JSON.stringify(path.join(folder, randomUUID())); return `const fs = require("node:fs"); fs.appendFileSync(${count}, "x"); if (fs.readFileSync(${count}, "utf8").length === ${nth}) process.exit(1); ${WORKS}`; };
  beforeAll(() => { process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = path.join(folder, "master.key"); });
  afterAll(() => {
    if (masterKey === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE; else process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = masterKey;
    rmSync(folder, { recursive: true, force: true });
  });
  // Where several servers share the work, one starts turns only once it has said that it is there.
  let leave = async () => {};
  beforeAll(async () => {
    if (!crossProcessWorkEnabled()) return;
    const coordinator = createDeliveryWorkCoordinator({ owner: harness.db, canRun: () => true, onError: error => { throw error; } });
    const starts = createRunStartHandover({ db: harness.db, coordinator, canDispatch: () => true, crossProcessWork: true });
    registerRunStartHandover(starts);
    leave = async () => { await starts.stop(); registerRunStartHandover(null); await coordinator.stop(); };
    await starts.ready;
    await starts.begin();
    expect(starts.isReady()).toBe(true);
  }, 30_000);
  afterAll(() => leave());

  /** The clerk holds the task. He is at work on it, or busy elsewhere, and so is the second colleague. The colleague is free. */
  async function scene(program = WORKS, places = 1, atWork = false) {
    const db = harness.db, company = randomUUID(), task = randomUUID(), now = new Date(), beat = heartbeatService(db);
    const clerk = randomUUID(), colleague = randomUUID(), second = randomUUID(), lead = randomUUID();
    await db.insert(authUsers).values([MARA, BEN, CLEO].map(id => ({ id, name: id, email: `${id}@example.test`, createdAt: now, updatedAt: now }))).onConflictDoNothing();
    await db.insert(companies).values({ id: company, name: "Hand-over", issuePrefix: `H${company.slice(0, 7).toUpperCase()}`, defaultResponsibleUserId: MARA });
    await db.insert(companyMemberships).values([MARA, BEN, CLEO].map(principalId => ({ companyId: company, principalType: "user", principalId, status: "active", membershipRole: "operator" })));
    await db.insert(agents).values(([[clerk, "clerk"], [colleague, "colleague"], [second, "second"], [lead, "lead"]] as const).map(([id, name]) => ({
      id, companyId: company, name, role: name === "lead" ? "ceo" : "engineer", status: "idle", adapterType: name === "lead" ? "paperclip_runner" : "process",
      adapterConfig: { command: process.execPath, args: ["-e", atWork && name === "clerk" ? STAYS : program], cwd: mkdtempSync(path.join(folder, "agent-")) }, runtimeConfig: { heartbeat: { maxConcurrentRuns: name === "colleague" ? places : 1 } } })));
    await db.insert(issues).values({ id: task, companyId: company, title: "April", status: "in_progress", assigneeAgentId: clerk, responsibleUserId: MARA, createdByUserId: MARA });
    const busy: Record<string, { run: string; task: string }> = {};
    const occupy = async (agent: string) => {
      const [elsewhere] = await db.insert(issues).values({ companyId: company, title: "Elsewhere", status: "in_progress", assigneeAgentId: agent, responsibleUserId: MARA }).returning();
      const [run] = await db.insert(heartbeatRuns).values({ companyId: company, agentId: agent, issueId: elsewhere!.id, nativeIssueId: elsewhere!.id, status: "running", runtimeMode: "native",
        invocationSource: "assignment", responsibleUserId: MARA, startedAt: now, contextSnapshot: { issueId: elsewhere!.id } }).returning();
      await db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, elsewhere!.id));
      busy[agent] = { run: run!.id, task: elsewhere!.id };
    };
    for (const agent of atWork ? [second, lead] : [clerk, second, lead]) await occupy(agent);
    const said = new Set<string>(), names = new Map<string, string>([[clerk, "clerk"], [colleague, "colleague"], [second, "second"]]);
    const runs = () => db.select().from(heartbeatRuns).where(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${task}`);
    const wakes = () => db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${task}`);
    /** An answer that the hand-over's own start has in its text. (Every later turn has it there too, as part of the task's story.) */
    const inItsText = (run: typeof heartbeatRuns.$inferSelect) => run.contextSnapshot?.wakeReason !== "issue_assigned" ? []
      : ((run.contextSnapshot.executionContinuation as { humanResponses?: Array<{ id: string }> } | undefined)?.humanResponses ?? []).map(answer => answer.id);
    /** Every turn that has begun on the task: whose it is, and what a person had said that it was given. These programs answer
     * nothing, so the server asks once more after a turn; that isn't a second hearing. */
    const begun = async () => (await runs()).filter(run => run.startedAt && !["missing_issue_comment", "issue_disposition_repair"].includes(String(run.contextSnapshot?.wakeReason))).sort((a, b) => a.startedAt!.getTime() - b.startedAt!.getTime());
    const words = (run: typeof heartbeatRuns.$inferSelect) => [...(run.contextSnapshot?.wakeCommentIds as string[] ?? []).filter(id => said.has(id)), ...inItsText(run), ...(run.contextSnapshot?.interactionId ? [run.contextSnapshot.interactionId] : [])];
    const turns = async () => (await begun()).map(run => [names.get(run.agentId), ...words(run)]);
    /** The same for the new holder alone, with the person on whose access each turn works. */
    const access = async () => (await begun()).filter(run => run.agentId === colleague).map(run => [run.responsibleUserId, ...words(run)]);
    /** What people had said that stands in the history a turn was given. The latest of it counts as the turn's order. */
    const history = (run: typeof heartbeatRuns.$inferSelect) => ((run.contextSnapshot?.executionContinuation as { messages?: Array<{ id: string }> } | undefined)?.messages ?? []).map(message => message.id).filter(id => said.has(id));
    /** The turns of one agent that have begun: on whose access each works, and what people had said in its history. */
    const told = async (agent = colleague) => (await begun()).filter(run => run.agentId === agent).map(run => [run.responsibleUserId, ...history(run)]);
    /** On whose access the hand-over's own start worked, each time it began. */
    const started = async () => (await begun()).filter(run => run.agentId === colleague && ["issue_assigned", "issue_handed_off"].includes(String(run.contextSnapshot?.wakeReason))).map(run => run.responsibleUserId);
    /** What the server's own workers do all the time. */
    const work = async () => { await beat.resumeDeferredExecutionReceipts({ companyId: company }); await beat.resumeQueuedRuns(); };
    const settles = (expected: unknown[]) => expect.poll(async () => { await work(); return turns(); }, { timeout: 60_000, interval: 200 }).toEqual(expected);
    const waiting = async (agent: string) => [(await runs()).filter(run => run.agentId === agent && ["queued", "scheduled_retry"].includes(run.status)).length,
      (await wakes()).filter(wake => wake.agentId === agent && ["queued", "deferred_issue_execution"].includes(wake.status)).length];
    const say = async (body: string, who = MARA) => {
      const answer = await request(harness.app(company, who)).post(`/api/issues/${task}/comments`).send({ body });
      expect(answer.status, JSON.stringify(answer.body)).toBe(201);
      said.add(answer.body.id);
      return answer.body.id as string;
    };
    /** Says it, and waits until it stands in line. */
    const write = async (body: string, who = MARA) => {
      const id = await say(body, who);
      await expect.poll(async () => (await wakes()).some(wake => wake.payload?.commentId === id && wake.runId), { timeout: 15_000 }).toBe(true);
      return id;
    };
    const page = async (change: object) => {
      const answer = await request(harness.app(company, BEN)).patch(`/api/issues/${task}`).send(change);
      expect(answer.status, JSON.stringify(answer.body)).toBe(200);
    };
    const free = async (agent: string) => { await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy[agent]!.run)); };
    open.push(async () => {
      for (const run of await runs()) if (["queued", "running", "scheduled_retry"].includes(run.status)) await beat.cancelRun(run.id);
      await db.update(agents).set({ status: "terminated" }).where(eq(agents.companyId, company));
      await beat.drainActiveRunExecutions();
    });
    return { db, beat, company, task, clerk, colleague, second, lead, busy, runs, wakes, said, begun, turns, access, history, told, started, work, settles, waiting, say, write, page, occupy, free };
  }
  type Scene = Awaited<ReturnType<typeof scene>>;

  const board = (s: Scene): HeadlessActorContext => ({ companyId: s.company, companyName: "Hand-over", companyPrefix: "HOV", agentIdentityPolicy: "open_local_profiles", principalType: "user",
    userId: BEN, agentId: null, agentName: null, agentRole: null, actorProfile: null, scopes: null, isInstanceAdmin: true, responsibleUserId: BEN });
  const ways: Record<string, (s: Scene) => Promise<unknown>> = {
    "the page": s => s.page({ assigneeAgentId: s.colleague }),
    "/assign": s => assignTask(s.db, s.task, board(s), { assigneeAgentId: s.colleague }, { heartbeat: s.beat }),
    "/handoff": s => handoffTask(s.db, s.task, board(s), { assignee: "colleague" }, undefined, { heartbeat: s.beat }),
    "an agent's tool": async s => {
      const [task] = await s.db.select().from(issues).where(eq(issues.id, s.task));
      return new PaperclipRunnerToolAuthority(s.db, { companyId: s.company, agentId: s.lead, issueId: s.busy[s.lead]!.task, runId: s.busy[s.lead]!.run,
        enqueueWakeup: s.beat.wakeup as never, stopTaskForReassignment: createReassignmentStop(s.db, { getRun: s.beat.getRun, cancelRunInternal: s.beat.cancelRun } as never),
      }).execute({ tool: "reassign_task", callId: "hand-over", arguments: { taskId: s.task, assigneeActorId: s.colleague, expectedAssigneeActorId: s.clerk,
        expectedStatusVersion: task!.statusVersion, reason: "The colleague has time.", idempotencyKey: "hand-over" } });
    },
  };

  /** She had written, the clerk's turn read it, asked her by card and ended. Now she answers, and her answer stands in line. */
  const answers = async (s: Scene, kind: "ask_user_questions" | "request_confirmation" = "ask_user_questions", who = MARA) => {
    const [first] = await s.db.insert(issueComments).values({ companyId: s.company, issueId: s.task, authorType: "user", authorUserId: MARA, body: "Please do April." }).returning();
    const [asked] = await s.db.insert(heartbeatRuns).values({ companyId: s.company, agentId: s.clerk, issueId: s.task, status: "succeeded", runtimeMode: "legacy", invocationSource: "automation", responsibleUserId: MARA,
      startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: s.task, taskId: s.task, wakeCommentId: first!.id, wakeCommentIds: [first!.id], source: "issue.comment", wakeReason: "issue_commented" } }).returning();
    const [origin] = await s.db.insert(runIdentityContexts).values({ companyId: s.company, runId: asked!.id, revision: 1, responsibleUserId: MARA, correlationId: "dispatch", cause: "instruction", status: "accepted", acceptedAt: new Date() }).returning();
    const questions = kind === "ask_user_questions";
    const [card] = await s.db.insert(issueThreadInteractions).values({ companyId: s.company, issueId: s.task, kind, createdByAgentId: s.clerk, sourceRunId: asked!.id, sourceIdentityContextId: origin!.id, continuationPolicy: "wake_assignee",
      payload: questions ? { version: 1, questions: [{ id: "month", prompt: "Which month?", selectionMode: "single", options: [{ id: "may", label: "May" }, { id: "june", label: "June" }] }] } : { version: 1, prompt: "Add May?" } }).returning();
    const answer = await request(harness.app(s.company, who)).post(`/api/issues/${s.task}/interactions/${card!.id}/${questions ? "respond" : "accept"}`).send(questions ? { answers: [{ questionId: "month", optionIds: ["may"] }] } : {});
    expect(answer.status, JSON.stringify(answer.body)).toBe(200);
    await expect.poll(async () => (await s.wakes()).some(wake => wake.payload?.interactionId === card!.id && (wake.runId || wake.status === "deferred_issue_execution")), { timeout: 15_000 }).toBe(true);
    return card!.id;
  };
  /** `workers` servers do their work at the same time until nothing of hers waits any more. */
  const settled = async (s: Scene, workers = 1) => {
    const beats = [s.beat, ...Array.from({ length: workers - 1 }, () => heartbeatService(s.db))];
    const work = () => Promise.all(beats.map(async beat => { await beat.resumeDeferredExecutionReceipts({ companyId: s.company }); await beat.resumeQueuedRuns(); }));
    const began = Date.now();
    await expect.poll(async () => {
      await work();
      const waits = (await s.wakes()).some(wake => wake.requestedByActorType === "user" && ["queued", "deferred_issue_execution"].includes(wake.status));
      return Date.now() - began > 3_000 && !waits && !(await s.runs()).some(run => ["queued", "running"].includes(run.status));
    }, { timeout: 75_000, interval: 25 }).toBe(true);
  };

  /** The clerk works on the task. */
  const atWork = async (program = WORKS, first?: string) => {
    const s = await scene(program, 1, true);
    if (first) await s.say("Please do April.", first);
    else await s.beat.wakeup(s.clerk, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId: s.task }, requestedByActorType: "system",
      contextSnapshot: { issueId: s.task, taskId: s.task, wakeReason: "issue_assigned" } });
    await expect.poll(async () => { await s.work(); return (await s.runs()).some(run => run.status === "running" && run.processPid); }, { timeout: 15_000 }).toBe(true);
    const said = s.say;
    /** Says it, and waits until it stands in line behind his turn. */
    const write = async (body: string, who: string = MARA) => {
      const id = await said(body, who);
      await expect.poll(async () => (await s.wakes()).some(wake => wake.status === "deferred_issue_execution" && JSON.stringify(wake.payload).includes(id)), { timeout: 15_000 }).toBe(true);
      return id;
    };
    return { ...s, write };
  };
  const status = async (s: Scene) => (await s.db.select({ status: issues.status }).from(issues).where(eq(issues.id, s.task)))[0]!.status;
  const takeBack = async (s: Scene, id: string, who: string) => {
    const app = harness.app(s.company, who), { body: queue } = await request(app).get(`/api/issues/${s.task}/queued-comments`);
    const back = await request(app).delete(`/api/issues/${s.task}/queued-comments/${id}`).send({ queueId: queue.queueId, revision: queue.revision });
    expect(back.status, JSON.stringify([queue, back.body])).toBe(200);
  };

  describe("the clerk is at work, Mara answers for the task, Cleo writes, Ben hands it on", () => {
    it("the colleague starts for Mara, then hears Cleo once on her own access, through the page", async () => {
      const s = await atWork(), hers = await s.write("Please add May.", CLEO);
      await ways["the page"]!(s);
      await settled(s);
      expect([await s.access(), await s.started()]).toEqual([[[MARA], [CLEO, hers]], [MARA]]);
      expect(await s.turns()).toEqual([["clerk"], ["colleague"], ["colleague", hers]]);
    }, 90_000);

    // While somebody waits, the tool can't hand the task on. When nobody does, it stops the clerk, and the colleague starts.
    it("the colleague starts for Mara through an agent's tool when nobody waits", async () => {
      const s = await atWork(), [outgoing] = await s.runs();
      await ways["an agent's tool"]!(s);
      // Inspect the hand-over before the worker loops: a skipped assignment would never start.
      const holds = await s.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, s.task));
      expect({ holds, assignment: (await s.wakes()).filter(w => w.agentId === s.colleague && w.source === "assignment") })
        .toMatchObject({ holds: [{ cause: "legacy_execution_requires_reconciliation", evidence: { runId: outgoing!.id }, status: "cancelled" }],
          assignment: [{ reason: "issue_assigned", runId: expect.any(String) }] });
      await settled(s);
      expect([await s.access(), await s.started()]).toEqual([[[MARA]], [MARA]]);
      expect(await s.turns()).toEqual([["clerk"], ["colleague"]]);
    }, 90_000);

    it("the colleague starts for Mara although the clerk was at work on earlier words of Cleo's", async () => {
      const s = await atWork(WORKS, CLEO), hers = await s.write("Please add May.", CLEO);
      await s.page({ assigneeAgentId: s.colleague });
      await settled(s);
      expect([await s.access(), await s.started()]).toEqual([[[MARA], [CLEO, hers]], [MARA]]);
    }, 90_000);

    it("Cleo lacks a key of her own that the colleague needs: he works for Mara, the task isn't blocked and her words stay", async () => {
      const s = await atWork(), secrets = secretService(s.db);
      const definition = await secrets.createUserSecretDefinition(s.company, { name: "Mail", key: "mail", provider: "local_encrypted" }, { userId: MARA });
      await secrets.createCurrentUserSecretValue(s.company, MARA, { definitionId: definition.id, value: "maras-own-value" }, { userId: MARA });
      const env = { MAIL: { type: "user_secret_ref" as const, key: "mail", version: "latest" as const, required: true } };
      const [colleague] = await s.db.select().from(agents).where(eq(agents.id, s.colleague));
      await s.db.update(agents).set({ adapterConfig: { ...colleague!.adapterConfig, env } }).where(eq(agents.id, s.colleague));
      await secrets.syncEnvBindingsForTarget(s.company, { targetType: "agent", targetId: s.colleague }, env);
      const hers = await s.write("Please add May.", CLEO);
      await s.page({ assigneeAgentId: s.colleague });
      await settled(s);
      expect([await s.access(), await s.started()]).toEqual([[[MARA]], [MARA]]);
      expect(await status(s)).not.toBe("blocked");
      // Also not in a turn that the server asks for afterwards, which works for Mara too.
      expect((await s.runs()).filter(run => run.agentId === s.colleague).flatMap(s.history)).toEqual([]);
      expect(await s.db.select({ deletedAt: issueComments.deletedAt }).from(issueComments).where(eq(issueComments.id, hers))).toEqual([{ deletedAt: null }]);
    }, 90_000);

    it("Cleo's access has ended: the colleague works for Mara and the task isn't blocked", async () => {
      const s = await atWork();
      await s.write("Please add May.", CLEO);
      await s.db.update(companyMemberships).set({ status: "removed" }).where(eq(companyMemberships.principalId, CLEO));
      await s.page({ assigneeAgentId: s.colleague });
      await settled(s);
      expect([await s.access(), await s.started()]).toEqual([[[MARA]], [MARA]]);
      expect(await status(s)).not.toBe("blocked");
      // Handed on again while she is still away, her words aren't the next one's order either.
      await s.free(s.second);
      await s.page({ assigneeAgentId: s.second, status: "in_progress" });
      await settled(s);
      expect(await s.told(s.second)).toEqual([[MARA]]);
      const [next] = (await s.begun()).filter(run => run.agentId === s.second);
      expect(next!.contextSnapshot?.executionContinuation, "his order").toBeTruthy();
      expect(JSON.stringify(next!.contextSnapshot!.executionContinuation)).not.toContain("Please add May.");
    }, 90_000);

    it("the colleague's first turn falls: it had begun for Mara, and Cleo is heard once, on her own access", async () => {
      const s = await atWork(falls(1)), hers = await s.write("Please add May.", CLEO);
      await s.page({ assigneeAgentId: s.colleague });
      await expect.poll(async () => (await s.runs()).find(run => run.agentId === s.colleague)?.status, { timeout: 30_000 }).toBe("failed");
      await s.db.update(agents).set({ status: "idle" }).where(eq(agents.id, s.colleague));
      await expect.poll(async () => { await s.work(); return (await s.access()).filter(([, ...words]) => words.length); }, { timeout: 60_000, interval: 200 }).toEqual([[CLEO, hers]]);
      expect([...new Set(await s.started())]).toEqual([MARA]);
      expect((await s.access())[0]).toEqual([MARA]);
    }, 90_000);

    it("the turn that hears Cleo falls: the colleague has already begun on the task for Mara", async () => {
      const s = await atWork(falls(2));
      await s.write("Please add May.", CLEO);
      await s.page({ assigneeAgentId: s.colleague });
      await expect.poll(async () => { await s.work(); return (await s.begun()).filter(run => run.agentId === s.colleague && run.responsibleUserId === CLEO && run.status === "failed").length; }, { timeout: 60_000, interval: 200 }).toBeGreaterThan(0);
      expect((await s.begun()).filter(run => run.agentId === s.colleague && run.contextSnapshot?.wakeReason === "issue_assigned").map(run => [run.responsibleUserId, run.status])).toEqual([[MARA, "succeeded"]]);
    }, 90_000);

    it("the colleague is busy and Cleo takes her words back: he starts for Mara once he is free", async () => {
      const s = await atWork(), hers = await s.write("Please add May.", CLEO);
      await s.occupy(s.colleague);
      await s.page({ assigneeAgentId: s.colleague });
      await expect.poll(async () => (await s.waiting(s.colleague))[0], { timeout: 15_000 }).toBe(1);
      await takeBack(s, hers, CLEO);
      await s.free(s.colleague);
      await settled(s);
      expect([await s.access(), await s.started()]).toEqual([[[MARA]], [MARA]]);
    }, 90_000);

    it("Ben stops the colleague's first turn before it begins: nothing starts by itself, and Cleo's words still wait", async () => {
      const s = await atWork();
      await s.write("Please add May.", CLEO);
      await s.occupy(s.colleague);
      await s.page({ assigneeAgentId: s.colleague });
      await expect.poll(async () => (await s.waiting(s.colleague))[0], { timeout: 15_000 }).toBe(1);
      const first = (await s.runs()).find(run => run.agentId === s.colleague && run.status === "queued")!;
      await s.beat.cancelRun(first.id, "Stopped", { resultJson: { cancelledByActorType: "user", cancelledByUserId: BEN } });
      await s.free(s.colleague);
      // Longer than the time after which words are heard whose hand-over never asked for a start.
      for (const until = Date.now() + 40_000; Date.now() < until; await new Promise(done => setTimeout(done, 500))) await s.work();
      expect([await s.access(), await s.waiting(s.colleague)]).toEqual([[], [0, 1]]);
    }, 90_000);
  });

  it("the tool leaves recovery in charge when the clerk's cancellation has no acknowledgement", async () => {
    const s = await scene(), runId = randomUUID();
    await s.db.insert(heartbeatRuns).values({ id: runId, companyId: s.company, issueId: s.task, agentId: s.clerk,
      invocationSource: "assignment", runtimeMode: "legacy", status: "cancelled", startedAt: new Date(), finishedAt: new Date(),
      contextSnapshot: { issueId: s.task }, errorCode: "issue_reassigned", resultJson: { reassignmentStopConfirmed: true,
        executionCancellation: { state: "requested" }, cancellation: { source: "control_plane", expected: true } } });
    await s.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, s.task));
    await s.db.insert(issueRecoveryActions).values({ companyId: s.company, sourceIssueId: s.task, returnOwnerAgentId: s.clerk,
      ownerType: "board", kind: "active_run_watchdog", cause: "legacy_execution_requires_reconciliation", fingerprint: `legacy-execution:${runId}`,
      evidence: { runId, originalFailureCode: "issue_reassigned", adapterRecovery: "unsupported_or_unknown" }, nextAction: "Check what stopped." });
    await ways["an agent's tool"]!(s);
    expect(await s.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, s.task))).toMatchObject([{ status: "active" }]);
    expect(await s.wakes()).toMatchObject([{ agentId: s.colleague, reason: "execution_reconciliation_required", status: "skipped", runId: null }]);
    expect(await s.runs()).toMatchObject([{ id: runId, status: "cancelled" }]);
  }, 30_000);

  // Another agent's run can't take the task from the clerk before he has heard her.
  it.each(["is at work", "has no place"])("the clerk %s: an agent's tool can't hand the task on, and the clerk hears Cleo, once", async where => {
    const s = where === "is at work" ? await atWork() : await scene(), hers = await s.write("Please add May.", CLEO);
    await expect(ways["an agent's tool"]!(s)).rejects.toMatchObject({ status: 409, details: { code: "person_message_waits" } });
    const [task] = await s.db.select().from(issues).where(eq(issues.id, s.task));
    expect(task).toMatchObject({ assigneeAgentId: s.clerk, status: "in_progress" });
    if (where === "is at work") expect((await s.runs()).map(run => run.status), "his turn goes on").toEqual(["running"]);
    else await s.free(s.clerk);
    const heard = async () => { await s.work(); return (await s.turns()).filter(([, ...words]) => words.length); };
    await expect.poll(heard, { timeout: 60_000, interval: 200 }).toEqual([["clerk", hers]]);
    await expect.poll(async () => (await s.runs()).find(run => (run.contextSnapshot?.wakeCommentIds as string[] | undefined)?.includes(hers))?.status, { timeout: 30_000 }).toBe("succeeded");
    expect(await heard()).toEqual([["clerk", hers]]);
    expect(await s.access(), "nothing begins for the colleague").toEqual([]);
  }, 120_000);

  it.each(Object.keys(ways).filter(way => way !== "an agent's tool"))("the clerk has no place: the colleague starts for Mara, then hears Cleo once on her own access, through %s", async way => {
    const s = await scene(WORKS, 2), hers = await s.write("Please add May.", CLEO);
    await Promise.all([ways[way]!(s), settled(s, 2)]);
    await settled(s);
    expect([await s.access(), await s.started()]).toEqual([[[MARA], [CLEO, hers]], [MARA]]);
    expect(await s.waiting(s.clerk)).toEqual([0, 0]);
    await s.free(s.clerk);
    await settled(s);
    expect((await s.turns()).filter(([agent]) => agent === "clerk")).toEqual([]);
  }, 90_000);

  describe("Cleo is no longer a member when the task is handed on, so her words start nothing", () => {
    const member = (s: Scene, status: string) => s.db.update(companyMemberships).set({ status }).where(eq(companyMemberships.principalId, CLEO));
    it("the next holder hears her if she is a member again", async () => {
      const s = await scene(), hers = await s.write("Please add May.", CLEO);
      await member(s, "removed");
      await s.page({ assigneeAgentId: s.colleague });
      await settled(s);
      expect(await s.access()).toEqual([[MARA]]);
      await member(s, "active");
      await s.free(s.second);
      await s.page({ assigneeAgentId: s.second });
      await settled(s);
      expect((await s.begun()).filter(run => run.agentId === s.second).map(run => [run.responsibleUserId, run.contextSnapshot?.wakeCommentIds ?? []])).toEqual([[MARA, []], [CLEO, [hers]]]);
    }, 120_000);

    it("her answer and her message stay out of the turn that hears Mara later", async () => {
      const s = await scene(), card = await answers(s, "ask_user_questions", CLEO), hers = await s.say("And June.", CLEO);
      await expect.poll(async () => JSON.stringify(await s.wakes()).includes(hers), { timeout: 15_000 }).toBe(true);
      await member(s, "removed");
      await s.page({ assigneeAgentId: s.colleague });
      await settled(s);
      const maras = await s.say("Please check the sum.");
      // These programs answer nothing, so the server may have begun or booked a follow-up of its own, and her message goes along with it.
      const hearsMara = async () => (await s.runs()).filter(run => run.status === "succeeded" && ((run.contextSnapshot?.wakeCommentIds ?? []) as string[]).includes(maras)).map(run => [run.agentId, run.responsibleUserId]);
      await expect.poll(async () => { await s.beat.promoteDueScheduledRetries(new Date(Date.now() + 3_600_000)); await s.work(); return hearsMara(); }, { timeout: 30_000, interval: 200 }).toEqual([[s.colleague, MARA]]);
      await settled(s);
      const given = (await s.runs()).filter(run => run.agentId === s.colleague).map(run => JSON.stringify(run.contextSnapshot?.executionContinuation ?? {}));
      expect([given.some(text => text.includes(maras)), given.some(text => text.includes(hers) || text.includes(card))]).toEqual([true, false]);
    }, 90_000);

    it("a turn on her own access is given them, once she is a member again, and a turn for Mara isn't", async () => {
      const s = await scene(), card = await answers(s, "ask_user_questions", CLEO), hers = await s.say("And June.", CLEO);
      await expect.poll(async () => JSON.stringify(await s.wakes()).includes(hers), { timeout: 15_000 }).toBe(true);
      await member(s, "removed");
      await s.page({ assigneeAgentId: s.colleague });
      await settled(s);
      await member(s, "active");
      const given = async (person: string) => {
        const [run] = await s.db.insert(heartbeatRuns).values({ companyId: s.company, agentId: s.colleague, issueId: s.task, status: "succeeded", invocationSource: "on_demand",
          responsibleUserId: person, startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: s.task } }).returning();
        const history = await buildExecutionContinuation({ db: s.db, companyId: s.company, issueId: s.task, agentId: s.colleague, runId: run!.id,
          context: { issueId: s.task }, summary: null, exposeLowTrustRaw: false });
        return [history.messages.some(message => message.id === hers), (history.humanResponses ?? []).some(answer => answer.id === card)];
      };
      expect({ cleo: await given(CLEO), mara: await given(MARA) }).toEqual({ cleo: [true, true], mara: [false, false] });
    }, 90_000);

    it("a turn for Mara about a card that came from those words is given its history, without them", async () => {
      const s = await scene(), hers = await s.write("Please add May.", CLEO), card = randomUUID();
      await member(s, "removed");
      await s.page({ assigneeAgentId: s.colleague });
      await settled(s);
      const [run] = (await s.begun()).filter(({ agentId }) => agentId === s.colleague);
      await s.db.insert(issueThreadInteractions).values({ id: card, companyId: s.company, issueId: s.task, createdByAgentId: s.colleague, kind: "request_confirmation", status: "accepted",
        sourceCommentId: hers, payload: { version: 1, prompt: "Send it?" }, result: { version: 1, outcome: "accepted" }, resolvedAt: new Date(), resolvedByUserId: MARA });
      const history = await buildExecutionContinuation({ db: s.db, companyId: s.company, issueId: s.task, agentId: s.colleague, runId: run!.id,
        context: { issueId: s.task, interactionId: card }, summary: null, exposeLowTrustRaw: false });
      expect([run!.responsibleUserId, history.trigger.interactionId, history.originCommentIds]).toEqual([MARA, card, []]);
      expect(JSON.stringify(history)).not.toContain("Please add May.");
    }, 90_000);
  });

  it("Ben's word with the hand-over goes with its start, on his access. Cleo's stay on hers", async () => {
    const s = await scene(), hers = await s.write("Please add May.", CLEO);
    await s.page({ assigneeAgentId: s.colleague, comment: "Please take over." });
    await settled(s);
    expect(await s.access()).toEqual([[BEN], [CLEO, hers]]);
  }, 90_000);

  it("the colleague hears Cleo if the server hands the task on and nobody asks for a start", async () => {
    const s = await scene(WORKS, 2), hers = await s.write("Please add May.", CLEO);
    await issueService(s.db).update(s.task, { assigneeAgentId: s.colleague, actorUserId: BEN });
    await settled(s, 2);
    expect((await s.access()).filter(([, ...words]) => words.length)).toEqual([[CLEO, hers]]);
  }, 90_000);

  /** Her start is asked for only now, for the agent who held the task when she wrote. */
  const late = async (s: Scene, change: object, who = MARA) => {
    const [comment] = await s.db.insert(issueComments).values({ companyId: s.company, issueId: s.task, authorType: "user", authorUserId: who, body: "Please add May." }).returning();
    s.said.add(comment!.id);
    await s.page(change);
    await s.beat.wakeup(s.clerk, { source: "automation", triggerDetail: "system", reason: "issue_commented", payload: { issueId: s.task, commentId: comment!.id, mutation: "comment" },
      requestedByActorType: "user", requestedByActorId: who, contextSnapshot: { issueId: s.task, taskId: s.task, commentId: comment!.id, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    return comment!.id;
  };
  it.each<[string, object | null]>([["has the task now", null], ["gets the task later", { assigneeAgentId: null, status: "todo" }]])(
    "a start that is asked for after the hand-over goes to the agent that %s, on Cleo's access", async (_when, first) => {
      const s = await scene(), hers = await late(s, first ?? { assigneeAgentId: s.colleague }, CLEO);
      if (first) {
        expect([await s.turns(), await s.waiting(s.clerk)]).toEqual([[], [0, 0]]);
        await s.page({ assigneeAgentId: s.colleague });
      }
      // issue-responsible-user.test.ts: assigning an unassigned task claims responsibility; a direct reassignment preserves it.
      const responsible = first ? BEN : MARA;
      const [task] = await s.db.select({ responsible: issues.responsibleUserId }).from(issues).where(eq(issues.id, s.task));
      expect(task?.responsible).toBe(responsible);
      await settled(s);
      expect(await s.started()).toEqual([responsible]);
      expect(await s.access()).toEqual([[responsible], [CLEO, hers]]);
      expect((await s.runs()).filter(run => run.agentId === s.clerk)).toEqual([]);
    }, 90_000);

  it("the colleague hears Cleo if her words had joined the clerk's own waiting start", async () => {
    const s = await scene();
    await s.beat.wakeup(s.clerk, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId: s.task }, requestedByActorType: "system",
      contextSnapshot: { issueId: s.task, taskId: s.task, wakeReason: "issue_assigned" } });
    const hers = await s.write("Please add May.", CLEO);
    await s.page({ assigneeAgentId: s.colleague });
    await settled(s);
    expect(await s.access()).toEqual([[MARA], [CLEO, hers]]);
  }, 90_000);

  it("each of three people is heard once and on their own access, an answer together with the message of the one who gave it", async () => {
    const s = await scene(WORKS, 2), card = await answers(s, "ask_user_questions", CLEO), hers = await s.say("And June.", CLEO), maras = await s.say("Please add May."), bens = await s.say("Hurry, please.", BEN);
    await expect.poll(async () => { const all = JSON.stringify(await s.wakes()); return [hers, maras, bens].every(id => all.includes(id)); }, { timeout: 15_000 }).toBe(true);
    await Promise.all([s.page({ assigneeAgentId: s.colleague }), settled(s, 2)]);
    await settled(s, 2);
    expect(await s.access()).toEqual([[MARA], [CLEO, hers, card], [MARA, maras], [BEN, bens]]);
  }, 120_000);

  it.each([["an answer", 1], ["an answer", 2], ["a yes", 1], ["a yes", 2]] as const)("the colleague hears %s of Cleo's to a card once and on her access, not in the text of his own start, with %i workers", async (what, workers) => {
    const s = await scene(WORKS, 2), card = await answers(s, what === "a yes" ? "request_confirmation" : undefined, CLEO);
    await Promise.all([s.page({ assigneeAgentId: s.colleague }), settled(s, workers)]);
    await settled(s, workers);
    expect([await s.access(), await s.started()]).toEqual([[[MARA], [CLEO, card]], [MARA]]);
  }, 90_000);

  it("the clerk hears Cleo once if the task comes back to him before anything began", async () => {
    const s = await scene(), card = await answers(s, "ask_user_questions", CLEO), hers = await s.say("And June.", CLEO);
    await expect.poll(async () => JSON.stringify(await s.wakes()).includes(hers), { timeout: 15_000 }).toBe(true);
    await s.occupy(s.colleague);
    await s.page({ assigneeAgentId: s.colleague });
    await s.page({ assigneeAgentId: s.clerk });
    await s.free(s.clerk);
    await settled(s);
    expect((await s.turns()).slice(1)).toEqual([["clerk"], ["clerk", hers, card]]);
    expect((await s.begun()).slice(1).map(run => run.responsibleUserId)).toEqual([MARA, CLEO]);
    expect(await s.waiting(s.colleague)).toEqual([0, 0]);
  }, 90_000);

  it.each(["message", "answer"])("the last one hears Cleo's %s once, on her access, if it already stood in line with somebody in between", async what => {
    const s = await scene(), hers = what === "answer" ? await answers(s, "ask_user_questions", CLEO) : await s.write("Please add May.", CLEO);
    await s.page({ assigneeAgentId: s.second });
    await expect.poll(async () => (await s.waiting(s.second))[0], { timeout: 15_000 }).toBe(1);
    await s.page({ assigneeAgentId: s.colleague });
    await settled(s);
    expect([await s.access(), await s.started()]).toEqual([[[MARA], [CLEO, hers]], [MARA]]);
    expect([await s.waiting(s.clerk), await s.waiting(s.second)]).toEqual([[0, 0], [0, 0]]);
  }, 90_000);

  it("what Cleo adds while the new holder works on her first words is heard too", async () => {
    const s = await scene(), hers = await s.write("Please add May.", CLEO);
    await s.page({ assigneeAgentId: s.colleague });
    await expect.poll(async () => { await s.work(); return (await s.access()).length; }, { timeout: 30_000, interval: 50 }).toBe(2);
    const more = await s.say("And June.", CLEO);
    await settled(s);
    expect(await s.access()).toEqual([[MARA], [CLEO, hers], [CLEO, more]]);
  }, 90_000);

  it("what Ben writes after the hand-over doesn't join Cleo's words, nor they his", async () => {
    const s = await scene(), hers = await s.write("Please add May.", CLEO);
    await s.occupy(s.colleague);
    await s.page({ assigneeAgentId: s.colleague });
    await expect.poll(async () => (await s.waiting(s.colleague))[0], { timeout: 15_000 }).toBe(1);
    const bens = await s.say("Hurry, please.", BEN);
    await expect.poll(async () => (await s.wakes()).some(wake => JSON.stringify(wake.payload).includes(bens)), { timeout: 15_000 }).toBe(true);
    await s.free(s.colleague);
    await settled(s);
    expect((await s.access()).filter(([, ...words]) => words.length)).toEqual([[BEN, bens], [CLEO, hers]]);
  }, 90_000);

  it.each<[string, object]>([["a person", { assigneeAgentId: null, assigneeUserId: BEN }], ["nobody", { assigneeAgentId: null, status: "todo" }]])(
    "nothing holds the task that goes to %s, and the agent that gets it later hears Cleo", async (_whom, change) => {
      const s = await scene(), hers = await s.write("Please add May.", CLEO);
      await s.page(change);
      await s.free(s.clerk);
      await s.work();
      expect([await s.turns(), await s.waiting(s.clerk)]).toEqual([[], [0, 0]]);
      await s.page({ assigneeAgentId: s.colleague, assigneeUserId: null });
      await settled(s);
      expect((await s.access()).map(([person, ...words]) => words.length ? [person, ...words] : [])).toEqual([[], [CLEO, hers]]);
    }, 90_000);

  it("a review's decision that comes with the hand-over reaches the colleague, and he hears Cleo once", async () => {
    const s = await scene(), hers = await s.write("Please add May.", CLEO), executionStage = { wakeRole: "executor", stageId: randomUUID(), stageType: "review", lastDecisionOutcome: "changes_requested", allowedActions: ["address_changes", "resubmit"] };
    const change = { issueId: s.task, executionStage };
    await issueService(s.db).update(s.task, { assigneeAgentId: s.colleague, actorUserId: BEN });
    await s.beat.wakeup(s.colleague, { source: "assignment", triggerDetail: "system", reason: "execution_changes_requested", payload: { ...change, mutation: "update" },
      requestedByActorType: "user", requestedByActorId: BEN, contextSnapshot: { ...change, taskId: s.task, wakeReason: "execution_changes_requested", source: "issue.execution_stage" } });
    await settled(s);
    expect(await s.access()).toEqual([[MARA], [CLEO, hers]]);
    expect((await s.begun()).filter(run => run.agentId === s.colleague && run.contextSnapshot?.executionStage)).toHaveLength(1);
  }, 90_000);

  it("a card that still waits for an answer isn't handed on", async () => {
    const s = await scene(), hers = await s.write("Please add May.");
    const card = await request(harness.app(s.company, BEN)).post(`/api/issues/${s.task}/interactions`).send({ kind: "ask_user_questions", addresseeAgentId: s.clerk, continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "month", prompt: "Which month?", selectionMode: "single", options: [{ id: "may", label: "May" }, { id: "june", label: "June" }] }] } });
    expect(card.status, JSON.stringify(card.body)).toBe(201);
    await expect.poll(async () => (await s.wakes()).some(wake => wake.payload?.interactionId === card.body.id), { timeout: 15_000 }).toBe(true);
    await s.page({ assigneeAgentId: s.colleague });
    await s.settles([["colleague"], ["colleague", hers]]);
    expect((await s.wakes()).filter(wake => wake.agentId === s.colleague && wake.payload?.interactionId)).toEqual([]);
  }, 90_000);

  it("Cleo's answer is worked once and on her access although Ben had pressed 'send now' on it", async () => {
    const s = await scene(WORKS, 2), ben = harness.app(s.company, BEN);
    await s.db.update(agents).set({ status: "paused" }).where(eq(agents.id, s.clerk));
    const card = await answers(s, "ask_user_questions", CLEO);
    await s.db.update(agents).set({ status: "idle" }).where(eq(agents.id, s.clerk));
    const { body: queue } = await request(ben).get(`/api/issues/${s.task}/queued-comments`);
    const sent = await request(ben).post(`/api/issues/${s.task}/queued-comments/interrupt`).send({ queueId: queue.queueId, revision: queue.revision });
    expect(sent.status, JSON.stringify([queue, sent.body])).toBe(200);
    await Promise.all([s.page({ assigneeAgentId: s.colleague }), settled(s, 2)]);
    await settled(s, 2);
    expect(await s.access()).toEqual([[MARA], [CLEO, card]]);
  }, 90_000);

  it("an answer of Cleo's whose turn fell and whose next try still waits goes along with the task, once and on her access", async () => {
    const s = await scene(WORKS, 2), card = await answers(s, "ask_user_questions", CLEO), at = new Date(), scope = { companyId: s.company, agentId: s.clerk };
    const [fell] = (await s.runs()).filter(run => run.contextSnapshot?.interactionId === card);
    await s.db.update(heartbeatRuns).set({ status: "failed", startedAt: at, finishedAt: at, errorCode: "adapter_failed" }).where(eq(heartbeatRuns.id, fell!.id));
    await s.db.update(agentWakeupRequests).set({ status: "failed", finishedAt: at }).where(eq(agentWakeupRequests.runId, fell!.id));
    const [wake] = await s.db.insert(agentWakeupRequests).values({ ...scope, source: "automation", triggerDetail: "system", reason: "transient_failure_retry", status: "queued", requestedByActorType: "system", payload: { issueId: s.task, retryOfRunId: fell!.id } }).returning();
    const [again] = await s.db.insert(heartbeatRuns).values({ ...scope, issueId: s.task, status: "scheduled_retry", scheduledRetryAt: new Date(at.getTime() + 3_600_000), invocationSource: "automation", responsibleUserId: MARA, retryOfRunId: fell!.id, wakeupRequestId: wake!.id,
      contextSnapshot: { ...fell!.contextSnapshot, retryOfRunId: fell!.id } }).returning();
    await s.db.update(agentWakeupRequests).set({ runId: again!.id }).where(eq(agentWakeupRequests.id, wake!.id));
    await Promise.all([s.page({ assigneeAgentId: s.colleague }), settled(s, 2)]);
    await settled(s, 2);
    expect(await s.access()).toEqual([[MARA], [CLEO, card]]);
  }, 90_000);

  it.each(["waits", "is asked for only after the hand-over"])("Cleo's question on a document is worked once and on her access if its start %s", async when => {
    const s = await scene(WORKS), question = { issueId: s.task, annotationCommentId: randomUUID(), annotationThreadId: randomUUID(), annotationReaction: "question" };
    const ask = () => s.beat.wakeup(s.clerk, { source: "automation", triggerDetail: "system", reason: "issue_commented", payload: { ...question, mutation: "annotation_reaction" }, allowRunCoalescing: false, requestedByActorType: "user", requestedByActorId: CLEO,
      contextSnapshot: { ...question, taskId: s.task, annotationReactionUserId: CLEO, source: "issue.document_annotation_reaction", wakeReason: "issue_commented" } });
    if (when === "waits") await ask();
    await s.page({ assigneeAgentId: s.colleague });
    if (when !== "waits") await ask();
    await settled(s);
    expect((await s.runs()).filter(run => run.startedAt && run.contextSnapshot?.annotationCommentId === question.annotationCommentId).map(run => [run.agentId, run.responsibleUserId])).toEqual([[s.colleague, CLEO]]);
  }, 90_000);

  it("the start that the hand-over asks for takes in what waits for the new holder anyway, but neither words that came along nor input that only goes with another turn", async () => {
    const s = await scene(), hers = await s.write("Please add May.", CLEO);
    await issueService(s.db).update(s.task, { assigneeAgentId: s.second, actorUserId: BEN });
    const [bens, passive] = await s.db.insert(issueComments).values(["Hurry, please.", "For later."].map(body => ({ companyId: s.company, issueId: s.task, authorType: "user" as const, authorUserId: BEN, body }))).returning();
    await s.db.insert(agentWakeupRequests).values([[bens!.id, {}], [passive!.id, { preDispatchInputOnly: true }]].map(([id, more]) => ({ companyId: s.company, agentId: s.second,
      source: "automation", triggerDetail: "system", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: BEN,
      payload: { issueId: s.task, mutation: "comment", commentId: id, ...(more as object), _paperclipWakeContext: { issueId: s.task, wakeReason: "issue_commented", wakeCommentIds: [id] } } })));
    await s.beat.wakeup(s.second, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId: s.task, mutation: "update" },
      requestedByActorType: "user", requestedByActorId: BEN, contextSnapshot: { issueId: s.task, source: "issue.update" } });
    expect((await s.runs()).filter(run => run.agentId === s.second).map(run => run.contextSnapshot?.wakeCommentIds)).toEqual([[bens!.id]]);
    expect((await s.wakes()).filter(wake => wake.agentId === s.second && wake.status === "deferred_issue_execution").map(wake => wake.payload?.commentId).sort()).toEqual([hers, passive!.id].sort());
  }, 60_000);

  it("a start that ends because the task is handed on says so in its run's own record, once", async () => {
    const s = await scene();
    await s.write("Please add May.", CLEO);
    const [start] = await s.runs();
    await issueService(s.db).update(s.task, { assigneeAgentId: s.colleague, actorUserId: BEN });
    expect((await s.runs()).find(run => run.id === start!.id)).toMatchObject({ status: "cancelled", startedAt: null });
    const events = await s.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, start!.id));
    expect(events.filter(event => event.eventType === "lifecycle" && event.message?.includes("handed on")))
      .toMatchObject([{ agentId: s.clerk, payload: { issueId: s.task, previousAssigneeAgentId: s.clerk, currentAssigneeAgentId: s.colleague } }]);
  }, 60_000);

  it("a message that Mara took back isn't handed on", async () => {
    const s = await scene(), hers = await s.write("Please add May.");
    await s.db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, hers));
    await s.page({ assigneeAgentId: s.colleague });
    await settled(s);
    expect(await s.access()).toEqual([[MARA]]);
  }, 60_000);

  it("what an approved tool gave back to the clerk isn't handed on", async () => {
    const s = await scene(), result = { issueId: s.task, interactionId: randomUUID(), interactionKind: "request_confirmation", interactionStatus: "accepted", toolAction: { resultSummary: "For the clerk." } };
    await s.beat.wakeup(s.clerk, { source: "automation", triggerDetail: "system", reason: "issue_commented", payload: { ...result, mutation: "interaction" }, allowRunCoalescing: false,
      requestedByActorType: "user", requestedByActorId: MARA, contextSnapshot: { ...result, taskId: s.task, wakeReason: "issue_commented", source: "tool_action_review" } });
    expect((await s.waiting(s.clerk))[0]).toBe(1);
    await s.page({ assigneeAgentId: s.colleague });
    await s.settles([["colleague"]]);
    expect((await s.wakes()).filter(wake => wake.agentId === s.colleague && wake.payload?.toolAction)).toEqual([]);
    expect(await s.waiting(s.clerk)).toEqual([0, 0]);
  }, 60_000);

  it.each([1, 2, 3])("one agent hears Mara if her start begins in the moment of the hand-over (%i)", async () => {
    const s = await scene(), hers = await s.write("Please add May.");
    await s.free(s.clerk);
    await Promise.all([s.beat.resumeQueuedRuns(), s.page({ assigneeAgentId: s.colleague })]);
    const heard = async () => (await s.turns()).filter(turn => turn.includes(hers)).length;
    await expect.poll(async () => { await s.work(); return heard(); }, { timeout: 60_000, interval: 200 }).toBe(1);
    for (let round = 0; round < 3; round++) await s.work();
    expect([await heard(), await s.waiting(s.clerk)], JSON.stringify(await s.turns())).toEqual([1, [0, 0]]);
  }, 90_000);

  const changeHolder = (s: Scene, agent: string | null) => issueService(s.db).update(s.task, {
    assigneeAgentId: agent, status: agent ? "in_progress" : "todo", actorUserId: BEN,
  });
  const transferred = async (s: Scene) => (await s.wakes()).filter(w => w.status === "deferred_issue_execution" && w.payload?.handedOnFor);

  it("the release drain passes over an overruled agent direction and hears only the transferred person", async () => {
    const s = await scene(), message = await s.write("Please add May.", CLEO);
    await s.occupy(s.colleague);
    await s.page({ assigneeAgentId: s.colleague });
    await expect.poll(async () => (await s.waiting(s.colleague))[0], { timeout: 15_000 }).toBe(1);
    const earlier = new Date(Date.now() - 60_000);
    const [direction] = await s.db.insert(issueComments).values({ companyId: s.company, issueId: s.task, authorType: "agent",
      authorAgentId: s.lead, body: "Do this instead.", createdAt: earlier, updatedAt: earlier }).returning();
    const [stopped] = await s.db.insert(heartbeatRuns).values({ companyId: s.company, agentId: s.colleague, issueId: s.task,
      status: "cancelled", invocationSource: "assignment", runtimeMode: "legacy", createdAt: earlier, finishedAt: earlier,
      contextSnapshot: { issueId: s.task }, resultJson: { personStop: { requestedAt: new Date(earlier.getTime() + 1000).toISOString() } } }).returning();
    const [saved] = await s.db.insert(agentWakeupRequests).values({ companyId: s.company, agentId: s.colleague, source: "automation",
      requestedByActorType: "agent", requestedByActorId: s.lead, reason: "issue_commented", status: "deferred_issue_execution", requestedAt: earlier,
      payload: { issueId: s.task, mutation: "comment", commentId: direction!.id, interruptedRunId: stopped!.id,
        _paperclipWakeContext: { issueId: s.task, wakeReason: "issue_commented", wakeCommentIds: [direction!.id] } } }).returning();
    await s.free(s.colleague);
    await settled(s);
    expect(await s.access()).toEqual([[MARA], [CLEO, message]]);
    expect((await s.wakes()).find(w => w.id === saved!.id)).toMatchObject({ status: "deferred_issue_execution", runId: null });
  }, 90_000);

  it("a Stop keeps custody through nobody; a separate paused message follows the next holder", async () => {
    const s = await scene();
    await s.db.update(agents).set({ status: "paused" }).where(eq(agents.id, s.clerk));
    const card = await answers(s, "ask_user_questions", CLEO);
    const key = `question-response:${card}`;
    const original = (await s.wakes()).find(w => w.idempotencyKey === key)!;
    await s.db.transaction(async tx => {
      await answerCustody.hold(tx, { companyId: s.company, issueId: s.task, agentId: s.clerk, runId: randomUUID() },
        new Date(Date.now() + 1000).toISOString(), [card]);
    });
    const [obsolete] = await s.db.insert(agentWakeupRequests).values({ companyId: s.company, agentId: s.clerk, source: "assignment",
      reason: "issue_assigned", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: BEN,
      payload: { issueId: s.task, mutation: "update" } }).returning();
    const message = await s.say("A separate request.", BEN);
    await expect.poll(async () => JSON.stringify(await s.wakes()), { timeout: 15_000 }).toContain(message);
    await changeHolder(s, null);
    expect((await s.wakes()).find(w => w.id === obsolete!.id)?.status).toBe("cancelled");
    expect((await s.wakes()).find(w => w.id === original.id)).toMatchObject({ status: "deferred_issue_execution", runId: null,
      payload: { executionWait: { reason: "person_stop_answer" } } });
    await changeHolder(s, s.colleague);
    expect((await s.wakes()).filter(w => w.idempotencyKey === key)).toMatchObject([{ id: original.id, agentId: s.colleague,
      status: "deferred_issue_execution", runId: null, payload: { executionWait: { reason: "person_stop_answer" } } }]);
    expect(await transferred(s)).toMatchObject([{ agentId: s.colleague, requestedByActorId: BEN, payload: { commentId: message } }]);
    expect(await s.db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, card)))
      .toMatchObject([{ status: "held", answeringUserId: CLEO, targetRunId: null }]);
    const history = await buildExecutionContinuation({ db: s.db, companyId: s.company, issueId: s.task, agentId: s.colleague,
      context: { issueId: s.task, interactionId: card }, summary: null, exposeLowTrustRaw: false });
    expect(history.trigger.interactionId).toBeNull();
    expect(history.humanResponses).toEqual([]);
    expect(history.interactionOutcomes.find(row => row.id === card)?.result).toEqual({ summaryMarkdown: "Answered; arrives with the person’s next message." });
  }, 45_000);

  it("hides transferred answers in both histories, alongside recovery's own waiting cards, without hiding the trigger", async () => {
    const s = await scene();
    const moved = await answers(s, "ask_user_questions", CLEO);
    await changeHolder(s, s.colleague);
    const [example] = await s.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, moved));
    const waiting = randomUUID(), trigger = randomUUID();
    for (const id of [waiting, trigger]) {
      await s.db.insert(issueThreadInteractions).values({ id, companyId: s.company, issueId: s.task, createdByAgentId: s.colleague,
        kind: example!.kind, status: "answered", payload: example!.payload, result: example!.result, resolvedAt: new Date(), resolvedByUserId: BEN });
      await s.db.insert(agentWakeupRequests).values({ companyId: s.company, agentId: s.colleague, source: "automation", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: BEN,
        payload: { issueId: s.task, mutation: "interaction", interactionId: id, interactionStatus: "answered" } });
    }
    for (const leavesWaitingMessages of [true, false]) {
      const continuation = await buildExecutionContinuation({ db: s.db, companyId: s.company, issueId: s.task, agentId: s.colleague,
        context: { issueId: s.task, interactionId: trigger, leavesWaitingMessages }, summary: null, exposeLowTrustRaw: false });
      expect(continuation.trigger.interactionId).toBe(trigger);
      for (const list of [continuation.humanResponses, continuation.interactionOutcomes]) {
        expect(list?.map(row => row.id).sort()).toEqual((leavesWaitingMessages ? [trigger] : [trigger, waiting]).sort());
      }
    }
  }, 30_000);

  it.each([true, false])("Resume checks the transferred answer's access and keeps the paused receipt key (member: %s)", async member => {
    const s = await scene();
    await s.db.update(agents).set({ status: "paused" }).where(eq(agents.id, s.clerk));
    const card = await answers(s, "ask_user_questions", CLEO);
    await changeHolder(s, s.second); // no free place: inspect the exact promoted receipt before dispatch
    const [saved] = await transferred(s);
    expect(saved).toMatchObject({ agentId: s.second, idempotencyKey: `question-response:${card}` });
    await s.db.update(agentWakeupRequests).set({ payload: { ...saved!.payload,
      executionWait: { reason: "agent.not_invokable", trigger: "pause_lifted" } } }).where(eq(agentWakeupRequests.id, saved!.id));
    if (!member) await s.db.update(companyMemberships).set({ status: "removed" }).where(eq(companyMemberships.principalId, CLEO));
    await s.beat.resumeDeferredExecutionReceipts({ companyId: s.company, requestId: saved!.id });
    const receipt = (await s.wakes()).find(w => w.id === saved!.id)!;
    expect(receipt.idempotencyKey).toBe(`question-response:${card}`);
    if (member) {
      expect(receipt.runId).not.toBeNull();
      expect((await s.runs()).find(r => r.id === receipt.runId)).toMatchObject({ wakeupRequestId: receipt.id, responsibleUserId: CLEO });
    } else {
      expect(receipt).toMatchObject({ status: "cancelled", runId: null, error: expect.stringContaining("access") });
      expect((await s.runs()).filter(r => r.agentId === s.second)).toEqual([]);
    }
  }, 45_000);

  it("a late person follows the holder while a refused agent comment and a blocker release stay refused", async () => {
    const s = await scene();
    await s.db.update(issues).set({ status: "blocked", lastStatusDecisionId: randomUUID(), assigneeAgentId: s.colleague }).where(eq(issues.id, s.task));
    await s.db.insert(heartbeatRuns).values({ companyId: s.company, issueId: s.task, nativeIssueId: s.task, agentId: s.colleague,
      runtimeMode: "native", invocationSource: "assignment", status: "failed", startedAt: new Date(), finishedAt: new Date(),
      contextSnapshot: { issueId: s.task }, resultJson: { providerFailure: { schema: "paperclip.provider-failure.v1", provider: "pi_rpc",
        phase: "turn", category: "invalid_request", message: "Declined", providerCode: "provider_policy_refusal", retryability: "requires_action" } } });
    const [agentNote] = await s.db.insert(issueComments).values({ companyId: s.company, issueId: s.task, authorType: "agent", authorAgentId: s.clerk, body: "Please resume." }).returning();
    await s.beat.wakeup(s.colleague, { source: "automation", reason: "issue_commented", requestedByActorType: "agent", requestedByActorId: s.clerk,
      payload: { mutation: "comment", issueId: s.task, commentId: agentNote!.id }, contextSnapshot: { issueId: s.task, wakeReason: "issue_commented", wakeCommentId: agentNote!.id } });
    expect(await s.wakes()).toEqual([]);
    await s.beat.wakeup(s.colleague, { source: "automation", reason: "issue_blockers_resolved", requestedByActorType: "system",
      payload: { mutation: "blocker_removed", issueId: s.task }, contextSnapshot: { issueId: s.task, wakeReason: "issue_blockers_resolved" } });
    expect(await s.wakes()).toMatchObject([{ status: "skipped", reason: "issue_refused_text_stands" }]);
    const [note] = await s.db.insert(issueComments).values({ companyId: s.company, issueId: s.task, authorType: "user", authorUserId: CLEO, body: "My request." }).returning();
    await s.beat.wakeup(s.clerk, { source: "automation", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: CLEO,
      payload: { mutation: "comment", issueId: s.task, commentId: note!.id }, contextSnapshot: { issueId: s.task, wakeCommentId: note!.id, wakeReason: "issue_commented" } });
    expect(await transferred(s)).toMatchObject([{ agentId: s.colleague, requestedByActorId: CLEO, payload: { commentId: note!.id } }]);
    expect(await status(s)).toBe("blocked");
    expect(await s.runs()).toHaveLength(1);
  }, 30_000);

  it("rescues a queued assignment's human input when dispatch is first to see the new owner", async () => {
    const s = await scene();
    const [comment] = await s.db.insert(issueComments).values({ companyId: s.company, issueId: s.task,
      authorType: "user", authorUserId: CLEO, body: "Before dispatch." }).returning();
    await s.beat.wakeup(s.clerk, { source: "assignment", reason: "issue_assigned", requestedByActorType: "system",
      payload: { issueId: s.task }, contextSnapshot: { issueId: s.task, taskId: s.task, wakeReason: "issue_assigned" } });
    const [queued] = await s.runs();
    expect(queued?.status).toBe("queued");
    await s.db.update(heartbeatRuns).set({ contextSnapshot: { ...queued!.contextSnapshot, wakeCommentIds: [comment!.id] } })
      .where(eq(heartbeatRuns.id, queued!.id));
    // A writer on the old line committed the assignment without moving the request.
    await s.db.update(issues).set({ assigneeAgentId: s.second }).where(eq(issues.id, s.task));
    await s.free(s.clerk);
    await expect.poll(async () => { await s.beat.resumeQueuedRuns(); return (await s.runs()).find(r => r.id === queued!.id)?.status; },
      { timeout: 15_000 }).toBe("cancelled");
    expect(await transferred(s)).toMatchObject([{ agentId: s.second, requestedByActorId: CLEO, payload: { commentId: comment!.id } }]);
  }, 30_000);

  it.each(["release", "force"])("%s and checkout pass a waiting message without letting a native first turn take it", async method => {
    const s = await scene(), service = issueService(s.db), message = await s.write("Wait for me.");
    if (method === "release") await service.release(s.task);
    else await service.adminForceRelease(s.task, { clearAssignee: true });
    expect(await s.waiting(s.clerk)).toEqual([0, 0]);
    await service.checkout(s.task, s.colleague, ["todo", "in_progress"], null);
    const [saved] = await transferred(s);
    expect(saved).toMatchObject({ agentId: s.colleague, payload: { commentId: message } });
    const run = { agentId: s.colleague, responsibleUserId: MARA };
    const ordinary = { ...saved!, payload: { ...saved!.payload, handedOnFor: undefined } };
    expect(joinsFirstTurn(ordinary, run, undefined, new Set())).toBe(true);
    expect(joinsFirstTurn(ordinary, run, undefined, new Set([MARA]))).toBe(false);
    expect(joinsFirstTurn(saved!, run, undefined, new Set())).toBe(false);
    expect(joinsFirstTurn(ordinary, { ...run, contextSnapshot: { handedOnFor: MARA } }, undefined, new Set())).toBe(false);
  }, 30_000);

  it("control: a start that has begun is stopped as before, and its words aren't said again", async () => {
    const s = await scene(STAYS), hers = await s.write("Please add May.");
    await s.free(s.clerk);
    await s.settles([["clerk", hers]]);
    await s.page({ assigneeAgentId: s.colleague });
    await s.settles([["clerk", hers], ["colleague"]]);
  }, 60_000);

  it("control: without a hand-over an answer that is given while the clerk is paused is heard once after the pause", async () => {
    const s = await scene(WORKS), outbox = questionResponseDeliveryService(s.db, { heartbeat: s.beat }); // The server's own worker for answers.
    await s.db.update(agents).set({ status: "paused" }).where(eq(agents.id, s.clerk));
    const card = await answers(s);
    const key = `question-response:${card}`;
    const saved = (await s.wakes()).find(w => w.idempotencyKey === key)!;
    expect(saved).toMatchObject({ status: "deferred_issue_execution", runId: null,
      payload: { interactionId: card, sourceCommentId: expect.any(String), executionWait: { trigger: "pause_lifted" } } });
    expect(saved.payload?.commentId).toBe(saved.payload?.sourceCommentId);
    await s.free(s.clerk);
    await s.db.update(agents).set({ status: "idle" }).where(eq(agents.id, s.clerk));
    await expect.poll(async () => { await s.work(); await outbox.sweepPending(); return s.turns(); }, { timeout: 45_000, interval: 200 }).toEqual([["clerk"], ["clerk", card]]);
    await settled(s, 2);
    await outbox.sweepPending();
    await settled(s, 2);
    expect(await s.turns()).toEqual([["clerk"], ["clerk", card]]);
    const answer = (await s.begun()).find(r => r.contextSnapshot?.interactionId === card)!;
    // Count unkeyed copies too: one hearing can hide a new primary wake beside a coalesced saved one.
    expect((await s.wakes()).filter(w => w.payload?.interactionId === card || w.idempotencyKey === key))
      .toMatchObject([{ id: saved.id, idempotencyKey: key, runId: answer.id, payload: { interactionId: card } }]);
    expect(answer.wakeupRequestId).toBe(saved.id);
  }, 90_000);

  it.each(["nothing", "only the server's own start"])("control: one start for the colleague if %s waited", async what => {
    const s = await scene();
    if (what !== "nothing") await s.beat.wakeup(s.clerk, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId: s.task },
      requestedByActorType: "system", contextSnapshot: { issueId: s.task, taskId: s.task, wakeReason: "issue_assigned" } });
    await s.page({ assigneeAgentId: s.colleague });
    await s.settles([["colleague"]]);
    await s.free(s.clerk);
    await s.settles([["colleague"]]);
    expect(await s.waiting(s.clerk)).toEqual([0, 0]);
  }, 60_000);
});
