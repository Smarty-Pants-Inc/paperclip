// Fork: people write on a task whose agent has no place free, so their start waits. Before it begins, the task is handed on.
// Whoever gets the task hears them, once and in order, and nothing of the former agent stays behind.
// Real routes, services, queue, tool and PostgreSQL; only the runs that keep an agent busy are rows without a program.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import request from "supertest";
import { afterEach, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, heartbeatRuns, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport } from "../__tests__/helpers/embedded-postgres.js";
import { createIssueQueuedCommentsHarness } from "../__tests__/helpers/issue-queued-comments-harness.js";
import type { HeadlessActorContext } from "./headless-common.js";
import { assignTask, handoffTask } from "./headless-task-workflows.js";
import { createReassignmentStop } from "./heartbeat/runtime-execution.js";
import { heartbeatService } from "./heartbeat.js";
import { PaperclipRunnerToolAuthority } from "./native-runtime/paperclip-runner-tool-authority.js";

const MARA = "mara", BEN = "ben";
/** Longer than any case needs. It ends by itself, so that a stop which falls between its preparation and its start can't leave it behind. */
const STAYS = "setTimeout(() => {}, 10_000)", ENDS = "process.exit(0)";

describe.skipIf(!(await getEmbeddedPostgresTestSupport()).supported)("a task is handed on before a person's start began", () => {
  const open: Array<() => Promise<void>> = [];
  afterEach(async () => { for (const close of open.splice(0)) await close(); }, 60_000); // Before the harness empties the database.
  const harness = createIssueQueuedCommentsHarness("hand-over-");

  /** The clerk holds the task and is busy elsewhere, and so is the second colleague. The colleague is free. */
  async function scene(program = STAYS) {
    const db = harness.db, company = randomUUID(), task = randomUUID(), now = new Date(), beat = heartbeatService(db);
    const clerk = randomUUID(), colleague = randomUUID(), second = randomUUID(), lead = randomUUID();
    await db.insert(authUsers).values([MARA, BEN].map(id => ({ id, name: id, email: `${id}@example.test`, createdAt: now, updatedAt: now }))).onConflictDoNothing();
    await db.insert(companies).values({ id: company, name: "Hand-over", issuePrefix: `H${company.slice(0, 7).toUpperCase()}`, defaultResponsibleUserId: MARA });
    await db.insert(companyMemberships).values([MARA, BEN].map(principalId => ({ companyId: company, principalType: "user", principalId, status: "active", membershipRole: "operator" })));
    await db.insert(agents).values(([[clerk, "clerk"], [colleague, "colleague"], [second, "second"], [lead, "lead"]] as const).map(([id, name]) => ({
      id, companyId: company, name, role: name === "lead" ? "ceo" : "engineer", status: "idle", adapterType: name === "lead" ? "paperclip_runner" : "process",
      adapterConfig: { command: process.execPath, args: ["-e", program], cwd: process.cwd() }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } })));
    await db.insert(issues).values({ id: task, companyId: company, title: "April", status: "in_progress", assigneeAgentId: clerk, responsibleUserId: MARA, createdByUserId: MARA });
    const busy: Record<string, { run: string; task: string }> = {};
    for (const agent of [clerk, second, lead]) {
      const [elsewhere] = await db.insert(issues).values({ companyId: company, title: "Elsewhere", status: "in_progress", assigneeAgentId: agent, responsibleUserId: MARA }).returning();
      const [run] = await db.insert(heartbeatRuns).values({ companyId: company, agentId: agent, issueId: elsewhere!.id, nativeIssueId: elsewhere!.id, status: "running", runtimeMode: "native",
        invocationSource: "assignment", responsibleUserId: MARA, startedAt: now, contextSnapshot: { issueId: elsewhere!.id } }).returning();
      await db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, elsewhere!.id));
      busy[agent] = { run: run!.id, task: elsewhere!.id };
    }
    const said = new Set<string>(), names = new Map<string, string>([[clerk, "clerk"], [colleague, "colleague"], [second, "second"]]);
    const runs = () => db.select().from(heartbeatRuns).where(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${task}`);
    const wakes = () => db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${task}`);
    /** Every turn that has begun on the task: whose it is, and what a person had said that it was given. These programs answer
     * nothing, so the server asks once more after a turn; that isn't a second hearing. */
    const turns = async () => (await runs()).filter(run => run.startedAt && !["missing_issue_comment", "issue_disposition_repair"].includes(String(run.contextSnapshot?.wakeReason))).sort((a, b) => a.startedAt!.getTime() - b.startedAt!.getTime())
      .map(run => [names.get(run.agentId), ...(run.contextSnapshot?.wakeCommentIds as string[] ?? []).filter(id => said.has(id)), ...(run.contextSnapshot?.interactionId ? [run.contextSnapshot.interactionId] : [])]);
    /** What the server's own workers do all the time. */
    const work = async () => { await beat.resumeDeferredExecutionReceipts({ companyId: company }); await beat.resumeQueuedRuns(); };
    /** However many turns it takes: one agent is given these words, once. */
    const hears = async (who: string, words: string[]) => {
      await expect.poll(async () => { await work(); return (await turns()).flatMap(([agent, ...heard]) => heard.map(word => [agent, word])); }, { timeout: 30_000, interval: 200 })
        .toEqual(words.map(word => [who, word]));
    };
    const settles = (expected: unknown[]) => expect.poll(async () => { await work(); return turns(); }, { timeout: 20_000, interval: 200 }).toEqual(expected);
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
    return { db, beat, company, task, clerk, colleague, second, lead, busy, runs, wakes, said, turns, work, hears, settles, waiting, say, write, page, free };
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

  it.each(Object.keys(ways))("the colleague hears Mara, once, through %s", async way => {
    const s = await scene(), hers = await s.write("Please add May.");
    await ways[way]!(s);
    await s.settles([["colleague", hers]]);
    expect(await s.waiting(s.clerk)).toEqual([0, 0]);
    await s.free(s.clerk);
    await s.settles([["colleague", hers]]);
  }, 60_000);

  it("the colleague hears Mara if the task is handed on right after her words, before her start is saved", async () => {
    const s = await scene(ENDS), hers = await s.say("Please add May.");
    await s.page({ assigneeAgentId: s.colleague });
    await s.hears("colleague", [hers]);
    expect(await s.waiting(s.clerk)).toEqual([0, 0]);
  }, 60_000);

  /** Her start is asked for only now, for the agent who held the task when she wrote. */
  const late = async (s: Scene, change: object) => {
    const [comment] = await s.db.insert(issueComments).values({ companyId: s.company, issueId: s.task, authorType: "user", authorUserId: MARA, body: "Please add May." }).returning();
    s.said.add(comment!.id);
    await s.page(change);
    await s.beat.wakeup(s.clerk, { source: "automation", triggerDetail: "system", reason: "issue_commented", payload: { issueId: s.task, commentId: comment!.id, mutation: "comment" },
      requestedByActorType: "user", requestedByActorId: MARA, contextSnapshot: { issueId: s.task, taskId: s.task, commentId: comment!.id, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    return comment!.id;
  };
  it.each<[string, object | null]>([["has the task now", null], ["gets the task later", { assigneeAgentId: null, status: "todo" }]])(
    "a start that is asked for after the hand-over goes to the agent that %s", async (_when, first) => {
      const s = await scene(ENDS), hers = await late(s, first ?? { assigneeAgentId: s.colleague });
      if (first) {
        expect([await s.turns(), await s.waiting(s.clerk)]).toEqual([[], [0, 0]]);
        await s.page({ assigneeAgentId: s.colleague });
      }
      await s.hears("colleague", [hers]);
      expect((await s.runs()).filter(run => run.agentId === s.clerk)).toEqual([]);
    }, 60_000);

  it("the colleague hears Mara if her words had joined the clerk's own waiting start", async () => {
    const s = await scene();
    await s.beat.wakeup(s.clerk, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId: s.task }, requestedByActorType: "system",
      contextSnapshot: { issueId: s.task, taskId: s.task, wakeReason: "issue_assigned" } });
    const hers = await s.write("Please add May.");
    await s.page({ assigneeAgentId: s.colleague });
    await s.settles([["colleague", hers]]);
    expect(await s.waiting(s.clerk)).toEqual([0, 0]);
  }, 60_000);

  it("the colleague hears two people and the answer to a card, each once and in order", async () => {
    const s = await scene(ENDS), first = await s.write("Please add May."), next = await s.write("And June.", BEN);
    const [card] = await s.db.insert(issueThreadInteractions).values({ companyId: s.company, issueId: s.task, kind: "ask_user_questions", createdByAgentId: s.clerk,
      payload: { version: 1, questions: [{ id: "month", prompt: "Which month?", selectionMode: "single", options: [{ id: "may", label: "May" }, { id: "june", label: "June" }] }] } }).returning();
    const answer = await request(harness.app(s.company, MARA)).post(`/api/issues/${s.task}/interactions/${card!.id}/respond`).send({ answers: [{ questionId: "month", optionIds: ["may"] }] });
    expect(answer.status, JSON.stringify(answer.body)).toBe(200);
    await expect.poll(async () => (await s.wakes()).some(wake => wake.payload?.interactionId === card!.id), { timeout: 15_000 }).toBe(true);
    await s.page({ assigneeAgentId: s.colleague });
    await s.hears("colleague", [first, next, card!.id]);
    const requests = (await s.wakes()).filter(wake => wake.agentId === s.colleague);
    expect([first, next].map(id => requests.find(wake => wake.payload?.commentId === id && wake.reason === "issue_commented")?.requestedByActorId)).toEqual([MARA, BEN]);
    expect(await s.waiting(s.clerk)).toEqual([0, 0]);
  }, 90_000);

  it.each<[string, object]>([["a person", { assigneeAgentId: null, assigneeUserId: BEN }], ["nobody", { assigneeAgentId: null, status: "todo" }]])(
    "nothing holds the task that goes to %s, and the agent that gets it later hears Mara", async (_whom, change) => {
      const s = await scene(), hers = await s.write("Please add May.");
      await s.page(change);
      await s.free(s.clerk);
      await s.work();
      expect([await s.turns(), await s.waiting(s.clerk)]).toEqual([[], [0, 0]]);
      await s.page({ assigneeAgentId: s.colleague, assigneeUserId: null });
      await s.settles([["colleague", hers]]);
    }, 60_000);

  it("the last one hears Mara if the task is handed on twice before anything began", async () => {
    const s = await scene(), hers = await s.write("Please add May.");
    await s.page({ assigneeAgentId: s.second });
    await expect.poll(async () => (await s.waiting(s.second))[0], { timeout: 15_000 }).toBe(1);
    await s.page({ assigneeAgentId: s.colleague });
    await s.settles([["colleague", hers]]);
    expect([await s.waiting(s.clerk), await s.waiting(s.second)]).toEqual([[0, 0], [0, 0]]);
  }, 60_000);

  it("a message that Mara took back isn't handed on", async () => {
    const s = await scene(), hers = await s.write("Please add May.");
    await s.db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, hers));
    await s.page({ assigneeAgentId: s.colleague });
    await s.settles([["colleague"]]);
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
    await expect.poll(async () => { await s.work(); return heard(); }, { timeout: 20_000, interval: 200 }).toBe(1);
    for (let round = 0; round < 3; round++) await s.work();
    expect([await heard(), await s.waiting(s.clerk)], JSON.stringify(await s.turns())).toEqual([1, [0, 0]]);
  }, 60_000);

  it("control: a start that has begun is stopped as before, and its words aren't said again", async () => {
    const s = await scene(), hers = await s.write("Please add May.");
    await s.free(s.clerk);
    await s.settles([["clerk", hers]]);
    await s.page({ assigneeAgentId: s.colleague });
    await s.settles([["clerk", hers], ["colleague"]]);
  }, 60_000);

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
