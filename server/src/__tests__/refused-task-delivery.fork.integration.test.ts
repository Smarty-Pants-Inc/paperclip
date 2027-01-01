import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, heartbeatRuns, issueComments, issueRelations, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { issueService } from "../services/issues.js";
import { enqueueWake } from "../services/native-runtime/status-decision-committer.js";
import { toolCallLoopContinuationKey } from "../services/native-runtime/repeated-tool-failure-guard.js";
import { handoffTask, reopenTask } from "../services/headless-task-workflows.js";
import { settingsChangeFixture, support, type Seeded } from "./helpers/settings-change-conversation.fork.js";

const FLAGGED = "This content was flagged for possible cybersecurity risk. If this seems wrong, try rephrasing your request.";
const DECLINED = "Provider declined this request.";
const SOL = "gateway/gpt-6.1-sol", OPUS = "gateway/claude-opus-5-5", SECOND_GPT = "gateway/gpt-6.2-sol";
const REPORT = "A violet pond has 789 frogs.";
type What = "an agent's answer" | "a child's report";

describe.skipIf(!support.supported)("starts and delivery after a provider refusal", () => {
  const { seed, expectStarted } = settingsChangeFixture();
  const who = (t: Seeded, names: Record<string, string>) => t.turns.map(turn => `${names[turn.program.launch.binding.agentId] ?? "?"}:${(turn.program.launch.provider as { model: string }).model.split("/")[1]}`);
  const task = async (t: Seeded) => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const settles = async (t: Seeded, server = t.heartbeat, times = 3) => {
    for (let i = 0; i < times; i++) {
      await server.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
      await server.dispatchPendingNativeStatusWakeups();
      await server.promoteDueScheduledRetries(new Date());
      await server.resumeQueuedRuns();
      await server.drainActiveRunExecutions();
    }
  };
  const peer = async (t: Seeded, name: string, model: string) => {
    const [first] = await t.db.select().from(agents).where(eq(agents.id, t.agentId)), id = randomUUID();
    await t.db.insert(agents).values({ ...first!, id, name, adapterConfig: { ...first!.adapterConfig, model } });
    return id;
  };
  const agentActor = async (t: Seeded) => {
    const [lead] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Lead", role: "ceo", adapterType: "process", status: "idle", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
    const [other] = await t.db.insert(issues).values({ companyId: t.companyId, title: "Look after the others", status: "in_progress", assigneeAgentId: lead!.id, responsibleUserId: t.owner }).returning();
    const [run] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: lead!.id, issueId: other!.id, status: "running", startedAt: new Date(), responsibleUserId: t.owner, contextSnapshot: { issueId: other!.id } }).returning();
    return { type: "agent", source: "agent_jwt", companyId: t.companyId, agentId: lead!.id, runId: run!.id };
  };
  const personActor = (t: Seeded) => ({ type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false, memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] });
  const route = async (t: Seeded, actor: unknown, method: "patch" | "post", path: string, body: Record<string, unknown>) => {
    const app = express().use(express.json(), (req, _res, next) => { req.actor = actor as never; next(); }).use("/api", issueRoutes(t.db, {} as never, { heartbeat: t.heartbeat })).use(errorHandler);
    const answer = await request(app)[method](`/api/issues/${t.issueId}${path}`).send(body);
    const next = body.assigneeAgentId as string | undefined;
    if (next && answer.status === 200) await expect.poll(async () => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, next))).length, { timeout: 20_000 }).toBeGreaterThan(0);
    return answer;
  };
  const asks = async (t: Seeded) => {
    const [asker] = await t.runs(), title = "Is the count of the frogs right?";
    return (await issueThreadInteractionService(t.db, { wakeup: t.heartbeat.wakeup as never }).create({ id: t.issueId, companyId: t.companyId },
      { kind: "request_confirmation", title, resolverPolicy: "anyone", continuationPolicy: "wake_assignee", sourceRunId: asker!.id, payload: { version: 1, prompt: title } }, { agentId: t.agentId })).id;
  };
  const reports = async (t: Seeded) => {
    const child = randomUUID();
    await t.db.insert(issues).values({ id: child, parentId: t.issueId, companyId: t.companyId, title: "Count the frogs", status: "done", assigneeAgentId: t.agentId, responsibleUserId: t.owner });
    const parent = (await issueService(t.db).getWakeableParentAfterChildCompletion(t.issueId, { issueId: child, summary: REPORT }))!;
    const payload = { completedChildIssueId: child, nativeChildCompletionDecisionId: randomUUID(), childIssueIds: parent.childIssueIds, childIssueSummaries: parent.childIssueSummaries, childIssueSummaryTruncated: false, onboardingCompletion: false };
    await t.db.transaction(tx => enqueueWake({ tx: tx as unknown as typeof t.db, companyId: t.companyId, issueId: t.issueId, agentId: t.agentId, reason: "issue_children_completed",
      idempotencyKey: `issue_children_completed:${t.issueId}:${child}`, payload, contextSnapshot: payload }));
    await t.heartbeat.dispatchPendingNativeStatusWakeups();
  };
  /** A task whose text gpt-6.1-sol has refused, with this waiting for the turn that a person starts. Nothing is refused afterwards. */
  const held = async (what: What | null, list: unknown[] = []) => {
    const t = await seed({ bindAgent: false, model: SOL });
    await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: list } as never });
    expectStarted(await t.run(), null);
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const card = what === "an agent's answer" ? await asks(t) : null;
    t.gate.refuses = () => FLAGGED;
    await t.run();
    t.gate.refuses = undefined;
    if (card) expect((await route(t, await agentActor(t), "post", `/interactions/${card}/accept`, {})).status).toBe(200);
    if (what === "a child's report") await reports(t);
    await settles(t);
    const names: Record<string, string> = { [t.agentId]: "A" };
    expect(who(t, names), "held").toEqual(["A:gpt-6.1-sol", "A:gpt-6.1-sol"]);
    expect((await task(t)).status).toBe("blocked");
    return { t, names, card };
  };
  const heard = (t: Seeded, card: string | null) => t.turns.map(turn => card ? turn.message.split(card).length - 1 : turn.message.split(REPORT).length - 1);

  describe.each(["an agent's answer", "a child's report"] as const)("%s waits", what => {
    it("a person gives the task to another agent on another model, which finishes its turn: the first agent does not start, and it is heard once", async () => {
      const { t, names, card } = await held(what), b = await peer(t, "Beta", OPUS);
      names[b] = "B";
      t.gate.leavesOpen = "review";
      await issueService(t.db).update(t.issueId, { assigneeAgentId: b, status: "todo", actorUserId: t.owner });
      await t.heartbeat.wakeup(b, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, mutation: "update" }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_assigned", source: "issue.update" } });
      await t.heartbeat.resumeQueuedRuns(); await t.heartbeat.drainActiveRunExecutions();
      await settles(t);

      expect(who(t, names)).toEqual(["A:gpt-6.1-sol", "A:gpt-6.1-sol", "B:claude-opus-5-5"]);
      expect(heard(t, card)[2]).toBeGreaterThan(0);
    }, 120_000);

    it.each(["cancelled", "done"] as const)("a person sets the task to %s, the server looks, and a person reopens it with a message: heard once, one turn", async status => {
      const { t, names, card } = await held(what);
      expect((await route(t, personActor(t), "patch", "", { status })).status).toBe(200);
      await settles(t);
      expect((await task(t)).status).toBe(status);
      t.gate.leavesOpen = "review";
      await issueService(t.db).update(t.issueId, { status: "todo", actorUserId: t.owner });
      await t.message("Please go on after all.");
      await settles(t);

      expect(who(t, names)).toEqual(["A:gpt-6.1-sol", "A:gpt-6.1-sol", "A:gpt-6.1-sol"]);
      expect(heard(t, card)[2]).toBeGreaterThan(0);
    }, 120_000);

    it("the person's own turn is refused as well, and the next one works: it still hears it", async () => {
      const { t, names, card } = await held(what);
      t.gate.refuses = () => t.turns.length === 3 ? FLAGGED : null;
      await t.message("Please go on.");
      await settles(t);
      t.gate.leavesOpen = "review";
      await t.message("Here is another text.");
      await settles(t);

      expect(who(t, names)).toHaveLength(4);
      expect(heard(t, card)[3]).toBeGreaterThan(0);
    }, 120_000);

  });

  it.each([["the same model", SOL], ["another OpenAI model", SECOND_GPT]] as const)("no list: another agent hands the refused task to a colleague on %s", async (_name, model) => {
    const { t, names } = await held(null), b = await peer(t, "Beta", model);
    names[b] = "B";
    const answer = await route(t, await agentActor(t), "patch", "", { assigneeAgentId: b, status: "todo" });
    if (model === SOL) {
      expect(answer.status).toBe(409);
      expect((await task(t)).status).toBe("blocked");
    } else {
      expect(answer.status).toBe(200);
      await expect.poll(async () => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, b))).length, { timeout: 20_000 }).toBeGreaterThan(0);
    }
    await t.heartbeat.resumeQueuedRuns(); await t.heartbeat.drainActiveRunExecutions();
    await settles(t);

    if (model !== SOL) expect(who(t, names).at(-1)).toBe(`B:${model.split('/')[1]}`);
    else expect(who(t, names), "the refused text goes to no model that refused it, by an agent's word").toEqual(["A:gpt-6.1-sol", "A:gpt-6.1-sol"]);
  }, 120_000);

  it("the list leads to a model that refused this task before under another route's name", async () => {
    const sameName = (launch: { provider: unknown }) => (launch.provider as { model: string }).model.split("/")[1]!;
    const other = await seed({ bindAgent: false, model: OPUS });
    other.gate.answers = sameName;
    expectStarted(await other.run(), null);
    const t = await seed({ bindAgent: false, model: "direct/claude-opus-5-5" });
    await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: [{ from: SOL, to: OPUS }] } as never });
    expectStarted(await t.run(), null);
    t.gate.answers = launch => (launch.provider as { model: string }).model.split("/")[1]!;
    const refusing = (names: string[]) => { t.gate.refuses = launch => names.includes((launch.provider as { model: string }).model.split("/")[1]!) ? (launch.provider as { model: string }).model.includes("claude") ? DECLINED : FLAGGED : null; };
    refusing(["claude-opus-5-5"]);
    await t.run();
    await t.saveSettings({ model: SOL }); // A person moves the agent.
    t.gate.refuses = undefined;
    await t.message("Please go on.");
    refusing(["gpt-6.1-sol", "claude-opus-5-5"]);
    await t.message("And now this.");
    await settles(t);
    const models = t.turns.map(turn => (turn.program.launch.provider as { model: string }).model);

    expect(models).toEqual(["direct/claude-opus-5-5", "direct/claude-opus-5-5", SOL, SOL]);
  }, 120_000);
  it.each(["while the refused turn runs", "after it"] as const)("an e-mail from outside comes %s: it is a person's message, and is answered at once", async when => {
    const t = await seed({ bindAgent: false, model: SOL }), names = { [t.agentId]: "A" };
    await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: [] } as never });
    expectStarted(await t.run(), null);
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const mail = async () => {
      const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", body: "Good morning, please count the mangoes." } as never).returning();
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "callback", reason: "email_received", idempotencyKey: `email:${randomUUID()}`, requestedByActorType: "system", requestedByActorId: "agentmail",
        payload: { issueId: t.issueId, commentId: comment!.id }, contextSnapshot: { issueId: t.issueId, wakeCommentId: comment!.id, emailEndpointId: randomUUID() },
        issueStateGuard: { statuses: ["todo", "in_progress", "blocked", "in_review"], assigneeAgentId: t.agentId }, allowRunCoalescing: false } as never);
    };
    t.gate.refuses = () => t.turns.length === 2 ? FLAGGED : null;
    if (when !== "after it") t.gate.duringTurn = async () => { t.gate.duringTurn = undefined; await mail(); };
    await t.run();
    if (when === "after it") await mail();
    await settles(t);

    expect(who(t, names)).toHaveLength(3);
  }, 120_000);

  it.each((["an agent finishes it (done)", "an agent cancels it", "a person finishes it (done)"] as const).flatMap(how => (["after the refusal", "while the refused turn runs"] as const).map(when => [how, when] as const)))(
    "the only child of the refused task ends over the task's own route: %s, %s: the refused task does not start by itself, and the person's turn hears it", async (how, when) => {
      const t = await seed({ bindAgent: false, model: SOL }), names = { [t.agentId]: "A" };
      await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: [] } as never });
      expectStarted(await t.run(), null);
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      const child = randomUUID(), actor = how.startsWith("a person") ? personActor(t) : await agentActor(t);
      await t.db.insert(issues).values({ id: child, parentId: t.issueId, companyId: t.companyId, title: "Count the frogs", status: "in_progress", assigneeAgentId: (actor as { agentId?: string }).agentId ?? t.agentId, responsibleUserId: t.owner });
      const reported = async () => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId))).filter(wake => JSON.stringify(wake.payload).includes(child));
      const ends = async () => {
        const app = express().use(express.json(), (req, _res, next) => { req.actor = actor as never; next(); }).use("/api", issueRoutes(t.db, {} as never, { heartbeat: t.heartbeat })).use(errorHandler);
        const answer = await request(app).patch(`/api/issues/${child}`).send({ status: how.includes("cancels") ? "cancelled" : "done", comment: REPORT });
        expect(answer.status, JSON.stringify(answer.body)).toBe(200);
        await expect.poll(async () => (await reported()).length, { timeout: 20_000 }).toBeGreaterThan(0);
      };
      t.gate.speaksFirst = "I looked at the files.";
      t.gate.refuses = () => FLAGGED;
      if (when !== "after the refusal") t.gate.duringTurn = async () => { t.gate.duringTurn = undefined; await ends(); };
      await t.run();
      if (when === "after the refusal") await ends();
      await settles(t);
      const first = who(t, names);
      t.gate.refuses = undefined; t.gate.speaksFirst = undefined; t.gate.leavesOpen = "review";
      await t.message("Here is another text.");
      await settles(t);

      expect(t.turns.slice(2).filter(turn => turn.message.includes(REPORT))).toHaveLength(1);
      expect(first, "one refused turn, and none after it").toEqual(["A:gpt-6.1-sol", "A:gpt-6.1-sol"]);
    }, 120_000);
  it.each(["an agent's answer", "a child's report"] as const)("%s waits, and another agent gives the task to a colleague on a Claude model: that agent's turn hears it once", async what => {
    const { t, names, card } = await held(what), b = await peer(t, "Beta", OPUS);
    names[b] = "B";
    t.gate.leavesOpen = "review";
    const answer = await route(t, await agentActor(t), "patch", "", { assigneeAgentId: b, status: "todo" });
    expect(answer.status).toBe(200);
    await t.heartbeat.resumeQueuedRuns(); await t.heartbeat.drainActiveRunExecutions();
    await settles(t);

    expect(who(t, names)).toEqual(["A:gpt-6.1-sol", "A:gpt-6.1-sol", "B:claude-opus-5-5"]);
    expect(heard(t, card)[2]).toBeGreaterThan(0);
  }, 120_000);

  it.each(["an agent's answer", "a child's report"] as const)("%s waits, a person sets another model, and an agent's comment starts the task: that turn hears it once", async what => {
    const { t, names, card } = await held(what), lead = await agentActor(t);
    await issueService(t.db).update(t.issueId, { assigneeAdapterOverrides: { adapterConfig: { model: OPUS } }, actorUserId: t.owner });
    t.gate.leavesOpen = "review";
    const comment = await issueService(t.db).addComment(t.issueId, "My part is ready.", { agentId: lead.agentId }, { clientRequestId: randomUUID(), authorType: "agent" });
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "agent", requestedByActorId: lead.agentId, payload: { issueId: t.issueId, commentId: comment.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment.id, wakeReason: "issue_commented" } });
    await settles(t);

    expect(heard(t, card).slice(2).filter(Boolean)).toHaveLength(1);
  }, 120_000);

  it.each(["an agent's answer", "a child's report"] as const)("%s stays put if a plug-in asks for another turn", async what => {
    const { t, names, card } = await held(what);
    t.gate.leavesOpen = "review";
    await t.heartbeat.wakeup(t.agentId, { source: "assignment", triggerDetail: "system", reason: "plugin_issue_wakeup_requested",
      requestedByActorType: "system", requestedByActorId: randomUUID(), payload: { issueId: t.issueId, mutation: "plugin_wakeup" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "plugin_issue_wakeup_requested" } });
    await settles(t);
    expect(who(t, names)).toHaveLength(2);
    await t.message("Here is another text.");
    await settles(t);
    // The plug-in has its own turn after the person's successful one. An answer can appear in that
    // turn's history too, but it must not cause an additional turn of its own.
    expect(heard(t, card)[2]).toBeGreaterThan(0);
    expect(who(t, names)).toHaveLength(4);
    const later = (await t.runs()).filter(run => t.turns.slice(2).some(turn => turn.runId === run.id));
    expect(later.map(run => run.status)).toEqual(["succeeded", "succeeded"]);
    expect(later[1]!.contextSnapshot?.wakeReason).toBe("plugin_issue_wakeup_requested");
  }, 120_000);

  const ctx = (t: Seeded, more: Record<string, unknown>) => ({ issueId: t.issueId, taskId: t.issueId, ...more });
  type Wake = Parameters<Seeded["heartbeat"]["wakeup"]>[1];
  const system = { requestedByActorType: "system" as const }, auto = { source: "automation" as const, triggerDetail: "system" as const };
  /** Each with the options of the place that sends it. */
  const WAKES: [string, (t: Seeded, lead: string) => Promise<Wake> | Wake][] = [
    ["a tool's long task has ended", t => ({ ...auto, ...system, reason: "issue_commented", requestedByActorId: "tool_gateway", idempotencyKey: randomUUID(), payload: { issueId: t.issueId, mutation: "tool_task" },
      contextSnapshot: ctx(t, { mutation: "tool_task", wakeReason: "issue_commented", source: "mcp_task.settled", toolTask: { tool: "x", status: "completed", taskRecordId: randomUUID() } }), issueStateGuard: { statuses: ["todo", "in_progress", "in_review", "blocked"], assigneeAgentId: t.agentId } } as never)],
    ["a requirement is satisfied", t => ({ source: "assignment", triggerDetail: "system", ...system, reason: "issue_dependency_resolved", requestedByActorId: null, payload: { issueId: t.issueId, mutation: "coordination.requirement_satisfied" }, contextSnapshot: { issueId: t.issueId, source: "coordination.requirement_unblock" } })],
    ["what the task waits for stands still", t => ({ ...auto, ...system, reason: "issue_blocker_stalled", requestedByActorId: "issue-blocker-stall", idempotencyKey: randomUUID(), payload: { issueId: t.issueId, stalledIssueId: randomUUID() }, contextSnapshot: ctx(t, { wakeReason: "issue_blocker_stalled", source: "issue.blocker_stalled", blockerStall: {} }), allowRunCoalescing: false, issueStateGuard: { statuses: ["todo", "in_progress", "in_review", "blocked"], assigneeAgentId: t.agentId } } as never)],
    ["a child of a low-trust agent is blocked or cancelled", async t => {
      const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "system", body: "System relay: a child transitioned to `blocked`." } as never).returning();
      return { ...auto, ...system, reason: "issue_commented", requestedByActorId: "issue_stop_relay", payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" }, contextSnapshot: ctx(t, { commentId: comment!.id, wakeCommentId: comment!.id, source: "issue.stop_relay", wakeReason: "issue_commented", childIssueId: randomUUID(), childStatus: "blocked" }) }; }],
    ["a schedule of the server's is due", t => ({ ...auto, ...system, reason: "scheduled_monitor", requestedByActorId: "scheduler", idempotencyKey: randomUUID(), payload: { issueId: t.issueId, scheduleId: randomUUID(), commentId: null, mutation: "schedule" } as never, contextSnapshot: ctx(t, { scheduleId: randomUUID(), wakeReason: "scheduled_monitor" }) })],
    ["a schedule that an agent made is due", (t, lead) => ({ ...auto, reason: "scheduled_monitor", requestedByActorType: "agent", requestedByActorId: lead, idempotencyKey: randomUUID(), payload: { issueId: t.issueId, scheduleId: randomUUID(), commentId: null, mutation: "schedule" } as never, contextSnapshot: ctx(t, { scheduleId: randomUUID(), wakeReason: "scheduled_monitor" }) })],
    ["another agent wakes this one for the task", (t, lead) => ({ source: "on_demand", triggerDetail: "manual", reason: "please_look", requestedByActorType: "agent", requestedByActorId: lead, payload: { issueId: t.issueId }, contextSnapshot: { triggeredBy: "agent", actorId: lead, responsibleUserId: t.owner } })],
  ];
  it("a refused task without an assignee that blocks another one: the server gives it to the agent that made it", async () => {
    const { t, names } = await held(null), b = await peer(t, "Beta", SOL);
    names[b] = "B";
    const [waits] = await t.db.insert(issues).values({ companyId: t.companyId, title: "Waits for it", status: "blocked", assigneeAgentId: b, responsibleUserId: t.owner }).returning();
    await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: t.issueId, relatedIssueId: waits!.id, type: "blocks" } as never);
    await t.db.update(issues).set({ assigneeAgentId: null, createdByAgentId: b, createdByUserId: null }).where(eq(issues.id, t.issueId));
    await t.heartbeat.reconcileStrandedAssignedIssues();
    await t.heartbeat.resumeQueuedRuns(); await t.heartbeat.drainActiveRunExecutions();
    await settles(t);

    expect(who(t, names)).toEqual(["A:gpt-6.1-sol", "A:gpt-6.1-sol"]);
  }, 120_000);

  it.each(["execution_review_requested", "execution_approval_requested"])("the reviewer of a review stage is refused (%s): it is not asked again", async reason => {
    const t = await seed({ bindAgent: false, model: SOL }), names: Record<string, string> = { [t.agentId]: "R" };
    await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: [] } as never });
    expectStarted(await t.run(), null);
    const writer = await peer(t, "Writer", OPUS), stage = randomUUID();
    names[writer] = "W";
    const participant = { type: "agent", agentId: t.agentId, userId: null };
    await t.db.update(issues).set({ status: "in_review", completedAt: null, executionPolicy: { mode: "normal", commentRequired: true, stages: [{ id: stage, type: reason.includes("review") ? "review" : "approval", approvalsNeeded: 1, participants: [{ id: randomUUID(), ...participant }] }] },
      executionState: { status: "pending", currentStageId: stage, currentStageIndex: 0, currentStageType: reason.includes("review") ? "review" : "approval", currentParticipant: participant, returnAssignee: { type: "agent", agentId: writer, userId: null },
        reviewRequest: null, completedStageIds: [], lastDecisionId: null, lastDecisionOutcome: null } } as never).where(eq(issues.id, t.issueId));
    t.gate.refuses = () => FLAGGED;
    t.gate.speaksFirst = "I read the first page.";
    await t.heartbeat.wakeup(t.agentId, { source: "assignment", triggerDetail: "system", reason, requestedByActorType: "agent", requestedByActorId: writer, payload: { issueId: t.issueId, mutation: "update" }, contextSnapshot: ctx(t, { wakeReason: reason, source: "issue.execution_stage" }) });
    await t.heartbeat.resumeQueuedRuns(); await t.heartbeat.drainActiveRunExecutions();
    await settles(t);

    expect(who(t, names)).toEqual(["R:gpt-6.1-sol", "R:gpt-6.1-sol"]);
  }, 120_000);
  it.each(WAKES)("while the refused turn runs: %s", async (name, wake) => {
    const t = await seed({ bindAgent: false, model: SOL }), names = { [t.agentId]: "A" };
    await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: [] } as never });
    expectStarted(await t.run(), null);
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const lead = (await agentActor(t)).agentId;
    t.gate.speaksFirst = "I looked at the files.";
    t.gate.refuses = () => FLAGGED;
    t.gate.duringTurn = async () => { t.gate.duringTurn = undefined; await t.heartbeat.wakeup(t.agentId, await wake(t, lead)); };
    await t.run();
    await settles(t);

    expect(who(t, names)).toEqual(["A:gpt-6.1-sol", "A:gpt-6.1-sol"]);
  }, 120_000);
  it("a call loop has asked for a new turn, and then this turn is refused", async () => {
    const t = await seed({ bindAgent: false, model: SOL }), names = { [t.agentId]: "A" };
    await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: [] } as never });
    expectStarted(await t.run(), null);
    t.gate.speaksFirst = "I looked at the files.";
    t.gate.refuses = () => FLAGGED;
    t.gate.duringTurn = async () => {
      t.gate.duringTurn = undefined;
      const run = (await t.runs()).at(-1)!;
      await t.db.transaction(tx => enqueueWake({ tx: tx as unknown as typeof t.db, originRunId: run.id, companyId: t.companyId, issueId: t.issueId, agentId: t.agentId, reason: "issue_continuation_needed", idempotencyKey: toolCallLoopContinuationKey(run.id),
        payload: { sourceRunId: run.id, continuationCause: "agent_tool_call_loop" }, contextSnapshot: { forceFreshSession: true, livenessContinuationSourceRunId: run.id, livenessContinuationReason: "agent_tool_call_loop" } }));
    };
    await t.run();
    await settles(t);

    expect(who(t, names)).toEqual(["A:gpt-6.1-sol", "A:gpt-6.1-sol"]);
  }, 120_000);

  it("the text was refused, a person got it going again on another model, and the agent asks a colleague on the model that refused for a review (no list)", async () => {
    const { t, names } = await held(null), b = await peer(t, "Reviewer", SOL);
    names[b] = "R";
    await issueService(t.db).update(t.issueId, { assigneeAdapterOverrides: { adapterConfig: { model: OPUS } }, actorUserId: t.owner });
    t.gate.asksReviewOf = b;
    await t.message("Please go on.");
    await settles(t);

    expect(who(t, names).filter(turn => turn.startsWith("R:"))).toEqual([]);
  }, 120_000);
  it.each([["reopens it, after it was set to done", "reopen"], ["hands it on to the same agent, as To do", "handoff"], ["hands it on to a colleague on the model that refused", "colleague"]] as const)(
    "headless-task-workflows.ts: another agent %s, over the board interface for agents", async (_name, how) => {
      const { t, names } = await held(null), lead = await agentActor(t), b = await peer(t, `Peer ${randomUUID()}`, SOL);
      names[b] = "B";
      const actor = { companyId: t.companyId, companyName: "C", companyPrefix: "C", agentIdentityPolicy: "open", principalType: "agent", userId: null, agentId: lead.agentId, agentName: "Lead", agentRole: "ceo", actorProfile: null, scopes: null, keyId: null, keyScope: null, isInstanceAdmin: false, responsibleUserId: t.owner } as never;
      if (how === "reopen") await issueService(t.db).update(t.issueId, { status: "done", actorAgentId: lead.agentId });
      await (how === "reopen" ? reopenTask(t.db, t.issueId, actor, {}, { heartbeat: t.heartbeat } as never)
        : handoffTask(t.db, t.issueId, actor, how === "colleague" ? { assignee: b } : { status: "todo" }, undefined, { heartbeat: t.heartbeat } as never));
      await settles(t);

      if (how === "colleague") expect((await task(t)).assigneeAgentId).toBe(b);
      expect(who(t, names)).toEqual(["A:gpt-6.1-sol", "A:gpt-6.1-sol"]);
    }, 120_000);
});
