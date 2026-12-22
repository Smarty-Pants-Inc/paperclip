import { randomUUID } from "node:crypto";
import { and, asc, eq, like, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import { activityLog, agents, companyMemberships, completionContracts, heartbeatRuns, issueRecoveryActions, issueRecoveryDeferrals, issueRelations, issueThreadInteractions,
  issueWatchdogs, issues, nativeRunResults, statusDecisions, workAssessments } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { STUCK_TASK_CARD_REASON } from "@paperclipai/shared";
import { attentionRoutes } from "../routes/attention.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { issueService } from "../services/issues.js";
import { STUCK_TASK_INSTRUCTIONS } from "../services/recovery/stuck-task-instructions.js";
import { stuckTaskAgentsFirst } from "../services/recovery/stuck-task-agents-first.js";
import { taskWatchdogService } from "../services/task-watchdogs.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

const MINUTE = 60_000;

describeAttentionEmbeddedPostgres("a stuck task goes to agents before a person", () => {
  const h = createAttentionServiceHarness();
  const person = "board-user";

  async function setup(on = true, ask = true) {
    const { companyId, workerId, reviewerId: managerId, errorAgentId } = await h.seedCompany();
    await h.db.update(agents).set({ status: "idle", errorReason: null }).where(eq(agents.id, errorAgentId));
    await h.db.update(agents).set({ reportsTo: managerId }).where(eq(agents.id, workerId));
    await h.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    await instanceSettingsService(h.db).updateExperimental({ enableStuckTaskQuietPeriod: on, enableAgentsFirstStuckTasks: on && ask });
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", userId: person, source: "session", companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "owner", status: "active" }] } as typeof req.actor;
      next();
    });
    app.use("/api", attentionRoutes(h.db));
    app.use(errorHandler);
    const start = Date.now();
    let at = start;
    const rule = stuckTaskAgentsFirst(h.db, { now: () => new Date(at),
      settings: async reader => {
        const flags = await instanceSettingsService(h.db).getExperimentalReadOnly(reader);
        return { enabled: flags.enableStuckTaskQuietPeriod, askAgents: flags.enableAgentsFirstStuckTasks };
      } });
    const watchdogs = taskWatchdogService(h.db);
    return { companyId, workerId, managerId,
      /** One server pass at this many minutes after the task got stuck. */
      async pass(minutes: number) {
        at = start + minutes * MINUTE;
        await rule.reconcile({ companyId });
        await watchdogs.reconcileTaskWatchdogs({ companyId });
      },
      /** Real time passes: everything this rule reads gets older, and then one server pass runs. */
      async later(minutes: number) {
        const age = sql.raw(`interval '${minutes} minutes'`);
        await h.db.execute(sql`update activity_log set created_at = created_at - ${age} where company_id = ${companyId}`);
        await h.db.execute(sql`update issue_watchdogs set created_at = created_at - ${age}, updated_at = updated_at - ${age} where company_id = ${companyId}`);
        await h.db.execute(sql`update issues set updated_at = updated_at - ${age}, completed_at = completed_at - ${age} where company_id = ${companyId}`);
        await h.db.execute(sql`update heartbeat_runs set started_at = started_at - ${age}, finished_at = finished_at - ${age} where company_id = ${companyId}`);
        await h.db.execute(sql`update issue_recovery_deferrals set due_at = due_at - ${age} where company_id = ${companyId}`);
        await h.db.execute(sql`update issue_recovery_full_passes set started_at = started_at - ${age} where company_id = ${companyId}`);
        at = Date.now();
        await rule.reconcile({ companyId });
        await watchdogs.reconcileTaskWatchdogs({ companyId });
      },
      async cards(view = "mine") {
        const { body } = await request(app).get(`/api/companies/${companyId}/attention?view=${view}&all=true`).expect(200);
        return (body.items as Array<{ sourceKind: string; subject: { id: string }; whyNow: string; activityAt: string; detail?: { blockingIssue?: { identifier: string } | null } }>);
      },
      async steps(issueId: string) {
        return h.db.select({ action: activityLog.action, agentId: activityLog.agentId }).from(activityLog)
          .where(and(eq(activityLog.entityId, issueId), like(activityLog.action, "issue.stuck_%"))).orderBy(asc(activityLog.createdAt));
      },
      async finishReview(issueId: string) {
        const [row] = await h.db.select().from(issueWatchdogs).where(eq(issueWatchdogs.issueId, issueId));
        await issueService(h.db).update(row!.watchdogIssueId!, { status: "done" });
        return row!;
      } };
  }

  const stuckTask = (companyId: string, assigneeAgentId: string, extra: Record<string, unknown> = {}) => h.insertIssue({ companyId,
    identifier: "STK-1", title: "Stuck work", status: "blocked", assigneeAgentId, responsibleUserId: person,
    createdAt: new Date(Date.now() - 60 * MINUTE), ...extra });

  it("shows no card for a stuck task that recovers within minutes", async () => {
    const s = await setup();
    // The first pass after the setting goes on closes the gate.
    await s.pass(0);
    const id = await stuckTask(s.companyId, s.workerId, { updatedAt: new Date(Date.now() - 300 * MINUTE) });
    expect(await s.cards()).toEqual([]);
    await s.pass(0);
    expect(await s.cards()).toEqual([]);
    await issueService(h.db).update(id, { status: "in_progress" });
    await succeed(s.companyId, s.workerId, id);
    await s.pass(4);
    expect(await s.cards()).toEqual([]);
    expect((await s.steps(id)).map(step => step.action)).toEqual(["issue.stuck_started", "issue.stuck_cleared"]);
    // Stuck again later is a new count from zero.
    await issueService(h.db).update(id, { status: "blocked" });
    await s.pass(200);
    expect(await s.cards()).toEqual([]);
  }, 60_000);

  it("keeps today's immediate card while the setting is off", async () => {
    const s = await setup(false);
    const id = await stuckTask(s.companyId, s.workerId);
    await s.pass(0);
    expect((await s.cards()).map(card => card.subject.id)).toEqual([id]);
    expect(await s.steps(id)).toEqual([]);
  }, 60_000);

  it("asks the assignee, then the manager, and shows a person the card only when neither could move it", async () => {
    const s = await setup();
    const id = await stuckTask(s.companyId, s.workerId);
    await s.pass(0);
    await s.pass(4);
    expect((await s.steps(id)).length).toBe(1);
    await s.pass(11);
    const [first] = await h.db.select().from(issueWatchdogs).where(eq(issueWatchdogs.issueId, id));
    expect(first).toMatchObject({ watchdogAgentId: s.workerId, status: "active", watchdogIssueId: expect.any(String) });
    expect(await s.cards()).toEqual([]);
    await s.pass(20);
    expect((await s.steps(id)).length).toBe(2);
    await s.finishReview(id);
    await s.pass(21);
    const second = await s.finishReview(id);
    expect(second).toMatchObject({ watchdogAgentId: s.managerId, status: "active" });
    await s.pass(22);
    // Both are through, and 30 minutes have not passed.
    expect(await s.cards()).toEqual([]);
    await s.pass(31);
    expect(await s.cards()).toMatchObject([{ subject: { id }, whyNow: STUCK_TASK_CARD_REASON }]);
    expect(await s.steps(id)).toEqual([
      { action: "issue.stuck_started", agentId: null }, { action: "issue.stuck_agent_asked", agentId: s.workerId },
      { action: "issue.stuck_agent_asked", agentId: s.managerId }, { action: "issue.stuck_person_asked", agentId: null },
    ]);
    const [task] = await h.db.select({ status: issues.status }).from(issues).where(eq(issues.id, id));
    expect(task!.status).toBe("blocked");
  }, 60_000);

  it("counts one stoppage for a task that falls over every ten minutes, so it still reaches a person", async () => {
    const s = await setup();
    const id = await stuckTask(s.companyId, s.workerId);
    await s.pass(0);
    await s.pass(11);
    await s.finishReview(id);
    for (const minute of [13, 22]) {
      await issueService(h.db).update(id, { status: "in_progress" });
      await s.pass(minute);
      expect(await s.cards()).toEqual([]);
      await issueService(h.db).update(id, { status: "blocked" });
      await s.pass(minute + 2);
      expect(await s.cards()).toEqual([]);
    }
    await s.finishReview(id);
    await s.pass(31);
    expect((await s.cards()).map(card => card.subject.id)).toEqual([id]);
    const actions = (await s.steps(id)).map(step => step.action);
    expect(actions.filter(action => action === "issue.stuck_started")).toHaveLength(1);
    expect(actions.filter(action => action === "issue.stuck_again")).toHaveLength(2);
    // It went on for half an hour: the stoppage is over, and so is its clock.
    await issueService(h.db).update(id, { status: "in_progress" });
    await s.pass(40);
    await s.pass(71);
    expect((await s.steps(id)).at(-1)!.action).toBe("issue.stuck_cleared");
  }, 60_000);

  it("asks agents about an open board hold and a review with no way forward, then hands each to the person", async () => {
    const s = await setup();
    const held = await stuckTask(s.companyId, s.workerId, { identifier: "HLD-1" });
    await h.db.insert(issueRecoveryActions).values({ companyId: s.companyId, sourceIssueId: held, kind: "active_run_watchdog", status: "active",
      ownerType: "board", cause: "native_continuation_requires_reconciliation", fingerprint: "hold-1", evidence: {},
      nextAction: "Press Retry to start it again." });
    const review = await stuckTask(s.companyId, s.workerId, { identifier: "RVW-2", status: "in_review" });
    await s.pass(0);
    expect(await s.cards()).toEqual([]);
    await s.pass(11);
    for (const id of [held, review]) await s.finishReview(id);
    await s.pass(14);
    for (const id of [held, review]) expect(await s.finishReview(id)).toMatchObject({ watchdogAgentId: s.managerId });
    await s.pass(20);
    expect(await s.cards()).toEqual([]);
    await s.pass(31);
    const cards = await s.cards();
    expect(cards.map(card => card.sourceKind).sort()).toEqual(["recovery_action", "review"]);
    expect(cards.find(card => card.sourceKind === "review")!.subject.id).toBe(review);
  }, 60_000);

  it("reaches a person for each task that waits on one cancelled blocker, and falls back to today's card when no pass runs", async () => {
    const s = await setup();
    const cancelled = await stuckTask(s.companyId, s.managerId, { identifier: "CAN-1", status: "cancelled" });
    const waiting = [await stuckTask(s.companyId, s.workerId, { identifier: "WTG-4" }), await stuckTask(s.companyId, s.managerId, { identifier: "WTG-5" })];
    await h.db.insert(issueRelations).values(waiting.map(id => ({ companyId: s.companyId, issueId: cancelled, relatedIssueId: id, type: "blocks" as const })));
    // No pass has run yet, so nothing may be held back.
    expect(await s.cards()).toHaveLength(1);
    await s.pass(0);
    expect(await s.cards()).toEqual([]);
    for (const id of waiting) expect((await s.steps(id)).map(step => step.action)).toEqual(["issue.stuck_started"]);
    await h.db.execute(sql`update issue_recovery_full_passes set started_at = now() - interval '31 minutes' where queue = 'stuck-tasks'`);
    expect(await s.cards()).toHaveLength(1);
  }, 60_000);

  it("makes one card for a chain of waiting tasks, dated from when the last one got stuck", async () => {
    const s = await setup();
    const first = await stuckTask(s.companyId, s.workerId, { identifier: "CHN-1" });
    const middle = await stuckTask(s.companyId, s.managerId, { identifier: "CHN-2" });
    const end = await stuckTask(s.companyId, s.workerId, { identifier: "CHN-3" });
    await h.db.insert(issueRelations).values([{ companyId: s.companyId, issueId: middle, relatedIssueId: first, type: "blocks" },
      { companyId: s.companyId, issueId: end, relatedIssueId: middle, type: "blocks" }]);
    await s.pass(0);
    await s.pass(11);
    await s.finishReview(end);
    await s.pass(12);
    await s.finishReview(end);
    await s.pass(31);
    // The waiting tasks have a clock and nothing more: no agent is asked about them, and no card is made for them.
    for (const id of [first, middle]) expect((await s.steps(id)).map(step => step.action)).toEqual(["issue.stuck_started"]);
    const [start] = await h.db.select({ at: issueWatchdogs.createdAt }).from(issueWatchdogs).where(eq(issueWatchdogs.issueId, end));
    await h.db.update(issues).set({ updatedAt: new Date(Date.now() + 40 * MINUTE) }).where(eq(issues.id, end));
    expect(await s.cards()).toMatchObject([{ subject: { id: end }, activityAt: start!.at.toISOString() }]);
  }, 60_000);

  it("leaves a block that names a person to that person, also when another task waits on it", async () => {
    const s = await setup();
    await s.pass(0);
    const waiting = await stuckTask(s.companyId, s.workerId, { identifier: "WTG-6" });
    const named = await stuckTask(s.companyId, s.managerId, { identifier: "NAM-2", blockedTransitionAt: new Date(),
      unblockDescriptor: { owner: { userId: person }, action: "Sign in to the bank." } });
    await h.db.insert(issueRelations).values({ companyId: s.companyId, issueId: named, relatedIssueId: waiting, type: "blocks" });
    const agentOwned = await stuckTask(s.companyId, s.workerId, { identifier: "AGT-1", blockedTransitionAt: new Date(),
      unblockDescriptor: { owner: { agentId: s.managerId }, action: "Send the numbers." } });
    const atOnce = (await s.cards()).map(card => card.subject.id);
    expect(new Set(atOnce)).toEqual(new Set([named]));
    await s.pass(0);
    await s.pass(11);
    await s.pass(130);
    expect([...await s.steps(waiting), ...await s.steps(named)]).toEqual([]);
    // Another agent's move is not a person's: agents are asked, and the card still comes in the end.
    expect((await s.steps(agentOwned)).map(step => step.action)).toEqual(["issue.stuck_started", "issue.stuck_agent_asked", "issue.stuck_person_asked"]);
    expect((await s.cards()).map(card => card.subject.id)).toContain(agentOwned);
  }, 60_000);

  it("never passes over or closes a review that waits for a person", async () => {
    const s = await setup();
    const id = await stuckTask(s.companyId, s.workerId);
    await s.pass(0);
    await s.pass(11);
    const [row] = await h.db.select().from(issueWatchdogs).where(eq(issueWatchdogs.issueId, id));
    const review = row!.watchdogIssueId!;
    await h.db.insert(issueThreadInteractions).values({ companyId: s.companyId, issueId: review, kind: "ask_user_questions", status: "pending",
      continuationPolicy: "wake_assignee", createdByAgentId: s.workerId, payload: { version: 1, questions: [{ id: "q", prompt: "May I?",
        selectionMode: "single", options: [{ id: "y", label: "Yes" }, { id: "n", label: "No" }] }] } });
    const state = async () => (await h.db.select({ status: issues.status, agent: issues.assigneeAgentId }).from(issues).where(eq(issues.id, review)))[0];
    const before = await state();
    await s.pass(60);
    expect(await state()).toEqual(before);
    expect((await s.cards()).map(card => card.sourceKind)).toEqual(["issue_thread_interaction"]);
    // Past the two hours too: the person has one card, the question.
    await s.pass(121);
    expect(await state()).toEqual(before);
    expect((await s.steps(id)).map(step => step.action)).toEqual(["issue.stuck_started", "issue.stuck_agent_asked"]);
    expect((await s.cards()).map(card => card.sourceKind)).toEqual(["issue_thread_interaction"]);
    // The task moves, but its review still waits for the person's answer.
    await issueService(h.db).update(id, { status: "in_progress" });
    await succeed(s.companyId, s.workerId, id);
    await s.pass(122);
    expect(await state()).toEqual(before);
  }, 60_000);

  it("asks no manager and adds no card while a person has the review, and goes on when the person hands it back", async () => {
    const s = await setup();
    const id = await stuckTask(s.companyId, s.workerId);
    await s.pass(0);
    await s.pass(11);
    const [row] = await h.db.select().from(issueWatchdogs).where(eq(issueWatchdogs.issueId, id));
    await issueService(h.db).update(row!.watchdogIssueId!, { status: "in_review", assigneeAgentId: null, assigneeUserId: person });
    for (const minute of [45, 121, 180]) {
      await s.pass(minute);
      expect((await s.steps(id)).map(step => step.agentId)).toEqual([null, s.workerId]);
      expect((await s.cards()).map(card => card.subject.id)).toEqual([row!.watchdogIssueId]);
    }
    await issueService(h.db).update(row!.watchdogIssueId!, { status: "done" });
    await s.pass(181);
    expect((await s.cards()).map(card => card.subject.id)).toEqual([id]);
  }, 60_000);

  it("shows the stuck task's own card when a person got the review as ordinary work, with no card for it", async () => {
    const s = await setup();
    const id = await stuckTask(s.companyId, s.workerId);
    await s.pass(0);
    await s.pass(11);
    const [row] = await h.db.select().from(issueWatchdogs).where(eq(issueWatchdogs.issueId, id));
    await issueService(h.db).update(row!.watchdogIssueId!, { status: "todo", assigneeAgentId: null, assigneeUserId: person });
    await s.pass(29);
    expect(await s.cards()).toEqual([]);
    await s.pass(31);
    expect((await s.cards()).map(card => card.subject.id)).toEqual([id]);
    expect((await s.steps(id)).map(step => step.agentId)).toEqual([null, s.workerId, null]);
    const [review] = await h.db.select({ status: issues.status, user: issues.assigneeUserId }).from(issues).where(eq(issues.id, row!.watchdogIssueId!));
    expect(review).toEqual({ status: "todo", user: person });
    // The person moves it to review, so it gets a card of its own: one card, not two.
    await issueService(h.db).update(row!.watchdogIssueId!, { status: "in_review" });
    await s.pass(32);
    expect((await s.cards()).map(card => card.subject.id)).toEqual([row!.watchdogIssueId]);
    // Handed back unfinished, the task's own card returns.
    await issueService(h.db).update(row!.watchdogIssueId!, { status: "done" });
    await s.pass(33);
    expect((await s.cards()).map(card => card.subject.id)).toEqual([id]);
  }, 60_000);

  it("switches off company by company, and leaves a watchdog alone that a person saved with the same text", async () => {
    const s = await setup();
    const taken = await stuckTask(s.companyId, s.workerId);
    const ours = await stuckTask(s.companyId, s.workerId, { identifier: "OWN-2" });
    await s.pass(0);
    await s.pass(11);
    await taskWatchdogService(h.db).upsertForIssue(s.companyId, taken, { agentId: s.managerId, instructions: STUCK_TASK_INSTRUCTIONS, actor: { userId: person } });
    const other = await h.seedCompany("OTH");
    const foreign = await h.insertIssue({ companyId: other.companyId, identifier: "OTH-2", title: "Theirs", status: "blocked", assigneeAgentId: other.workerId });
    await h.db.insert(issueWatchdogs).values({ companyId: other.companyId, issueId: foreign, watchdogAgentId: other.workerId,
      instructions: STUCK_TASK_INSTRUCTIONS, createdByUserId: "their-user", updatedByUserId: "their-user" });
    // A watchdog that a person saved with this text counts its review as live work, as every watchdog of a person does.
    const review = (await h.db.select().from(issueWatchdogs).where(eq(issueWatchdogs.issueId, taken)))[0]!.watchdogIssueId!;
    await h.db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, review));
    const [root] = (await issueService(h.db).listBlockerAttentionRoots(s.companyId, { status: "blocked" })).filter(issue => issue.id === taken);
    expect((await issueService(h.db).listBlockerAttention(s.companyId, [root!])).get(taken)).toMatchObject({ blockingTreeLive: true });
    // A second company's own row of this rule survives a pass over the first company alone.
    const foreignOurs = await h.insertIssue({ companyId: other.companyId, identifier: "OTH-3", title: "Ours there", status: "blocked", assigneeAgentId: other.workerId });
    await h.db.insert(issueWatchdogs).values({ companyId: other.companyId, issueId: foreignOurs, watchdogAgentId: other.workerId, instructions: STUCK_TASK_INSTRUCTIONS, status: "waiting" });
    const theirs = async () => (await h.db.select().from(issueWatchdogs).where(eq(issueWatchdogs.issueId, foreign)))[0];
    const before = await theirs();
    await s.pass(12);
    await instanceSettingsService(h.db).updateExperimental({ enableStuckTaskQuietPeriod: false });
    await s.pass(13);
    const watch = async (issueId: string) => (await h.db.select().from(issueWatchdogs).where(eq(issueWatchdogs.issueId, issueId)))[0];
    expect(await watch(taken)).toMatchObject({ status: "active", watchdogAgentId: s.managerId, updatedByUserId: person });
    expect(await watch(ours)).toMatchObject({ status: "disabled", updatedByUserId: null });
    expect(await theirs()).toEqual(before);
    expect((await h.db.select().from(issueWatchdogs).where(eq(issueWatchdogs.issueId, foreignOurs)))[0]!.status).toBe("waiting");
  }, 60_000);

  it("never touches a watchdog that someone switched off, its own included, and shows today's card there", async () => {
    const s = await setup();
    const theirs = await stuckTask(s.companyId, s.workerId);
    await h.db.insert(issueWatchdogs).values({ companyId: s.companyId, issueId: theirs, watchdogAgentId: s.managerId,
      instructions: "Check the proof. token=abc", status: "disabled", createdByUserId: person });
    const ours = await stuckTask(s.companyId, s.workerId, { identifier: "OWN-1" });
    const watch = async (issueId: string) => (await h.db.select().from(issueWatchdogs).where(eq(issueWatchdogs.issueId, issueId)))[0];
    const before = await watch(theirs);
    await s.pass(0);
    await s.pass(11);
    expect((await s.cards()).map(card => card.subject.id)).toEqual([theirs]);
    await taskWatchdogService(h.db).disableForIssue(s.companyId, ours, { userId: person });
    await s.pass(12);
    await s.pass(45);
    expect(await watch(theirs)).toEqual(before);
    expect(await s.steps(theirs)).toEqual([]);
    expect(await watch(ours)).toMatchObject({ status: "disabled", updatedByUserId: person });
    expect((await s.steps(ours)).map(step => step.action)).toEqual(["issue.stuck_started", "issue.stuck_agent_asked"]);
    expect((await s.cards()).map(card => card.subject.id).sort()).toEqual([theirs, ours].sort());
  }, 60_000);

  it("keeps a watched board hold where it was, and counts only this company's own reviews", async () => {
    const s = await setup();
    const held = await stuckTask(s.companyId, s.workerId, { identifier: "HLD-2" });
    await h.db.insert(issueWatchdogs).values({ companyId: s.companyId, issueId: held, watchdogAgentId: s.managerId, instructions: "Watch this.",
      createdByUserId: person });
    await h.db.insert(issueRecoveryActions).values({ companyId: s.companyId, sourceIssueId: held, kind: "active_run_watchdog", status: "active",
      ownerType: "board", cause: "native_continuation_requires_reconciliation", fingerprint: "hold-2", evidence: {}, nextAction: "Press Retry." });
    // Another company's watchdog row that points at this company's review task changes nothing here.
    const parent = await stuckTask(s.companyId, s.workerId, { identifier: "PAR-1" });
    const child = await stuckTask(s.companyId, s.managerId, { identifier: "CHD-1", status: "in_progress", parentId: parent,
      originKind: "task_watchdog", originId: parent });
    const other = await h.seedCompany("OTH");
    const foreign = await h.insertIssue({ companyId: other.companyId, identifier: "OTH-1", title: "Theirs", status: "todo" });
    await h.db.insert(issueWatchdogs).values({ companyId: other.companyId, issueId: foreign, watchdogAgentId: other.workerId,
      instructions: STUCK_TASK_INSTRUCTIONS, watchdogIssueId: child });
    await s.pass(0);
    expect((await s.cards()).filter(card => card.sourceKind === "recovery_action")).toEqual([]);
    expect(await s.steps(parent)).toEqual([]);
  }, 60_000);

  it("leaves a task alone that has a watchdog from someone else, with today's card", async () => {
    const s = await setup();
    const id = await stuckTask(s.companyId, s.workerId);
    await h.db.insert(issueWatchdogs).values({ companyId: s.companyId, issueId: id, watchdogAgentId: s.managerId, instructions: "Check the proof.",
      createdByUserId: person });
    await s.pass(0);
    expect((await s.steps(id))).toEqual([]);
    const [row] = await h.db.select().from(issueWatchdogs).where(eq(issueWatchdogs.issueId, id));
    expect(row).toMatchObject({ watchdogAgentId: s.managerId, instructions: "Check the proof.", status: "active" });
    await issueService(h.db).update(row!.watchdogIssueId!, { status: "done" });
    expect((await s.cards()).map(card => card.subject.id)).toEqual([id]);
  }, 60_000);

  it("asks about the parked blocker itself, not about the task that waits on it", async () => {
    const s = await setup();
    const waiting = await stuckTask(s.companyId, s.workerId, { identifier: "WTG-3" });
    const parked = await stuckTask(s.companyId, s.managerId, { identifier: "BLG-1", status: "backlog" });
    await h.db.insert(issueRelations).values({ companyId: s.companyId, issueId: parked, relatedIssueId: waiting, type: "blocks" });
    await s.pass(0);
    await s.pass(11);
    expect(await s.finishReview(parked)).toMatchObject({ watchdogAgentId: s.managerId, watchdogIssueId: expect.any(String) });
    expect(await s.cards()).toEqual([]);
    await s.pass(31);
    expect((await s.steps(waiting)).map(step => step.action)).toEqual(["issue.stuck_started"]);
    expect(await s.cards()).toMatchObject([{ subject: { id: parked }, whyNow: STUCK_TASK_CARD_REASON }]);
  }, 60_000);

  it.each(["someone else", "the task's own agent", "someone else while no agent has the task"])("reaches a person when the parked blocker is replaced every ten minutes by %s", async who => {
    const s = await setup(true, false);
    const waiting = await stuckTask(s.companyId, s.workerId, { identifier: "WTG-7", ...(who.endsWith("has the task") ? { assigneeAgentId: null } : {}) });
    let end = "";
    const replace = async (round: number) => {
      const own = who !== "the task's own agent" ? null : (await h.db.insert(heartbeatRuns).values({ companyId: s.companyId, agentId: s.workerId, issueId: waiting,
        scopeKind: "issue", status: "running", contextSnapshot: { issueId: waiting }, startedAt: new Date() }).returning())[0]!;
      // A pass sees the task while its agent works on it.
      if (own) await s.later(0);
      const old = end;
      end = await stuckTask(s.companyId, s.managerId, { identifier: `BLG-${round + 2}`, status: "backlog" });
      await issueService(h.db).update(waiting, { blockedByIssueIds: [end] });
      if (old) await issueService(h.db).update(old, { status: "cancelled" });
      if (own) await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, own.id));
    };
    await replace(0);
    await s.later(0);
    for (const round of [1, 2]) {
      await s.later(9);
      await replace(round);
      await s.later(1);
      expect(await s.cards()).toEqual([]);
    }
    await s.later(9);
    expect(await s.cards()).toEqual([]);
    await s.later(2);
    // One card, for the blocker of this moment, dated from when the waiting task got stuck.
    const [card, ...more] = await s.cards();
    expect(more).toEqual([]);
    expect(card).toMatchObject({ subject: { id: end }, whyNow: STUCK_TASK_CARD_REASON });
    expect(Date.now() - Date.parse(card!.activityAt)).toBeGreaterThan(30 * MINUTE);
    await replace(3);
    await s.later(1);
    expect((await s.cards()).map(item => item.subject.id)).toEqual([end]);
  }, 60_000);

  it("asks only about the blocker of the moment, and reaches a person after two hours when none lasts long enough", async () => {
    const s = await setup();
    // Asked about itself first. Then it waits for another task.
    const waiting = await stuckTask(s.companyId, s.workerId, { identifier: "WTG-9" });
    await s.later(0);
    await s.later(11);
    const [asked] = await h.db.select().from(issueWatchdogs).where(eq(issueWatchdogs.issueId, waiting));
    expect(asked).toMatchObject({ status: "active", watchdogIssueId: expect.any(String) });
    const ends: string[] = [];
    const replace = async () => {
      const old = ends.at(-1);
      ends.push(await stuckTask(s.companyId, s.managerId, { identifier: `BLH-${ends.length + 2}`, status: "backlog" }));
      await issueService(h.db).update(waiting, { blockedByIssueIds: [ends.at(-1)!] });
      if (old) await issueService(h.db).update(old, { status: "cancelled" });
    };
    // The asked agent's answer: this waits for that.
    await issueService(h.db).update(asked!.watchdogIssueId!, { status: "done" });
    for (let round = 0; round < 12; round += 1) {
      await replace();
      await s.later(0);
      expect(await s.cards()).toEqual([]);
      await s.later(9);
    }
    await s.later(2);
    expect((await s.cards()).map(card => card.subject.id)).toEqual([ends.at(-1)]);
    expect((await s.steps(waiting)).map(step => step.action)).toEqual(["issue.stuck_started", "issue.stuck_agent_asked", "issue.stuck_person_asked"]);
    for (const id of ends) expect((await s.steps(id)).map(step => step.action)).not.toContain("issue.stuck_person_asked");
  }, 60_000);

  it("starts a new count for a task that fails after the blocker it waited on was finished", async () => {
    const s = await setup(true, false);
    const waiting = await stuckTask(s.companyId, s.workerId, { identifier: "WTG-8" });
    const parked = await stuckTask(s.companyId, s.managerId, { identifier: "BLG-9", status: "backlog" });
    await issueService(h.db).update(waiting, { blockedByIssueIds: [parked] });
    await s.later(0);
    await s.later(25);
    await issueService(h.db).update(parked, { status: "in_progress" });
    const [run] = await h.db.insert(heartbeatRuns).values({ companyId: s.companyId, agentId: s.managerId, issueId: parked, scopeKind: "issue",
      status: "running", contextSnapshot: { issueId: parked }, startedAt: new Date() }).returning();
    await s.later(1);
    await h.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
    await issueService(h.db).update(parked, { status: "done" });
    await issueService(h.db).update(waiting, { status: "in_progress" });
    await s.later(5);
    await issueService(h.db).update(waiting, { status: "blocked" });
    for (const minutes of [1, 28]) {
      await s.later(minutes);
      expect(await s.cards()).toEqual([]);
    }
    await s.later(3);
    expect((await s.cards()).map(card => card.subject.id)).toEqual([waiting]);
  }, 60_000);

  it("shows a request that an agent wrote over Paperclip's own block at once", async () => {
    const s = await setup(true, false);
    await s.pass(0);
    const action = "Check the failed run, then Retry the task.";
    const id = await stuckTask(s.companyId, s.workerId, { blockedTransitionAt: new Date(), unblockDescriptor: { owner: "board", action } });
    const decision = await platformDecision(s.companyId, id, s.workerId, randomUUID(), "native_run_failed_continuation_exhausted", action);
    await h.db.update(issues).set({ lastStatusDecisionId: decision }).where(eq(issues.id, id));
    await s.pass(1);
    expect(await s.cards()).toEqual([]);
    await issueService(h.db).update(id, { status: "blocked", unblockDescriptor: { owner: "board", action: "Sign in to the bank." } });
    expect(await s.cards()).toMatchObject([{ subject: { id }, whyNow: "Sign in to the bank." }]);
    await s.pass(2);
    expect(await s.cards()).toMatchObject([{ subject: { id }, whyNow: "Sign in to the bank." }]);
  }, 60_000);

  it("shows every card again when it is switched off while a pass is under way", async () => {
    const s = await setup(true, false);
    const id = await stuckTask(s.companyId, s.workerId);
    const settings = instanceSettingsService(h.db);
    const server = () => stuckTaskAgentsFirst(h.db, { settings: async reader => {
      const flags = await settings.getExperimentalReadOnly(reader);
      return { enabled: flags.enableStuckTaskQuietPeriod, askAgents: flags.enableAgentsFirstStuckTasks };
    } });
    // Hold the pass at its first step, switch off, let another server clean up, then let the pass go on.
    let pass: Promise<void>;
    await h.db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(hashtext(${`stuck-task:${id}`}))`);
      pass = server().reconcile({ companyId: s.companyId });
      for (let waiting = 0; !waiting;) {
        [waiting] = (await h.db.execute<{ n: number }>(sql`select count(*)::int as n from pg_locks where locktype = 'advisory' and not granted`)).map(row => row.n) as [number];
      }
      await settings.updateExperimental({ enableStuckTaskQuietPeriod: false });
      expect(await server().runDue()).toBeNull();
    });
    await pass!;
    expect((await s.cards()).map(card => card.subject.id)).toEqual([id]);
    expect(await h.db.select().from(issueWatchdogs).where(and(eq(issueWatchdogs.issueId, id), eq(issueWatchdogs.status, "waiting")))).toEqual([]);
    // Switched on again: a server that still read "off" does not undo the new pass.
    await settings.updateExperimental({ enableStuckTaskQuietPeriod: true });
    await server().reconcile({ companyId: s.companyId });
    await stuckTaskAgentsFirst(h.db, { settings: async reader => ({ enabled: Boolean(reader) && (await settings.getExperimentalReadOnly(reader)).enableStuckTaskQuietPeriod,
      askAgents: false }) }).runDue();
    expect(await s.cards()).toEqual([]);
  }, 60_000);

  // The times are those of a real task whose sandbox was refused again and again. Each refusal makes a new board hold.
  // Paperclip repeats the task by itself and has saved when.
  it.each([
    { name: "gets its sandbox in the end", stops: [0, 3.6, 7.2, 11.2, 22.9, 34.3], repeats: [1.5, 5.1, 9.1, 17.1, 32.1, 47.1], end: 60, card: null },
    { name: "is not repeated any more", stops: [0, 3.6, 7.2, 11.2], repeats: [1.5, 5.1, 9.1], end: 40, card: 30 },
    { name: "is refused for hours", stops: [0, ...Array.from({ length: 9 }, (_, i) => 15 * i + 17)], repeats: Array.from({ length: 9 }, (_, i) => 15 * i + 15), end: 122, card: 120 },
  ])("counts a refused sandbox from the first stop, and leaves it to Paperclip while it repeats: a task that $name", async ({ stops, repeats, end, card }) => {
    const s = await setup(true, false);
    const id = await stuckTask(s.companyId, s.workerId, { identifier: "BOX-1", status: "in_progress" });
    let run = "", hold = "";
    const start = async () => {
      run = (await h.db.insert(heartbeatRuns).values({ companyId: s.companyId, agentId: s.workerId, issueId: id, scopeKind: "issue",
        status: "running", contextSnapshot: { issueId: id }, startedAt: new Date() }).returning())[0]!.id;
    };
    const refuse = async (at: number) => {
      await h.db.update(heartbeatRuns).set({ status: "failed", errorCode: "setup_failed", finishedAt: new Date(),
        resultJson: { stopReason: "adapter_failed", failureCause: "lease_acquire_failed", executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } })
        .where(eq(heartbeatRuns.id, run));
      hold = (await h.db.insert(issueRecoveryActions).values({ companyId: s.companyId, sourceIssueId: id, kind: "stranded_assigned_issue", status: "active",
        ownerType: "board", cause: "stranded_assigned_issue", fingerprint: `refused-${at}`, returnOwnerAgentId: s.workerId, evidence: { latestRunId: run },
        nextAction: "Press Retry to start it again from the saved work." }).returning())[0]!.id;
      await issueService(h.db).update(id, { status: "blocked" });
      const next = repeats.find(time => time > at);
      if (next) await h.db.insert(issueRecoveryDeferrals).values({ companyId: s.companyId, issueId: id, queue: "assigned-work-invariant",
        dueAt: new Date(Date.now() + (next - at) * MINUTE) });
    };
    const repeat = async () => {
      await h.db.delete(issueRecoveryDeferrals).where(eq(issueRecoveryDeferrals.issueId, id));
      await h.db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date() }).where(eq(issueRecoveryActions.id, hold));
      await issueService(h.db).update(id, { status: "in_progress" });
      await start();
    };
    await start();
    await s.pass(0);
    // One pass a minute as on a server, coarser for the long case, and one soon after each stop.
    const passes = [...Array.from({ length: end }, (_, i) => i + 0.5).filter(at => end < 100 || at > 112 || at % 5 === 0.5), ...stops.map(at => at + 0.01)];
    const events = [...stops.map(at => ({ at, act: () => refuse(at) })), ...repeats.map(at => ({ at, act: repeat })),
      ...passes.map(at => ({ at, act: undefined }))].sort((a, b) => a.at - b.at);
    const seen: Array<[number, number]> = [];
    let clock = 0;
    for (const { at, act } of events) {
      await s.later(at - clock);
      clock = at;
      await act?.();
      seen.push([at, (await s.cards()).length]);
    }
    const first = seen.find(([, cards]) => cards)?.[0] ?? null;
    if (card === null) expect(first).toBeNull();
    else {
      expect(first).toBeGreaterThanOrEqual(card);
      // In the long case the task is just being repeated at 120 minutes, and stops again at 122.
      expect(first).toBeLessThanOrEqual(card + 2);
      expect((await s.cards()).map(item => item.sourceKind)).toEqual(["recovery_action"]);
    }
    if (card === 30) expect(seen.filter(([at, cards]) => at >= first! && cards !== 1)).toEqual([]);
    expect((await s.steps(id)).filter(step => step.action === "issue.stuck_started")).toHaveLength(1);
  }, 120_000);

  it("runs one pass for all servers, and leaves the database alone while it is off", async () => {
    const s = await setup();
    const id = await stuckTask(s.companyId, s.workerId);
    const settings = instanceSettingsService(h.db);
    const server = () => stuckTaskAgentsFirst(h.db, { settings: async reader => {
      const flags = await settings.getExperimentalReadOnly(reader);
      return { enabled: flags.enableStuckTaskQuietPeriod, askAgents: flags.enableAgentsFirstStuckTasks };
    } });
    const due = await Promise.all([server().runDue(), server().runDue(), server().runDue()]);
    for (const at of due) expect(at).toBeGreaterThan(Date.now());
    expect((await s.steps(id)).map(step => step.action)).toEqual(["issue.stuck_started"]);
    expect(await s.cards()).toEqual([]);
    await settings.updateExperimental({ enableStuckTaskQuietPeriod: false });
    // Null: no next pass. The setting's own signal starts it again.
    expect(await server().runDue()).toBeNull();
    expect((await s.cards()).map(card => card.subject.id)).toEqual([id]);
    const [row] = await h.db.select().from(issueWatchdogs).where(eq(issueWatchdogs.issueId, id));
    expect(row!.status).toBe("disabled");
  }, 60_000);

  it("holds the card back for 30 minutes and asks nobody while only the quiet period is on", async () => {
    const s = await setup(true, false);
    const id = await stuckTask(s.companyId, s.workerId);
    for (const minute of [0, 11, 29]) {
      await s.pass(minute);
      expect(await s.cards()).toEqual([]);
    }
    await s.pass(31);
    expect((await s.cards()).map(card => card.subject.id)).toEqual([id]);
    expect((await s.steps(id)).map(step => step.action)).toEqual(["issue.stuck_started", "issue.stuck_person_asked"]);
    // Switched off, the next pass opens the feed again, also for a task that only just got stuck.
    const fresh = await stuckTask(s.companyId, s.workerId, { identifier: "NEW-1" });
    await s.pass(32);
    expect((await s.cards()).map(card => card.subject.id)).toEqual([id]);
    await instanceSettingsService(h.db).updateExperimental({ enableStuckTaskQuietPeriod: false });
    await s.pass(33);
    expect((await s.cards()).map(card => card.subject.id).sort()).toEqual([id, fresh].sort());
  }, 60_000);

  it("shows a question and an agent's named block at once, and asks no agent about them", async () => {
    const s = await setup();
    const question = await stuckTask(s.companyId, s.workerId, { identifier: "ASK-1" });
    await h.db.insert(issueThreadInteractions).values({ companyId: s.companyId, issueId: question, kind: "ask_user_questions", status: "pending",
      continuationPolicy: "wake_assignee", createdByAgentId: s.workerId, payload: { version: 1, questions: [{ id: "q", prompt: "Which one?",
        selectionMode: "single", options: [{ id: "a", label: "A" }, { id: "b", label: "B" }] }] } });
    const named = await stuckTask(s.companyId, s.workerId, { identifier: "NAM-1", blockedTransitionAt: new Date(),
      unblockDescriptor: { owner: { userId: person }, action: "Sign in to the bank." } });
    await s.pass(0);
    const cards = await s.cards();
    expect(cards.map(card => card.sourceKind).sort()).toEqual(["blocker_attention", "issue_thread_interaction"]);
    expect(cards.find(card => card.sourceKind === "blocker_attention")!.subject.id).toBe(named);
    await s.pass(12);
    expect(await s.steps(question)).toEqual([]);
    expect(await s.steps(named)).toEqual([]);
  }, 60_000);

  it("leaves a blocker with a booked check alone, and asks an agent about a blocked task whose check cannot fire", async () => {
    const s = await setup();
    const check = new Date(Date.now() + 8 * 24 * 60 * MINUTE);
    const booked = { executionPolicy: { monitor: { nextCheckAt: check.toISOString(), notes: "Look again", scheduledBy: "assignee" } },
      monitorNextCheckAt: check, monitorScheduledBy: "assignee" };
    const waiting = await stuckTask(s.companyId, s.workerId, { identifier: "WTG-1" });
    const blocker = await stuckTask(s.companyId, s.managerId, { identifier: "RVW-1", status: "in_review" });
    await h.db.update(issues).set(booked).where(eq(issues.id, blocker));
    await h.db.insert(issueRelations).values({ companyId: s.companyId, issueId: blocker, relatedIssueId: waiting, type: "blocks" });
    const parked = await stuckTask(s.companyId, s.workerId, { identifier: "PRK-1" });
    await h.db.update(issues).set(booked).where(eq(issues.id, parked));
    await s.pass(0);
    await s.pass(11);
    expect(await s.cards()).toEqual([]);
    expect([...await s.steps(waiting), ...await s.steps(blocker)]).toEqual([]);
    expect((await s.steps(parked)).map(step => step.action)).toEqual(["issue.stuck_started", "issue.stuck_agent_asked"]);
  }, 60_000);

  it.each(["native_run_failed_continuation_exhausted", "provider_policy_refusal"])(
    "holds back the block Paperclip wrote after a failed run (%s), and never names a finished blocker", async (reasonCode) => {
    const s = await setup();
    await s.pass(0);
    const action = "Check the failed run, then Retry the task.";
    const id = await stuckTask(s.companyId, s.workerId, { blockedTransitionAt: new Date(),
      unblockDescriptor: { owner: "board", action } });
    const done = await stuckTask(s.companyId, s.managerId, { identifier: "FIN-1", status: "done" });
    await h.db.insert(issueRelations).values({ companyId: s.companyId, issueId: done, relatedIssueId: id, type: "blocks" });
    // Declared by an agent: at once, and without the finished blocker.
    const [declared] = await s.cards();
    expect(declared).toMatchObject({ subject: { id }, detail: { blockingIssue: null } });
    const decisionId = randomUUID();
    const inserted = await platformDecision(s.companyId, id, s.workerId, decisionId, reasonCode, action);
    await h.db.update(issues).set({ lastStatusDecisionId: inserted }).where(eq(issues.id, id));
    expect(await s.cards()).toEqual([]);
    await s.pass(0);
    await s.pass(11);
    expect((await s.steps(id)).map(step => step.action)).toEqual(["issue.stuck_started", "issue.stuck_agent_asked"]);
  }, 60_000);

  async function succeed(companyId: string, agentId: string, issueId: string) {
    await h.db.insert(heartbeatRuns).values({ companyId, agentId, issueId, scopeKind: "issue", status: "succeeded",
      contextSnapshot: { issueId }, finishedAt: new Date(Date.now() + 1_000) });
  }

  /** The saved decision of a run that failed twice: the block is Paperclip's, not an agent's. */
  async function platformDecision(companyId: string, issueId: string, agentId: string, id: string, reasonCode: string, action: string) {
    const contractId = randomUUID(), runId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID();
    await h.db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "fixture", risk: "standard", completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: {}, canonicalSha256: "a".repeat(64), createdByActorType: "system",
      createdByActorId: "test" });
    await h.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, status: "failed",
      runtimeMode: "native", completionContractId: contractId, errorCode: "adapter_failed", finishedAt: new Date() });
    await h.db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
      serverFingerprint: resultId, schemaStatus: "accepted", resultJson: { terminal: { runTerminalState: "failed" } }, canonicalSha256: "b".repeat(64) });
    await h.db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId, contractId, resultId, triggerKind: "native_result",
      triggerActorCompanyId: companyId, priorIssueStatus: "in_progress", priorStatusVersion: 0, policyVersion: "fixture", assessmentJson: {},
      inputDigest: assessmentId });
    await h.db.insert(statusDecisions).values({ id, companyId, issueId, runId, assessmentId, decisionVersion: 1, policyVersion: "fixture",
      fromStatus: "in_progress", toStatus: "blocked", reasonCode, decisionJson: { unblockDescriptor: { owner: "board", action } },
      decisionDigest: id, applicationState: "applied", appliedAt: new Date() });
    return id;
  }
});
