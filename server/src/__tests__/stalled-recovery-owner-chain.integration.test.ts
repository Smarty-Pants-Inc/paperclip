import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  agentWakeupRequests,
  authUsers,
  channelAccessMembers,
  channels,
  companies,
  projectAccessMembers,
  projects,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
  userCompanyPreferences,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { attentionRoutes } from "../routes/attention.js";
import { heartbeatService } from "../services/heartbeat.js";
import { prepareHeartbeatTaskContext } from "../services/heartbeat/task-context.js";
import { issueService } from "../services/issues.js";
import { handoffTask } from "../services/headless-task-workflows.js";
import { ensureChannel } from "../services/headless-channel-write-helpers.js";
import { projectService } from "../services/projects.js";
import { terminalizeLegacyExecution } from "../services/legacy-execution-recovery.js";
import { wakeWaitersOfStalledIssues, type BlockerStallWakeup } from "../services/recovery/blocker-stall-wakeups.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

/**
 * When saved-work recovery gives up, the writer stores the board's hold as
 * resolved with outcome blocked and the task stays blocked. The stall sweep
 * wakes the agents waiting on that task (its parent, the tasks it blocks), but a
 * task nobody waits on wakes nobody. Such a task should go to an agent in the
 * company's own recovery-owner order (the assignee's managers first), on a
 * recovery task that agent holds, never to the stuck assignee, and never to a
 * person's own chat assistant.
 */
suite("a spent saved-work recovery that nobody waits on", () => {
  const PERSON = "owner-chain-person";
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-stalled-owner-chain-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: PERSON, name: "Person", email: "person@owner-chain.example.invalid",
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);

  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  let seq = 0;
  /** A company whose worker reports up the given chain of agents (nearest manager first). */
  async function company(chain: string[]) {
    seq += 1;
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: `Owner chain ${seq}`, issuePrefix: `OC${seq}`,
      requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: PERSON,
      status: "active", membershipRole: "owner" });
    const ids = Object.fromEntries(["worker", ...chain].map((name) => [name, randomUUID()]));
    const order = ["worker", ...chain];
    // Insert from the top so each agent's manager exists first.
    for (const name of [...order].reverse()) {
      const index = order.indexOf(name);
      await db.insert(agents).values({ id: ids[name]!, companyId, name, role: "engineer", status: "idle",
        adapterType: "codex_local", adapterConfig: {}, runtimeConfig: {}, permissions: {},
        reportsTo: index + 1 < order.length ? ids[order[index + 1]!]! : null });
    }
    return { companyId, ids };
  }

  /** The worker's run failed and its saved files could not be restored; the real writer records the spent hold. */
  async function spentRecovery(companyId: string, workerId: string, task: Partial<typeof issues.$inferInsert> = {},
    options: { existing?: boolean } = {}) {
    const issueId = task.id ?? randomUUID(), runId = randomUUID();
    if (options.existing) {
      await db.update(issues).set({ status: "blocked", assigneeAgentId: workerId, statusVersion: 3 }).where(eq(issues.id, issueId));
    } else {
      await db.insert(issues).values({ id: issueId, companyId, title: "Ship the report", status: "blocked",
        assigneeAgentId: workerId, createdByUserId: PERSON, statusVersion: 3, ...task });
    }
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId,
      invocationSource: "assignment", issueId, status: "running", runtimeMode: "legacy",
      startedAt: new Date(Date.now() - 60_000), nextEventSeq: 1, contextSnapshot: { issueId } }).returning();
    await terminalizeLegacyExecution({ db, run: run!, status: "failed",
      patch: { finishedAt: new Date(), errorCode: "adapter_failed", resultJson: { workspaceRestoreFailure: "restore_failed",
        workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [] } } } });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(hold).toMatchObject({ status: "resolved", outcome: "blocked", ownerType: "board" });
    return { issueId, holdId: hold!.id };
  }

  async function sweep(companyId: string) {
    const heartbeat = heartbeatService(db);
    return wakeWaitersOfStalledIssues(db, heartbeat.wakeup as unknown as BlockerStallWakeup, { companyId });
  }

  const wakesFor = async (agentId: string) => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId));
  /** The open recovery tasks an agent holds for the stalled task (by origin, or under it for privacy). */
  const recoveryTasksFor = async (agentId: string, stalledIssueId: string) =>
    (await db.select().from(issues).where(eq(issues.assigneeAgentId, agentId)))
      .filter((issue) => ["stranded_issue_recovery", "stalled_owner_chain_recovery"].includes(issue.originKind)
        && (issue.originId === stalledIssueId || issue.privacyParentIssueId === stalledIssueId)
        && !["done", "cancelled"].includes(issue.status));

  it("control: a stalled child wakes its parent's agent", async () => {
    const { companyId, ids } = await company(["lead"]);
    const parentId = randomUUID();
    await db.insert(issues).values({ id: parentId, companyId, title: "Quarterly report", status: "in_progress",
      assigneeAgentId: ids.lead!, createdByUserId: PERSON });
    const spent = await spentRecovery(companyId, ids.worker!, { parentId });
    await sweep(companyId);
    const wakes = await wakesFor(ids.lead!);
    expect(wakes.map((wake) => [wake.reason, (wake.payload as Record<string, unknown> | null)?.issueId]))
      .toContainEqual(["issue_blocker_stalled", parentId]);
    expect(spent.issueId).toBeTruthy();
  }, 60_000);

  it("a stalled task nobody waits on goes to the assignee's manager, on a recovery task the manager holds", async () => {
    const { companyId, ids } = await company(["lead"]);
    const spent = await spentRecovery(companyId, ids.worker!);
    await sweep(companyId);

    const wakes = await wakesFor(ids.lead!);
    expect(wakes.length, "the lead is woken").toBeGreaterThan(0);
    const tasks = await recoveryTasksFor(ids.lead!, spent.issueId);
    expect(tasks, "a recovery task for the stalled task, held by the lead").toHaveLength(1);
    expect(wakes.map((wake) => (wake.payload as Record<string, unknown> | null)?.issueId)).toContain(tasks[0]!.id);
    // The stuck assignee is not the one asked to recover it.
    expect(await recoveryTasksFor(ids.worker!, spent.issueId)).toEqual([]);
    // Once per stall: another sweep adds no task and no wake.
    const wakeCount = (await wakesFor(ids.lead!)).length;
    await sweep(companyId);
    expect(await recoveryTasksFor(ids.lead!, spent.issueId)).toHaveLength(1);
    expect((await wakesFor(ids.lead!)).length).toBe(wakeCount);
  }, 60_000);

  it("the fallback goes past a person's own assistant: their primary agent, or a personal dashboard conversation's agent", async () => {
    const { companyId, ids } = await company(["primary", "dashboard", "lead"]);
    // A person's primary agent, the product's own "my assistant".
    await db.insert(userCompanyPreferences).values({ companyId, userId: PERSON, primaryAgentId: ids.primary!,
      primaryAgentInitialized: true });
    // The agent of a person's open dashboard conversation.
    await db.insert(issues).values({ companyId, title: "My dashboard", status: "in_progress", assigneeAgentId: ids.dashboard!,
      createdByUserId: PERSON, originKind: "responsibility_dashboard", originId: PERSON, originFingerprint: "edit" });
    const spent = await spentRecovery(companyId, ids.worker!);
    await sweep(companyId);

    for (const assistant of [ids.primary!, ids.dashboard!]) {
      expect(await recoveryTasksFor(assistant, spent.issueId)).toEqual([]);
      expect(await wakesFor(assistant), "a person's own assistant is not woken").toEqual([]);
    }
    expect(await recoveryTasksFor(ids.lead!, spent.issueId), "the next agent in the chain gets it").toHaveLength(1);
  }, 60_000);

  it("a lead that merely has an ordinary chat with a person is still chosen", async () => {
    const { companyId, ids } = await company(["lead"]);
    await db.insert(issues).values({ companyId, title: "Chat with the lead", status: "in_progress",
      assigneeAgentId: ids.lead!, conversationAgentId: ids.lead!, conversationUserId: PERSON, conversationState: "active",
      createdByUserId: PERSON });
    const spent = await spentRecovery(companyId, ids.worker!);
    await sweep(companyId);

    expect(await recoveryTasksFor(ids.lead!, spent.issueId)).toHaveLength(1);
  }, 60_000);
  it("never hands a private task to an agent that cannot read it", async () => {
    const { companyId, ids } = await company(["lead"]);
    // Only the assignee may read a private task; the lead up the chain may not.
    const spent = await spentRecovery(companyId, ids.worker!, { visibility: "private" });
    await sweep(companyId);

    expect(await recoveryTasksFor(ids.lead!, spent.issueId), "no recovery task reveals the private task").toEqual([]);
    expect(await wakesFor(ids.lead!), "the lead is not woken about it").toEqual([]);
  }, 60_000);

  it("a stall that recurs closes the earlier stall's task and hands the new one, without failing the pass", async () => {
    const { companyId, ids } = await company(["lead"]);
    const spent = await spentRecovery(companyId, ids.worker!);
    await sweep(companyId);
    expect(await recoveryTasksFor(ids.lead!, spent.issueId)).toHaveLength(1);

    // A new failed run on the same task writes a new spent recovery action.
    const runId = randomUUID();
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: ids.worker!,
      invocationSource: "assignment", issueId: spent.issueId, status: "running", runtimeMode: "legacy",
      startedAt: new Date(), nextEventSeq: 1, contextSnapshot: { issueId: spent.issueId } }).returning();
    await terminalizeLegacyExecution({ db, run: run!, status: "failed",
      patch: { finishedAt: new Date(), errorCode: "adapter_failed", resultJson: { workspaceRestoreFailure: "restore_failed",
        workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [] } } } });
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, spent.issueId));
    expect(holds.length, "a second spent recovery action").toBe(2);

    const [first] = await recoveryTasksFor(ids.lead!, spent.issueId);
    const result = await sweep(companyId);
    expect(result.failed).toBe(0);
    // The first stall is over: its task is closed, and the new stall gets one task of its own.
    const open = await recoveryTasksFor(ids.lead!, spent.issueId);
    expect(open).toHaveLength(1);
    expect(open[0]!.id).not.toBe(first!.id);
    expect((await db.select().from(issues).where(eq(issues.id, first!.id)))[0]?.status).toBe("cancelled");
  }, 60_000);

  it("does not write a wake on every pass for an agent that no longer takes wakes", async () => {
    const { companyId, ids } = await company(["lead"]);
    const spent = await spentRecovery(companyId, ids.worker!);
    await sweep(companyId);
    expect(await recoveryTasksFor(ids.lead!, spent.issueId)).toHaveLength(1);
    // The lead is paused and its wake was refused, as the heartbeat records a refusal.
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, ids.lead!));
    await db.update(agentWakeupRequests).set({ status: "skipped" }).where(eq(agentWakeupRequests.agentId, ids.lead!));
    const afterFirst = (await wakesFor(ids.lead!)).length;

    await sweep(companyId);
    await sweep(companyId);
    expect((await wakesFor(ids.lead!)).length, "no new wake row per pass").toBe(afterFirst);
  }, 60_000);
  it("never hands a task under a private parent to an agent that cannot read that parent", async () => {
    const { companyId, ids } = await company(["lead"]);
    // A person's private task, with no agent on it, holds the stalled one.
    const parentId = randomUUID();
    await db.insert(issues).values({ id: parentId, companyId, title: "A person's private plan", status: "in_progress",
      visibility: "private", createdByUserId: PERSON, assigneeUserId: PERSON });
    const spent = await spentRecovery(companyId, ids.worker!, { parentId });
    await sweep(companyId);

    expect(await recoveryTasksFor(ids.lead!, spent.issueId)).toEqual([]);
    expect(await wakesFor(ids.lead!)).toEqual([]);
  }, 60_000);

  it("never hands a person's private automation conversation to another agent", async () => {
    const { companyId, ids } = await company(["lead"]);
    const spent = await spentRecovery(companyId, ids.worker!, { originKind: "automation_conversation",
      responsibleUserId: PERSON });
    await sweep(companyId);

    expect(await recoveryTasksFor(ids.lead!, spent.issueId)).toEqual([]);
    expect(await wakesFor(ids.lead!)).toEqual([]);
  }, 60_000);

  it("does not wake the agent again once it may no longer read the stalled task", async () => {
    const { companyId, ids } = await company(["lead"]);
    const spent = await spentRecovery(companyId, ids.worker!);
    await sweep(companyId);
    expect(await recoveryTasksFor(ids.lead!, spent.issueId)).toHaveLength(1);
    // The first wake was refused over ten minutes ago, and the task has since become private.
    await db.update(agentWakeupRequests).set({ status: "skipped", requestedAt: new Date(Date.now() - 11 * 60_000) })
      .where(eq(agentWakeupRequests.agentId, ids.lead!));
    await db.update(issues).set({ visibility: "private" }).where(eq(issues.id, spent.issueId));
    const before = (await wakesFor(ids.lead!)).length;

    await sweep(companyId);
    expect((await wakesFor(ids.lead!)).length, "no wake for an agent that may not read it").toBe(before);
  }, 60_000);
  it("keeps a task's text from the agent once the person makes it private after the hand-off", async () => {
    const { companyId, ids } = await company(["lead"]);
    const app = (actor: Record<string, unknown>) => {
      const instance = express();
      instance.use(express.json());
      instance.use((req, _res, next) => { (req as any).actor = actor; next(); });
      instance.use("/api", issueRoutes(db, {} as never));
      instance.use(errorHandler);
      return instance;
    };
    const lead = { type: "agent", source: "agent_jwt", companyId, agentId: ids.lead!, onBehalfOfUserId: null,
      onBehalfOfMemberships: [] };
    // A person's ordinary task, worked by the worker.
    const sourceId = randomUUID();
    const spent = await spentRecovery(companyId, ids.worker!, { id: sourceId, identifier: "PRV-7", title: "Merger plan ALPHA",
      description: "Board-only numbers" });
    await sweep(companyId);
    const [task] = await recoveryTasksFor(ids.lead!, spent.issueId);
    expect(task, "the lead, who may read the task, is handed its recovery").toBeTruthy();

    // The person makes the task private, which the lead may not read, and rewrites it.
    await db.update(issues).set({ visibility: "private", privacyRootIssueId: sourceId, responsibleUserId: PERSON,
      title: "Merger plan BRAVO", description: "New board-only numbers" }).where(eq(issues.id, spent.issueId));

    const secrets = ["PRV-7", "Merger plan", "board-only numbers", "Board-only numbers"];
    const leaks = (text: string) => secrets.filter((secret) => text.includes(secret));
    const read = await request(app(lead)).get(`/api/issues/${task!.id}`);
    expect(leaks(JSON.stringify(read.body)), "the recovery task's read").toEqual([]);
    const context = await request(app(lead)).get(`/api/issues/${task!.id}/heartbeat-context`);
    expect(leaks(JSON.stringify(context.body)), "the heartbeat context").toEqual([]);

    // The ordinary stranded-assignment dispatch builds the lead's prompt for its task.
    await db.update(agentWakeupRequests).set({ status: "skipped" }).where(eq(agentWakeupRequests.agentId, ids.lead!));
    await heartbeatService(db).checkAssignedWorkInvariant({ companyId, issueId: task!.id });
    const [run] = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, ids.lead!)))
      .filter((row) => (row.contextSnapshot as Record<string, unknown> | null)?.issueId === task!.id);
    const runRow = run ?? (await db.insert(heartbeatRuns).values({ companyId, agentId: ids.lead!, invocationSource: "assignment",
      issueId: task!.id, status: "running", contextSnapshot: { issueId: task!.id, wakeReason: "issue_assigned" } }).returning())[0]!;
    const [agent] = await db.select().from(agents).where(eq(agents.id, ids.lead!));
    const [taskRow] = await db.select().from(issues).where(eq(issues.id, task!.id));
    const promptContext: Record<string, unknown> = { ...(runRow.contextSnapshot as Record<string, unknown>) };
    const prepared = await prepareHeartbeatTaskContext(db, { run: runRow, agent: agent!,
      task: { issueRef: taskRow as never, issueContext: taskRow as never, context: promptContext, taskSession: null },
      policy: { trustPreset: { kind: "standard" } as never, experimentalInstanceSettings: {} as never, recovering: false },
      services: { issuesSvc: issueService(db), getPinnedSkillTestContext: async () => null } });
    expect(leaks(JSON.stringify(promptContext)) , "the task prompt").toEqual([]);
    expect(leaks(JSON.stringify(prepared.paperclipWakePayload ?? {})), "the wake payload").toEqual([]);
  }, 60_000);
  it("hands over a detached, neutral recovery task that names its source only to those who may read it", async () => {
    const OTHER = "owner-chain-other-person";
    await db.insert(authUsers).values({ id: OTHER, name: "Other", email: "other@owner-chain.example.invalid",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    const { companyId, ids } = await company(["lead"]);
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: OTHER,
      status: "active", membershipRole: "member" });
    const app = (actor: Record<string, unknown>) => {
      const instance = express();
      instance.use(express.json());
      instance.use((req, _res, next) => { (req as any).actor = actor; next(); });
      instance.use("/api", issueRoutes(db, {} as never));
      instance.use(errorHandler);
      return instance;
    };
    const person = { type: "board", source: "session", userId: PERSON, companyIds: [companyId], isInstanceAdmin: false };
    const other = { type: "board", source: "session", userId: OTHER, companyIds: [companyId], isInstanceAdmin: false };
    const lead = { type: "agent", source: "agent_jwt", companyId, agentId: ids.lead!, onBehalfOfUserId: null,
      onBehalfOfMemberships: [] };
    const sourceId = randomUUID();
    const spent = await spentRecovery(companyId, ids.worker!, { id: sourceId, identifier: "PRV-8", title: "Acquisition target" });
    const ownerView = async () => ((await request(app(person)).get(`/api/companies/${companyId}/issues?includeBlockedInboxAttention=true`))
      .body as Array<{ id: string; blockedInboxAttention?: Record<string, unknown> }>).find((issue) => issue.id === spent.issueId);
    const before = await ownerView();
    expect(before, "the person sees the stalled task").toBeTruthy();
    await sweep(companyId);
    const [task] = await recoveryTasksFor(ids.lead!, spent.issueId);
    expect(task, "handed to the lead").toBeTruthy();
    // The person then makes the stalled task private.
    await db.update(issues).set({ visibility: "private", privacyRootIssueId: sourceId, responsibleUserId: PERSON })
      .where(eq(issues.id, sourceId));

    // (d) Detached, neutral, ordinary visibility, and no responsible person: its runs act as the agent alone.
    expect(task).toMatchObject({ parentId: null, privacyParentIssueId: spent.issueId, originId: null, originIssueId: null,
      responsibleUserId: null, title: "Recover a stalled task" });
    expect(`${task!.title} ${task!.description}`).not.toMatch(/PRV-8|Acquisition target/);

    // (c) Its agent, who may no longer read the source, no longer reads it either.
    const read = await request(app(lead)).get(`/api/issues/${task!.id}`);
    expect(read.status).not.toBe(200);

    // (a) Another person no longer sees the recovery task at all: it is in the private source's
    // privacy tree. The task's person sees the source named on it, as today.
    const list = async (actor: Record<string, unknown>) => {
      const res = await request(app(actor)).get(`/api/companies/${companyId}/issues?includeBlockedInboxAttention=true`);
      expect(res.status).toBe(200);
      return res.body as Array<{ id: string; blockedInboxAttention?: { sourceIssue?: { id: string } | null } }>;
    };
    const otherList = await list(other);
    expect(otherList.find((issue) => issue.id === task!.id), "hidden with its private source").toBeUndefined();
    expect(JSON.stringify(otherList)).not.toMatch(/PRV-8|Acquisition target/);
    expect(JSON.stringify(otherList)).not.toContain(spent.issueId);
    const ownerRow = (await list(person)).find((issue) => issue.id === task!.id);
    expect(ownerRow?.blockedInboxAttention?.sourceIssue?.id).toBe(spent.issueId);

    // (b) Before the hand-off the person was asked to act on the stalled task; once an agent holds
    // its recovery task, the Blocked view no longer asks.
    expect(before?.blockedInboxAttention).toMatchObject({ reason: "blocked_chain_stalled" });
    const after = await ownerView();
    expect(after?.blockedInboxAttention ?? null).toBeNull();
  }, 60_000);

  it("never lets another person find a private source by searching the Blocked view", async () => {
    const OTHER = "owner-chain-searching-person";
    await db.insert(authUsers).values({ id: OTHER, name: "Searcher", email: "searcher@owner-chain.example.invalid",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    const { companyId, ids } = await company(["lead"]);
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: OTHER,
      status: "active", membershipRole: "member" });
    const app = (actor: Record<string, unknown>) => {
      const instance = express();
      instance.use(express.json());
      instance.use((req, _res, next) => { (req as any).actor = actor; next(); });
      instance.use("/api", issueRoutes(db, {} as never));
      instance.use(errorHandler);
      return instance;
    };
    const person = { type: "board", source: "session", userId: PERSON, companyIds: [companyId], isInstanceAdmin: false };
    const other = { type: "board", source: "session", userId: OTHER, companyIds: [companyId], isInstanceAdmin: false };
    const sourceId = randomUUID();
    const spent = await spentRecovery(companyId, ids.worker!, { id: sourceId, title: "Quarterly zebra review" });
    await sweep(companyId);
    const [task] = await recoveryTasksFor(ids.lead!, spent.issueId);
    expect(task, "handed while the task was ordinary").toBeTruthy();
    // The person then makes the stalled task private.
    await db.update(issues).set({ visibility: "private", privacyRootIssueId: sourceId, responsibleUserId: PERSON })
      .where(eq(issues.id, sourceId));

    const search = async (actor: Record<string, unknown>, word: string) => {
      const list = await request(app(actor)).get(`/api/companies/${companyId}/issues?attention=blocked&q=${word}`);
      const count = await request(app(actor)).get(`/api/companies/${companyId}/issues/count?attention=blocked&q=${word}`);
      expect([list.status, count.status]).toEqual([200, 200]);
      return { ids: (list.body as Array<{ id: string }>).map((row) => row.id), count: count.body.count as number };
    };
    expect(await search(other, "zebra"), "a word only the private title holds finds nothing")
      .toEqual({ ids: [], count: 0 });
    expect((await search(person, "zebra")).ids, "the task's person still finds it").toContain(task!.id);
  }, 60_000);

  it.each([
    ["a private task", "task"],
    ["an ordinary task under a private parent", "parent"],
  ])("never opens a recovery task for %s, even for an agent the person shared it with", async (_label, privatePart) => {
    const { companyId, ids } = await company(["lead"]);
    const app = (actor: Record<string, unknown>) => {
      const instance = express();
      instance.use(express.json());
      instance.use((req, _res, next) => { (req as any).actor = actor; next(); });
      instance.use("/api", issueRoutes(db, {} as never));
      instance.use(errorHandler);
      return instance;
    };
    const person = { type: "board", source: "session", userId: PERSON, companyIds: [companyId], isInstanceAdmin: false };
    const parentId = randomUUID(), sourceId = randomUUID();
    if (privatePart === "parent") {
      await db.insert(issues).values({ id: parentId, companyId, title: "A person's private plan", status: "in_progress",
        visibility: "private", privacyRootIssueId: parentId, responsibleUserId: PERSON, createdByUserId: PERSON,
        assigneeUserId: PERSON });
    }
    const spent = await spentRecovery(companyId, ids.worker!, privatePart === "task"
      ? { id: sourceId, visibility: "private", privacyRootIssueId: sourceId, responsibleUserId: PERSON }
      : { id: sourceId, parentId });
    const shared = privatePart === "task" ? sourceId : parentId;
    const share = await request(app(person)).post(`/api/issues/${shared}/access-grants`)
      .send({ subjectType: "agent", subjectId: ids.lead! });
    expect(share.status, JSON.stringify(share.body)).toBeLessThan(300);

    await sweep(companyId);

    expect(await recoveryTasksFor(ids.lead!, spent.issueId), "no open row points at a private task").toEqual([]);
    expect(await wakesFor(ids.lead!)).toEqual([]);
  }, 60_000);

  it("passes over an agent that takes no assignments from agents", async () => {
    const { companyId, ids } = await company(["lead", "director"]);
    await db.update(agents).set({ permissions: { interactions: { canReceiveAssignmentsFromAgents: false } } })
      .where(eq(agents.id, ids.lead!));
    const spent = await spentRecovery(companyId, ids.worker!);
    await sweep(companyId);

    expect(await recoveryTasksFor(ids.lead!, spent.issueId)).toEqual([]);
    expect(await recoveryTasksFor(ids.director!, spent.issueId), "the next manager up holds it").toHaveLength(1);
  }, 60_000);

  /** The routes as a given actor sees them. */
  const routesAs = (actor: Record<string, unknown>) => {
    const instance = express();
    instance.use(express.json());
    instance.use((req, _res, next) => { (req as any).actor = actor; next(); });
    instance.use("/api", issueRoutes(db, {} as never));
    instance.use(errorHandler);
    return instance;
  };
  const personIn = (companyId: string) =>
    ({ type: "board", source: "session", userId: PERSON, companyIds: [companyId], isInstanceAdmin: false });
  const trustedIn = (companyId: string) => ({ principalType: "local_trusted", companyId, companyName: "Owner chain",
    companyPrefix: "OC", agentIdentityPolicy: "open_local_profiles", userId: null, agentId: null, agentName: null,
    agentRole: null, actorProfile: null, scopes: null, isInstanceAdmin: true, responsibleUserId: null }) as never;
  /** The person shares a task, and so everything private under it, with an agent. */
  async function share(companyId: string, issueId: string, agentId: string) {
    const res = await request(routesAs(personIn(companyId))).post(`/api/issues/${issueId}/access-grants`)
      .send({ subjectType: "agent", subjectId: agentId });
    expect(res.status, JSON.stringify(res.body)).toBeLessThan(300);
  }

  it("never opens a recovery task for a task whose source thread's channel was made private later", async () => {
    const { companyId, ids } = await company(["lead"]);
    const channelId = randomUUID(), threadId = randomUUID(), sourceId = randomUUID();
    await db.insert(channels).values({ id: channelId, companyId, path: "planning", visibility: "open" });
    await db.insert(channelAccessMembers).values({ companyId, channelId, subjectType: "user", subjectId: PERSON });
    await db.insert(issues).values({ id: threadId, companyId, title: "Planning thread", status: "in_progress",
      channelId, createdByUserId: PERSON, assigneeUserId: PERSON });
    // The stalled task was started from the thread: it is under it for privacy only, not as a subtask.
    const spent = await spentRecovery(companyId, ids.worker!, { id: sourceId, privacyParentIssueId: threadId });
    // Later the channel is made private: the thread in it is marked private, the task under it is not.
    await ensureChannel(db, companyId, trustedIn(companyId), { path: "planning", visibility: "private" },
      { allowUpdateExisting: true });
    expect((await db.select().from(issues).where(eq(issues.id, sourceId)))[0]?.visibility).toBe("open");
    await share(companyId, threadId, ids.lead!);

    await sweep(companyId);

    expect(await recoveryTasksFor(ids.lead!, spent.issueId), "no open row points at a private task").toEqual([]);
    expect(await wakesFor(ids.lead!)).toEqual([]);
  }, 60_000);

  it("never opens a recovery task for a task handed into a private channel", async () => {
    const { companyId, ids } = await company(["lead"]);
    const openChannel = randomUUID(), privateChannel = randomUUID(), sourceId = randomUUID();
    await db.insert(channels).values([{ id: openChannel, companyId, path: "intake", visibility: "open" },
      { id: privateChannel, companyId, path: "legal", visibility: "private", createdByUserId: PERSON }]);
    await db.insert(channelAccessMembers).values({ companyId, channelId: privateChannel, subjectType: "agent",
      subjectId: ids.lead! });
    await db.insert(issues).values({ id: sourceId, companyId, title: "Ship the report", status: "todo",
      channelId: openChannel, createdByUserId: PERSON });
    // The documented hand-off moves the task into the private channel.
    await handoffTask(db, sourceId, { ...(trustedIn(companyId) as object) } as never,
      { assignee: ids.worker!, channel: "legal" });
    const [moved] = await db.select().from(issues).where(eq(issues.id, sourceId));
    expect(moved).toMatchObject({ channelId: privateChannel, visibility: "open" });
    const spent = await spentRecovery(companyId, ids.worker!, { id: sourceId }, { existing: true });

    await sweep(companyId);

    expect(await recoveryTasksFor(ids.lead!, spent.issueId), "no open row points at a private channel's task").toEqual([]);
    expect(await wakesFor(ids.lead!)).toEqual([]);
  }, 60_000);

  it("never opens a recovery task for a task under a private task for privacy only", async () => {
    const { companyId, ids } = await company(["lead"]);
    const privateId = randomUUID(), sourceId = randomUUID();
    await db.insert(issues).values({ id: privateId, companyId, title: "A person's private plan", status: "in_progress",
      visibility: "private", privacyRootIssueId: privateId, responsibleUserId: PERSON, createdByUserId: PERSON,
      assigneeUserId: PERSON });
    const spent = await spentRecovery(companyId, ids.worker!, { id: sourceId, privacyParentIssueId: privateId });
    await share(companyId, privateId, ids.lead!);

    await sweep(companyId);

    expect(await recoveryTasksFor(ids.lead!, spent.issueId), "no open row points at a private task").toEqual([]);
    expect(await wakesFor(ids.lead!)).toEqual([]);
  }, 60_000);

  it("never opens a recovery task for a task in a private project, even when its own flag was left open", async () => {
    const { companyId, ids } = await company(["lead"]);
    const projectId = randomUUID(), sourceId = randomUUID();
    await db.insert(projects).values({ id: projectId, companyId, name: "Private project", status: "in_progress",
      visibility: "private" });
    await db.insert(projectAccessMembers).values({ companyId, projectId, subjectType: "agent", subjectId: ids.lead! });
    const spent = await spentRecovery(companyId, ids.worker!, { id: sourceId, projectId });

    await sweep(companyId);

    expect(await recoveryTasksFor(ids.lead!, spent.issueId), "no open row points at a private project's task").toEqual([]);
    expect(await wakesFor(ids.lead!)).toEqual([]);
  }, 60_000);

  it("never lets a reviewer limited to the recovery task find its source by searching the Blocked view", async () => {
    const { companyId, ids } = await company(["lead"]);
    const spent = await spentRecovery(companyId, ids.worker!, { title: "Quarterly zebra review" });
    await sweep(companyId);
    const [task] = await recoveryTasksFor(ids.lead!, spent.issueId);
    expect(task).toBeTruthy();
    const [reviewer] = await db.insert(agents).values({ companyId, name: "Limited reviewer", role: "engineer",
      status: "active", adapterType: "process", permissions: { trustPreset: "low_trust_review", authorizationPolicy: {
        trustPreset: "low_trust_review", trustBoundary: { mode: "low_trust_review", companyId, rootIssueId: task!.id } } } })
      .returning();
    const app = routesAs({ type: "agent", agentId: reviewer!.id, companyId, source: "agent_key" });
    const search = async (word: string) => {
      const list = await request(app).get(`/api/companies/${companyId}/issues?attention=blocked&q=${word}`);
      const count = await request(app).get(`/api/companies/${companyId}/issues/count?attention=blocked&q=${word}`);
      expect([list.status, count.status], JSON.stringify([list.body, count.body])).toEqual([200, 200]);
      return { ids: (list.body as Array<{ id: string }>).map((row) => row.id), count: count.body.count as number };
    };
    expect(await search("stalled"), "the reviewer finds the recovery task by its own title")
      .toEqual({ ids: [task!.id], count: 1 });
    expect(await search("zebra"), "a word only the source's title holds finds nothing").toEqual({ ids: [], count: 0 });
  }, 60_000);

  it.each([
    ["its own flag", "flag"],
    ["its project", "project"],
    ["its channel", "channel"],
    ["a privacy parent above it", "privacy_parent"],
  ])("hides the recovery task and the source's id from another person once the source is made private later by %s",
    async (_label, way) => {
      const OTHER = "owner-chain-later-person";
      await db.insert(authUsers).values({ id: OTHER, name: "Later", email: "later@owner-chain.example.invalid",
        createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
      const { companyId, ids } = await company(["lead"]);
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: OTHER,
        status: "active", membershipRole: "member" });
      const sourceId = randomUUID(), projectId = randomUUID(), channelId = randomUUID(), threadId = randomUUID();
      await db.insert(projects).values({ id: projectId, companyId, name: "Open project", status: "in_progress" });
      await db.insert(channels).values({ id: channelId, companyId, path: "later", visibility: "open" });
      await db.insert(issues).values({ id: threadId, companyId, title: "Planning thread", status: "in_progress",
        createdByUserId: PERSON, assigneeUserId: PERSON });
      const spent = await spentRecovery(companyId, ids.worker!, { id: sourceId,
        ...(way === "project" ? { projectId } : {}), ...(way === "channel" ? { channelId } : {}),
        ...(way === "privacy_parent" ? { privacyParentIssueId: threadId } : {}) });
      await sweep(companyId);
      const [task] = await recoveryTasksFor(ids.lead!, spent.issueId);
      expect(task, "handed while the source was open").toBeTruthy();

      const person = routesAs(personIn(companyId));
      if (way === "flag") {
        const res = await request(person).patch(`/api/issues/${sourceId}`).send({ visibility: "private" });
        expect(res.status, JSON.stringify(res.body)).toBe(200);
      } else if (way === "project") {
        await projectService(db).update(projectId, { visibility: "private" });
      } else if (way === "channel") {
        await ensureChannel(db, companyId, trustedIn(companyId), { path: "later", visibility: "private" },
          { allowUpdateExisting: true });
      } else {
        const res = await request(person).patch(`/api/issues/${threadId}`).send({ visibility: "private" });
        expect(res.status, JSON.stringify(res.body)).toBe(200);
      }

      const other = routesAs({ type: "board", source: "session", userId: OTHER, companyIds: [companyId], isInstanceAdmin: false });
      for (const query of ["", `q=${sourceId}`, "attention=blocked", `attention=blocked&q=${sourceId}`,
        "includeBlockedInboxAttention=true"]) {
        const list = await request(other).get(`/api/companies/${companyId}/issues?${query}`);
        expect(list.status).toBe(200);
        const ids = (list.body as Array<{ id: string }>).map((row) => row.id);
        expect(ids, `the other person's list (${query}) shows no recovery task`).not.toContain(task!.id);
        expect(JSON.stringify(list.body), `the other person's list (${query}) carries no source id`).not.toContain(sourceId);
      }
      const count = await request(other).get(`/api/companies/${companyId}/issues/count?attention=blocked&q=${sourceId}`);
      expect([count.status, count.body.count], "the other person's count").toEqual([200, 0]);
      const read = await request(other).get(`/api/issues/${task!.id}`);
      expect(read.status, "the other person cannot open the recovery task").not.toBe(200);
    }, 60_000);

  it("keeps the recovery task with its agent only while the agent may read the source", async () => {
    const { companyId, ids } = await company(["lead"]);
    const sourceId = randomUUID();
    const spent = await spentRecovery(companyId, ids.worker!, { id: sourceId });
    await sweep(companyId);
    const [task] = await recoveryTasksFor(ids.lead!, spent.issueId);
    expect(task).toBeTruthy();
    const lead = routesAs({ type: "agent", source: "agent_jwt", companyId, agentId: ids.lead!, onBehalfOfUserId: null,
      onBehalfOfMemberships: [] });
    // The person makes the source private and shares it with the lead.
    const person = routesAs(personIn(companyId));
    const privatized = await request(person).patch(`/api/issues/${sourceId}`).send({ visibility: "private" });
    expect(privatized.status, JSON.stringify(privatized.body)).toBe(200);
    const granted = await request(person).post(`/api/issues/${sourceId}/access-grants`)
      .send({ subjectType: "agent", subjectId: ids.lead! });
    expect(granted.status, JSON.stringify(granted.body)).toBeLessThan(300);
    await sweep(companyId);
    expect((await request(lead).get(`/api/issues/${task!.id}`)).status, "the lead still reads its task").toBe(200);

    // The person withdraws the lead's read of the source: the lead's task goes with it.
    const grantId = (granted.body as { id: string }).id;
    const revoked = await request(person).post(`/api/issues/${sourceId}/access-grants/${grantId}/revoke`).send({});
    expect(revoked.status, JSON.stringify(revoked.body)).toBeLessThan(300);
    await sweep(companyId);
    expect((await request(lead).get(`/api/issues/${task!.id}`)).status, "no task left behind for the lead").not.toBe(200);
    expect(await recoveryTasksFor(ids.lead!, spent.issueId)).toEqual([]);
    const closed = await request(person).get(`/api/issues/${task!.id}`);
    expect([closed.status, closed.body.status], "closed, not left open for the source's readers").toEqual([200, "cancelled"]);
  }, 60_000);

  it("writes no id of the stalled task into its recovery task: it is reached only through the privacy link", async () => {
    const { companyId, ids } = await company(["lead"]);
    const spent = await spentRecovery(companyId, ids.worker!);
    await sweep(companyId);
    const [task] = await recoveryTasksFor(ids.lead!, spent.issueId);
    expect(task, "handed").toBeTruthy();
    expect(task!.privacyParentIssueId).toBe(spent.issueId);
    const { privacyParentIssueId: _link, privacyRootIssueId: _root, ...fields } = task!;
    expect(JSON.stringify(fields), "no copy of the stalled task's id in the row").not.toContain(spent.issueId);
  }, 60_000);

  it.each([
    ["once its source is made private", "flag"],
    ["once the channel of the source's privacy parent is made private", "parent_channel"],
    ["once its source left blocked and was then made private", "unblocked"],
  ])("hides the recovery task, at read time, from an agent or person who may not read its source %s", async (_label, way) => {
    const OTHER = "owner-chain-readtime-person";
    await db.insert(authUsers).values({ id: OTHER, name: "Readtime", email: "readtime@owner-chain.example.invalid",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    const { companyId, ids } = await company(["lead"]);
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: OTHER,
      status: "active", membershipRole: "member" });
    const sourceId = randomUUID(), threadId = randomUUID(), channelId = randomUUID();
    await db.insert(channels).values({ id: channelId, companyId, path: "readtime", visibility: "open" });
    await db.insert(channelAccessMembers).values({ companyId, channelId, subjectType: "user", subjectId: PERSON });
    await db.insert(issues).values({ id: threadId, companyId, title: "Planning thread", status: "in_progress",
      channelId, createdByUserId: PERSON, assigneeUserId: PERSON });
    const spent = await spentRecovery(companyId, ids.worker!, { id: sourceId,
      ...(way === "parent_channel" ? { privacyParentIssueId: threadId } : {}) });
    await sweep(companyId);
    const [task] = await recoveryTasksFor(ids.lead!, spent.issueId);
    expect(task, "handed while the source was open").toBeTruthy();
    const person = routesAs(personIn(companyId));
    if (way === "unblocked") await db.update(issues).set({ status: "todo" }).where(eq(issues.id, sourceId));
    if (way === "parent_channel") {
      await ensureChannel(db, companyId, trustedIn(companyId), { path: "readtime", visibility: "private" },
        { allowUpdateExisting: true });
    } else {
      const res = await request(person).patch(`/api/issues/${sourceId}`).send({ visibility: "private" });
      expect(res.status, JSON.stringify(res.body)).toBe(200);
    }
    // No sweep runs between the change and the reads.
    const lead = routesAs({ type: "agent", source: "agent_jwt", companyId, agentId: ids.lead!, onBehalfOfUserId: null,
      onBehalfOfMemberships: [] });
    const other = routesAs({ type: "board", source: "session", userId: OTHER, companyIds: [companyId], isInstanceAdmin: false });
    for (const [who, app] of [["the lead", lead], ["another member", other]] as const) {
      const read = await request(app).get(`/api/issues/${task!.id}`);
      expect(read.status, `${who} cannot open the recovery task`).not.toBe(200);
      expect(JSON.stringify(read.body), `${who} sees no source id`).not.toContain(sourceId);
      for (const query of ["", `q=${sourceId}`, "attention=blocked"]) {
        const list = await request(app).get(`/api/companies/${companyId}/issues?${query}`);
        expect((list.body as Array<{ id: string }>).map((row) => row.id), `${who}'s list (${query})`).not.toContain(task!.id);
        expect(JSON.stringify(list.body), `${who}'s list (${query})`).not.toContain(sourceId);
      }
    }
  }, 60_000);

  it("closes the recovery task once its source is no longer blocked", async () => {
    const { companyId, ids } = await company(["lead"]);
    const spent = await spentRecovery(companyId, ids.worker!);
    await sweep(companyId);
    const [task] = await recoveryTasksFor(ids.lead!, spent.issueId);
    expect(task).toBeTruthy();
    // A person retries the task; it leaves blocked.
    await db.update(issues).set({ status: "todo" }).where(eq(issues.id, spent.issueId));
    await sweep(companyId);
    expect((await db.select().from(issues).where(eq(issues.id, task!.id)))[0]).toMatchObject({ status: "cancelled",
      assigneeAgentId: null });
  }, 60_000);

  it("drops the person's bare-block card once an agent holds the stalled task's recovery task", async () => {
    const { companyId, ids } = await company(["lead"]);
    const forYou = async () => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        (req as any).actor = { type: "board", source: "session", userId: PERSON, companyIds: [companyId], isInstanceAdmin: false };
        next();
      });
      app.use("/api", attentionRoutes(db));
      app.use(errorHandler);
      const res = await request(app).get(`/api/companies/${companyId}/attention?view=mine&all=true`);
      expect(res.status).toBe(200);
      return (res.body.items as Array<Record<string, unknown>>)
        .filter((item) => item.sourceKind === "blocker_attention" && JSON.stringify(item).includes(spent.issueId));
    };
    const spent = await spentRecovery(companyId, ids.worker!);
    expect(await forYou(), "today the person is asked to act on the stalled task").toHaveLength(1);

    await sweep(companyId);
    expect(await recoveryTasksFor(ids.lead!, spent.issueId)).toHaveLength(1);

    expect(await forYou(), "an agent holds its recovery task").toEqual([]);

    // The agent closes its recovery task without releasing the stalled one: the person is asked again.
    const [task] = await recoveryTasksFor(ids.lead!, spent.issueId);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, task!.id));
    expect(await forYou()).toHaveLength(1);
  }, 60_000);
});
