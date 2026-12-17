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
import { handoffTask } from "../services/headless-task-workflows.js";
import { ensureChannel } from "../services/headless-channel-write-helpers.js";
import { terminalizeLegacyExecution } from "../services/legacy-execution-recovery.js";
import { wakeWaitersOfStalledIssues, type BlockerStallWakeup } from "../services/recovery/blocker-stall-wakeups.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

/**
 * When saved-work recovery gives up, the writer stores the board's hold as
 * resolved with outcome blocked and the task stays blocked. The stall sweep
 * wakes the agents waiting on that task (its parent, the tasks it blocks), but a
 * task nobody waits on wakes nobody. Such a task should go to an agent in the
 * company's own recovery-owner order (the assignee's managers first), as the
 * holder of the task's unblock (the product's routable block, with one unblock
 * wake), never to the stuck assignee, and never to a person's own chat assistant.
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
  /** The stalled task, when the agent holds its unblock (the product's routable block), else nothing. */
  const unblocksHeldBy = async (agentId: string, stalledIssueId: string) =>
    (await db.select().from(issues).where(eq(issues.id, stalledIssueId)))
      .filter((issue) => (issue.unblockDescriptor?.owner as { agentId?: string } | undefined)?.agentId === agentId);
  const unblockWakesFor = async (agentId: string) =>
    (await wakesFor(agentId)).filter((wake) => wake.reason === "issue_unblock_requested");
  const issueCount = async (companyId: string) => (await db.select({ id: issues.id }).from(issues)
    .where(eq(issues.companyId, companyId))).length;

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

  it("a stalled task nobody waits on goes to the assignee's manager as its unblock owner, with one unblock wake", async () => {
    const { companyId, ids } = await company(["lead"]);
    const spent = await spentRecovery(companyId, ids.worker!);
    const rowsBefore = await issueCount(companyId);
    await sweep(companyId);

    expect(await unblocksHeldBy(ids.lead!, spent.issueId), "the lead holds the stalled task's unblock").toHaveLength(1);
    const wakes = await unblockWakesFor(ids.lead!);
    expect(wakes.map((wake) => (wake.payload as Record<string, unknown> | null)?.issueId), "one unblock wake about it")
      .toEqual([spent.issueId]);
    expect(await issueCount(companyId), "no other task is written").toBe(rowsBefore);
    // The stuck assignee is not the one asked to recover it.
    expect(await unblocksHeldBy(ids.worker!, spent.issueId)).toEqual([]);
    // Once per stall: another sweep adds no wake.
    await sweep(companyId);
    expect(await unblockWakesFor(ids.lead!)).toHaveLength(1);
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
      expect(await unblocksHeldBy(assistant, spent.issueId)).toEqual([]);
      expect(await wakesFor(assistant), "a person's own assistant is not woken").toEqual([]);
    }
    expect(await unblocksHeldBy(ids.lead!, spent.issueId), "the next agent in the chain gets it").toHaveLength(1);
  }, 60_000);

  it("a lead that merely has an ordinary chat with a person is still chosen", async () => {
    const { companyId, ids } = await company(["lead"]);
    await db.insert(issues).values({ companyId, title: "Chat with the lead", status: "in_progress",
      assigneeAgentId: ids.lead!, conversationAgentId: ids.lead!, conversationUserId: PERSON, conversationState: "active",
      createdByUserId: PERSON });
    const spent = await spentRecovery(companyId, ids.worker!);
    await sweep(companyId);

    expect(await unblocksHeldBy(ids.lead!, spent.issueId)).toHaveLength(1);
  }, 60_000);
  it("never hands a private task to an agent that cannot read it", async () => {
    const { companyId, ids } = await company(["lead"]);
    // Only the assignee may read a private task; the lead up the chain may not.
    const spent = await spentRecovery(companyId, ids.worker!, { visibility: "private" });
    await sweep(companyId);

    expect(await unblocksHeldBy(ids.lead!, spent.issueId), "no agent outside it holds the private task's unblock").toEqual([]);
    expect(await wakesFor(ids.lead!), "the lead is not woken about it").toEqual([]);
  }, 60_000);

  it("a stall that recurs after the hand-off does not fail the pass", async () => {
    const { companyId, ids } = await company(["lead"]);
    const spent = await spentRecovery(companyId, ids.worker!);
    await sweep(companyId);
    expect(await unblocksHeldBy(ids.lead!, spent.issueId)).toHaveLength(1);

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

    const wakesBefore = (await unblockWakesFor(ids.lead!)).length;
    const result = await sweep(companyId);
    expect(result.failed).toBe(0);
    expect(await unblocksHeldBy(ids.lead!, spent.issueId)).toHaveLength(1);
    expect((await unblockWakesFor(ids.lead!)).length, "at most one wake per stall").toBeLessThanOrEqual(2);
    expect(wakesBefore).toBe(1);
  }, 60_000);

  it("does not write a wake on every pass for an agent that no longer takes wakes", async () => {
    const { companyId, ids } = await company(["lead"]);
    const spent = await spentRecovery(companyId, ids.worker!);
    await sweep(companyId);
    expect(await unblocksHeldBy(ids.lead!, spent.issueId)).toHaveLength(1);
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

    expect(await unblocksHeldBy(ids.lead!, spent.issueId)).toEqual([]);
    expect(await wakesFor(ids.lead!)).toEqual([]);
  }, 60_000);

  it("never hands a person's private automation conversation to another agent", async () => {
    const { companyId, ids } = await company(["lead"]);
    const spent = await spentRecovery(companyId, ids.worker!, { originKind: "automation_conversation",
      responsibleUserId: PERSON });
    await sweep(companyId);

    expect(await unblocksHeldBy(ids.lead!, spent.issueId)).toEqual([]);
    expect(await wakesFor(ids.lead!)).toEqual([]);
  }, 60_000);

  it("does not wake the agent again once it may no longer read the stalled task", async () => {
    const { companyId, ids } = await company(["lead"]);
    const spent = await spentRecovery(companyId, ids.worker!);
    await sweep(companyId);
    expect(await unblocksHeldBy(ids.lead!, spent.issueId)).toHaveLength(1);
    // The first wake was refused over ten minutes ago, and the task has since become private.
    await db.update(agentWakeupRequests).set({ status: "skipped", requestedAt: new Date(Date.now() - 11 * 60_000) })
      .where(eq(agentWakeupRequests.agentId, ids.lead!));
    await db.update(issues).set({ blockedOwnerNotifiedAt: null }).where(eq(issues.id, spent.issueId));
    await db.update(issues).set({ visibility: "private" }).where(eq(issues.id, spent.issueId));
    const before = (await wakesFor(ids.lead!)).length;

    await sweep(companyId);
    expect((await wakesFor(ids.lead!)).length, "no wake for an agent that may not read it").toBe(before);
  }, 60_000);
  it("leaves no row and no id of a task made private after the hand-off for another person to list, search or count", async () => {
    const OTHER = "owner-chain-searching-person";
    await db.insert(authUsers).values({ id: OTHER, name: "Searcher", email: "searcher@owner-chain.example.invalid",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    const { companyId, ids } = await company(["lead"]);
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: OTHER,
      status: "active", membershipRole: "member" });
    const other = { type: "board", source: "session", userId: OTHER, companyIds: [companyId], isInstanceAdmin: false };
    const sourceId = randomUUID();
    const spent = await spentRecovery(companyId, ids.worker!, { id: sourceId, title: "Quarterly zebra review" });
    await sweep(companyId);
    expect(await unblocksHeldBy(ids.lead!, spent.issueId), "handed while the task was ordinary").toHaveLength(1);
    // The person then makes the stalled task private.
    await db.update(issues).set({ visibility: "private", privacyRootIssueId: sourceId, responsibleUserId: PERSON })
      .where(eq(issues.id, sourceId));

    const app = routesAs(other);
    for (const query of ["includeBlockedInboxAttention=true", "attention=blocked&includeBlockedInboxAttention=true",
      `attention=blocked&q=${sourceId}`, "attention=blocked&q=zebra", `q=${sourceId}`, "q=zebra"]) {
      const list = await request(app).get(`/api/companies/${companyId}/issues?${query}`);
      expect(list.status).toBe(200);
      expect(JSON.stringify(list.body), `the other person's ${query}`).not.toContain(sourceId);
      expect(list.body, `the other person's ${query}`).toEqual([]);
    }
    for (const word of [sourceId, "zebra"]) {
      const count = await request(app).get(`/api/companies/${companyId}/issues/count?attention=blocked&q=${word}`);
      expect([count.status, count.body.count], `the other person's count for ${word}`).toEqual([200, 0]);
    }
    const mine = await request(routesAs(personIn(companyId))).get(`/api/companies/${companyId}/issues?q=zebra`);
    expect((mine.body as Array<{ id: string }>).map((row) => row.id), "the task's person still finds it").toContain(sourceId);
  }, 60_000);

  it.each([
    ["a private task", "task"],
    ["an ordinary task under a private parent", "parent"],
  ])("never hands up the chain %s, even for an agent the person shared it with", async (_label, privatePart) => {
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

    expect(await unblocksHeldBy(ids.lead!, spent.issueId), "no agent holds a private task's unblock").toEqual([]);
    expect(await wakesFor(ids.lead!)).toEqual([]);
  }, 60_000);

  it("passes over an agent that takes no assignments from agents", async () => {
    const { companyId, ids } = await company(["lead", "director"]);
    await db.update(agents).set({ permissions: { interactions: { canReceiveAssignmentsFromAgents: false } } })
      .where(eq(agents.id, ids.lead!));
    const spent = await spentRecovery(companyId, ids.worker!);
    await sweep(companyId);

    expect(await unblocksHeldBy(ids.lead!, spent.issueId)).toEqual([]);
    expect(await unblocksHeldBy(ids.director!, spent.issueId), "the next manager up holds it").toHaveLength(1);
  }, 60_000);

  it("never hands up the chain a task whose source thread's channel was made private later", async () => {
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

    expect(await unblocksHeldBy(ids.lead!, spent.issueId), "no agent holds a private task's unblock").toEqual([]);
    expect(await wakesFor(ids.lead!)).toEqual([]);
  }, 60_000);

  it("never hands up the chain a task handed into a private channel", async () => {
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

    expect(await unblocksHeldBy(ids.lead!, spent.issueId), "no agent holds a private channel task's unblock").toEqual([]);
    expect(await wakesFor(ids.lead!)).toEqual([]);
  }, 60_000);

  it("never hands up the chain a task under a private task for privacy only", async () => {
    const { companyId, ids } = await company(["lead"]);
    const privateId = randomUUID(), sourceId = randomUUID();
    await db.insert(issues).values({ id: privateId, companyId, title: "A person's private plan", status: "in_progress",
      visibility: "private", privacyRootIssueId: privateId, responsibleUserId: PERSON, createdByUserId: PERSON,
      assigneeUserId: PERSON });
    const spent = await spentRecovery(companyId, ids.worker!, { id: sourceId, privacyParentIssueId: privateId });
    await share(companyId, privateId, ids.lead!);

    await sweep(companyId);

    expect(await unblocksHeldBy(ids.lead!, spent.issueId), "no agent holds a private task's unblock").toEqual([]);
    expect(await wakesFor(ids.lead!)).toEqual([]);
  }, 60_000);

  it("never hands up the chain a task in a private project, even when its own flag was left open", async () => {
    const { companyId, ids } = await company(["lead"]);
    const projectId = randomUUID(), sourceId = randomUUID();
    await db.insert(projects).values({ id: projectId, companyId, name: "Private project", status: "in_progress",
      visibility: "private" });
    await db.insert(projectAccessMembers).values({ companyId, projectId, subjectType: "agent", subjectId: ids.lead! });
    const spent = await spentRecovery(companyId, ids.worker!, { id: sourceId, projectId });

    await sweep(companyId);

    expect(await unblocksHeldBy(ids.lead!, spent.issueId), "no agent holds a private project task's unblock").toEqual([]);
    expect(await wakesFor(ids.lead!)).toEqual([]);
  }, 60_000);

  it("drops the person's bare-block card once an agent holds the stalled task's unblock, and brings it back when cleared", async () => {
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
    expect(await unblocksHeldBy(ids.lead!, spent.issueId)).toHaveLength(1);

    expect(await forYou(), "an agent holds its unblock").toEqual([]);

    // The agent's unblock is cleared without the task being released: the person is asked again.
    await db.update(issues).set({ unblockDescriptor: null }).where(eq(issues.id, spent.issueId));
    expect(await forYou()).toHaveLength(1);
  }, 60_000);
});
