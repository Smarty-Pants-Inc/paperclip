import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  agentWakeupRequests,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
  userCompanyPreferences,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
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
  async function spentRecovery(companyId: string, workerId: string, task: Partial<typeof issues.$inferInsert> = {}) {
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Ship the report", status: "blocked",
      assigneeAgentId: workerId, createdByUserId: PERSON, statusVersion: 3, ...task });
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
  /** The open tasks an agent holds that point at the stalled task (a recovery task under it). */
  const recoveryTasksFor = async (agentId: string, stalledIssueId: string) =>
    (await db.select().from(issues).where(eq(issues.assigneeAgentId, agentId)))
      .filter((issue) => issue.parentId === stalledIssueId && !["done", "cancelled"].includes(issue.status));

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
    expect(tasks, "a recovery task under the stalled task, held by the lead").toHaveLength(1);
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

  it("a stall that recurs while its recovery task is open is already handed, without failing the pass", async () => {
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

    const result = await sweep(companyId);
    expect(result.failed).toBe(0);
    expect(await recoveryTasksFor(ids.lead!, spent.issueId)).toHaveLength(1);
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
});
