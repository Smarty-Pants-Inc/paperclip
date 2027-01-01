import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agents,
  companyMemberships,
  heartbeatRuns,
  issueComments,
  issueThreadInteractions,
  issues,
  principalPermissionGrants,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { applyIssueExecutionPolicyTransition, normalizeIssueExecutionPolicy } from "../services/issue-execution-policy.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

// The per-run cap on writes to other tasks, through the real server: real HTTP,
// a signed agent token, the real routes and a real PostgreSQL. The cap brakes a
// run gone wrong that touches many other agents' tasks, so it counts only acts
// on others' work, once per act, and its number depends on the agent's trust.

const LIMIT_ENV = "PAPERCLIP_CROSS_ISSUE_INFLUENCE_LIMIT";
const OBSERVED = "issue.cross_issue_influence_observed";
const REJECTED = "issue.cross_issue_influence_cap_rejected";

if (!support.supported) console.warn(`Skipping cross-issue cap tests: ${support.reason}`);

describe.skipIf(!support.supported)("cross-issue write cap: acts on others' work, once each, sized by trust", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const originalSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const originalLimit = process.env[LIMIT_ENV];

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    delete process.env[LIMIT_ENV];
    server = await startRunnerApiTestServer({ humanSessions: true });
  }, 90_000);

  afterEach(() => {
    delete process.env[LIMIT_ENV];
  });

  afterAll(async () => {
    await server?.close();
    if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
    if (originalLimit === undefined) delete process.env[LIMIT_ENV];
    else process.env[LIMIT_ENV] = originalLimit;
  });

  type Actor = { agentId: string; runId: string; sourceIssueId: string; token: string };

  /** A company with an acting agent on its source task, two other agents, and a way to add tasks. */
  async function world() {
    const f = await server.fixture({ disableWakeOnDemand: true, connectionScenario: "fresh" });
    const db = server.db;
    const [source] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const prefix = source!.identifier!.replace(/-\d+$/, "");
    let issueNumber = 10;

    const addAgent = async (name: string, permissions: Record<string, unknown> = {}) => {
      const [agent] = await db.insert(agents).values({
        companyId: f.companyId, name, role: "engineer", status: "idle", adapterType: "process",
        adapterConfig: {}, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, permissions,
      }).returning();
      await db.insert(companyMemberships).values({
        companyId: f.companyId, principalType: "agent", principalId: agent!.id, status: "active", membershipRole: "member",
      });
      return agent!;
    };
    const grantAssign = async (agentId: string) => {
      await db.insert(principalPermissionGrants).values({
        companyId: f.companyId, principalType: "agent", principalId: agentId, permissionKey: "tasks:assign", scope: null,
      });
    };
    const addTask = async (values: Partial<typeof issues.$inferInsert> = {}) => {
      issueNumber += 1;
      const [task] = await db.insert(issues).values({
        companyId: f.companyId, projectId: f.projectId, issueNumber, identifier: `${prefix}-${issueNumber}`,
        title: `Task ${issueNumber}`, status: "todo", ...values,
      }).returning();
      return task!;
    };
    const tokenFor = (agentId: string, adapterType: string, runId: string) =>
      createLocalAgentJwt(agentId, f.companyId, adapterType, runId, f.responsibleUserId)!;

    await db.insert(companyMemberships).values({
      companyId: f.companyId, principalType: "agent", principalId: f.agentId, status: "active", membershipRole: "member",
    });
    await grantAssign(f.agentId);
    const ordinary: Actor = {
      agentId: f.agentId, runId: f.runId, sourceIssueId: f.issueId,
      token: tokenFor(f.agentId, "paperclip_runner", f.runId),
    };
    const peerA = await addAgent("Peer A");
    const peerB = await addAgent("Peer B");

    /** A low-trust agent working its own review task, with a boundary over the project. */
    const lowTrustActor = async (): Promise<Actor> => {
      const agent = await addAgent("Low-trust reviewer", {
        trustPreset: "low_trust_review",
        authorizationPolicy: {
          trustPreset: "low_trust_review",
          trustBoundary: { mode: "low_trust_review", companyId: f.companyId, projectIds: [f.projectId] },
        },
      });
      const task = await addTask({ title: "Review task", status: "in_progress", assigneeAgentId: agent.id });
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({
        id: runId, companyId: f.companyId, agentId: agent.id, status: "running", responsibleUserId: f.responsibleUserId,
        invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: task.id },
      });
      await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, task.id));
      return { agentId: agent.id, runId, sourceIssueId: task.id, token: tokenFor(agent.id, "process", runId) };
    };

    const call = async (actor: Actor, method: "POST" | "PATCH", path: string, body: unknown) => {
      const response = await fetch(`${server.apiUrl}/api${path}`, {
        method,
        headers: { Authorization: `Bearer ${actor.token}`, "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      return { status: response.status, body: await response.json().catch(() => null) as any };
    };
    const comment = (actor: Actor, issueId: string, body: string, flags: Record<string, unknown> = {}) =>
      call(actor, "POST", `/issues/${issueId}/comments`, { body, ...flags });
    const updateTask = (actor: Actor, issueId: string, body: Record<string, unknown>) =>
      call(actor, "PATCH", `/issues/${issueId}`, body);

    const capRows = async (runId: string) => {
      const rows = await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId), eq(activityLog.runId, runId)));
      return {
        observed: rows.filter((row) => row.action === OBSERVED),
        rejected: rows.filter((row) => row.action === REJECTED),
        all: rows,
      };
    };

    return { f, db, ordinary, peerA, peerB, addTask, lowTrustActor, call, comment, updateTask, capRows };
  }

  /** Spends `count` counted writes: comments round-robin over `targets`, each answered 201. */
  async function spend(w: Awaited<ReturnType<typeof world>>, actor: Actor, targets: Array<{ id: string }>, count: number) {
    const statuses: number[] = [];
    for (let index = 0; index < count; index += 1) {
      statuses.push((await w.comment(actor, targets[index % targets.length]!.id, `Note ${index + 1}`)).status);
    }
    expect(statuses, `statuses of ${count} writes: ${JSON.stringify(statuses)}`).toEqual(Array(count).fill(201));
  }

  function expectCapRefusal(response: { status: number; body: any }, cap: number) {
    expect(response.status, JSON.stringify(response.body)).toBe(429);
    expect(response.body.details).toMatchObject({ code: "cross_issue_influence_cap_exceeded", cap, count: cap + 1 });
    // The refusal says what to do: stop here, write the rest on your own task, end the turn.
    expect(response.body.error).toContain("Stop writing to other tasks in this run");
    expect(response.body.error).toContain("on your own task, where writes are free");
    expect(response.body.error).toContain("end the turn: the next heartbeat run starts with a new budget");
  }

  it("the reproduction: twelve moves with notes from one run all land", async () => {
    const w = await world();
    const tasks = [];
    for (let index = 0; index < 12; index += 1) tasks.push(await w.addTask({ assigneeAgentId: w.peerA.id }));

    const moves: Array<{ move: number; status: number; code?: string }> = [];
    for (const [index, task] of tasks.entries()) {
      const moved = await w.updateTask(w.ordinary, task.id, {
        assigneeAgentId: w.peerB.id,
        comment: `Moving this to Peer B (${index + 1} of 12).`,
      });
      moves.push({ move: index + 1, status: moved.status, code: moved.body?.details?.code });
    }
    // Before the fix each move spent two slots (the update and its note), so the
    // 11th move met 429 cross_issue_influence_cap_exceeded and the 12th with it.
    expect(moves.map((move) => move.status), `moves: ${JSON.stringify(moves)}`).toEqual(Array(12).fill(200));

    for (const task of tasks) {
      const [stored] = await w.db.select().from(issues).where(eq(issues.id, task.id));
      expect(stored!.assigneeAgentId).toBe(w.peerB.id);
      const notes = await w.db.select().from(issueComments).where(eq(issueComments.issueId, task.id));
      expect(notes.map((note) => note.authorAgentId)).toEqual([w.ordinary.agentId]);
    }
    const rows = await w.capRows(w.ordinary.runId);
    expect(rows.rejected).toEqual([]);
    expect(rows.observed).toHaveLength(12);
    for (const row of rows.observed) expect(row.details).toMatchObject({ kind: "update", withComment: true, cap: 60 });
  }, 120_000);

  it("one PATCH that changes fields and carries a comment spends one slot", async () => {
    const w = await world();
    const target = await w.addTask({ assigneeAgentId: w.peerA.id });

    const res = await w.updateTask(w.ordinary, target.id, { priority: "high", comment: "Raised: the release waits on this." });
    expect(res.status, JSON.stringify(res.body)).toBe(200);

    const rows = await w.capRows(w.ordinary.runId);
    expect(rows.observed).toHaveLength(1);
    expect(rows.observed[0]!.entityId).toBe(target.id);
    expect(rows.observed[0]!.details).toMatchObject({
      kind: "update", withComment: true, targetIssueId: target.id, sourceIssueId: w.ordinary.sourceIssueId, count: 1, cap: 60,
    });
    const receipts = rows.all.filter((row) => row.entityId === target.id).map((row) => row.action);
    expect(receipts).toEqual(expect.arrayContaining(["issue.updated", "issue.comment_added"]));
    const notes = await w.db.select().from(issueComments).where(eq(issueComments.issueId, target.id));
    expect(notes.map((note) => note.body)).toEqual(["Raised: the release waits on this."]);
  }, 60_000);

  it("writes to the agent's own task and to unheld tasks under its source task spend no slot", async () => {
    const w = await world();
    const own = await w.addTask({ assigneeAgentId: w.ordinary.agentId });
    const child = await w.addTask({ parentId: w.ordinary.sourceIssueId });
    const grandchild = await w.addTask({ parentId: child.id });

    for (const target of [own, child, grandchild]) {
      const commented = await w.comment(w.ordinary, target.id, "Progress note.");
      expect(commented.status, JSON.stringify(commented.body)).toBe(201);
      const updated = await w.updateTask(w.ordinary, target.id, { priority: "low", comment: "Lowered after review." });
      expect(updated.status, JSON.stringify(updated.body)).toBe(200);
    }

    const rows = await w.capRows(w.ordinary.runId);
    expect(rows.observed).toEqual([]);
    expect(rows.rejected).toEqual([]);
    // The ordinary receipts stay.
    for (const target of [own, child, grandchild]) {
      const actions = rows.all.filter((row) => row.entityId === target.id).map((row) => row.action);
      expect(actions.filter((action) => action === "issue.comment_added")).toHaveLength(2);
      expect(actions).toContain("issue.updated");
    }
  }, 60_000);

  it("work another agent holds counts, under the source task too, and so does handing the agent's own task over", async () => {
    process.env[LIMIT_ENV] = "4";
    const w = await world();
    // A task the agent created, once assigned to another agent, is that agent's work.
    const handedOff = await w.addTask({ createdByAgentId: w.ordinary.agentId, assigneeAgentId: w.peerA.id });
    // A child of the source task that a peer holds is the peer's work: a write there may wake the peer.
    const peerChild = await w.addTask({ parentId: w.ordinary.sourceIssueId, assigneeAgentId: w.peerA.id });
    const peerGrandchild = await w.addTask({ parentId: peerChild.id, assigneeAgentId: w.peerB.id });
    // Handing the agent's own task to a peer reaches the peer.
    const own = await w.addTask({ assigneeAgentId: w.ordinary.agentId });

    expect((await w.comment(w.ordinary, handedOff.id, "Over to you.")).status).toBe(201);
    expect((await w.comment(w.ordinary, peerChild.id, "Status?")).status).toBe(201);
    expect((await w.updateTask(w.ordinary, peerGrandchild.id, { priority: "high" })).status).toBe(200);
    const handed = await w.updateTask(w.ordinary, own.id, { assigneeAgentId: w.peerB.id, comment: "Yours now." });
    expect(handed.status, JSON.stringify(handed.body)).toBe(200);

    let rows = await w.capRows(w.ordinary.runId);
    const byCount = [...rows.observed].sort((a, b) => Number((a.details as any).count) - Number((b.details as any).count));
    expect(byCount.map((row) => row.entityId)).toEqual([handedOff.id, peerChild.id, peerGrandchild.id, own.id]);
    expect(byCount[3]!.details).toMatchObject({ kind: "update", withComment: true, count: 4, cap: 4 });

    // The cap holds there: a fifth write to a peer's child is refused, and the child keeps no note of it.
    const refused = await w.comment(w.ordinary, peerChild.id, "One more");
    expectCapRefusal(refused, 4);
    expect(refused.body.error).toContain("Any other write there counts, such as a new status or assignee");
    const notes = await w.db.select().from(issueComments).where(eq(issueComments.issueId, peerChild.id));
    expect(notes.map((note) => note.body)).toEqual(["Status?"]);
    const [stored] = await w.db.select().from(issues).where(eq(issues.id, own.id));
    expect(stored!.assigneeAgentId).toBe(w.peerB.id);
    rows = await w.capRows(w.ordinary.runId);
    expect(rows.rejected.map((row) => row.entityId)).toEqual([peerChild.id]);
  }, 60_000);

  it("a status change on the agent's own work counts, since a review stage hands the task to a reviewer; field edits stay free", async () => {
    const w = await world();
    const reviewStage = normalizeIssueExecutionPolicy({
      stages: [{ id: randomUUID(), type: "review", participants: [{ type: "agent", agentId: w.peerB.id }] }],
    });
    const own = await w.addTask({ assigneeAgentId: w.ordinary.agentId, executionPolicy: reviewStage as Record<string, unknown> | null });
    const child = await w.addTask({ parentId: w.ordinary.sourceIssueId });

    // Field edits and notes on its own work stay free.
    expect((await w.updateTask(w.ordinary, own.id, { priority: "high", comment: "Raised." })).status).toBe(200);
    expect((await w.updateTask(w.ordinary, child.id, { title: "Renamed child" })).status).toBe(200);
    let rows = await w.capRows(w.ordinary.runId);
    expect(rows.observed).toEqual([]);

    // A status-only move to review hands the task to the stage's reviewer, so it counts.
    const toReview = await w.updateTask(w.ordinary, own.id, { status: "in_review" });
    expect(toReview.status, JSON.stringify(toReview.body)).toBe(200);
    const [stored] = await w.db.select().from(issues).where(eq(issues.id, own.id));
    expect(stored!.status).toBe("in_review");
    expect(stored!.assigneeAgentId).toBe(w.peerB.id);
    // A status change on an unheld child counts too.
    expect((await w.updateTask(w.ordinary, child.id, { status: "backlog" })).status).toBe(200);
    rows = await w.capRows(w.ordinary.runId);
    expect(rows.observed.map((row) => row.entityId).sort()).toEqual([own.id, child.id].sort());
    for (const row of rows.observed) expect(row.details).toMatchObject({ kind: "update" });

    // Every write to the run's own source task stays free.
    expect((await w.comment(w.ordinary, w.ordinary.sourceIssueId, "Sent for review.")).status).toBe(201);
    rows = await w.capRows(w.ordinary.runId);
    expect(rows.observed).toHaveLength(2);
  }, 60_000);

  /** A task in review: `from` sent it, `reviewer` holds the first stage, `approver` the second. */
  async function taskInReview(w: Awaited<ReturnType<typeof world>>, ids: { from: string; reviewer: string; approver: string }) {
    const policy = normalizeIssueExecutionPolicy({
      stages: [
        { id: randomUUID(), type: "review", participants: [{ type: "agent", agentId: ids.reviewer }] },
        { id: randomUUID(), type: "approval", participants: [{ type: "agent", agentId: ids.approver }] },
      ],
    });
    const { patch } = applyIssueExecutionPolicyTransition({
      issue: { status: "in_progress", assigneeAgentId: ids.from, assigneeUserId: null, executionPolicy: policy, executionState: null } as any,
      policy, previousPolicy: policy, requestedStatus: "in_review", requestedAssigneePatch: {}, actor: { agentId: ids.from, userId: null },
    });
    expect(patch).toMatchObject({ status: "in_review", assigneeAgentId: ids.reviewer });
    return w.addTask({ ...patch, executionPolicy: policy as Record<string, unknown> | null });
  }

  it("a comment that approves a review stage counts and is refused once the budget is spent; ordinary notes there stay free", async () => {
    process.env[LIMIT_ENV] = "1";
    const w = await world();
    const ids = { from: w.peerA.id, reviewer: w.ordinary.agentId, approver: w.peerB.id };
    const first = await taskInReview(w, ids);
    const second = await taskInReview(w, ids);

    expect((await w.comment(w.ordinary, first.id, "Reading this now.")).status).toBe(201);
    expect((await w.capRows(w.ordinary.runId)).observed).toEqual([]);

    // The approval hands the task to the next approver: one counted act.
    const approved = await w.comment(w.ordinary, first.id, "## Review: APPROVED\n\nLooks right.");
    expect(approved.status, JSON.stringify(approved.body)).toBe(201);
    const [moved] = await w.db.select().from(issues).where(eq(issues.id, first.id));
    expect(moved!.assigneeAgentId).toBe(w.peerB.id);
    let rows = await w.capRows(w.ordinary.runId);
    expect(rows.observed.map((row) => row.entityId)).toEqual([first.id]);

    // With the budget spent, the next approval is refused before anything is saved.
    expectCapRefusal(await w.comment(w.ordinary, second.id, "## Review: APPROVED\n\nLooks right."), 1);
    const [kept] = await w.db.select().from(issues).where(eq(issues.id, second.id));
    expect(kept).toMatchObject({ status: "in_review", assigneeAgentId: w.ordinary.agentId, executionState: second.executionState });
    expect(await w.db.select().from(issueComments).where(eq(issueComments.issueId, second.id))).toEqual([]);

    // An ordinary note still lands.
    expect((await w.comment(w.ordinary, second.id, "Approval follows in my next run.")).status).toBe(201);
    rows = await w.capRows(w.ordinary.runId);
    expect(rows.observed).toHaveLength(1);
    expect(rows.rejected.map((row) => row.entityId)).toEqual([second.id]);
  }, 60_000);

  it("asking for review on a task already in review, and a comment that resumes finished work, count", async () => {
    const w = await world();
    const policy = normalizeIssueExecutionPolicy({
      stages: [{ id: randomUUID(), type: "review", participants: [{ type: "agent", agentId: w.peerB.id }] }],
    });
    // In review with its stage not started: the same status again starts the stage and assigns the reviewer.
    const idle = await w.addTask({
      status: "in_review", assigneeAgentId: w.ordinary.agentId, executionPolicy: policy as Record<string, unknown> | null,
    });
    const finished = await w.addTask({ status: "done", assigneeAgentId: w.ordinary.agentId });

    const again = await w.updateTask(w.ordinary, idle.id, { status: "in_review" });
    expect(again.status, JSON.stringify(again.body)).toBe(200);
    const [handed] = await w.db.select().from(issues).where(eq(issues.id, idle.id));
    expect(handed!.assigneeAgentId).toBe(w.peerB.id);
    expect((await w.capRows(w.ordinary.runId)).observed.map((row) => row.entityId)).toEqual([idle.id]);

    // A note on finished work is free; asking to resume it is not.
    expect((await w.comment(w.ordinary, finished.id, "For the record.")).status).toBe(201);
    expect((await w.capRows(w.ordinary.runId)).observed).toHaveLength(1);
    const resumed = await w.comment(w.ordinary, finished.id, "Picking this up again.", { resume: true });
    expect(resumed.status, JSON.stringify(resumed.body)).toBe(201);
    const [restarted] = await w.db.select().from(issues).where(eq(issues.id, finished.id));
    expect(restarted!.status).toBe("todo");
    expect((await w.capRows(w.ordinary.runId)).observed.map((row) => row.entityId).sort()).toEqual([idle.id, finished.id].sort());
  }, 60_000);

  it("a field edit counts while a review is under way, since the server may hand the task back to its reviewer", async () => {
    const w = await world();
    const task = await taskInReview(w, { from: w.ordinary.agentId, reviewer: w.peerA.id, approver: w.peerB.id });
    // The stage has drifted: the task is back with the agent while its review is still pending with Peer A.
    await w.db.update(issues).set({ status: "in_progress", assigneeAgentId: w.ordinary.agentId }).where(eq(issues.id, task.id));

    const edited = await w.updateTask(w.ordinary, task.id, { title: "Clearer title" });
    expect(edited.status, JSON.stringify(edited.body)).toBe(200);
    const [stored] = await w.db.select().from(issues).where(eq(issues.id, task.id));
    expect(stored!.assigneeAgentId).toBe(w.peerA.id);
    expect((await w.capRows(w.ordinary.runId)).observed.map((row) => row.entityId)).toEqual([task.id]);
  }, 60_000);

  it("counts a comment four levels below the source and names the three-level exemption in the refusal", async () => {
    process.env[LIMIT_ENV] = "1";
    const w = await world();
    const child = await w.addTask({ parentId: w.ordinary.sourceIssueId });
    const grandchild = await w.addTask({ parentId: child.id });
    const third = await w.addTask({ parentId: grandchild.id });
    const fourth = await w.addTask({ parentId: third.id });

    expect((await w.comment(w.ordinary, third.id, "Progress at level three.")).status).toBe(201);
    expect((await w.comment(w.ordinary, fourth.id, "Progress at level four.")).status).toBe(201);
    const rows = await w.capRows(w.ordinary.runId);
    expect(rows.observed.map((row) => row.entityId)).toEqual([fourth.id]);

    const refused = await w.comment(w.ordinary, fourth.id, "One more");
    expectCapRefusal(refused, 1);
    expect(refused.body.error).toContain("up to 3 levels under the task the run is working on");
  }, 60_000);

  it.each([
    ["unset", undefined],
    ["0", "0"],
  ] as const)("an ordinary agent is refused at its 61st counted write (setting %s)", async (_label, setting) => {
    if (setting !== undefined) process.env[LIMIT_ENV] = setting;
    const w = await world();
    const targets = [];
    for (let index = 0; index < 6; index += 1) targets.push(await w.addTask({ assigneeAgentId: w.peerA.id }));

    await spend(w, w.ordinary, targets, 60);
    expectCapRefusal(await w.comment(w.ordinary, targets[0]!.id, "One more"), 60);

    // What is left still goes on the agent's own work, which is free.
    expect((await w.comment(w.ordinary, w.ordinary.sourceIssueId, "Left for later: one note.")).status).toBe(201);
    const own = await w.addTask({ assigneeAgentId: w.ordinary.agentId });
    expect((await w.comment(w.ordinary, own.id, "Carry-over list.")).status).toBe(201);

    const rows = await w.capRows(w.ordinary.runId);
    expect(rows.observed).toHaveLength(60);
    expect(rows.rejected).toHaveLength(1);
  }, 180_000);

  it.each([
    ["unset", undefined],
    ["100", "100"],
  ] as const)("a low-trust agent is refused at its 21st counted write (setting %s)", async (_label, setting) => {
    if (setting !== undefined) process.env[LIMIT_ENV] = setting;
    const w = await world();
    const reviewer = await w.lowTrustActor();
    const targets = [];
    for (let index = 0; index < 4; index += 1) targets.push(await w.addTask({ assigneeAgentId: w.peerA.id }));

    await spend(w, reviewer, targets, 20);
    expectCapRefusal(await w.comment(reviewer, targets[0]!.id, "One more"), 20);
    const rows = await w.capRows(reviewer.runId);
    expect(rows.observed).toHaveLength(20);
    expect(rows.rejected).toHaveLength(1);
  }, 120_000);

  it("the setting 5 caps both an ordinary and a low-trust agent at 5", async () => {
    process.env[LIMIT_ENV] = "5";
    const w = await world();
    const reviewer = await w.lowTrustActor();
    const targets = [await w.addTask({ assigneeAgentId: w.peerA.id }), await w.addTask({ assigneeAgentId: w.peerB.id })];

    for (const actor of [w.ordinary, reviewer]) {
      await spend(w, actor, targets, 5);
      expectCapRefusal(await w.comment(actor, targets[1]!.id, "One more"), 5);
    }
  }, 120_000);

  /** The run has already made `count` counted writes. */
  async function alreadySpent(w: Awaited<ReturnType<typeof world>>, actor: Actor, targetId: string, count: number) {
    await w.db.insert(activityLog).values(Array.from({ length: count }, () => ({
      companyId: w.f.companyId, actorType: "agent" as const, actorId: actor.agentId, agentId: actor.agentId, runId: actor.runId,
      action: OBSERVED, entityType: "issue", entityId: targetId,
    })));
  }

  it.each([["ordinary", 60], ["low-trust", 20]] as const)(
    "three writes at the same moment for the last two slots of the %s agent: two land, the third is refused and saves nothing", async (trust, cap) => {
      const w = await world();
      const actor = trust === "ordinary" ? w.ordinary : await w.lowTrustActor();
      const noted = await w.addTask({ assigneeAgentId: w.peerA.id });
      const edited = await w.addTask({ assigneeAgentId: w.peerA.id });
      const asked = await w.addTask({ assigneeAgentId: w.peerB.id });
      await alreadySpent(w, actor, noted.id, cap - 2);
      const [card] = await w.db.insert(issueThreadInteractions).values({ companyId: w.f.companyId, issueId: asked.id,
        kind: "request_confirmation", status: "pending", resolverPolicy: "anyone", effectiveResolverPolicy: "anyone",
        createdByAgentId: w.peerB.id, payload: { version: 1, prompt: "Proceed?" } }).returning();

      // Nobody can write to the log until all three are waiting, so none of them has finished before another counts.
      const closed = Promise.withResolvers<void>(), opened = Promise.withResolvers<void>();
      const gate = w.db.transaction(async (tx) => {
        await tx.execute(sql`lock table ${activityLog} in share row exclusive mode`);
        closed.resolve();
        await opened.promise;
      });
      gate.catch(closed.reject);
      await closed.promise;
      // An ordinary agent comments, edits and answers a card. A low-trust agent can only comment on a colleague's task.
      const requests = Promise.all(trust === "ordinary" ? [
        w.comment(actor, noted.id, "A note"),
        w.updateTask(actor, edited.id, { title: "A new title" }),
        w.call(actor, "POST", `/issues/${asked.id}/interactions/${card!.id}/reject`, { reason: "Not now" }),
      ] : [noted, edited, asked].map((task) => w.comment(actor, task.id, "A note")));
      try {
        await expect.poll(async () => {
          const [row] = await w.db.execute<{ count: number }>(sql`select count(*)::int as count from pg_stat_activity
            where datname = current_database() and wait_event_type = 'Lock'`);
          return row!.count;
        }, { timeout: 15_000 }).toBeGreaterThanOrEqual(3);
      } finally { opened.resolve(); await gate; }
      const answers = await requests;
      const refused = answers.filter((answer) => answer.status === 429);
      expect(refused, JSON.stringify(answers.map((answer) => [answer.status, answer.body?.error]))).toHaveLength(1);
      expectCapRefusal(refused[0]!, cap);
      const landed = answers.map((answer) => answer.status === 200 || answer.status === 201);
      expect(landed.filter(Boolean)).toHaveLength(2);

      const rows = await w.capRows(actor.runId);
      expect(rows.observed).toHaveLength(cap);
      expect(rows.rejected).toHaveLength(1);
      // What is saved is what the agent was told.
      const hasNote = async (issueId: string) => (await w.db.select().from(issueComments)
        .where(and(eq(issueComments.issueId, issueId), eq(issueComments.authorAgentId, actor.agentId)))).length === 1;
      const [afterEdit] = await w.db.select().from(issues).where(eq(issues.id, edited.id));
      const [afterCard] = await w.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, card!.id));
      expect(trust === "ordinary"
        ? [await hasNote(noted.id), afterEdit!.title === "A new title", afterCard!.status === "rejected"]
        : [await hasNote(noted.id), await hasNote(edited.id), await hasNote(asked.id)]).toEqual(landed);
    }, 120_000);

  it("an edit with a comment takes the last slot whole; the next one is refused and changes neither the task nor its thread", async () => {
    const w = await world();
    const target = await w.addTask({ assigneeAgentId: w.peerA.id });
    await alreadySpent(w, w.ordinary, target.id, 59);

    const last = await w.updateTask(w.ordinary, target.id, { title: "Last edit", comment: "Last note" });
    expect(last.status, JSON.stringify(last.body)).toBe(200);
    expectCapRefusal(await w.updateTask(w.ordinary, target.id, { title: "One too many", comment: "One note too many" }), 60);

    const [stored] = await w.db.select().from(issues).where(eq(issues.id, target.id));
    expect(stored!.title).toBe("Last edit");
    const notes = await w.db.select().from(issueComments).where(eq(issueComments.issueId, target.id));
    expect(notes.map((note) => note.body)).toEqual(["Last note"]);
    const rows = await w.capRows(w.ordinary.runId);
    expect(rows.observed).toHaveLength(60);
    expect(rows.rejected.map((row) => row.details)).toMatchObject([{ kind: "update", withComment: true, count: 61, cap: 60 }]);
    expect(rows.all.filter((row) => row.action === "issue.updated")).toHaveLength(1);
  }, 60_000);
});
