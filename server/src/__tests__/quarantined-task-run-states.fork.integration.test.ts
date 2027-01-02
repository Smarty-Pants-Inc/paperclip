/**
 * A run's task is saved in several places: the run's task column, its native binding and two ids in its context. An
 * agent may open and list a quarantined task of its own only from the run that works on it, and may not manage
 * connections from that run. This file asks the server for all three in every state of those places, through its real
 * routes with the run's own token, so that each check keeps finding the run's task as the others do. A request to bind
 * a secret takes the native binding first, for itself only.
 *
 * The runs, the tasks and the quarantine are written to the database: no route leaves a run in each of these states.
 */
import { randomUUID } from "node:crypto";
import { companyMemberships, heartbeatRuns, issues, principalPermissionGrants } from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

describe("a quarantined task, by the state of the run that asks", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const savedSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer();
  }, 120_000);
  afterAll(async () => {
    try { await server?.close(); }
    finally {
      if (savedSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
      else process.env.PAPERCLIP_AGENT_JWT_SECRET = savedSecret;
    }
  });

  type Tasks = { quarantined: string; other: string };
  type Answers = { opened: string; listed: boolean; connections: string };
  const ITS_TASK: Answers = { opened: "given", listed: true, connections: "deny_low_trust_boundary" };
  const NOT_ITS_TASK: Answers = { opened: "issue_not_visible", listed: false, connections: "given" };

  const states: Array<[
    state: string,
    run: (tasks: Tasks) => Partial<typeof heartbeatRuns.$inferInsert>,
    answers: Answers,
    then?: (tasks: Tasks, runId: string) => Promise<unknown>,
  ]> = [
    ["its task column names it", (t) => ({ issueId: t.quarantined }), ITS_TASK],
    ["its native binding names it", (t) => ({ nativeIssueId: t.quarantined }), ITS_TASK],
    ["its context names it as the issue", (t) => ({ contextSnapshot: { issueId: t.quarantined } }), ITS_TASK],
    ["its context names it as the task", (t) => ({ contextSnapshot: { taskId: t.quarantined } }), ITS_TASK],
    ["every place names it", (t) => ({
      issueId: t.quarantined, nativeIssueId: t.quarantined, contextSnapshot: { issueId: t.quarantined, taskId: t.quarantined },
    }), ITS_TASK],
    ["no place names a task", () => ({}), NOT_ITS_TASK],
    ["it works on another task", (t) => ({ issueId: t.other, nativeIssueId: t.other }), NOT_ITS_TASK],
    // It holds the task beside its own. Opening counts that; the list counts only the run's own task.
    ["it works on another task and has checked this one out", (t) => ({ issueId: t.other, nativeIssueId: t.other }),
      { opened: "given", listed: false, connections: "given" },
      (t, runId) => server.db.update(issues).set({ checkoutRunId: runId, executionRunId: runId }).where(eq(issues.id, t.quarantined))],
    // Managing connections refuses such a run before it looks at the task's trust.
    ["its context has an empty issue id and names this one as the task",
      (t) => ({ contextSnapshot: { issueId: "", taskId: t.quarantined } }), { ...NOT_ITS_TASK, connections: "Run task identity is invalid" }],
    ["its native binding names a task that does not exist, and its context this one",
      (t) => ({ nativeIssueId: randomUUID(), contextSnapshot: { issueId: t.quarantined } }), ITS_TASK],
    ["its own task was deleted, and its native binding has named this one since", (t) => ({ issueId: t.other }), NOT_ITS_TASK,
      async (t, runId) => {
        await server.db.delete(issues).where(eq(issues.id, t.other));
        await server.db.update(heartbeatRuns).set({ nativeIssueId: t.quarantined }).where(eq(heartbeatRuns.id, runId));
      }],
  ];

  it.each(states)("%s", async (_state, run, answers, then) => {
    const f = await server.fixture({ connectionScenario: "fresh", disableWakeOnDemand: true });
    const { companyId, agentId, projectId } = f;
    const responsibleUserId = f.responsibleUserId!;
    // The person may manage connections, and so may the agent that works for them.
    await server.db.update(companyMemberships).set({ membershipRole: "owner" })
      .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, responsibleUserId)));
    await server.db.insert(companyMemberships).values({
      companyId, principalType: "agent", principalId: agentId, status: "active", membershipRole: "member",
    });
    await server.db.insert(principalPermissionGrants).values([
      { companyId, principalType: "user", principalId: responsibleUserId, permissionKey: "tools:manage_connections" },
      { companyId, principalType: "agent", principalId: agentId, permissionKey: "tools:manage_connections" },
    ]);

    const tasks: Tasks = { quarantined: randomUUID(), other: randomUUID() };
    const task = { companyId, projectId, status: "in_progress", assigneeAgentId: agentId };
    await server.db.insert(issues).values([
      { ...task, id: tasks.other, title: "Ordinary work" },
      {
        ...task, id: tasks.quarantined, title: "From an untrusted source",
        executionPolicy: {
          trustPreset: LOW_TRUST_REVIEW_PRESET,
          authorizationPolicy: { trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, companyId, projectIds: [projectId] } },
        },
        sourceTrust: { preset: LOW_TRUST_REVIEW_PRESET, disposition: "quarantined" },
      },
    ]);
    const runId = randomUUID();
    await server.db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, status: "running", responsibleUserId, contextSnapshot: {}, ...run(tasks),
    });
    await then?.(tasks, runId);

    const token = createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId, responsibleUserId);
    const get = async (path: string) => {
      const response = await fetch(`${server.apiUrl}/api${path}`, { headers: { Authorization: `Bearer ${token}`, "X-Paperclip-Run-Id": runId } });
      const body = await response.json();
      return { body, answer: response.ok ? "given" : String(body.details?.reason ?? body.code ?? body.error) };
    };
    const opened = await get(`/issues/${tasks.quarantined}`);
    const list = await get(`/companies/${companyId}/issues`);
    const connections = await get(`/companies/${companyId}/tools/connections`);
    expect(list.answer).toBe("given");
    const listed = (list.body as Array<{ id: string }>).map((row) => row.id);
    expect(listed).toContain(f.issueId);
    expect({ opened: opened.answer, listed: listed.includes(tasks.quarantined), connections: connections.answer }).toEqual(answers);
  }, 60_000);
});
