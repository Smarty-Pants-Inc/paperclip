import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { authUsers, companyMemberships, issueAccessGrants, issues } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

/**
 * Non-member fixture for the project task count (doc/ISSUE-PRIVACY.md, "CI leak-test inventory").
 * A project's taskCount is a task-derived read: the full project list, the summary view and the
 * agent's list_projects tool must count only the tasks the caller may read. Real routes on a real
 * database, called with an agent's own run token, under the default privacy mode (enforce). The
 * agent can read the open project and its two open tasks, but not a private task in the same
 * project. The control grants the agent that task: the count then includes it, so the fix
 * follows the read rule rather than dropping every private task.
 */
if (!support.supported) console.warn(`Skipping project task count privacy tests: ${support.reason}`);
describe.skipIf(!support.supported)("project taskCount for a same-company non-member of a private task", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let fixture: Awaited<ReturnType<Awaited<ReturnType<typeof startRunnerApiTestServer>>["fixture"]>>;
  let token: string;
  let privateTaskId: string;
  let ownerId: string;
  const saved = {
    secret: process.env.PAPERCLIP_AGENT_JWT_SECRET,
    apiUrl: process.env.PAPERCLIP_API_URL,
    privacyMode: process.env.PAPERCLIP_ISSUE_PRIVACY_MODE,
  };
  const restore = (key: string, value: string | undefined) => {
    if (value === undefined) delete process.env[key];
    else process.env[key] = value;
  };

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    // The default mode is the one under test: enforce.
    delete process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
    server = await startRunnerApiTestServer();
    // list_projects calls the summary route back through the server's own API origin.
    process.env.PAPERCLIP_API_URL = server.apiUrl;
    fixture = await server.fixture({ disableWakeOnDemand: true });
    token = createLocalAgentJwt(fixture.agentId, fixture.companyId, "paperclip_runner", fixture.runId)!;
    // A company member's private task in the agent's open project. Not assigned to the agent, no grant.
    ownerId = `owner-${randomUUID()}`;
    await server.db.insert(authUsers).values({ id: ownerId, name: "Task owner", email: `${ownerId}@fixture.invalid`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await server.db.insert(companyMemberships).values({ companyId: fixture.companyId, principalType: "user",
      principalId: ownerId, status: "active", membershipRole: "member" });
    privateTaskId = randomUUID();
    await server.db.insert(issues).values({ id: privateTaskId, companyId: fixture.companyId, projectId: fixture.projectId,
      title: "Owner's private task", status: "backlog", visibility: "private", privacyRootIssueId: privateTaskId,
      responsibleUserId: ownerId, createdByUserId: ownerId });
  }, 120_000);

  afterAll(async () => {
    await server?.close();
    restore("PAPERCLIP_AGENT_JWT_SECRET", saved.secret);
    restore("PAPERCLIP_API_URL", saved.apiUrl);
    restore("PAPERCLIP_ISSUE_PRIVACY_MODE", saved.privacyMode);
  });

  const call = (method: string, path: string, body?: unknown) => fetch(`${server.apiUrl}/api${path}`, {
    method, headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  const countIn = (rows: Array<{ id: string; taskCount?: number }> | undefined) =>
    rows?.find(project => project.id === fixture.projectId)?.taskCount;

  /** taskCount of the fixture's project on each surface, as this agent's run sees it. */
  async function counts() {
    const full = await call("GET", `/companies/${fixture.companyId}/projects`);
    expect(full.status).toBe(200);
    const summary = await call("GET", `/companies/${fixture.companyId}/projects?view=summary`);
    expect(summary.status).toBe(200);
    const tool = await call("POST", "/mcp/project-tools",
      { jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "list_projects", arguments: {} } });
    expect(tool.status).toBe(200);
    const toolResult = (await tool.json()).result;
    expect(toolResult.isError, toolResult.content?.[0]?.text).toBeFalsy();
    return {
      full: countIn(await full.json()),
      summary: countIn((await summary.json()).projects),
      listProjects: countIn(toolResult.structuredContent.projects),
    };
  }

  it("counts only the tasks the agent may read, on the full list, the summary and list_projects", async () => {
    // The premise: the agent cannot open the private task, and its task list omits it.
    expect((await call("GET", `/issues/${privateTaskId}`)).status).toBe(404);
    const listed = await call("GET", `/companies/${fixture.companyId}/issues?projectId=${fixture.projectId}`);
    expect(listed.status).toBe(200);
    const listedIds = ((await listed.json()) as Array<{ id: string }>).map(task => task.id);
    expect(listedIds.sort()).toEqual([fixture.issueId, fixture.blockerId].sort());

    expect(await counts()).toEqual({ full: 2, summary: 2, listProjects: 2 });
  });

  it("control: once the agent is granted the private task, every surface counts it", async () => {
    await server.db.insert(issueAccessGrants).values({ issueId: privateTaskId, subjectType: "agent",
      subjectId: fixture.agentId, source: "explicit", grantedByUserId: ownerId });
    expect((await call("GET", `/issues/${privateTaskId}`)).status).toBe(200);
    expect(await counts()).toEqual({ full: 3, summary: 3, listProjects: 3 });
  });
});
