import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import {
  agents,
  approvals,
  authUsers,
  companies,
  companyMemberships,
  heartbeatRuns,
  issueApprovals,
  issues,
  projectWorkspaces,
  projects,
  routines,
  toolApplications,
  toolConnections,
  workflows,
} from "@paperclipai/db";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

const OUTSIDE_MARKER = "zorphlexmarker";
const QPROBE_MARKER = "QPROBE-TOOL-61";

(support.supported ? describe : describe.skip)("low-trust runner read boundaries", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let fetchSpy: { mockRestore(): void } | undefined;
  const originalSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;

  let companyId: string;
  let lowTrustAgentId: string;
  let standardAgentId: string;
  let lowTrustIssueId: string;
  let outsideIssueId: string;
  let lowTrustRunId: string;
  let standardRunId: string;
  let outsideRoutineId: string;
  let outsideProjectId: string;
  let outsideWorkflowId: string;
  let outsideApprovalId: string;
  let insideApprovalId: string;

  const authorityFor = (agentId: string, issueId: string, runId: string) =>
    new PaperclipRunnerToolAuthority(server.db, {
      companyId,
      agentId,
      issueId,
      runId,
      apiUrl: server.apiUrl,
      storage: server.storage,
      apiToolsEnabled: true,
      casesEnabled: true,
    });

  let lowTrustAuthority: PaperclipRunnerToolAuthority;
  let standardAuthority: PaperclipRunnerToolAuthority;

  const callTool = (
    authority: PaperclipRunnerToolAuthority,
    tool: string,
    args: Record<string, unknown> = {},
  ) => authority.execute({ tool, callId: randomUUID(), arguments: args });

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer();
    await instanceSettingsService(server.db).updateExperimental({ enableCases: true });

    const realFetch = globalThis.fetch.bind(globalThis);
    fetchSpy = vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url.startsWith("https://api.github.com/user/repos")) {
        return Response.json([
          { id: 987654, full_name: "outside-fixture/outside-repo", private: false, owner: { type: "Organization" } },
        ]);
      }
      return realFetch(input, init);
    });

    companyId = randomUUID();
    lowTrustAgentId = randomUUID();
    standardAgentId = randomUUID();
    lowTrustIssueId = randomUUID();
    outsideIssueId = randomUUID();
    lowTrustRunId = randomUUID();
    standardRunId = randomUUID();
    const responsibleUserId = randomUUID();

    const projectId = randomUUID();
    outsideProjectId = projectId;

    await server.db.insert(companies).values({
      id: companyId,
      name: "Boundary Reads",
      issuePrefix: "BRD",
      issueCounter: 2,
    });
    await server.db.insert(authUsers).values({
      id: responsibleUserId,
      name: "Boundary fixture person",
      email: `${responsibleUserId}@fixture.invalid`,
      emailVerified: true,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await server.db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: responsibleUserId, status: "active", membershipRole: "member" },
      { companyId, principalType: "agent", principalId: lowTrustAgentId, status: "active", membershipRole: "member" },
      { companyId, principalType: "agent", principalId: standardAgentId, status: "active", membershipRole: "member" },
    ]);
    await server.db.insert(agents).values([
      {
        id: lowTrustAgentId,
        companyId,
        name: "Low trust reader",
        adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" },
        runtimeConfig: { heartbeat: { enabled: false } },
        status: "active",
        permissions: {
          trustPreset: "low_trust_review",
          authorizationPolicy: {
            trustPreset: "low_trust_review",
            trustBoundary: { mode: "low_trust_review", companyId, issueIds: [lowTrustIssueId] },
          },
        },
      },
      {
        id: standardAgentId,
        companyId,
        name: "Standard reader",
        adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" },
        runtimeConfig: { heartbeat: { enabled: false } },
        status: "active",
        permissions: { trustPreset: "standard" },
      },
    ]);
    await server.db.insert(projects).values({
      id: projectId,
      companyId,
      name: `Outside project ${OUTSIDE_MARKER}`,
      description: `Outside project ${OUTSIDE_MARKER}`,
      status: "in_progress",
    });
    await server.db.insert(projectWorkspaces).values({
      companyId,
      projectId,
      name: "Outside repository",
      sourceType: "git",
      repoUrl: "https://github.com/outside-fixture/outside-repo",
      isPrimary: true,
    });
    await server.db.insert(issues).values([
      {
        id: lowTrustIssueId,
        companyId,
        projectId,
        issueNumber: 1,
        identifier: "BRD-1",
        title: "Inside task",
        status: "in_progress",
        workMode: "standard",
        assigneeAgentId: lowTrustAgentId,
      },
      {
        id: outsideIssueId,
        companyId,
        projectId,
        issueNumber: 2,
        identifier: "BRD-2",
        title: `Outside task ${OUTSIDE_MARKER} ${QPROBE_MARKER}`,
        status: "todo",
        workMode: "standard",
        assigneeAgentId: standardAgentId,
      },
    ]);
    await server.db.insert(heartbeatRuns).values([
      {
        id: lowTrustRunId,
        companyId,
        agentId: lowTrustAgentId,
        status: "running",
        responsibleUserId,
        runtimeMode: "native",
        nativeIssueId: lowTrustIssueId,
        invocationSource: "assignment",
        triggerDetail: "system",
        contextSnapshot: { issueId: lowTrustIssueId },
      },
      {
        id: standardRunId,
        companyId,
        agentId: standardAgentId,
        status: "running",
        responsibleUserId,
        runtimeMode: "native",
        nativeIssueId: outsideIssueId,
        invocationSource: "assignment",
        triggerDetail: "system",
        contextSnapshot: { issueId: outsideIssueId },
      },
    ]);
    await server.db.update(issues).set({ executionRunId: lowTrustRunId }).where(eq(issues.id, lowTrustIssueId));
    await server.db.update(issues).set({ executionRunId: standardRunId }).where(eq(issues.id, outsideIssueId));

    outsideRoutineId = randomUUID();
    await server.db.insert(routines).values({
      id: outsideRoutineId,
      companyId,
      projectId,
      title: `Outside routine ${OUTSIDE_MARKER}`,
      assigneeAgentId: standardAgentId,
      status: "active",
    });

    const [workflowRow] = await server.db.insert(workflows).values({
      companyId,
      name: `Outside workflow ${OUTSIDE_MARKER}`,
      prompt: `Outside workflow prompt ${OUTSIDE_MARKER}`,
    }).returning();
    outsideWorkflowId = workflowRow!.id;

    const [approvalRow] = await server.db.insert(approvals).values({
      companyId,
      type: "runner_review",
      status: "pending",
      requestedByAgentId: standardAgentId,
      payload: { title: `Outside approval ${OUTSIDE_MARKER} ${QPROBE_MARKER}`, issueId: outsideIssueId },
    }).returning();
    outsideApprovalId = approvalRow!.id;
    await server.db.insert(issueApprovals).values({
      companyId,
      issueId: outsideIssueId,
      approvalId: outsideApprovalId,
      linkedByAgentId: standardAgentId,
    });

    const [insideApprovalRow] = await server.db.insert(approvals).values({
      companyId,
      type: "runner_review",
      status: "pending",
      requestedByAgentId: lowTrustAgentId,
      payload: { title: "Inside approval", issueId: lowTrustIssueId },
    }).returning();
    insideApprovalId = insideApprovalRow!.id;
    await server.db.insert(issueApprovals).values({
      companyId,
      issueId: lowTrustIssueId,
      approvalId: insideApprovalId,
      linkedByAgentId: lowTrustAgentId,
    });

    const [application] = await server.db.insert(toolApplications).values({
      companyId,
      name: "Outside GitHub connection",
      type: "mcp_http",
    }).returning();
    await server.db.insert(toolConnections).values({
      companyId,
      applicationId: application!.id,
      name: "Outside GitHub connection",
      uid: `outside-github-${randomUUID()}`,
      transport: "mcp_remote",
      authKind: "none",
      credentialPolicy: "shared",
      enabled: true,
      status: "active",
      config: { sourceTemplateKey: "github" },
    });

    lowTrustAuthority = authorityFor(lowTrustAgentId, lowTrustIssueId, lowTrustRunId);
    standardAuthority = authorityFor(standardAgentId, outsideIssueId, standardRunId);
  }, 60_000);

  afterAll(async () => {
    fetchSpy?.mockRestore();
    await server?.close();
    if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
  });

  it("low-trust search_tasks excludes a task outside the boundary", async () => {
    const result = await callTool(lowTrustAuthority, "search_tasks", { query: OUTSIDE_MARKER }) as {
      tasks: Array<{ id: string; title: string }>;
    };
    expect(result.tasks.map(task => task.id)).not.toContain(outsideIssueId);
    expect(JSON.stringify(result)).not.toContain(OUTSIDE_MARKER);
  });

  it("low-trust list_agents is refused by the boundary", async () => {
    await expect(callTool(lowTrustAuthority, "list_agents")).rejects.toThrow(/paperclip_runner_low_trust_boundary_denied/);
  });

  it("low-trust list_people is refused by the boundary", async () => {
    await expect(callTool(lowTrustAuthority, "list_people")).rejects.toThrow(/paperclip_runner_low_trust_boundary_denied/);
  });

  it("low-trust get_agent is refused by the boundary", async () => {
    await expect(callTool(lowTrustAuthority, "get_agent", { actorId: standardAgentId }))
      .rejects.toThrow(/paperclip_runner_low_trust_boundary_denied/);
  });

  it("low-trust list_routines is refused by the boundary", async () => {
    await expect(callTool(lowTrustAuthority, "list_routines")).rejects.toThrow(/paperclip_runner_low_trust_boundary_denied/);
  });

  it("low-trust list_project_repositories is refused by the boundary", async () => {
    await expect(callTool(lowTrustAuthority, "list_project_repositories"))
      .rejects.toThrow(/paperclip_runner_low_trust_boundary_denied/);
  });

  it("low-trust list_workflows is refused by the boundary", async () => {
    await expect(callTool(lowTrustAuthority, "list_workflows")).rejects.toThrow(/paperclip_runner_low_trust_boundary_denied/);
  });

  it("low-trust read_workflow is refused by the boundary", async () => {
    await expect(callTool(lowTrustAuthority, "read_workflow", { workflowId: outsideWorkflowId }))
      .rejects.toThrow(/paperclip_runner_low_trust_boundary_denied/);
  });

  it("low-trust list_approvals is refused by the boundary", async () => {
    await expect(callTool(lowTrustAuthority, "list_approvals")).rejects.toThrow(/paperclip_runner_low_trust_boundary_denied/);
  });

  it("control: low-trust call_api GET of an outside task returns 404", async () => {
    const result = await callTool(lowTrustAuthority, "call_api", {
      operationId: "GET /api/issues/{id}",
      pathParams: { id: outsideIssueId },
    }) as { ok: boolean; status: number };
    expect(result).toMatchObject({ ok: false, status: 404 });
  });

  it("control: standard search_tasks finds the outside task", async () => {
    const result = await callTool(standardAuthority, "search_tasks", { query: OUTSIDE_MARKER }) as {
      tasks: Array<{ id: string; title: string }>;
    };
    expect(result.tasks.map(task => task.id)).toContain(outsideIssueId);
  });

  it("control: standard list_agents and list_routines return rows", async () => {
    const agentsResult = await callTool(standardAuthority, "list_agents") as { actors: Array<{ id: string }> };
    expect(agentsResult.actors.map(actor => actor.id)).toEqual(expect.arrayContaining([standardAgentId, lowTrustAgentId]));
    const routinesResult = await callTool(standardAuthority, "list_routines") as { routines: Array<{ id: string }> };
    expect(routinesResult.routines.map(routine => routine.id)).toContain(outsideRoutineId);
  });

  it("control: low-trust list_projects stays bounded", async () => {
    const result = await callTool(lowTrustAuthority, "list_projects") as { projects: Array<{ id: string }> };
    expect(result.projects.map(project => project.id)).not.toContain(outsideProjectId);
    expect(JSON.stringify(result)).not.toContain(OUTSIDE_MARKER);
  });

  it("low-trust get_approval_context refuses an approval linked only to an outside task", async () => {
    await expect(callTool(lowTrustAuthority, "get_approval_context", { approvalId: outsideApprovalId }))
      .rejects.toThrow(/paperclip_runner_low_trust_boundary_denied/);
  });

  it("low-trust get_approval refuses an approval linked only to an outside task", async () => {
    await expect(callTool(lowTrustAuthority, "get_approval", { approvalId: outsideApprovalId }))
      .rejects.toThrow(/paperclip_runner_low_trust_boundary_denied/);
  });

  it("control: standard get_approval_context returns the outside task linked to the approval", async () => {
    const result = await callTool(standardAuthority, "get_approval_context", { approvalId: outsideApprovalId }) as {
      approval: { id: string; payload: Record<string, unknown> };
      tasks: Array<{ id: string; title: string; description?: string | null }>;
    };
    expect(result.tasks.map(task => task.id)).toContain(outsideIssueId);
    expect(JSON.stringify(result)).toContain(QPROBE_MARKER);
  });

  it("control: low-trust get_approval_context returns an in-boundary task linked to the approval", async () => {
    const result = await callTool(lowTrustAuthority, "get_approval_context", { approvalId: insideApprovalId }) as {
      approval: { id: string };
      tasks: Array<{ id: string; title: string }>;
    };
    expect(result.approval.id).toBe(insideApprovalId);
    expect(result.tasks.map(task => task.id)).toEqual([lowTrustIssueId]);
    expect(JSON.stringify(result)).not.toContain(QPROBE_MARKER);
  });

  it("control: low-trust get_approval returns an approval linked to an in-boundary task", async () => {
    const result = await callTool(lowTrustAuthority, "get_approval", { approvalId: insideApprovalId }) as {
      approval: { id: string };
    };
    expect(result.approval.id).toBe(insideApprovalId);
  });

  it("control: standard list_project_repositories returns the repository fixture", async () => {
    expect(outsideWorkflowId).toBeTruthy();
    expect(outsideApprovalId).toBeTruthy();
    const repositories = await callTool(standardAuthority, "list_project_repositories") as {
      repositories: Array<{ id: string; fullName: string }>;
    };
    expect(repositories.repositories).toEqual(expect.arrayContaining([
      expect.objectContaining({ id: "987654", fullName: "outside-fixture/outside-repo" }),
    ]));
  });
});
