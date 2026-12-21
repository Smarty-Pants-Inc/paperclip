import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq } from "drizzle-orm";
import {
  agents,
  authUsers,
  companies,
  companyMemberships,
  companySkills,
  heartbeatRuns,
  issues,
  projects,
  workflows,
} from "@paperclipai/db";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { companySkillService } from "../services/company-skills.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

const COMPANY_WRITE_MARKER = "zorphlexcompanywritemarker";
const LOW_TRUST_DENIAL_CODE = /paperclip_runner_low_trust_boundary_denied/;

(support.supported ? describe : describe.skip)("low-trust runner company write boundaries", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const originalSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;

  let companyId: string;
  let lowTrustAgentId: string;
  let standardAgentId: string;
  let lowTrustIssueId: string;
  let outsideIssueId: string;
  let lowTrustRunId: string;
  let standardRunId: string;
  let existingWorkflowId: string;
  let existingSkillId: string;
  let existingVersionId: string;

  const existingWorkflow = {
    name: "Existing workflow before low-trust writes",
    prompt: "Existing workflow prompt before low-trust writes.",
  };
  const existingSkillName = "existing-company-skill";
  const existingSkillDescription = "Existing company skill description.";
  const existingSkillMarkdown = [
    "---",
    `name: ${existingSkillName}`,
    `description: ${existingSkillDescription}`,
    "---",
    "",
    "Existing company skill body before low-trust writes.",
    "",
  ].join("\n");

  let lowTrustAuthority: PaperclipRunnerToolAuthority;
  let standardAuthority: PaperclipRunnerToolAuthority;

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

  const callTool = (
    authority: PaperclipRunnerToolAuthority,
    tool: string,
    args: Record<string, unknown> = {},
  ) => authority.execute({ tool, callId: randomUUID(), arguments: args });

  const workflowRows = async () =>
    (await server.db.select().from(workflows).where(eq(workflows.companyId, companyId)))
      .map((row) => ({ id: row.id, name: row.name, prompt: row.prompt }));
  const skillRows = async () =>
    (await server.db.select().from(companySkills).where(eq(companySkills.companyId, companyId)))
      .map((row) => ({
        id: row.id,
        name: row.name,
        slug: row.slug,
        markdown: row.markdown,
        tagline: row.tagline,
        categories: row.categories,
        currentVersionId: row.currentVersionId,
      }));
  const completeSkillMarkdown = (name: string, description: string, body: string) =>
    ["---", `name: ${name}`, `description: ${description}`, "---", "", body, ""].join("\n");
  const readWorkflowPrompt = async (workflowId: string) => {
    const page = await callTool(standardAuthority, "read_workflow", { workflowId }) as {
      ok: boolean;
      data: string;
      snapshot: string;
      responseText: { nextOffsetBytes: number | null };
    };
    let offsetBytes = 0;
    let text = page.data;
    let current = page;
    while (current.responseText.nextOffsetBytes !== null) {
      offsetBytes = current.responseText.nextOffsetBytes;
      current = await callTool(standardAuthority, "read_workflow", {
        workflowId,
        snapshot: page.snapshot,
        responseText: { offsetBytes },
      }) as typeof page;
      text += current.data;
    }
    return JSON.parse(text) as { id: string; name: string; prompt: string };
  };

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer();
    await instanceSettingsService(server.db).updateExperimental({ enableCases: true });

    companyId = randomUUID();
    lowTrustAgentId = randomUUID();
    standardAgentId = randomUUID();
    lowTrustIssueId = randomUUID();
    outsideIssueId = randomUUID();
    lowTrustRunId = randomUUID();
    standardRunId = randomUUID();
    const responsibleUserId = randomUUID();
    const projectId = randomUUID();

    await server.db.insert(companies).values({
      id: companyId,
      name: "Company Write Boundaries",
      issuePrefix: "CWB",
      issueCounter: 2,
    });
    await server.db.insert(authUsers).values({
      id: responsibleUserId,
      name: "Company write fixture person",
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
        name: "Low trust company writer",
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
        name: "Standard company writer",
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
      name: "Company write project",
      status: "in_progress",
    });
    await server.db.insert(issues).values([
      {
        id: lowTrustIssueId,
        companyId,
        projectId,
        issueNumber: 1,
        identifier: "CWB-1",
        title: "Low-trust review task",
        status: "in_progress",
        workMode: "standard",
        assigneeAgentId: lowTrustAgentId,
        executionPolicy: {
          authorizationPolicy: {
            trustPreset: "low_trust_review",
            trustBoundary: { mode: "low_trust_review", companyId, issueIds: [lowTrustIssueId] },
          },
        },
      },
      {
        id: outsideIssueId,
        companyId,
        projectId,
        issueNumber: 2,
        identifier: "CWB-2",
        title: "Standard task",
        status: "in_progress",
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

    const [workflowRow] = await server.db.insert(workflows).values({
      companyId,
      ...existingWorkflow,
    }).returning();
    existingWorkflowId = workflowRow!.id;

    const seededSkill = await companySkillService(server.db).createLocalSkill(companyId, {
      name: existingSkillName,
      description: existingSkillDescription,
      markdown: existingSkillMarkdown,
    });
    existingSkillId = seededSkill.id;
    existingVersionId = seededSkill.currentVersionId!;
    expect(existingVersionId).toBeTruthy();

    lowTrustAuthority = authorityFor(lowTrustAgentId, lowTrustIssueId, lowTrustRunId);
    standardAuthority = authorityFor(standardAgentId, outsideIssueId, standardRunId);
  }, 60_000);

  afterAll(async () => {
    await server?.close();
    if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
  });

  it("advertises the five company-write tools to the low-trust run without changing the tool list", () => {
    const names = lowTrustAuthority.definitions().map(tool => tool.name);
    expect(names).toEqual(expect.arrayContaining([
      "create_workflow",
      "update_workflow",
      "create_skill",
      "update_skill",
      "update_skill_details",
    ]));
  });

  it("refuses a low-trust create_workflow with the boundary error and writes no workflow", async () => {
    const before = await workflowRows();
    const name = `Low-trust created workflow ${COMPANY_WRITE_MARKER}`;
    const prompt = `Low-trust created workflow prompt ${COMPANY_WRITE_MARKER}.`;
    await expect(callTool(lowTrustAuthority, "create_workflow", {
      idempotencyKey: "low-trust-create-workflow",
      name,
      prompt,
    })).rejects.toThrow(LOW_TRUST_DENIAL_CODE);
    const after = await workflowRows();
    expect(after).toEqual(before);
    expect(JSON.stringify(after)).not.toContain(COMPANY_WRITE_MARKER);
    const listed = await callTool(standardAuthority, "list_workflows", {}) as { data: Array<{ id: string; name: string }> };
    expect(JSON.stringify(listed)).not.toContain(COMPANY_WRITE_MARKER);
  });

  it("refuses a low-trust update_workflow with the boundary error and leaves the workflow unchanged", async () => {
    const name = `Low-trust updated workflow ${COMPANY_WRITE_MARKER}`;
    const prompt = `Low-trust updated workflow prompt ${COMPANY_WRITE_MARKER}.`;
    await expect(callTool(lowTrustAuthority, "update_workflow", {
      workflowId: existingWorkflowId,
      idempotencyKey: "low-trust-update-workflow",
      name,
      prompt,
    })).rejects.toThrow(LOW_TRUST_DENIAL_CODE);
    const [row] = await server.db.select().from(workflows).where(eq(workflows.id, existingWorkflowId));
    expect(row).toMatchObject(existingWorkflow);
    expect(JSON.stringify(row)).not.toContain(COMPANY_WRITE_MARKER);
    const readBack = await readWorkflowPrompt(existingWorkflowId);
    expect(readBack).toMatchObject({ id: existingWorkflowId, ...existingWorkflow });
    expect(JSON.stringify(readBack)).not.toContain(COMPANY_WRITE_MARKER);
  });

  it("refuses a low-trust create_skill with the boundary error and writes no company skill", async () => {
    const before = await skillRows();
    const name = `low-trust-created-skill-${COMPANY_WRITE_MARKER}`;
    const description = `Low-trust created skill description ${COMPANY_WRITE_MARKER}.`;
    await expect(callTool(lowTrustAuthority, "create_skill", {
      idempotencyKey: "low-trust-create-skill",
      name,
      description,
      markdown: completeSkillMarkdown(name, description, `Low-trust created skill body ${COMPANY_WRITE_MARKER}.`),
    })).rejects.toThrow(LOW_TRUST_DENIAL_CODE);
    const after = await skillRows();
    expect(after).toEqual(before);
    expect(JSON.stringify(after)).not.toContain(COMPANY_WRITE_MARKER);
    const searched = await callTool(standardAuthority, "search_skills", { query: COMPANY_WRITE_MARKER }) as {
      skills: Array<{ id: string; name: string }>;
    };
    expect(searched.skills).toEqual([]);
  });

  it("refuses a low-trust update_skill with the boundary error and leaves skill content unchanged", async () => {
    const before = await skillRows();
    await expect(callTool(lowTrustAuthority, "update_skill", {
      skillId: existingSkillId,
      expectedVersionId: existingVersionId,
      idempotencyKey: "low-trust-update-skill",
      markdown: completeSkillMarkdown(
        existingSkillName,
        existingSkillDescription,
        `Low-trust updated skill body ${COMPANY_WRITE_MARKER}.`,
      ),
    })).rejects.toThrow(LOW_TRUST_DENIAL_CODE);
    const after = await skillRows();
    expect(after).toEqual(before);
    expect(JSON.stringify(after)).not.toContain(COMPANY_WRITE_MARKER);
    const loaded = await callTool(standardAuthority, "load_skill", { skill: existingSkillId }) as {
      skillId: string;
      text: string;
      versionId: string;
    };
    expect(loaded).toMatchObject({ skillId: existingSkillId, versionId: existingVersionId, text: existingSkillMarkdown });
    expect(JSON.stringify(loaded)).not.toContain(COMPANY_WRITE_MARKER);
  });

  it("refuses a low-trust update_skill_details with the boundary error and leaves skill details unchanged", async () => {
    const before = await skillRows();
    await expect(callTool(lowTrustAuthority, "update_skill_details", {
      skillId: existingSkillId,
      tagline: `Low-trust planted tagline ${COMPANY_WRITE_MARKER}`,
      categories: [`low-trust-category-${COMPANY_WRITE_MARKER}`],
    })).rejects.toThrow(LOW_TRUST_DENIAL_CODE);
    const after = await skillRows();
    expect(after).toEqual(before);
    expect(JSON.stringify(after)).not.toContain(COMPANY_WRITE_MARKER);
    const [row] = await server.db.select().from(companySkills).where(eq(companySkills.id, existingSkillId));
    expect(row).toMatchObject({ tagline: null, categories: [] });
  });

  it("control: a standard run can create a workflow and a trusted read surfaces its text", async () => {
    const name = `Standard created workflow ${COMPANY_WRITE_MARKER}`;
    const prompt = `Standard created workflow prompt ${COMPANY_WRITE_MARKER}.`;
    const created = await callTool(standardAuthority, "create_workflow", {
      idempotencyKey: "standard-create-workflow",
      name,
      prompt,
    }) as { ok: boolean; status: number; data: { id: string; name: string } };
    expect(created).toMatchObject({ ok: true, status: 201, data: { name } });
    const [row] = await server.db.select().from(workflows).where(eq(workflows.id, created.data.id));
    expect(row).toMatchObject({ companyId, name, prompt });
    const listed = await callTool(standardAuthority, "list_workflows", {}) as {
      data: Array<{ id: string; name: string }>;
    };
    expect(listed.data).toEqual(expect.arrayContaining([expect.objectContaining({ id: created.data.id, name })]));
    const readBack = await readWorkflowPrompt(created.data.id);
    expect(readBack).toMatchObject({ id: created.data.id, name, prompt });
  });

  it("control: a standard run can create a company skill and trusted reads surface its text", async () => {
    const name = `standard-created-skill-${COMPANY_WRITE_MARKER}`;
    const description = `Standard created skill description ${COMPANY_WRITE_MARKER}.`;
    const markdown = completeSkillMarkdown(name, description, `Standard created skill body ${COMPANY_WRITE_MARKER}.`);
    const created = await callTool(standardAuthority, "create_skill", {
      idempotencyKey: "standard-create-skill",
      name,
      description,
      markdown,
    }) as { id: string; name: string; slug: string };
    expect(created).toMatchObject({ name, slug: name });
    const [row] = await server.db.select().from(companySkills).where(eq(companySkills.id, created.id));
    expect(row).toMatchObject({ companyId, name, slug: name, markdown });
    const searched = await callTool(standardAuthority, "search_skills", { query: COMPANY_WRITE_MARKER }) as {
      skills: Array<{ id: string; name: string; description: string | null }>;
    };
    expect(searched.skills).toEqual(expect.arrayContaining([
      expect.objectContaining({ id: created.id, name, description }),
    ]));
    const loaded = await callTool(standardAuthority, "load_skill", { skill: created.id }) as {
      skillId: string;
      text: string;
    };
    expect(loaded).toMatchObject({ skillId: created.id, text: markdown });
  });

  it("control: a low-trust run can still write on its own task", async () => {
    const body = `Low-trust own-task comment ${COMPANY_WRITE_MARKER}.`;
    const result = await callTool(lowTrustAuthority, "comment_on_task", {
      taskId: lowTrustIssueId,
      body,
    }) as { ok: boolean; status: number; data: { issueId: string; body: string; authorAgentId: string } };
    expect(result).toMatchObject({
      ok: true,
      status: 201,
      data: { issueId: lowTrustIssueId, body, authorAgentId: lowTrustAgentId },
    });
  });
});
