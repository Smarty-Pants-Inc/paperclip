import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  goals,
  heartbeatRuns,
  issues,
} from "@paperclipai/db";
import type { RuntimeToolsTokenClaims } from "../runtime-tools-token.js";
import { connectionIntentService } from "../services/connection-intents.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

describeEmbeddedPostgres("connectionIntentService: GitHub app-installation method (fork)", () => {
  let db!: ReturnType<typeof createDb>;
  let cleanup: (() => Promise<void>) | undefined;
  let claims!: RuntimeToolsTokenClaims;

  beforeAll(async () => {
    const tempDb = await startEmbeddedPostgresTestDatabase("paperclip-connection-intents-app-installation-");
    cleanup = tempDb.cleanup;
    db = createDb(tempDb.connectionString);
    const companyId = randomUUID();
    const agentId = randomUUID();
    const goalId = randomUUID();
    const issueId = randomUUID();
    const runId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: "Connection tests",
      issuePrefix: "CONN",
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(authUsers).values({ id: "responsible-user", name: "Responsible user", email: "responsible@example.test", createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: "responsible-user",
      status: "active",
      membershipRole: "member",
    });
    await db.insert(goals).values({
      id: goalId,
      companyId,
      title: "Connect a service",
      level: "task",
      status: "active",
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Researcher",
      role: "researcher",
      status: "active",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      goalId,
      title: "Read Notion",
      status: "in_progress",
      priority: "medium",
      assigneeAgentId: agentId,
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      status: "running",
      responsibleUserId: "responsible-user",
      contextSnapshot: { issueId },
    });
    claims = {
      sub: agentId,
      company_id: companyId,
      run_id: runId,
      responsible_user_id: "responsible-user",
      scope: "connection_intents",
      iat: 1,
      exp: 2,
      instance_id: "test",
    };
  }, 20_000);

  afterAll(async () => {
    await cleanup?.();
  });

  it("lists Custom GitHub App after the personal access token in GitHub discovery and setup options", async () => {
    const service = connectionIntentService(db);
    const search = await service.search(claims, "github");
    const github = search.results.find((result) => result.service === "github");
    expect(github?.methods).toEqual([
      expect.objectContaining({
        key: "mcp-key",
        label: "Personal access token (advanced)",
        auth: "api_key",
        purpose: "tool",
      }),
      expect.objectContaining({
        key: "app-installation",
        label: "Custom GitHub App",
        auth: "api_key",
        purpose: "tool",
      }),
    ]);
    expect(github?.methods.map((method) => method.key)).toEqual([
      "mcp-key",
      "app-installation",
    ]);

    const request = await service.request(claims, "github");
    const setup = await service.setupOptions(request.interactionId!);
    expect(setup.service.methods).toEqual([
      expect.objectContaining({
        key: "mcp-key",
        label: "Personal access token (advanced)",
        auth: "api_key",
      }),
      expect.objectContaining({
        key: "app-installation",
        label: "Custom GitHub App",
        auth: "api_key",
      }),
    ]);
    expect(setup.service.methods.map((method) => method.key)).toEqual([
      "mcp-key",
      "app-installation",
    ]);
  });
});
