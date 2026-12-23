// Fork-only suite: a GitHub App connection lends its repositories only while it is installed.
// Upstream caches the project repository catalog for 60 seconds. After the App's last install is
// removed, the same viewer must not list or select its repositories from that cache, whether the
// install went through putConnectionInstalls or was removed by another path.
//
// Real database and the real routes. Only GitHub's network calls are faked: the App installation
// token and the installation's repository list.
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { expect, it, vi } from "vitest";
import { principalPermissionGrants, toolConnectionInstalls, toolConnections } from "@paperclipai/db";

const github = vi.hoisted(() => ({
  repositories: [{ id: "987654321", fullName: "acme/app-repo", private: true }],
}));

vi.mock("../services/github-app-credentials.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../services/github-app-credentials.js")>()),
  resolveGitHubAppCredential: vi.fn(async () => ({ token: "ghs_fork_test_installation_token" })),
}));

vi.mock("../services/tool-access/github-access-discovery.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../services/tool-access/github-access-discovery.js")>()),
  loadGitHubTokenRepositories: vi.fn(async () => github.repositories.map((repository) => ({ ...repository }))),
}));

import { projectRoutes } from "../routes/projects.js";
import { toolAccessService } from "../services/tool-access.js";
import { routeApp, seedCompanyWithBoardAccess } from "./helpers/route-test-harness.js";
import {
  createRemoteMcpToolFixture,
  createToolGatewayDbHarness,
  describeToolGatewayEmbeddedPostgres,
} from "./helpers/tool-gateway-service-harness.js";

describeToolGatewayEmbeddedPostgres("a GitHub App's uninstall reaches the cached repository catalog (fork)", () => {
  const harness = createToolGatewayDbHarness();
  // The board owner's default grants reference the company, so they go before the harness clears companies.
  const withCleanup = (body: () => Promise<void>) => async () => {
    try { await body(); } finally { await harness.db.delete(principalPermissionGrants); }
  };

  async function installedGitHubApp() {
    const db = harness.db;
    const seeded = await seedCompanyWithBoardAccess(db, "GitHub App catalog");
    const { connection } = await createRemoteMcpToolFixture(db, seeded.companyId);
    await db.update(toolConnections).set({
      name: "GitHub App",
      authKind: "api_key",
      config: {
        sourceTemplateKey: "github",
        connectionMethodKey: "app-installation",
        methodConfig: { appId: "1234", installationId: "5678", repositories: "acme/app-repo" },
      },
    }).where(eq(toolConnections.id, connection.id));
    await db.insert(toolConnectionInstalls).values({
      companyId: seeded.companyId, connectionId: connection.id, targetType: "company", targetId: seeded.companyId,
    });
    const app = routeApp(db, seeded.actor, projectRoutes);
    // The first read fills the 60-second catalog cache with the App's repository.
    const listed = await request(app).get(`/api/companies/${seeded.companyId}/project-repositories`);
    expect(listed.status).toBe(200);
    expect(listed.body.repositories.map((repository: { id: string }) => repository.id)).toEqual(["987654321"]);
    return { ...seeded, connectionId: connection.id, app };
  }

  async function expectRepositoryRefused(app: ReturnType<typeof routeApp>, companyId: string) {
    const listed = await request(app).get(`/api/companies/${companyId}/project-repositories`);
    expect(listed.status).toBe(200);
    expect(listed.body.repositories).toEqual([]);
    const selected = await request(app).post(`/api/companies/${companyId}/projects`)
      .send({ name: "Uses the uninstalled App's repository", repositoryIds: ["987654321"] });
    expect(selected.status).toBe(422);
    expect(selected.body.error).toContain("no longer available");
  }

  it("refuses the repository at once after the last install is removed through putConnectionInstalls", withCleanup(async () => {
    const { companyId, userId, connectionId, app } = await installedGitHubApp();
    await toolAccessService(harness.db).putConnectionInstalls(connectionId, { installs: [] }, { actorType: "user", actorId: userId });
    await expectRepositoryRefused(app, companyId);
  }));

  it("refuses the repository at once after the last install is removed by another path", withCleanup(async () => {
    const { companyId, connectionId, app } = await installedGitHubApp();
    // Another server process, or a transaction-scoped service, removes the install: this process's
    // cache is not told, so a cached catalog must check the App's installs again.
    await harness.db.delete(toolConnectionInstalls).where(and(
      eq(toolConnectionInstalls.companyId, companyId), eq(toolConnectionInstalls.connectionId, connectionId),
    ));
    await expectRepositoryRefused(app, companyId);
  }));
});
