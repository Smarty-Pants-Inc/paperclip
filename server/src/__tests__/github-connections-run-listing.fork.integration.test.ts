import { generateKeyPairSync, randomBytes, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterEach, expect, it, vi } from "vitest";
import { agents, connectionGrantDelegations, connectionGrants, toolApplications, toolCatalogEntries, toolConnections } from "@paperclipai/db";
import { writeConnectionCredential } from "../services/connection-credentials.js";
import { toolAccessService } from "../services/tool-access.js";
import { githubCredentialsFixture } from "./helpers/github-credentials-fixture.js";
import {
  createRemoteMcpToolFixture,
  createTestToolGatewayService,
  createToolGatewayDbHarness,
  describeToolGatewayEmbeddedPostgres,
} from "./helpers/tool-gateway-service-harness.js";

describeToolGatewayEmbeddedPostgres("GitHub connections offered to a run (fork)", () => {
  const harness = createToolGatewayDbHarness();
  const { seed } = githubCredentialsFixture(() => harness.db);
  afterEach(() => { vi.unstubAllGlobals(); });

  async function fixture(delegated: boolean, options: { saved?: string; suspended?: boolean } = {}) {
    const db = harness.db;
    const binding = await seed();
    const { companyId, agentId } = binding;
    const access = toolAccessService(db);
    const gateway = createTestToolGatewayService(db);
    const other = delegated ? "acme-play/game" : "acme-games/demo";
    const repositories = ["acme/core", other];
    const lookups: string[] = [];
    const mints: string[] = [];
    // Only the external GitHub API is simulated. The vault, grants, installation
    // selection, catalog, instructions and signed run references are real.
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    const key = generateKeyPairSync("rsa", { modulusLength: 2048 }).privateKey.export({ type: "pkcs8", format: "pem" });
    vi.stubGlobal("fetch", async (url: string, init: RequestInit) => {
      const match = /^https:\/\/api\.github\.com\/app\/installations\/([12])(\/access_tokens)?$/.exec(url);
      if (!match) return new Response(null, { status: 404 });
      const repository = repositories[Number(match[1]) - 1]!;
      if (init.method === "GET" && !match[2]) {
        lookups.push(repository);
        if (options.suspended && match[1] === "2") return new Response(null, { status: 404 });
        return Response.json({ account: { login: repository.split("/")[0] }, repository_selection: "selected" });
      }
      if (init.method === "POST" && match[2]) {
        mints.push(repository);
        return Response.json({ token: randomUUID(), expires_at: new Date(Date.now() + 3600_000).toISOString() });
      }
      return new Response(null, { status: 405 });
    });

    async function install(repository: string, index: number) {
      const dedicated = delegated && index === 1;
      const { application, connection, catalogEntry } = await createRemoteMcpToolFixture(db, companyId);
      await db.update(toolApplications).set({ name: repository }).where(eq(toolApplications.id, application.id));
      const saved = index === 1 ? options.saved ?? repository : repository;
      const configPath = "credentials.privateKey";
      const { secret } = await writeConnectionCredential(db, {
        companyId, connectionName: repository, configPath, label: "Test App", value: key.toString(),
      });
      await db.update(toolConnections).set({
        name: repository, createdAt: new Date(Date.UTC(2025, 0, index + 1)),
        authKind: "api_key", credentialSource: "paperclip_vault",
        config: {
          url: "https://api.githubcopilot.com/mcp/", sourceTemplateKey: "github", connectionMethodKey: "app-installation",
          methodConfig: { appId: "1234", installationId: String(index + 1), repositories: saved, permissionProfile: "read" },
        },
      }).where(eq(toolConnections.id, connection.id));
      await db.update(toolCatalogEntries).set({ description: repository }).where(eq(toolCatalogEntries.id, catalogEntry.id));
      await access.finishGalleryAppConnection(companyId, connection.id, {
        enabledCatalogEntryIds: [catalogEntry.id], askFirstCatalogEntryIds: [],
        agentInstructions: { enabled: true, text: `Checklist for ${repository}.` },
        access: dedicated ? { agentIds: [agentId] } : "all_agents",
      });
      const [grant] = await db.update(connectionGrants).set({
        credentialSecretRefs: [{ secretId: secret.id, configPath, versionSelector: "latest" }],
      }).where(eq(connectionGrants.connectionId, connection.id)).returning();
      if (dedicated) {
        const [owner] = await db.insert(agents).values({
          companyId, name: "App owner", role: "engineer", adapterType: "process",
        }).returning();
        await db.update(toolConnections).set({ credentialPolicy: "per_agent" }).where(eq(toolConnections.id, connection.id));
        await db.update(connectionGrants).set({ kind: "agent", subjectAgentId: owner!.id, isDefault: false })
          .where(eq(connectionGrants.id, grant!.id));
        await db.insert(connectionGrantDelegations).values({ companyId, grantId: grant!.id, agentId, createdByUserId: "A" });
      }
      return connection.id;
    }

    await install("acme/core", 0);
    const secondId = await install(other, 1);
    const { token: sessionToken } = await gateway.createSession(binding);
    const search = () => gateway.searchRunTools({ ...binding, sessionToken, query: "" });
    const guidance = () => gateway.resolveConnectionInstructionsForRun(binding);
    return { binding, sessionToken, gateway, search, guidance, repositories, lookups, mints, secondId };
  }

  for (const delegated of [true, false]) {
    it(`offers tools and guidance for the older company App and the ${delegated ? "delegated dedicated" : "second company"} App`, async () => {
      const { search, guidance, repositories, lookups, mints } = await fixture(delegated);
      const { tools } = await search();
      const instructions = await guidance();
      expect.soft(tools.map(tool => tool.description).sort()).toEqual([...repositories].sort());
      for (const repository of repositories) expect.soft(instructions?.text).toContain(`Checklist for ${repository}.`);
      expect(lookups.sort()).toEqual(delegated ? ["acme/core"] : [...repositories].sort());
      expect(mints).toEqual([]);
    });
  }

  it("refuses the delegated tool reference for a repository served by the company App", async () => {
    const { search, guidance, gateway, sessionToken, binding, mints } = await fixture(true);
    const tool = (await search()).tools.find(entry => entry.description === "acme-play/game")!;
    const deliveredInstructions = (await guidance())!.text;
    await expect(gateway.executeTool({
      sessionToken, runTarget: { ...binding, ref: tool.ref, deliveredInstructions }, parameters: { owner: "acme", repo: "core" },
    })).rejects.toMatchObject({ reasonCode: "run_tool_unavailable" });
    expect(mints).toEqual(["acme/core"]);
  });

  it("uses the default choice for an App without a saved repository", async () => {
    const { search, guidance } = await fixture(false, { saved: "" });
    expect((await search()).tools.map(tool => tool.description)).toEqual(["acme/core"]);
    expect((await guidance())?.text).not.toContain("Checklist for acme-games/demo.");
  });

  it("offers an App whose first saved repository goes to another App, by a later repository of its own", async () => {
    const { search, guidance, repositories, lookups } = await fixture(false, { saved: "acme/core, acme-games/demo" });
    expect((await search()).tools.map(tool => tool.description).sort()).toEqual([...repositories].sort());
    expect((await guidance())?.text).toContain("Checklist for acme-games/demo.");
    expect(new Set(lookups).size).toBe(2);
  });

  it("stops after a bounded number of saved repositories", async () => {
    const others = Array.from({ length: 25 }, (_, index) => `acme/shared-${index}`);
    const { search } = await fixture(false, { saved: [...others, "acme-games/demo"].join(",") });
    expect((await search()).tools.map(tool => tool.description)).toEqual(["acme/core"]);
  });

  it("shares an unavailable installation result within a listing, not across listings", async () => {
    const { search, guidance, lookups } = await fixture(false, { suspended: true });
    expect((await search()).tools.map(tool => tool.description)).toEqual(["acme/core"]);
    expect(lookups.filter(repo => repo === "acme-games/demo")).toHaveLength(1);
    const instructions = await guidance();
    expect(instructions?.text).toContain("Checklist for acme/core.");
    expect(instructions?.text).not.toContain("Checklist for acme-games/demo.");
    expect(lookups.filter(repo => repo === "acme-games/demo")).toHaveLength(2);
  });

  for (const state of ["revoked", "disabled"]) {
    it(`withholds tools and guidance for a ${state} second App`, async () => {
      const { search, guidance, secondId } = await fixture(false);
      if (state === "revoked") {
        await harness.db.update(connectionGrants).set({ status: "revoked", isDefault: false })
          .where(eq(connectionGrants.connectionId, secondId));
      } else {
        await harness.db.update(toolConnections).set({ enabled: false }).where(eq(toolConnections.id, secondId));
      }
      expect((await search()).tools.map(tool => tool.description)).toEqual(["acme/core"]);
      const instructions = await guidance();
      expect(instructions?.text).toContain("Checklist for acme/core.");
      expect(instructions?.text).not.toContain("Checklist for acme-games/demo.");
    });
  }
});
