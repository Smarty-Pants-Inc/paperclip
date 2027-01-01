import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { companyMemberships, toolConnections } from "@paperclipai/db";
import { createRuntimeToolsToken } from "../runtime-tools-token.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

// An agent asks for GitHub, and a person sets it up: real server, routes and PostgreSQL. This fork also offers an App
// of one's own ("Custom GitHub App"). It must say for which installation and repositories it is, and with which
// permissions, before anything is saved. Upstream's app-definitions and connection-intents tests don't know that choice.
if (!support.supported) console.warn(`Skipping GitHub setup tests: ${support.reason}`);

describe.skipIf(!support.supported)("setting up GitHub for an agent", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let f: Awaited<ReturnType<typeof server.fixture>>;
  let person: Record<string, string>;
  const previous = { secret: process.env.PAPERCLIP_AGENT_JWT_SECRET, url: process.env.PAPERCLIP_API_URL };

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer({ humanSessions: true });
    process.env.PAPERCLIP_API_URL = server.apiUrl;
    f = await server.fixture({ connectionScenario: "fresh", disableWakeOnDemand: true });
    await server.db.update(companyMemberships).set({ membershipRole: "owner" }).where(eq(companyMemberships.principalId, f.responsibleUserId!));
    person = { Cookie: await server.humanSession(f.responsibleUserId!), Origin: server.apiUrl };
  }, 120_000);
  afterAll(async () => {
    await server?.close();
    for (const [name, value] of [["PAPERCLIP_AGENT_JWT_SECRET", previous.secret], ["PAPERCLIP_API_URL", previous.url]] as const) {
      if (value === undefined) delete process.env[name]; else process.env[name] = value;
    }
  });

  const call = async (method: "GET" | "POST", path: string, body?: unknown, headers: Record<string, string> = {}) => {
    const response = await fetch(server.apiUrl + path, { method, headers: { "Content-Type": "application/json", ...headers },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    return { status: response.status, body: await response.json().catch(() => null) as any };
  };
  const agent = (path: string, body: unknown) => call("POST", `/runtime-tools/connections/${path}`, body, {
    Authorization: `Bearer ${createRuntimeToolsToken({ companyId: f.companyId, agentId: f.agentId, runId: f.runId,
      responsibleUserId: f.responsibleUserId! })!.token}` });
  const keys = (methods: Array<{ key: string }>) => methods.map((method) => method.key);

  it("offers the agent and the person the same three ways, and neither the review bot nor an AI sign-in", async () => {
    const found = await agent("search", { query: "github" });
    expect(found.status, JSON.stringify(found.body)).toBe(200);
    const results = found.body.results as Array<{ service: string; methods: Array<{ key: string; purpose: string; auth: string }> }>;
    const offered = results.find((result) => result.service === "github")!.methods;
    const ways = ["mcp-key", "app-installation", "github-app"];
    expect(keys(offered)).toEqual(ways);
    for (const method of offered) expect(method).toMatchObject({ purpose: "tool", auth: "api_key" });
    // The review bot and Copilot are services of their own.
    expect(keys(results.find((result) => result.service === "github-copilot")!.methods)).toEqual(["copilot-token"]);

    const asked = await agent("request", { service: "github" });
    expect(asked.body, JSON.stringify(asked.body)).toMatchObject({ state: "needs_user_action", connectionId: null, interactionId: expect.any(String) });
    const setup = await call("GET", `/api/connection-intents/${asked.body.interactionId}/setup-options`, undefined, person);
    expect(setup.status, JSON.stringify(setup.body)).toBe(200);
    expect(keys(setup.body.service.methods)).toEqual(ways);
  }, 60_000);

  it("asks a person for nothing but reviewed details, across every app in the gallery", async () => {
    const gallery = await call("GET", `/api/companies/${f.companyId}/tools/gallery`, undefined, person);
    expect(gallery.status).toBe(200);
    type Field = { key: string; required?: boolean; advanced?: boolean; hidden?: boolean };
    const apps = gallery.body.apps as Array<{ slug: string; methods: Array<{ key: string; tenantFields?: Field[]; extensionFields?: Field[] }> }>;
    const required = apps.flatMap((app) => app.methods.flatMap((method) => [...method.tenantFields ?? [], ...method.extensionFields ?? []]
      .filter((field) => field.required && !field.advanced && !field.hidden).map((field) => `${app.slug}:${method.key}:${field.key}`)));
    // Who leaves the permissions as they are gives the smallest ones.
    expect(apps.find((app) => app.slug === "github")!.methods.find((method) => method.key === "app-installation")!.tenantFields)
      .toContainEqual(expect.objectContaining({ key: "permissionProfile", defaultValue: "read" }));
    // A new line here is one more thing a person must know before an app works. The secrets themselves aren't in it.
    expect(required.sort()).toEqual([
      "aws:aws-access-key:accessLevel",
      "aws:aws-access-key:endpointRegion",
      "aws:aws-role:accessLevel",
      "aws:aws-role:endpointRegion",
      "checkly:rest-api-key:accountId",
      "clickhouse:mcp-oauth:serviceId",
      "convex:rest-api-key:deployment",
      "descope:rest-api-key:projectId",
      "fibery:rest-api-key:workspace",
      "github:app-installation:appId",
      "github:app-installation:installationId",
      "github:app-installation:permissionProfile",
      "github:app-installation:repositories",
      "github:github-app:appId",
      "grafana:rest-api-key:stack",
      "harvest:rest-api-key:accountId",
      "htmlcss-to-image:rest-api-key:userId",
      "hygraph:rest-api-key:contentEndpoint",
      "make:mcp-api-token:zone",
      "meilisearch:rest-api-key:projectHost",
      "mux:rest-api-key:tokenId",
      "nhost:rest-api-key:region",
      "nhost:rest-api-key:subdomain",
      "onesignal:rest-api-key:appId",
      "plausible:plausible-api-key:siteId",
      "shopify:storefront-mcp:storeDomain",
      "shopify:ucp-commerce:storeDomain",
      "stytch:api-key:projectId",
      "supabase:management-api:projectRef",
      "trello:rest-api-key:consumerKey",
      "vercel:rest-api-key:teamId",
      "weaviate:rest-api-key:clusterHost",
    ]);
  }, 60_000);

  it("saves nothing for an App of one's own until its App, installation, repositories and permissions are named", async () => {
    const complete = { appId: "123456", installationId: "12345678", repositories: "acme/backend", permissionProfile: "read" };
    const connect = async (configValues: Record<string, string>) => {
      const answer = await call("POST", `/api/companies/${f.companyId}/tools/apps/connect`, { galleryKey: "github",
        connectionMethodKey: "app-installation", grantKind: "organization", name: "Own App", configValues,
        credentialValues: { "credentials.privateKey": "made-up, signs nothing" } }, person);
      return [answer.status, answer.body?.error];
    };
    const without = (key: keyof typeof complete) => Object.fromEntries(Object.entries(complete).filter(([name]) => name !== key));
    expect(await connect(without("appId"))).toEqual([400, "Missing connection setting: App ID or Client ID"]);
    expect(await connect(without("installationId"))).toEqual([400, "Missing connection setting: Installation ID"]);
    expect(await connect(without("repositories"))).toEqual([400, "Missing connection setting: Repositories"]);
    // Neither "all repositories" nor a made-up permission is a choice.
    expect(await connect({ ...complete, repositories: "*" })).toEqual([502, "The GitHub App repository selection is invalid"]);
    expect(await connect({ ...complete, permissionProfile: "everything" })).toEqual([400, "GitHub permissions has an invalid option"]);
    // With everything named, it's only the made-up key that stops it, before GitHub is asked.
    expect(await connect(complete)).toEqual([502, "The GitHub App private key is invalid"]);
    expect(await server.db.select().from(toolConnections).where(eq(toolConnections.companyId, f.companyId))).toEqual([]);
  }, 60_000);
});
