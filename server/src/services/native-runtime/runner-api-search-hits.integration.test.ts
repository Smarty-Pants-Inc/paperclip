import { createHash, randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { createLocalAgentJwt } from "../../agent-auth-jwt.js";
import { runnerApiCatalog, searchRunnerApi } from "./runner-api-catalog.js";

// The agent's search_api tool, run through the runner tool authority against
// the real HTTP routes: what one search costs the agent, and what each hit
// still tells it.
describe("search_api hits through the runner tool authority", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let fixture: Awaited<ReturnType<Awaited<ReturnType<typeof startRunnerApiTestServer>>["fixture"]>>;
  const oldSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const createIssue = "POST /api/companies/{companyId}/issues";
  let calls = 0;
  const search = async (args: Record<string, unknown>) => await fixture.authority.execute({
    tool: "search_api", callId: `search-hits-${calls++}`, arguments: args,
  }) as { results: Array<Record<string, any>>; total: number; nextCursor: string | null; guidance: string };

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer();
    fixture = await server.fixture();
  }, 120_000);
  afterAll(async () => {
    try { await server?.close(); }
    finally {
      if (oldSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
      else process.env.PAPERCLIP_AGENT_JWT_SECRET = oldSecret;
    }
  });

  it("returns short hits for a plain search and finds the create-issue route", async () => {
    const plain = await search({ query: "create issue", limit: 10 });
    expect(plain.results).toHaveLength(10);
    expect(plain.results.every(row => row.detail === "short" && row.requestBody === undefined && row.responses === undefined)).toBe(true);
    expect(plain.results[0]!.operationId).toBe(createIssue);
    expect(plain.results[0]!.requestBodyFields).toEqual(expect.any(Array));
    expect(plain.guidance).toMatch(/search an exact operationId to get the full schema/i);
    // Ten whole operations with their schemas came to 52,843 characters.
    expect(JSON.stringify(plain).length).toBeLessThan(10_000);

    const worded = await search({ query: "create an issue task in a company", limit: 5 });
    expect(worded.results.every(row => row.detail === "short")).toBe(true);
    expect(worded.results.map(row => row.operationId)).toContain(createIssue);
  });

  it("returns the full operation for an exact operationId", async () => {
    const exact = await search({ query: createIssue });
    expect(exact.results.map(row => row.operationId)).toEqual([createIssue]);
    expect(exact.results[0]!.detail).toBe("full");
    expect(exact.results[0]!.requestBody?.content["application/json"]).toHaveProperty("schema");
    expect(exact.results[0]!.responses).toEqual(expect.any(Object));
    expect(exact.nextCursor).toBeNull();
  });

  it("shows an agent the fields of a new task and does not ask for a status", async () => {
    for (const operationId of [createIssue, "POST /api/issues/{id}/children"]) {
      const schema = (await search({ query: operationId })).results[0]!.requestBody?.content["application/json"].schema;
      expect(Object.keys(schema.properties ?? {}), operationId).toEqual(expect.arrayContaining([
        "title", "description", "status", "priority", "assigneeAgentId", "projectId",
      ]));
      // The server fills in the status. Listed as required, it leads an agent to
      // send the first value, backlog, and an assigned task then never starts.
      expect(schema.required ?? [], operationId).not.toContain("status");
    }
  });

  // The API document comes from a hand-written converter that answers {} for a
  // schema type it does not know. search_api reads that document, so an agent
  // then sees a body without one field and cannot tell what to send.
  it("serves no JSON request body with an empty schema", async () => {
    const token = createLocalAgentJwt(fixture.agentId, fixture.companyId, "paperclip_runner", fixture.runId);
    const response = await fetch(`${fixture.apiUrl}/api/openapi.json`, { headers: { Authorization: `Bearer ${token}` } });
    expect(response.status).toBe(200);
    const document = await response.json() as { paths: Record<string, Record<string, any>> };
    const bodies = Object.entries(document.paths).flatMap(([path, methods]) => Object.entries(methods).flatMap(([method, operation]) => {
      const json = operation?.requestBody?.content?.["application/json"];
      return json ? [{ operationId: `${method.toUpperCase()} ${path}`, schema: json.schema ?? {} }] : [];
    }));
    expect(bodies.map(body => body.operationId)).toContain(createIssue);
    expect(bodies.filter(body => Object.keys(body.schema).length === 0).map(body => body.operationId)).toEqual([]);
  });

  it("keeps each hit's authorization, caveats and skill reference", async () => {
    const restart = (await search({ query: "restart instance", limit: 1 })).results[0]!;
    expect(restart.detail).toBe("short");
    expect(restart.authorization.actor).toBeDefined();

    const defaults = (await search({ query: "save project defaults", limit: 1 })).results[0]!;
    expect(defaults.operationId).toBe("PATCH /api/projects/{id}");
    expect(defaults.description).toMatch(/existing tasks/i);
    expect(defaults.requestBodyFields).toContain("goalIds");

    const importOperation = "POST /api/companies/{companyId}/skills/import";
    const skillImport = (await search({ query: "import skill from source SKILL.md", limit: 10 })).results
      .find(row => row.operationId === importOperation);
    expect(skillImport).toMatchObject({ detail: "short", transport: "rest", authorization: { actor: "board_or_agent" } });
    expect(skillImport!.description).toMatch(/workspace.*managed/i);
    expect(skillImport!.requestBodyFields).toContain("source");
    expect((await search({ query: importOperation })).results[0]!.requestBody?.content["application/json"].schema)
      .toMatchObject({ type: "object", required: ["source"], properties: { source: { type: "string", minLength: 1 } } });

    const count = (await search({ query: "count issues", limit: 10 })).results.find(row => row.skillReference);
    expect(count?.skillReference?.section).toEqual(expect.any(String));
    expect(count?.skillReference).not.toHaveProperty("examples");
  });

  it("pages its own cursor and refuses a cursor from another ranking or hit shape", async () => {
    const query = "project";
    const first = await search({ query, limit: 2 });
    const second = await search({ query, limit: 2, cursor: first.nextCursor! });
    const firstIds = first.results.map(row => row.operationId);
    expect(second.results).toHaveLength(2);
    expect(second.results.every(row => row.detail === "short")).toBe(true);
    expect(second.results.filter(row => firstIds.includes(row.operationId))).toEqual([]);

    // A cursor kept by an agent across a server upgrade, made as the previous
    // ranking made it: catalog digest and query only. Its offset points into an
    // ordering this server no longer produces, so it is refused, not followed.
    const digest = createHash("sha256").update(JSON.stringify(runnerApiCatalog())).digest("hex");
    const previousRanking = `${createHash("sha256").update(digest).update(query).digest("hex").slice(0, 16)}:2`;
    await expect(search({ query, limit: 2, cursor: previousRanking })).rejects.toThrow(/search again without a cursor/);
    expect(() => searchRunnerApi({ query, limit: 2, cursor: previousRanking })).toThrow(/different query/);

    // The full-operation helper and the agent's tool page in different shapes.
    const fullCursor = searchRunnerApi({ query, limit: 2 }).nextCursor!;
    await expect(search({ query, limit: 2, cursor: fullCursor })).rejects.toThrow(/different query/);
    expect(() => searchRunnerApi({ query, limit: 2, cursor: first.nextCursor! })).toThrow(/different query/);
  });
});
