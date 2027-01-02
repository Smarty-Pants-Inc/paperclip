import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdir, readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, heartbeatRuns, instanceUserRoles, toolPolicies } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { grantLegacyPluginTools } from "./helpers/legacy-plugin-tools.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

/**
 * Two companies on one server, each with its own wiki. The LLM Wiki plugin is built, installed the way an admin does it and
 * runs as its own process; its tables and folders are real. Each company's wiki holds a word that the other's doesn't, so
 * whatever an answer shows of the other company is found.
 */
const PLUGIN = "paperclipai.plugin-llm-wiki", PAGE = "wiki/concepts/plan.md", SOURCE = "raw/notes.md";
if (!support.supported) console.warn(`Skipping wiki isolation tests: ${support.reason}`);
describe.skipIf(!support.supported)("the wiki of another company", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let plugin: string, mine: Company, theirs: Company;
  type Caller = (method: string, path: string, body?: unknown) => Promise<{ status: number; body: any }>;
  type Company = Awaited<ReturnType<typeof company>>;

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    const folder = fileURLToPath(new URL("../../../packages/plugins/plugin-llm-wiki", import.meta.url));
    await promisify(execFile)(process.execPath, ["esbuild.config.mjs"], { cwd: folder });
    server = await startRunnerApiTestServer({ humanSessions: true, selfHostedPlugins: true });
    const installed = await (await person(null))("POST", "/plugins/install", { packageName: folder, isLocalPath: true });
    expect([installed.status, installed.body.status], JSON.stringify(installed.body).slice(0, 500)).toEqual([200, "ready"]);
    plugin = `/plugins/${installed.body.id}`;
    [mine, theirs] = [await company("mine"), await company("theirs")];
  }, 120_000);
  afterAll(async () => { await server?.close(); vi.unstubAllEnvs(); });

  const caller = (headers: Record<string, string>): Caller => async (method, path, body) => {
    const response = await fetch(`${server.apiUrl}/api${path}`, { method, headers: { "Content-Type": "application/json", ...headers }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    return { status: response.status, body: await response.json() };
  };
  /** An owner of one company, or an admin of the server who is in none. */
  async function person(companyId: string | null) {
    const id = `person-${randomUUID()}`;
    await server.db.insert(authUsers).values({ id, name: "A person", email: `${id}@example.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    if (companyId) await server.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "owner" });
    else await server.db.insert(instanceUserRoles).values({ userId: id, role: "instance_admin" });
    return caller({ Cookie: await server.humanSession(id), Origin: server.apiUrl });
  }
  async function company(name: string) {
    const id = randomUUID(), agentId = randomUUID(), runId = randomUUID(), folder = join(server.root, `wiki-${name}`), word = `only-${name}-${id.slice(0, 8)}`;
    await mkdir(folder);
    await server.db.insert(companies).values({ id, name: `Company ${name}`, issuePrefix: `W${id.slice(0, 6).toUpperCase()}` });
    await server.db.insert(agents).values({ id: agentId, companyId: id, name: "Wiki reader", adapterType: "codex_local", adapterConfig: {}, runtimeConfig: { heartbeat: { enabled: false } }, status: "idle" });
    await server.db.insert(companyMemberships).values({ companyId: id, principalType: "agent", principalId: agentId, status: "active", membershipRole: "member" });
    await server.db.insert(heartbeatRuns).values({ id: runId, companyId: id, agentId, status: "running", invocationSource: "on_demand", contextSnapshot: {} });
    // The company has the plugin's tools, and nothing but the plugin itself refuses a call.
    await grantLegacyPluginTools(server.db, id, PLUGIN);
    await server.db.insert(toolPolicies).values(tools.map(([tool]) => ({ companyId: id, name: `Allow ${tool}`, policyType: "allow" as const, selectors: { toolName: `${PLUGIN}:${tool}` } })));
    const owner = await person(id), agent = caller({ Authorization: `Bearer ${createLocalAgentJwt(agentId, id, "codex_local", runId)}`, "X-Paperclip-Run-Id": runId });
    const act = (key: string, params: Record<string, unknown>, by = owner) => by("POST", `${plugin}/actions/${key}`, { companyId: id, params: { companyId: id, ...params } });
    const chosen = await owner("PUT", `${plugin}/companies/${id}/local-folders/wiki-root`, { path: folder });
    expect(chosen.status).toBe(200);
    for (const directory of chosen.body.requiredDirectories) await mkdir(join(folder, directory), { recursive: true });
    for (const file of chosen.body.requiredFiles) await writeFile(join(folder, file), "# New\n");
    for (const [key, params] of [["write-page", { path: "wiki/index.md", contents: `# Index\n\n${word}\n` }], ["write-page", { path: PAGE, contents: `# Plan ${word}\n\nSee [[wiki/index.md]].\n` }],
      ["capture-source", { rawPath: SOURCE, title: `Notes ${word}`, contents: `${word}\n` }]] as const) {
      const saved = await act(key, params);
      expect(saved.status, `${key} ${JSON.stringify(saved.body).slice(0, 300)}`).toBe(200);
    }
    const use = (tool: string, parameters: Record<string, unknown>, runContext: Record<string, unknown> = { agentId, runId, companyId: id }) =>
      agent("POST", "/plugins/tools/execute", { tool: `${PLUGIN}:${tool}`, parameters: { wikiId: "default", ...parameters }, runContext });
    /** Everything in the company's folder, and what its owner is shown. */
    const state = async () => {
      const files = (await readdir(folder, { recursive: true, withFileTypes: true })).filter(entry => entry.isFile()).map(entry => join(entry.parentPath, entry.name)).sort();
      const shown = await owner("POST", `${plugin}/data/pages`, { companyId: id, params: { companyId: id, includeRaw: true } });
      expect(shown.status).toBe(200);
      return { files: await Promise.all(files.map(async file => [file, await readFile(file, "utf8")])), shown: shown.body };
    };
    return { id, agentId, runId, word, owner, agent, act, use, state };
  }

  // Every tool of the plugin, with what it needs to do its work.
  const tools: ReadonlyArray<readonly [string, Record<string, unknown>]> = [
    ["wiki_search", { query: "plan" }], ["wiki_read_page", { path: PAGE }], ["wiki_list_pages", {}], ["wiki_list_sources", {}], ["wiki_read_source", { rawPath: SOURCE }], ["wiki_list_backlinks", { path: "wiki/index.md" }],
    ["wiki_propose_patch", { path: PAGE, contents: "# Proposed\n" }], ["wiki_write_page", { path: PAGE, contents: "# Overwritten\n" }], ["wiki_append_log", { entry: "- was here" }], ["wiki_update_index", { contents: "# Overwritten\n" }],
  ];

  it("is closed to an agent's tools, and its own wiki is open", async () => {
    const listed = await mine.owner("GET", "/plugins/tools");
    expect((listed.body as Array<{ name: string }>).map(tool => tool.name.split(":")[1]).sort(), "the table above has every tool").toEqual(tools.map(([tool]) => tool).sort());
    const before = [await mine.state(), await theirs.state()];
    for (const [tool, parameters] of tools) {
      const named = await mine.use(tool, { ...parameters, companyId: theirs.id });
      expect.soft(named.status, tool).toBeGreaterThanOrEqual(400);
      expect.soft(JSON.stringify(named.body), tool).toContain("companyId must match the active run's company");
      // A run that isn't its own doesn't help either.
      const borrowed = await mine.use(tool, { ...parameters, companyId: theirs.id }, { agentId: theirs.agentId, runId: theirs.runId, companyId: theirs.id });
      expect.soft(borrowed.status, `${tool} with another run`).toBe(403);
      for (const answer of [named, borrowed]) expect.soft(JSON.stringify(answer.body), tool).not.toContain(theirs.word);
    }
    expect([await mine.state(), await theirs.state()], "nothing was written").toEqual(before);

    for (const [tool, parameters] of tools) {
      const own = await mine.use(tool, { ...parameters, companyId: mine.id });
      expect.soft(own.status, `${tool} ${JSON.stringify(own.body).slice(0, 300)}`).toBe(200);
      expect.soft(JSON.stringify(own.body), tool).not.toContain(theirs.word);
      if (/search|read|list_pages|list_sources|backlinks/.test(tool)) expect.soft(JSON.stringify(own.body), `${tool} shows its own`).toContain(mine.word);
    }
    expect(await theirs.state(), "the other company's wiki is as it was").toEqual(before[1]);
  }, 60_000);

  it("is closed to a person of the first company, under the other's name and under their own", async () => {
    const before = await theirs.state();
    const reads: Array<[string, Record<string, unknown>]> = [["page-content", { path: PAGE }], ["pages", { includeRaw: true }], ["sources", {}], ["spaces", {}], ["space", { spaceSlug: "default" }], ["overview", {}], ["settings", {}], ["operations", {}]];
    for (const [key, params] of reads) {
      expect.soft((await mine.owner("POST", `${plugin}/data/${key}`, { companyId: theirs.id, params: { companyId: theirs.id, ...params } })).status, key).toBe(403);
      for (const path of [`${plugin}/data/${key}`, `${plugin}/bridge/data`]) {
        const shown = JSON.stringify((await mine.owner("POST", path, { key, companyId: mine.id, params: { ...params, companyId: theirs.id } })).body);
        for (const other of [theirs.word, theirs.id]) expect.soft(shown, `${key} ${path}`).not.toContain(other);
      }
    }
    for (const path of [`${plugin}/actions/write-page`, `${plugin}/bridge/action`]) {
      const params = { companyId: theirs.id, path: PAGE, contents: "# Overwritten\n" };
      expect.soft((await mine.owner("POST", path, { key: "write-page", companyId: theirs.id, params })).status, path).toBe(403);
      await mine.owner("POST", path, { key: "write-page", companyId: mine.id, params });
    }
    expect(await theirs.state()).toEqual(before);
    const own = await theirs.owner("POST", `${plugin}/data/page-content`, { companyId: theirs.id, params: { companyId: theirs.id, path: PAGE } });
    expect([own.status, JSON.stringify(own.body).includes(theirs.word)]).toEqual([200, true]);
  }, 60_000);

  it("isn't changed by an agent through what only a person may do, not even its own", async () => {
    const before = await theirs.state();
    for (const [key, params] of [["write-page", { path: PAGE, contents: "# By an agent\n" }], ["write-page", { path: "AGENTS.md", contents: "# By an agent\n" }], ["create-space", { displayName: "By an agent" }], ["reset-managed-agent", {}]] as const) {
      const refused = await theirs.act(key, params, theirs.agent);
      expect.soft(refused.status, key).toBeGreaterThanOrEqual(400);
      expect.soft(JSON.stringify(refused.body), key).toContain("requires a board user");
    }
    expect(await theirs.state()).toEqual(before);
    expect((await theirs.act("write-page", { path: "AGENTS.md", contents: "# By a person\n" })).status).toBe(200);
  }, 60_000);
});
