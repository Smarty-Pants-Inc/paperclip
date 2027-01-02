import { randomBytes, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { createServer as createHttpServer, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companyMemberships, createDb, heartbeatRuns, instanceUserRoles, issueComments, toolProfileBindings, toolProfileEntries, toolProfiles } from "@paperclipai/db";
import { pluginAppSlug } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { freePort, signUp, startServerProcess, STARTUP_DEADLINE_MS, type ServerProcess } from "./helpers/private-work-switch.js";
import { removeTestHome } from "./remove-test-home.js";

// An agent calls a plugin's tool from a person's own chat: the server tells the plugin whose chat it is, from the run.
// The real server runs as its own process, two installed plugins run in their real workers and hand back the run
// context they were given, and the agent's run makes each call itself, with its own key.

// The command the agent runs: it does what the test orders, one request at a time, until an order is null.
const PUPPET = `(async () => {
  const report = async (answer) => (await fetch(process.env.PUPPET_SINK, { method: "POST",
    body: JSON.stringify({ runId: process.env.PAPERCLIP_RUN_ID, answer }) })).json();
  let order = await report(null);
  while (order) {
    const res = await fetch(process.env.PAPERCLIP_API_URL + "/api" + order.path, { method: order.method,
      headers: { authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "content-type": "application/json", ...order.headers },
      body: order.body === undefined ? undefined : JSON.stringify(order.body) });
    order = await report({ status: res.status, body: await res.json().catch(() => null) });
  }
})();`;

type Answer = { status: number; body: any };
interface Run { runId: string; call(method: string, path: string, body?: unknown, headers?: Record<string, string>): Promise<Answer>; end(): void }

/** Gives a run to the case that waits for one on its task; any other run, such as a chat's follow-up, ends at once. */
function puppetSink(taskOf: (runId: string) => Promise<string | null>) {
  const waiting = new Map<string, (run: Run) => void>();
  const live = new Map<string, { response: ServerResponse; answered?: (answer: Answer) => void }>();
  const order = (runId: string, value: unknown) => live.get(runId)!.response.end(JSON.stringify(value));
  const server = createHttpServer(async (req, res) => {
    let text = "";
    for await (const chunk of req) text += chunk;
    const { runId, answer } = JSON.parse(text) as { runId: string; answer: Answer | null };
    const known = live.get(runId);
    if (known) {
      known.response = res;
      known.answered!(answer!);
      return;
    }
    const taskId = (await taskOf(runId)) ?? "";
    const wanted = waiting.get(taskId);
    if (!wanted) return void res.end("null");
    waiting.delete(taskId);
    live.set(runId, { response: res });
    wanted({
      runId,
      call: (method, path, body, headers) => new Promise<Answer>((resolve) => {
        live.get(runId)!.answered = resolve;
        order(runId, { method, path, body, headers });
      }),
      end: () => order(runId, null),
    });
  });
  return { server, nextRun: (taskId: string) => new Promise<Run>((resolve) => { waiting.set(taskId, resolve); }) };
}

const SCREEN = "example.screen";
const LEGACY = "example.legacy-screen";
const spec = { name: "where", displayName: "Where", description: "Say where the call comes from", parametersSchema: { type: "object" } };

describe("whose chat a plugin tool call comes from, on the running server", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let server: ServerProcess;
  let companyId = "";
  let agentId = "";
  const sink = puppetSink(async (runId) => (await db.select({ taskId: heartbeatRuns.issueId }).from(heartbeatRuns)
    .where(eq(heartbeatRuns.id, runId)))[0]?.taskId ?? null);
  const people: Record<"ada" | "ben", { id: string; cookie: string }> = {} as never;
  const as = (who: keyof typeof people) => async (method: string, path: string, body?: unknown) => {
    const result = await server.api(people[who].cookie, method, path, body);
    expect(result.status, `${method} ${path}: ${JSON.stringify(result.body)}`).toBeLessThan(300);
    return result.body;
  };

  async function install(name: string, fields: object, register: string) {
    const root = join(home, name);
    await mkdir(root);
    await writeFile(join(root, "package.json"), JSON.stringify({
      name, version: "1.0.0", type: "module", paperclipPlugin: { manifest: "./manifest.js", worker: "./worker.js" },
    }));
    await writeFile(join(root, "manifest.js"), `export default ${JSON.stringify({
      id: name, apiVersion: 1, version: "1.0.0", displayName: name, description: "Hands back its run context", author: "Example",
      categories: ["connector"], entrypoints: { worker: "./worker.js" }, ...fields,
    })}`);
    const sdk = new URL("../../node_modules/@paperclipai/plugin-sdk/dist/index.js", import.meta.url);
    await writeFile(join(root, "worker.js"), `
      import { definePlugin, runWorker } from ${JSON.stringify(sdk.href)};
      const where = async (params, run) => ({ content: "here", data: { run } });
      runWorker(definePlugin({ async setup(ctx) { ${register} } }), import.meta.url);`);
    const ada = as("ada");
    expect((await ada("POST", "/plugins/install", { packageName: root, isLocalPath: true })).status).toBe("ready");
    const legacy = name === LEGACY;
    const connected = await ada("POST", `/companies/${companyId}/tools/apps/connect`, {
      galleryKey: pluginAppSlug(name, legacy ? "default" : "screen"), connectionMethodKey: legacy ? "default" : "none",
    });
    await ada("POST", `/companies/${companyId}/tools/apps/${connected.connectionId}/finish`, {
      enabledCatalogEntryIds: connected.catalog.map((entry: { id: string }) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents",
    });
  }

  /** The run context each plugin was given, over every way an agent's run can reach a plugin's tool. */
  async function contexts(run: Run) {
    const claim = { chat: { userId: people.ben.id, latestMessage: null } };
    const session = await run.call("POST", "/tool-gateway/sessions", { runId: run.runId });
    expect(session.status, JSON.stringify(session.body)).toBe(201);
    const token = { "x-paperclip-tool-gateway-token": session.body.token as string };
    const listed = await run.call("GET", "/tool-gateway/tools", undefined, token);
    const names = (listed.body as Array<{ name: string; providerType: string }>).filter((tool) => tool.providerType.startsWith("paperclip_plugin"));
    expect(names.map((tool) => tool.providerType).sort()).toEqual(["paperclip_plugin", "paperclip_plugin_connection"]);
    const found: Record<string, any> = {};
    for (const tool of names) {
      // The agent claims a chat in the arguments: they never reach the context.
      const called = await run.call("POST", "/tool-gateway/tools/call", { tool: tool.name, parameters: claim }, token);
      expect(called.status, JSON.stringify(called.body)).toBe(200);
      found[tool.providerType] = called.body.result.data?.run ?? called.body.result.result.data.run;
    }
    const direct = await run.call("POST", "/plugins/tools/execute", { tool: `${LEGACY}:where`, parameters: claim,
      runContext: { agentId, runId: run.runId, companyId, ...claim, connection: { id: "forged" } } });
    expect(direct.status, JSON.stringify(direct.body)).toBe(200);
    found.direct = direct.body.result.data.run;
    expect(found.direct.connection).toBeUndefined();
    for (const context of Object.values(found)) expect(context).toMatchObject({ agentId, runId: run.runId, companyId });
    return Object.values(found);
  }

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "plugin-tool-chat-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-plugin-tool-chat-");
    db = createDb(database.connectionString);
    server = await startServerProcess(database.connectionString, home, await freePort());
    for (const name of ["ada", "ben"] as const) people[name] = await signUp(server, name);
    await db.insert(instanceUserRoles).values({ userId: people.ada.id, role: "instance_admin" });
    companyId = (await as("ada")("POST", "/companies", { name: "Tool chat test" })).id;
    await db.insert(companyMemberships).values(
      { companyId, principalType: "user", principalId: people.ben.id, status: "active", membershipRole: "owner" });
    await new Promise<void>((resolve) => sink.server.listen(0, "127.0.0.1", resolve));
    [{ id: agentId }] = await db.insert(agents).values({ companyId, name: "Smarty", role: "general", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", PUPPET],
        env: { PUPPET_SINK: `http://127.0.0.1:${(sink.server.address() as AddressInfo).port}` } },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } }).returning({ id: agents.id }) as [{ id: string }];
    await as("ada")("PATCH", "/instance/settings/experimental", { enableAgentChat: true });
    await install(SCREEN, { capabilities: ["connectors.provide"], apps: [{
      schemaVersion: 1, slug: "screen", name: "Screen", description: "Screen", categories: ["developer"],
      branding: { logoUrl: "/brands/apps/api-key-generic.svg" }, urlPatterns: [],
      methods: [{ key: "none", auth: "none", transport: "plugin", ownershipModes: ["customer"], whenToUse: "Use it.", guidanceMd: "Connect it.",
        riskTier: "S1", tools: { kind: "static", list: [{ name: "where", description: spec.description, risk: "read", parametersSchema: { type: "object" } }] } }],
    }] }, `ctx.connectors.register("screen", "where", where);`);
    await install(LEGACY, { capabilities: ["agent.tools.register"], tools: [spec] }, `ctx.tools.register("where", ${JSON.stringify(spec)}, where);`);
    // A legacy tool also needs a profile that names it.
    const [profile] = await db.insert(toolProfiles).values({ companyId, profileKey: "legacy-screen", name: "Legacy screen", defaultAction: "deny" }).returning();
    await db.insert(toolProfileBindings).values({ companyId, profileId: profile!.id, targetType: "agent", targetId: agentId });
    await db.insert(toolProfileEntries).values({ companyId, profileId: profile!.id, selectorType: "tool_name", effect: "include", toolName: `${LEGACY}:where` });
  }, STARTUP_DEADLINE_MS + 60_000);

  afterAll(async () => {
    await server?.stop();
    await new Promise<void>((resolve) => sink.server.close(() => resolve()));
    await db?.$client.end();
    await database?.cleanup();
    if (home) await removeTestHome(home);
  });

  const newest = async (issueId: string, userId: string) => {
    const rows = await db.select({ id: issueComments.id, createdAt: issueComments.createdAt }).from(issueComments)
      .where(and(eq(issueComments.issueId, issueId), eq(issueComments.authorUserId, userId)));
    const last = rows.sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime())[0]!;
    return { id: last.id, createdAt: last.createdAt.toISOString() };
  };

  it("names the person and their newest message in an ordinary chat, and nothing to another person's session", async () => {
    const ada = as("ada");
    const chat = await ada("POST", `/companies/${companyId}/chats/${agentId}`, {});
    const started = sink.nextRun(chat.id);
    await ada("POST", `/issues/${chat.id}/comments`, { body: "Open my projects, please", clientRequestId: randomUUID() });
    const run = await started;
    const first = await newest(chat.id, people.ada.id);
    for (const context of await contexts(run)) expect(context.chat).toEqual({ userId: people.ada.id, latestMessage: first });

    // She writes into the reply that is on its way; the agent's own words don't count.
    await run.call("POST", `/issues/${chat.id}/comments`, { body: "On it." });
    await ada("POST", `/issues/${chat.id}/comments`, { body: "And then the inbox", clientRequestId: randomUUID() });
    const second = await newest(chat.id, people.ada.id);
    expect(second.id).not.toBe(first.id);
    for (const context of await contexts(run)) {
      expect(context.chat).toEqual({ userId: people.ada.id, latestMessage: second });
      expect(JSON.stringify(context)).not.toMatch(/projects|inbox|On it|Chat with/);
      expect(JSON.stringify(context)).not.toContain(chat.id);
    }

    // Ben, who owns the organization, opens a session on Ada's run.
    const opened = await as("ben")("POST", "/tool-gateway/sessions", { companyId, agentId, runId: run.runId });
    const withToken = async (method: string, path: string, body?: unknown) =>
      server.api(null, method, path, body, { "x-paperclip-tool-gateway-token": opened.token });
    const tools = (await withToken("GET", "/tool-gateway/tools")).body as unknown as Array<{ name: string; providerType: string }>;
    const plugin = tools.filter((tool) => tool.providerType.startsWith("paperclip_plugin"));
    expect(plugin).toHaveLength(2);
    for (const tool of plugin) {
      const called = await withToken("POST", "/tool-gateway/tools/call", { tool: tool.name, parameters: {} });
      expect(called.status, JSON.stringify(called.body)).toBe(200);
      expect(JSON.stringify(called.body)).toContain(run.runId);
      expect(JSON.stringify(called.body)).not.toContain(people.ada.id);
    }
    const direct = await server.api(people.ada.cookie, "POST", "/plugins/tools/execute", { tool: `${LEGACY}:where`, parameters: {},
      runContext: { agentId, runId: run.runId, companyId, chat: { userId: people.ada.id, latestMessage: null } } });
    expect(direct.status, JSON.stringify(direct.body)).toBe(200);
    expect(direct.body.result.data.run).toEqual({ agentId, runId: run.runId, companyId, projectId: "" });
    run.end();
  }, 120_000);

  it("names the person in the private chat that onboarding creates", async () => {
    const ben = as("ben");
    const chat = await ben("POST", `/companies/${companyId}/chats/${agentId}/onboarding`, {});
    expect(chat.visibility).toBe("private");
    const started = sink.nextRun(chat.id);
    await ben("POST", `/issues/${chat.id}/comments`, { body: "Show me my first task", clientRequestId: randomUUID() });
    const run = await started;
    const message = await newest(chat.id, people.ben.id);
    for (const context of await contexts(run)) expect(context.chat).toEqual({ userId: people.ben.id, latestMessage: message });
    run.end();
  }, 120_000);

  it("says nothing in a task, also when the person wrote it and comments on it", async () => {
    const task = await as("ada")("POST", `/companies/${companyId}/issues`, { title: "List my projects", assigneeAgentId: agentId, status: "backlog" });
    const started = sink.nextRun(task.id);
    await as("ada")("PATCH", `/issues/${task.id}`, { status: "todo" });
    const run = await started;
    await as("ada")("POST", `/issues/${task.id}/comments`, { body: "Open my projects", clientRequestId: randomUUID() });
    for (const context of await contexts(run)) expect(context).not.toHaveProperty("chat");
    run.end();
  }, 120_000);
});
