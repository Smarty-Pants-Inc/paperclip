// Fork. Each run on a managed AI connection registers the connection's web address beside its key. So a question card whose
// choice id is a word of the address's host name was hidden from agents, its answer was not sent, and the person was asked to
// send it again. An id that is only a piece of that host name now passes. The address itself stays masked in text.
// - The first suite is black box. The real server runs as its own process on a real database, and only HTTP is used: a person
//   makes the connection, the agents and the tasks; each task's first run asks one question and ends; the person answers; the
//   server starts the next run. A stand-in for the model's command line records what that run is given. No model is called.
// - The second suite reads one task's cards through the real routes, on a real database: as the agents of two people, and as an
//   agent that works for nobody.
// An id stays hidden and unsent if it lies inside the connection's key, the address's path, an address that carries a credential,
// an address that is also saved as a secret, or an address that is not one of this company's AI connections.
// Values are made up.
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { chmodSync, mkdirSync, mkdtempSync, openSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agents, companyMemberships, heartbeatRuns, issues, issueThreadInteractions, toolConnections } from "@paperclipai/db";
import { REDACTED_EVENT_VALUE } from "../redaction.js";
import { aiConnectionRoutes } from "../routes/ai-connections.js";
import { issueRoutes } from "../routes/issues.js";
import { toolAccessRoutes } from "../routes/tool-access.js";
import { createRunOutputSecretStore } from "../services/run-secret-redaction.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres, type BoardActor } from "./helpers/route-test-harness.js";

const WORD = "harborlight";
const IN_PATH = "lanterndesk";
const ADDRESS = `https://gateway.${WORD}.example/${IN_PATH}/api`;
const KEY = "mnbvcxzlkjhgfdsapoiumnbvcxzl";
const INSIDE_KEY = KEY.slice(4, 18);
const ADDRESS_WITH_CREDENTIAL = "https://gateway.lanternroom.example/v1?access=qwrtyplkjhgfdszxcvbn";
const gateway = (over: Record<string, unknown> = {}) => ({ provider: "anthropic", method: "api_key", name: "Gateway", ownership: "shared",
  allAgents: true, apiKey: KEY, routing: { kind: "gateway", protocol: "messages", baseUrl: ADDRESS, auth: "bearer", models: [{ id: "stand-in" }] }, ...over });

async function until<T>(description: string, check: () => Promise<T | null | undefined | false>, timeoutMs = 120_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check().catch(() => null);
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${description}`);
    await new Promise(resolve => setTimeout(resolve, 250));
  }
}

function client(base: string) {
  return async <T = any>(method: string, url: string, body?: unknown): Promise<T> => {
    const res = await fetch(`${base}/api${url}`, { method, headers: { "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await res.text();
    if (!res.ok) throw new Error(`${method} ${url} -> ${res.status} ${text.slice(0, 300)}`);
    return JSON.parse(text) as T;
  };
}

/** The `claude` command the server starts. A task's first run asks the question in <dir>/<task id>.ask.json; the next one records
 * the text it was given and the cards it can list. Without a task (the server's own check of the command) it only says hello. */
const STAND_IN = `#!${process.execPath}
const fs = require("node:fs"), path = require("node:path");
const dir = path.dirname(__dirname), { PAPERCLIP_TASK_ID: task, PAPERCLIP_RUN_ID: runId, PAPERCLIP_API_KEY: token, PAPERCLIP_WAKE_PAYLOAD_JSON: wake } = process.env;
if (process.argv.includes("--version")) { console.log("99.0.0 (Claude Code)"); process.exit(0); }
const file = name => path.join(dir, task + "." + name + ".json");
const save = (name, value) => { fs.writeFileSync(file(name) + ".part", JSON.stringify(value)); fs.renameSync(file(name) + ".part", file(name)); };
(async () => {
  let prompt = "";
  for await (const chunk of process.stdin) prompt += chunk;
  if (task) {
    const url = fs.readFileSync(path.join(dir, "base"), "utf8") + "/api/issues/" + task;
    const headers = { "content-type": "application/json", authorization: "Bearer " + token, "x-paperclip-run-id": runId };
    const call = async (method, to, body) => { const res = await fetch(url + to, { method, headers, body }); if (!res.ok) throw new Error(res.status + " " + await res.text()); return res.json(); };
    if (!fs.existsSync(file("asked"))) save("asked", { runId, id: (await call("POST", "/interactions", fs.readFileSync(file("ask"), "utf8"))).id });
    else {
      const cards = await call("GET", "/interactions");
      await call("PATCH", "", JSON.stringify({ status: "done" }));
      save("next", { runId, given: prompt + "\\n" + (wake || ""), cards });
    }
  }
  const session = { session_id: "00000000-0000-4000-8000-000000000001" };
  console.log(JSON.stringify({ type: "system", subtype: "init", model: "stand-in", ...session }));
  console.log(JSON.stringify({ type: "result", subtype: "success", is_error: false, result: "hello", total_cost_usd: 0, usage: { input_tokens: 1, output_tokens: 1 }, ...session }));
})().catch(error => { fs.appendFileSync(path.join(dir, "stand-in.log"), error.stack + "\\n"); process.exit(1); });
`;

describeEmbeddedPostgres("a person's answer whose choice id is a word of the AI connection's address (real server)", () => {
  let dir: string, database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined, server: ChildProcess | undefined;
  let person: ReturnType<typeof client>, companyId: string, worker: string, secretWorker: string;

  beforeAll(async () => {
    dir = mkdtempSync(path.join(os.tmpdir(), "paperclip-ai-address-"));
    for (const name of ["bin", "home", "work"]) mkdirSync(path.join(dir, name));
    writeFileSync(path.join(dir, "bin", "claude"), STAND_IN);
    chmodSync(path.join(dir, "bin", "claude"), 0o755);
    database = await startEmbeddedPostgresTestDatabase("paperclip-ai-address-");
    const port = await new Promise<number>((resolve, reject) => {
      const probe = net.createServer().once("error", reject);
      probe.listen(0, "127.0.0.1", () => { const { port } = probe.address() as net.AddressInfo; probe.close(() => resolve(port)); });
    });
    const base = `http://127.0.0.1:${port}`, log = openSync(path.join(dir, "server.log"), "a"), root = path.resolve(import.meta.dirname, "../..");
    writeFileSync(path.join(dir, "base"), base);
    server = spawn(process.execPath, [path.join(root, "node_modules/tsx/dist/cli.mjs"), "src/index.ts"], { cwd: root, detached: true, stdio: ["ignore", log, log],
      env: { PATH: `${path.join(dir, "bin")}:${process.env.PATH}`, HOME: path.join(dir, "home"), TMPDIR: process.env.TMPDIR, PORT: String(port), HOST: "127.0.0.1",
        DATABASE_URL: database.connectionString, PAPERCLIP_HOME: path.join(dir, "home"), PAPERCLIP_AGENT_JWT_SECRET: randomBytes(32).toString("hex"),
        PAPERCLIP_TELEMETRY_DISABLED: "1", PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_MIGRATION_PROMPT: "never" } });
    await until("the server's health route", async () => (await fetch(`${base}/api/health`)).ok);

    person = client(base);
    companyId = (await person("POST", "/companies", { name: "Harbor" })).id;
    const connection = await person("POST", `/companies/${companyId}/ai-connections`, gateway());
    const secret = await person("POST", `/companies/${companyId}/secrets`, { name: "Second gateway", value: ADDRESS_WITH_CREDENTIAL });
    const agent = async (name: string, env: Record<string, unknown>) => {
      const { id } = await person("POST", `/companies/${companyId}/agents`, { name, role: "engineer", adapterType: "claude_local",
        adapterConfig: { command: "claude", cwd: path.join(dir, "work"), model: "stand-in", engine: "cli", env },
        runtimeConfig: { aiConnection: { provider: "anthropic", method: "api_key", mode: "shared", ...connection } } });
      // The server first tests the command itself, and tries again later if that fails.
      await until("the agent's setup", async () => (await person("GET", `/agents/${id}`)).lifecycleState === "ready");
      return id as string;
    };
    worker = await agent("Worker", {});
    secretWorker = await agent("Second worker", { SECOND_GATEWAY: { type: "secret_ref", secretId: secret.id, version: "latest" } });
  }, 400_000);

  afterAll(async () => {
    if (server?.pid && server.exitCode === null) {
      const exited = new Promise(resolve => server!.once("exit", resolve));
      process.kill(-server.pid, "SIGTERM");
      await exited;
    }
    await database?.cleanup();
    // The server keeps some of its folders read-only.
    execFileSync("chmod", ["-R", "u+w", dir]);
    rmSync(dir, { recursive: true, force: true });
  }, 60_000);

  /** The agent asks with a choice named `optionId`, the person picks it, and the agent's next run ends. */
  async function answered(assigneeAgentId: string, optionId: string) {
    const task = (await person("POST", `/companies/${companyId}/issues`, { title: `Hang it ${randomUUID()}`, status: "backlog", assigneeAgentId })).id as string;
    writeFileSync(path.join(dir, `${task}.ask.json`), JSON.stringify({ kind: "ask_user_questions", continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "which-one", prompt: `Which one should hang at ${ADDRESS}?`, selectionMode: "single", required: true,
        options: [{ id: optionId, label: "The first" }, { id: "none", label: "None" }] }] } }));
    await person("PATCH", `/issues/${task}`, { status: "todo" });
    const ended = async (name: string) => {
      const saved = await until(`the ${name} run's record`, async () => JSON.parse(readFileSync(path.join(dir, `${task}.${name}.json`), "utf8")));
      // The run has ended and let go of its task.
      await until(`the end of the ${name} run`, async () => (await person("GET", `/heartbeat-runs/${saved.runId}`)).status === "succeeded"
        && (await person("GET", `/issues/${task}`)).executionRunId === null);
      return saved;
    };
    const { id } = await ended("asked");
    await person("POST", `/issues/${task}/interactions/${id}/respond`, { answers: [{ questionId: "which-one", optionIds: [optionId] }] });
    const next = await ended("next") as { given: string; cards: { id: string }[] };
    const comments = await person<{ authorType: string; presentation?: { title?: string } }[]>("GET", `/issues/${task}/comments`);
    return { listed: next.cards.some(card => card.id === id), given: next.given.includes(optionId), withheld: next.given.includes("An answer was withheld"),
      notices: comments.flatMap(comment => comment.authorType === "system" && comment.presentation?.title ? [comment.presentation.title] : []),
      address: JSON.stringify(next).includes(ADDRESS), key: JSON.stringify([next, comments]).includes(KEY) };
  }

  it("lists the card and gives the answer to the agent's next run, with the address masked and no notice to the person", async () => {
    expect(await answered(worker, WORD)).toEqual({ listed: true, given: true, withheld: false, notices: [], address: false, key: false });
  }, 180_000);

  it("never-OK: an id inside the connection's key stays hidden and unsent", async () => {
    expect(await answered(worker, INSIDE_KEY)).toEqual({ listed: false, given: false, withheld: true, notices: ["Answer not sent"], address: false, key: false });
  }, 180_000);

  it("never-OK: an id inside an address that carries a credential stays hidden and unsent", async () => {
    expect(await answered(secretWorker, "lanternroom")).toEqual({ listed: false, given: false, withheld: true, notices: ["Answer not sent"], address: false, key: false });
  }, 180_000);
});

describeEmbeddedPostgres("which cards named after an AI connection's address agents read", () => {
  const ctx = useEmbeddedPostgres("paperclip-ai-address-readers-");

  /** A task with an answered card and an earlier run that registered `values`: which agents list the card. The id of the card's choice
   * is `optionId`, its label is the same word, and its question names every value. An agent that lists it reads the id, and the mask in
   * place of each text. */
  async function setup() {
    const { companyId, userId: owner, actor } = await seedCompanyWithBoardAccess(ctx.db, "Harbor");
    const other = `user-${randomUUID()}`;
    await ctx.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: other, status: "active", membershipRole: "owner" });
    const [agent] = await ctx.db.insert(agents).values({ companyId, name: "Worker", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi" } }).returning();
    const app = routeApp(ctx.db, actor as BoardActor, db => aiConnectionRoutes(db), db => toolAccessRoutes(db));
    const connect = (over: Record<string, unknown>) => request(app)
      .post(`/api/companies/${companyId}/ai-connections`).send(gateway(over)).expect(201).then(res => res.body as { connectionId: string; grantId: string });
    const remove = (connectionId: string) => request(app).delete(`/api/tool-connections/${connectionId}`).expect(200);
    /** Writes routing that the route refuses, or checks with the provider first, where a saved record holds it. */
    const route = async (connectionId: string, change: Record<string, unknown>) => {
      const [saved] = await ctx.db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
      const { ai, ...config } = saved!.config as { ai: Record<string, unknown> };
      await ctx.db.update(toolConnections).set({ config: { ...config, ai: { ...ai, routing: change } } }).where(eq(toolConnections.id, connectionId));
    };
    const list = async (optionId: string, values: string[]) => {
      const issueId = randomUUID(), seen: Record<string, boolean> = {};
      await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Hang it", status: "in_progress", assigneeAgentId: agent!.id });
      const run = async (responsibleUserId: string | null, status: string) => (await ctx.db.insert(heartbeatRuns).values({ companyId, agentId: agent!.id, status,
        issueId, responsibleUserId, invocationSource: "on_demand", startedAt: new Date(), contextSnapshot: { issueId } }).returning())[0]!.id;
      const earlier = await run(owner, "succeeded");
      await createRunOutputSecretStore(ctx.db).registerAll(companyId, earlier, values);
      const [card] = await ctx.db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "ask_user_questions", sourceRunId: earlier,
        status: "answered", continuationPolicy: "none", createdByAgentId: agent!.id, resolvedByUserId: owner, resolvedAt: new Date(),
        payload: { version: 1, questions: [{ id: "which-one", prompt: `Which one: ${values.join(", ")}?`, selectionMode: "single", required: true, options: [{ id: optionId, label: optionId }] }] },
        result: { version: 1, answers: [{ questionId: "which-one", optionIds: [optionId] }] } }).returning();
      for (const [reader, userId] of [["owner", owner], ["other", other], ["nobody", null]] as const) {
        const reading = { type: "agent", source: "agent_jwt", agentId: agent!.id, companyId, runId: await run(userId, "running") };
        const res = await request(routeApp(ctx.db, reading as never, issueRoutes)).get(`/api/issues/${issueId}/interactions`).expect(200);
        const cards = res.body as { id: string; payload: { questions: { prompt: string; options: { id: string; label: string }[] }[] } }[];
        for (const value of values) expect(JSON.stringify(cards)).not.toContain(JSON.stringify(value).slice(1, -1));
        const listed = cards.find(entry => entry.id === card!.id);
        if (listed) expect(listed.payload.questions[0]).toMatchObject({ prompt: `Which one: ${values.map(() => REDACTED_EVENT_VALUE).join(", ")}?`,
          options: [{ id: optionId, label: REDACTED_EVENT_VALUE }] });
        seen[reader] = !!listed;
      }
      // What the earlier run registered is still there.
      expect((await createRunOutputSecretStore(ctx.db).valuesForRun(companyId, earlier)).sort()).toEqual([...values].sort());
      return seen;
    };
    return { connect, remove, route, list };
  }
  const EVERYONE = { owner: true, other: true, nobody: true }, NOBODY = { owner: false, other: false, nobody: false };

  it("a word of a shared connection's host name hides the card from no agent, and none sees the address", async () => {
    const { connect, list } = await setup();
    // Saved with a slash at the end; a run is given, and registers, the address without it.
    await connect({ routing: { ...gateway().routing, baseUrl: `${ADDRESS}/` } });
    expect(await list(WORD, [ADDRESS, KEY])).toEqual(EVERYONE);
    expect(await list(new URL(ADDRESS).hostname, [ADDRESS, KEY])).toEqual(EVERYONE);
  }, 60_000);

  it("never-OK: an id inside the key, or inside a longer value that holds the address and the key, stays hidden from every agent", async () => {
    const { connect, list } = await setup();
    await connect({});
    expect(await list(INSIDE_KEY, [ADDRESS, KEY])).toEqual(NOBODY);
    expect(await list(WORD, [ADDRESS, KEY, JSON.stringify({ baseURL: ADDRESS, apiKey: KEY })])).toEqual(NOBODY);
  }, 60_000);

  it("never-OK: an id that is a piece of the address's path, or the whole address, stays hidden from every agent", async () => {
    const { connect, list } = await setup();
    await connect({});
    expect(await list(IN_PATH, [ADDRESS, KEY])).toEqual(NOBODY);
    expect(await list(ADDRESS, [ADDRESS, KEY])).toEqual(NOBODY);
  }, 60_000);

  it("a word of a personal connection's host name hides the card from no agent, and nobody outside its audience sees the address", async () => {
    const { connect, list } = await setup();
    await connect({ ownership: "personal" });
    expect(await list(WORD, [ADDRESS, KEY])).toEqual(EVERYONE);
  }, 60_000);

  it("a word of the host name hides the card from no agent after the connection was removed", async () => {
    const { connect, remove, list } = await setup();
    const { connectionId } = await connect({});
    await remove(connectionId);
    expect(await list(WORD, [ADDRESS, KEY])).toEqual(EVERYONE);
  }, 60_000);

  it("a word of a provider's own fixed host name hides the card from no agent; a piece that goes on into the path does", async () => {
    const { connect, route, list } = await setup();
    const { connectionId } = await connect({});
    await route(connectionId, { kind: "openrouter", protocol: "chat", auth: "bearer", models: [] });
    // A Claude run gets the first of these addresses, every other harness the second.
    for (const address of ["https://openrouter.ai/api", "https://openrouter.ai/api/v1"]) {
      expect(await list("openrouter", [address, KEY])).toEqual(EVERYONE);
      expect(await list("router.ai/api", [address, KEY])).toEqual(NOBODY);
    }
  }, 120_000);

  it("a word of the host name hides the card from no agent if the address has a port; a piece that goes on into the port does", async () => {
    const { connect, list } = await setup();
    const address = `https://gateway.${WORD}.example:8443/api`;
    await connect({ routing: { ...gateway().routing, baseUrl: address } });
    expect(await list(WORD, [address, KEY])).toEqual(EVERYONE);
    expect(await list("example:8443", [address, KEY])).toEqual(NOBODY);
  }, 60_000);

  it("never-OK: a word that is in the host name and also in the path stays hidden from every agent", async () => {
    const { connect, list } = await setup();
    const address = `https://gateway.${WORD}.example/team-${WORD}/api`;
    await connect({ routing: { ...gateway().routing, baseUrl: address } });
    expect(await list(WORD, [address, KEY])).toEqual(NOBODY);
  }, 60_000);

  it("never-OK: a word of an address that only another company's AI connection has stays hidden from every agent", async () => {
    await (await setup()).connect({});
    const { list } = await setup();
    expect(await list(WORD, [ADDRESS, KEY])).toEqual(NOBODY);
  }, 60_000);

  it("never-OK: a word of an address that is also saved as a secret stays hidden from every agent", async () => {
    const { connect, list } = await setup();
    await connect({});
    expect(await list(WORD, [ADDRESS, KEY])).toEqual(EVERYONE);
    // Another gateway's key is this very address. Nothing in what a run registered tells the two apart.
    await connect({ name: "Second gateway", apiKey: ADDRESS, routing: { ...gateway().routing, baseUrl: "https://gateway.cornerlamp.example/api" } });
    expect(await list(WORD, [ADDRESS, KEY])).toEqual(NOBODY);
    // The other gateway's own address is no secret, so a word of its host name passes.
    expect(await list("cornerlamp", ["https://gateway.cornerlamp.example/api", ADDRESS])).toEqual(EVERYONE);
  }, 60_000);

  it("never-OK: a saved address that carries a credential stays a secret", async () => {
    const { connect, route, list } = await setup();
    const { connectionId } = await connect({});
    for (const address of [ADDRESS_WITH_CREDENTIAL, "https://lantern:qwrtyplkjhgfd@gateway.lanternroom.example/v1", "https://gateway.lanternroom.example/v1#qwrtyplkjhgfd"]) {
      await route(connectionId, { ...gateway().routing, baseUrl: address });
      expect(await list("lanternroom", [address, KEY])).toEqual(NOBODY);
    }
  }, 120_000);
});
