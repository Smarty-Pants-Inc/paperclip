// Fork. The web address of a company's own AI connection is no secret: GET /companies/:companyId/ai-connections shows it to
// agents. Yet each run on the connection registers it beside the key, so a question card whose choice id is a word of the
// address was hidden from agents, its answer was not sent, and the person was asked to send it again.
// - The first suite is black box. The real server runs as its own process on a real database, and only HTTP is used: a person
//   makes the connection, the agents and the tasks; each task's first run asks one question and ends; the person answers; the
//   server starts the next run. A stand-in for the model's command line records what that run is given. No model is called.
// - The second suite reads one task's cards through the real routes as the agents of two people, on a real database.
// An id inside the connection's key, or inside an address that carries a credential, stays hidden and unsent. Values are made up.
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
import { aiConnectionRoutes } from "../routes/ai-connections.js";
import { issueRoutes } from "../routes/issues.js";
import { createRunOutputSecretStore } from "../services/run-secret-redaction.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres, type BoardActor } from "./helpers/route-test-harness.js";

const WORD = "harborlight";
const ADDRESS = `https://gateway.${WORD}.example/v1`;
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
      // The server first tests the command itself, and tries again a minute later if that fails.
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
      payload: { version: 1, questions: [{ id: "which-one", prompt: "Which one should hang?", selectionMode: "single", required: true,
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
      key: JSON.stringify([next, comments]).includes(KEY) };
  }

  it("lists the card and gives the answer to the agent's next run, with no notice to the person", async () => {
    expect(await answered(worker, WORD)).toEqual({ listed: true, given: true, withheld: false, notices: [], key: false });
  }, 180_000);

  it("never-OK: an id inside the connection's key stays hidden and unsent", async () => {
    expect(await answered(worker, INSIDE_KEY)).toEqual({ listed: false, given: false, withheld: true, notices: ["Answer not sent"], key: false });
  }, 180_000);

  it("never-OK: an id inside an address that carries a credential stays hidden and unsent", async () => {
    expect(await answered(secretWorker, "lanternroom")).toEqual({ listed: false, given: false, withheld: true, notices: ["Answer not sent"], key: false });
  }, 180_000);
});

describeEmbeddedPostgres("whose agents read a card named after an AI connection's address", () => {
  const ctx = useEmbeddedPostgres("paperclip-ai-address-readers-");

  /** A task with an answered card named `optionId` and an earlier run that registered `values`; its cards as each person's agent lists them. */
  async function setup() {
    const { companyId, userId: owner, actor } = await seedCompanyWithBoardAccess(ctx.db, "Harbor");
    const other = `user-${randomUUID()}`;
    await ctx.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: other, status: "active", membershipRole: "owner" });
    const [agent] = await ctx.db.insert(agents).values({ companyId, name: "Worker", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi" } }).returning();
    const connect = (over: Record<string, unknown>) => request(routeApp(ctx.db, actor as BoardActor, db => aiConnectionRoutes(db)))
      .post(`/api/companies/${companyId}/ai-connections`).send(gateway(over)).expect(201).then(res => res.body as { connectionId: string; grantId: string });
    const list = async (optionId: string, values: string[]) => {
      const issueId = randomUUID(), seen: Record<string, boolean> = {};
      await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Hang it", status: "in_progress", assigneeAgentId: agent!.id });
      const run = async (responsibleUserId: string | null, status: string) => (await ctx.db.insert(heartbeatRuns).values({ companyId, agentId: agent!.id, status,
        issueId, responsibleUserId, invocationSource: "on_demand", startedAt: new Date(), contextSnapshot: { issueId } }).returning())[0]!.id;
      const earlier = await run(owner, "succeeded");
      await createRunOutputSecretStore(ctx.db).registerAll(companyId, earlier, values);
      const [card] = await ctx.db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "ask_user_questions", sourceRunId: earlier,
        status: "answered", continuationPolicy: "none", createdByAgentId: agent!.id, resolvedByUserId: owner, resolvedAt: new Date(),
        payload: { version: 1, questions: [{ id: "which-one", prompt: `Which one, at ${ADDRESS} with ${KEY}?`, selectionMode: "single", required: true, options: [{ id: optionId, label: "The first" }] }] },
        result: { version: 1, answers: [{ questionId: "which-one", optionIds: [optionId] }] } }).returning();
      for (const [reader, userId] of [["owner", owner], ["other", other], ["nobody", null]] as const) {
        const reading = { type: "agent", source: "agent_jwt", agentId: agent!.id, companyId, runId: await run(userId, "running") };
        const res = await request(routeApp(ctx.db, reading as never, issueRoutes)).get(`/api/issues/${issueId}/interactions`).expect(200);
        expect(JSON.stringify(res.body)).not.toContain(KEY);
        seen[reader] = (res.body as { id: string }[]).some(entry => entry.id === card!.id) && JSON.stringify(res.body).includes(ADDRESS);
      }
      // What the earlier run registered is still there.
      expect((await createRunOutputSecretStore(ctx.db).valuesForRun(companyId, earlier)).sort()).toEqual([...values].sort());
      return seen;
    };
    return { connect, list };
  }

  it("a shared connection's address hides nothing from any agent", async () => {
    const { connect, list } = await setup();
    // Saved with a slash at the end; a run is given, and registers, the address without it.
    await connect({ routing: { ...gateway().routing, baseUrl: `${ADDRESS}/` } });
    expect(await list(WORD, [ADDRESS, KEY])).toEqual({ owner: true, other: true, nobody: true });
  }, 60_000);

  it("never-OK: an id inside the key, or inside a longer value that holds the address and the key, stays hidden from every agent", async () => {
    const { connect, list } = await setup();
    await connect({});
    expect(await list(INSIDE_KEY, [ADDRESS, KEY])).toEqual({ owner: false, other: false, nobody: false });
    expect(await list(WORD, [ADDRESS, KEY, JSON.stringify({ baseURL: ADDRESS, apiKey: KEY })])).toEqual({ owner: false, other: false, nobody: false });
  }, 60_000);

  it("a personal connection's address stays hidden from the agents of a person who is not shown it", async () => {
    const { connect, list } = await setup();
    await connect({ ownership: "personal" });
    expect(await list(WORD, [ADDRESS, KEY])).toEqual({ owner: true, other: false, nobody: false });
  }, 60_000);

  it("never-OK: a saved address that carries a credential stays a secret", async () => {
    const { connect, list } = await setup();
    const { connectionId } = await connect({});
    // The route refuses such an address, so write it where an older or edited record could hold it.
    const [saved] = await ctx.db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
    const { ai, ...config } = saved!.config as { ai: { routing: Record<string, unknown> } };
    await ctx.db.update(toolConnections).set({ config: { ...config, ai: { ...ai, routing: { ...ai.routing, baseUrl: ADDRESS_WITH_CREDENTIAL } } } })
      .where(eq(toolConnections.id, connectionId));
    expect(await list("lanternroom", [ADDRESS_WITH_CREDENTIAL, KEY])).toEqual({ owner: false, other: false, nobody: false });
  }, 60_000);
});
