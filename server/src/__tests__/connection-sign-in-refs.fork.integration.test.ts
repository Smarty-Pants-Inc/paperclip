import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, writeFile } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import { type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, desc, eq, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  createDb, heartbeatRuns, instanceUserRoles, issues, projects, routineRevisions, userSecretDeclarations, userSecretDefinitions,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { freePort, signUp, startServerProcess, STARTUP_DEADLINE_MS, untilDatabase, type ServerProcess } from "./helpers/private-work-switch.js";
import { removeTestHome } from "./remove-test-home.js";

// A person signs in to a connection for that connection alone. A reference to the saved sign-in is refused wherever
// else it could be saved, and a reference that was saved before gives its value to no run. A person's other secrets
// work in the same places as before, and so does the connection.
// The real server runs as its own process. The person signs in through a real OAuth exchange with a local provider,
// and an agent works for the person in real runs.

const REFUSED = { status: 403, code: "secret_connection_oauth" };
// What the agent runs: it makes the requests the test has for it with its run's own key, and reports the answers
// and the two variables a case looks for.
const ERRAND = `(async () => {
  const answers = [];
  const sink = process.env.ERRAND_SINK + process.env.PAPERCLIP_RUN_ID;
  for (const [method, path, body] of await (await fetch(sink)).json()) {
    const response = await fetch(process.env.PAPERCLIP_API_URL + "/api" + path, { method,
      headers: { authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "content-type": "application/json" }, body: JSON.stringify(body) });
    answers.push({ status: response.status, body: await response.json() });
  }
  await fetch(sink, { method: "POST", body: JSON.stringify({ answers, copy: process.env.COPY, own: process.env.OWN }) });
})();`;

type Answer = { status: number; body: Record<string, any> };
type Report = { answers: Answer[]; copy?: string; own?: string };

describe("a person's sign-in to a connection, on the running server", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let server: ServerProcess;
  let cookie = "";
  let companyId = "";
  let agentId = "";
  let connectionId = "";
  let signIn: { type: "user_secret_ref"; key: string };
  const own = { type: "user_secret_ref", key: "my_own_key" } as const;
  const ownValue = `own-${randomUUID()}`;

  // The provider and its MCP server. Each access token lasts a second, so each use of the connection reads both of
  // the person's saved tokens and the provider issues new ones.
  let providerOrigin = "";
  let current = { access: "", refresh: "" };
  const issued = new Set<string>();
  const provider = createHttpServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    const path = new URL(req.url!, providerOrigin).pathname;
    const json = (value: unknown, status = 200) => { res.writeHead(status, { "content-type": "application/json" }); res.end(JSON.stringify(value)); };
    if (path.startsWith("/.well-known/oauth-protected-resource")) return json({ resource: `${providerOrigin}/mcp`, authorization_servers: [providerOrigin] });
    if (path === "/.well-known/oauth-authorization-server") {
      return json({ issuer: providerOrigin, authorization_endpoint: `${providerOrigin}/authorize`, token_endpoint: `${providerOrigin}/token`,
        registration_endpoint: `${providerOrigin}/register`, code_challenge_methods_supported: ["S256"],
        token_endpoint_auth_methods_supported: ["none"], scopes_supported: ["docs.read", "offline_access"],
        grant_types_supported: ["authorization_code", "refresh_token"] });
    }
    if (path === "/register") return json({ ...JSON.parse(body), client_id: "example-client" });
    if (path === "/token") {
      const asked = new URLSearchParams(body);
      if (asked.get("grant_type") === "refresh_token" && asked.get("refresh_token") !== current.refresh) return json({ error: "invalid_grant" }, 400);
      current = { access: `access-${randomUUID()}`, refresh: `refresh-${randomUUID()}` };
      issued.add(current.access);
      return json({ access_token: current.access, refresh_token: current.refresh, expires_in: 1, token_type: "Bearer", scope: "docs.read offline_access" });
    }
    if (path === "/mcp") {
      if (!current.access || req.headers.authorization !== `Bearer ${current.access}`) {
        res.setHeader("www-authenticate", `Bearer resource_metadata="${providerOrigin}/.well-known/oauth-protected-resource/mcp"`);
        return json({}, 401);
      }
      const rpc = JSON.parse(body);
      if (rpc.method === "notifications/initialized") { res.writeHead(202).end(); return; }
      return json({ jsonrpc: "2.0", id: rpc.id, result: rpc.method === "initialize"
        ? { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "example", version: "1" } }
        : { tools: [{ name: "read_doc", description: "Read a document", inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: true } }] } });
    }
    json({}, 404);
  });

  // Where the run of a task gets its requests and reports; the test waits on that report, not on a clock.
  const taskOfRun = sql<string>`coalesce(${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId')`;
  const tasks = new Map<string, { ask: unknown[]; report?: Report; reported?: (report: Report) => void }>();
  const sink = createHttpServer(async (req, res) => {
    const [run] = await db.select({ taskId: taskOfRun }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, req.url!.slice(1))));
    const task = tasks.get(run?.taskId ?? "");
    if (req.method === "GET") return res.end(JSON.stringify(task?.ask ?? []));
    let text = "";
    for await (const chunk of req) text += chunk;
    res.writeHead(204).end();
    if (!task) return;
    task.report = JSON.parse(text) as Report;
    task.reported?.(task.report);
  });

  const ada = (method: string, path: string, body?: unknown): Promise<Answer> => server.api(cookie, method, path, body);
  const ok = (answer: Answer) => {
    expect(answer.status, JSON.stringify(answer.body)).toBeLessThan(300);
    return answer.body;
  };
  const expectRefused = (answer: Answer, place: string) =>
    expect.soft({ status: answer.status, code: answer.body.code }, `${place}: ${JSON.stringify(answer.body).slice(0, 300)}`).toEqual(REFUSED);
  const newProject = async (env?: object) =>
    ok(await ada("POST", `/companies/${companyId}/projects`, { name: `Project ${randomUUID()}`, env })).id as string;
  /** A task of Ada's for the agent. Its run starts by itself, once the task is ready to be worked on. */
  const newTask = (projectId: string, more: object = {}) => ada("POST", `/companies/${companyId}/issues`,
    { title: `Task ${randomUUID()}`, projectId, assigneeAgentId: agentId, status: "backlog", ...more });
  const giveTask = async (projectId: string, ask: unknown[], prepare?: (id: string) => Promise<unknown>) => {
    const { id } = ok(await newTask(projectId));
    await prepare?.(id);
    const task: { ask: unknown[]; report?: Report; reported?: (report: Report) => void } = { ask };
    const reported = new Promise<Report>((resolve) => { task.reported = resolve; });
    tasks.set(id, task);
    ok(await ada("PATCH", `/issues/${id}`, { status: "todo" }));
    return { id: id as string, task, reported };
  };
  const runOnTask = async (projectId: string, ask: unknown[] = []) => (await giveTask(projectId, ask)).reported;
  /** The run of a task that must end before the agent starts, so nothing reaches it; the task is then closed. */
  const runWithoutReport = async (projectId: string, prepare?: (id: string) => Promise<unknown>) => {
    const { id, task } = await giveTask(projectId, [], prepare);
    const lastRun = async () => (await db.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), sql`${taskOfRun} = ${id}`))
      .orderBy(desc(heartbeatRuns.createdAt)).limit(1))[0];
    await untilDatabase("the run ended", async () => !["queued", "running", "scheduled_retry", undefined].includes((await lastRun())?.status));
    expect(task.report?.copy, "the run was given the sign-in").toBeUndefined();
    expect(task.report).toBeUndefined();
    ok(await ada("PATCH", `/issues/${id}`, { status: "cancelled" }));
    return (await lastRun())!;
  };
  /** Where a reference to the sign-in is declared, other than by its connection. */
  const declaredElsewhere = async () => (await db.select({ targetType: userSecretDeclarations.targetType }).from(userSecretDeclarations)
    .innerJoin(userSecretDefinitions, eq(userSecretDefinitions.id, userSecretDeclarations.userSecretDefinitionId))
    .where(and(eq(userSecretDefinitions.companyId, companyId), eq(userSecretDefinitions.key, signIn.key), ne(userSecretDeclarations.targetType, "tool_connection")))).map((row) => row.targetType);
  /** The connection used by its person: it refreshes and sends the sign-in to its provider. */
  const useConnection = async () => {
    const before = issued.size;
    expect(ok(await ada("POST", `/tool-connections/${connectionId}/health-check`))).toMatchObject({ connection: { healthStatus: "ok" } });
    expect(issued.size).toBeGreaterThan(before);
  };

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "connection-sign-in-refs-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    for (const listener of [provider, sink]) await new Promise<void>((resolve) => listener.listen(0, "127.0.0.1", resolve));
    providerOrigin = `http://127.0.0.1:${(provider.address() as AddressInfo).port}`;
    database = await startEmbeddedPostgresTestDatabase("paperclip-connection-sign-in-refs-");
    db = createDb(database.connectionString);
    server = await startServerProcess(database.connectionString, home, await freePort());
    const person = await signUp(server, "ada");
    cookie = person.cookie;
    await db.insert(instanceUserRoles).values({ userId: person.id, role: "instance_admin" });
    companyId = ok(await ada("POST", "/companies", { name: "Sign-in test" })).id;
    ok(await ada("POST", `/companies/${companyId}/user-secret-definitions`, { key: own.key, name: "My own key" }));
    ok(await ada("POST", `/companies/${companyId}/me/user-secrets`, { definitionKey: own.key, value: ownValue }));
    agentId = ok(await ada("POST", `/companies/${companyId}/agents`, {
      name: "Helper", role: "general", adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", ERRAND],
        env: { ERRAND_SINK: { type: "plain", value: `http://127.0.0.1:${(sink.address() as AddressInfo).port}/` } } },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    })).id;

    const connected = ok(await ada("POST", `/companies/${companyId}/tools/apps/connect`, { link: `${providerOrigin}/mcp`, name: "Example drive", grantKind: "user" }));
    connectionId = connected.connectionId;
    const state = new URL(connected.auth.startUrl).searchParams.get("state")!;
    const completed = await ada("GET", `/tools/oauth/callback?${new URLSearchParams({ state, code: "example-code", iss: providerOrigin })}`);
    expect([200, 302, 303], JSON.stringify(completed.body)).toContain(completed.status);
    const [definition] = await db.select({ key: userSecretDefinitions.key }).from(userSecretDefinitions)
      .where(and(eq(userSecretDefinitions.companyId, companyId), sql`${userSecretDefinitions.key} like ${`%${connectionId}%access_token`}`));
    signIn = { type: "user_secret_ref", key: definition!.key };
  }, 2 * STARTUP_DEADLINE_MS);
  afterAll(async () => {
    await server?.stop();
    for (const listener of [provider, sink]) await new Promise<void>((resolve) => listener.close(() => resolve()));
    await database?.cleanup();
    if (home) removeTestHome(home); // Skill folders in it are sealed read-only.
  }, 60_000);

  it("S1 is refused in each place that holds variables, where the person's own secret is taken", async () => {
    const projectId = await newProject();
    const routine = ok(await ada("POST", `/companies/${companyId}/routines`, { title: "Weekly notes", projectId, assigneeAgentId: agentId }));
    const other = ok(await ada("POST", `/companies/${companyId}/agents`, { name: "Second helper", role: "general", adapterType: "process", adapterConfig: { command: "true" } }));
    const bench = () => ({ name: `Bench ${randomUUID()}`, driver: "ssh", config: { host: "bench.example.test", username: "ada", remoteWorkspacePath: "/work" } });
    const environment = ok(await ada("POST", `/companies/${companyId}/environments`, bench()));
    const agent = (name: string, adapterConfig: object) => ({ name: `${name} ${randomUUID()}`, role: "general", adapterType: "process", adapterConfig: { command: "true", ...adapterConfig } });
    const places: Record<string, (ref: object) => Promise<Answer>> = {
      "a new project": (ref) => ada("POST", `/companies/${companyId}/projects`, { name: `Project ${randomUUID()}`, env: { KEY: ref } }),
      "a project": (ref) => ada("PATCH", `/projects/${projectId}`, { env: { KEY: ref } }),
      "a new routine": (ref) => ada("POST", `/companies/${companyId}/routines`, { title: `Routine ${randomUUID()}`, projectId, assigneeAgentId: agentId, env: { KEY: ref } }),
      "a routine": (ref) => ada("PATCH", `/routines/${routine.id}`, { env: { KEY: ref } }),
      "an agent's variables": (ref) => ada("PATCH", `/agents/${other.id}`, { adapterConfig: { env: { KEY: ref } } }),
      "an agent's settings beside its variables": (ref) => ada("PATCH", `/agents/${other.id}`, { adapterConfig: { "access.key": ref } }),
      "a new agent": (ref) => ada("POST", `/companies/${companyId}/agents`, agent("New", { env: { KEY: ref } })),
      "a hire": (ref) => ada("POST", `/companies/${companyId}/agent-hires`, agent("Hire", { env: { KEY: ref } })),
      "a new environment": (ref) => ada("POST", `/companies/${companyId}/environments`, { ...bench(), envVars: { KEY: ref } }),
      "an environment": (ref) => ada("PATCH", `/environments/${environment.id}`, { envVars: { KEY: ref } }),
    };
    for (const [place, save] of Object.entries(places)) {
      expectRefused(await save(signIn), place);
      const taken = await save(own);
      expect.soft(taken.status, `${place}: ${JSON.stringify(taken.body).slice(0, 300)}`).toBeLessThan(300);
    }
    expect(await declaredElsewhere()).toEqual([]);
  }, 60_000);

  it("S2 is refused when an older version of a routine would bring it back", async () => {
    const routine = ok(await ada("POST", `/companies/${companyId}/routines`, { title: "Monthly notes", projectId: await newProject(), assigneeAgentId: agentId, env: { KEY: own } }));
    // The first version as a server without this rule could have saved it.
    const [first] = await db.select().from(routineRevisions).where(and(eq(routineRevisions.companyId, companyId), eq(routineRevisions.routineId, routine.id)));
    await db.update(routineRevisions).set({ snapshot: sql`jsonb_set(${routineRevisions.snapshot}, '{routine,env,KEY}', ${JSON.stringify(signIn)}::jsonb)` as never })
      .where(and(eq(routineRevisions.companyId, companyId), eq(routineRevisions.id, first!.id)));
    ok(await ada("PATCH", `/routines/${routine.id}`, { title: "Monthly notes, second version" }));
    expectRefused(await ada("POST", `/routines/${routine.id}/revisions/${first!.id}/restore`, {}), "a restored routine");
    expect(ok(await ada("GET", `/routines/${routine.id}`))).toMatchObject({ title: "Monthly notes, second version", env: { KEY: own } });
    expect(await declaredElsewhere()).toEqual([]);
  });

  it("S3 is refused to an agent in its own run for the person", async () => {
    const projectId = await newProject({ OWN: own });
    const report = await runOnTask(projectId, [
      ["PATCH", `/projects/${projectId}`, { env: { OWN: own, COPY: signIn } }],
      ["PATCH", `/projects/${projectId}`, { description: "Written by the agent" }],
    ]);
    expectRefused(report.answers[0]!, "a project, by an agent");
    expect(report.answers[1]!.status, JSON.stringify(report.answers[1]!.body)).toBe(200);
    expect(report.own).toBe(ownValue);
    expect(await declaredElsewhere()).toEqual([]);
  }, 60_000);

  it("S4 reaches no run from a copy that was saved before, until the copy is taken out", async () => {
    // The project and its declaration, as a server without this rule saved them.
    const projectId = await newProject({ OWN: own });
    const [definition] = await db.select().from(userSecretDefinitions)
      .where(and(eq(userSecretDefinitions.companyId, companyId), eq(userSecretDefinitions.key, signIn.key)));
    await db.update(projects).set({ env: { OWN: own, COPY: signIn } as never })
      .where(and(eq(projects.companyId, companyId), eq(projects.id, projectId)));
    await db.insert(userSecretDeclarations).values({ companyId, userSecretDefinitionId: definition!.id, targetType: "project", targetId: projectId,
      configPath: "env.COPY", envKey: "COPY", versionSelector: "latest", required: true, allowMissingOverride: false });

    const ended = await runWithoutReport(projectId);
    expect(ended).toMatchObject({ status: "failed" });
    expect(ended.error).toContain("used only by that connection");

    // Its person can still edit the project, and take the copy out.
    ok(await ada("PATCH", `/projects/${projectId}`, { description: "Still editable" }));
    ok(await ada("PATCH", `/projects/${projectId}`, { env: { OWN: own } }));
    expect(await declaredElsewhere()).toEqual([]);
    expect(await runOnTask(projectId)).toEqual({ answers: [], own: ownValue });
  }, 90_000);

  it("S5 is refused in the settings of one task, and an older copy there reaches no run", async () => {
    const projectId = await newProject();
    const settings = (ref: object) => ({ assigneeAdapterOverrides: { adapterConfig: { env: { COPY: ref } } } });
    expectRefused(await newTask(projectId, settings(signIn)), "a new task");
    expectRefused(await newTask(projectId, { assigneeAdapterOverrides: { adapterConfig: { "access.key": signIn } } }), "a new task, beside its variables");
    const { id } = ok(await newTask(projectId));
    expectRefused(await ada("PATCH", `/issues/${id}`, settings(signIn)), "a task");
    ok(await ada("PATCH", `/issues/${id}`, settings(own)));

    // The settings as a server without this rule saved them. Another change of the task still goes through.
    const ended = await runWithoutReport(projectId, async (task) => {
      await db.update(issues).set({ assigneeAdapterOverrides: settings(signIn).assigneeAdapterOverrides as never })
        .where(and(eq(issues.companyId, companyId), eq(issues.id, task)));
      ok(await ada("PATCH", `/issues/${task}`, { title: "Another title" }));
    });
    expect(ended).toMatchObject({ status: "failed" });
  }, 60_000);

  it("S7 holds for a person's other accounts at connections too", async () => {
    // As the server names them: an AI account, a pasted app key, an Arcade account-sync key and a Slack workspace authorization.
    const accounts = [`ai_${randomUUID().replaceAll("-", "_")}`, `tool_app.${randomUUID()}.credentials_token`, `arcade_discovery.${connectionId}`, `slack_manager.${randomUUID()}.access_token`];
    const values = new Set<string>();
    const define = async (key: string) => {
      const value = `account-${randomUUID()}`;
      values.add(value);
      const { id } = ok(await ada("POST", `/companies/${companyId}/user-secret-definitions`, { key, name: `Value ${key}` }));
      ok(await ada("POST", `/companies/${companyId}/me/user-secrets`, { definitionKey: key, value }));
      return id as string;
    };
    for (const key of accounts) {
      const definitionId = await define(key);
      const copy = { type: "user_secret_ref", key };
      const projectId = await newProject();
      expectRefused((await runOnTask(projectId, [["PATCH", `/projects/${projectId}`, { env: { COPY: copy } }]])).answers[0]!, `${key}, by an agent`);
      // A copy that was saved before the rule.
      await db.update(projects).set({ env: { COPY: copy } as never }).where(and(eq(projects.companyId, companyId), eq(projects.id, projectId)));
      await db.delete(userSecretDeclarations).where(and(eq(userSecretDeclarations.companyId, companyId), eq(userSecretDeclarations.targetId, projectId)));
      await db.insert(userSecretDeclarations).values({ companyId, userSecretDefinitionId: definitionId, targetType: "project", targetId: projectId,
        configPath: "env.COPY", envKey: "COPY", versionSelector: "latest", required: true, allowMissingOverride: false });
      const ended = await runWithoutReport(projectId);
      expect.soft(ended, key).toMatchObject({ status: "failed", error: expect.stringContaining("used only by that connection") });
    }
  }, 150_000);

  it.each(["ai_notes", "tool_oauth.notes", "tool_app.notes", "arcade_discovery.notes", "slack_manager.notes", "slack_manager.2026-12-31.notes"])(
    "S8 leaves a person's own secret %s to its person", async (key) => {
      const value = `own-${randomUUID()}`;
      const ref = { type: "user_secret_ref", key };
      ok(await ada("POST", `/companies/${companyId}/user-secret-definitions`, { key, name: `Own ${key}` }));
      ok(await ada("POST", `/companies/${companyId}/me/user-secrets`, { definitionKey: key, value }));
      const projectId = await newProject({ COPY: ref });
      ok(await newTask(projectId, { assigneeAdapterOverrides: { adapterConfig: { env: { KEY: ref } } } }));
      const report = await runOnTask(projectId, [["PATCH", `/projects/${projectId}`, { env: { COPY: ref, OWN: own } }]]);
      expect(report.answers[0]!.status, JSON.stringify(report.answers[0]!.body)).toBe(200);
      expect(report.copy).toBe(value);
    }, 60_000);

  it("S6 still works for its connection", async () => {
    await useConnection();
    await useConnection();
    const refreshed = ok(await ada("POST", `/tool-connections/${connectionId}/catalog/refresh`, {}));
    expect(JSON.stringify(refreshed)).toContain("read_doc");
  });
});
