// test-budget:allow-standalone-db: drives real routes with real agent keys and starts real runs against one database.
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { agents, authUsers, createDb, environments, heartbeatRuns, issues, projects, routineRevisions, routines, type Db } from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { companyRoutes } from "../routes/companies.js";
import { issueRoutes } from "../routes/issues.js";
import { projectRoutes } from "../routes/projects.js";
import { routineRoutes } from "../routes/routines.js";
import { agentService } from "../services/agents.js";
import { companyPortabilityService } from "../services/company-portability.js";
import { heartbeatService } from "../services/heartbeat.js";
import { callProjectTool } from "../services/project-tools.js";
import { secretService } from "../services/secrets.js";
import { drainHeartbeatRunsToQuiescence } from "./helpers/drain-heartbeat-runs.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess } from "./helpers/route-test-harness.js";

const GUARDED = {
  PAPERCLIP_PI_SUBAGENTS: "on",
  BASH_ENV: "/workspace/start.sh",
  ANTHROPIC_BASE_URL: "https://models.example.test",
};
/** The names a run's process reports on. It compares each with the value the test made up for it, and writes down only
 * "equal", "not equal" or "absent": no value of its environment reaches a file or a failed assertion. */
const REPORTED = [...Object.keys(GUARDED), "PAPERCLIP_PI_DISABLED_TOOLS", "PAPERCLIP_PI_PROVIDERS", "MY_FEATURE"];
vi.setConfig({ testTimeout: 180_000 });
const plain = (value: string) => ({ type: "plain", value });
/** The report of a run that got exactly these values, and none of the other names. */
const exactly = (values: Record<string, string>) =>
  Object.fromEntries(REPORTED.map(name => [name, values[name] === undefined ? "absent" : "equal"]));

describeEmbeddedPostgres("names in a project's and a routine's environment", () => {
  let cluster: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  let directory: string;
  let app: express.Express;
  let heartbeat: ReturnType<typeof heartbeatService>;

  beforeAll(async () => {
    directory = await mkdtemp(path.join(tmpdir(), "paperclip-scoped-env-names-"));
    // A run's process inherits this one's environment: what the host has set under these names is not the test's.
    for (const name of REPORTED) vi.stubEnv(name, undefined);
    vi.stubEnv("PAPERCLIP_HOME", directory);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "");
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", path.join(directory, "master.key"));
    cluster = await startEmbeddedPostgresTestDatabase("paperclip-scoped-env-names-");
    db = createDb(cluster.connectionString);
    heartbeat = heartbeatService(db);
    app = express();
    app.use(express.json());
    app.use(actorMiddleware(db, {
      deploymentMode: "authenticated",
      resolveSession: async (req) => {
        const userId = req.header("x-test-session");
        return userId ? {
          session: { id: `session-${userId}`, userId },
          user: { id: userId, name: "Project manager", email: `${userId}@example.test` },
        } : null;
      },
    }));
    app.use("/api", projectRoutes(db));
    app.use("/api", routineRoutes(db));
    app.use("/api", issueRoutes(db, {} as never));
    app.use("/api/companies", companyRoutes(db));
    app.use(errorHandler);
  }, 280_000);

  afterAll(async () => {
    if (heartbeat) await drainHeartbeatRunsToQuiescence(db, heartbeat);
    await cluster?.cleanup();
    vi.unstubAllEnvs();
    if (directory) await rm(directory, { recursive: true, force: true });
  });

  /** One company: an agent that writes, another agent whose runs report on the names above. */
  async function seed(input: { projectEnv?: Record<string, unknown>; agentEnv?: Record<string, unknown>; writerRole?: string } = {}) {
    const { companyId, userId } = await seedCompanyWithBoardAccess(db, "Scoped names");
    await db.insert(authUsers).values({ id: userId, name: "Project manager", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    const report = path.join(directory, `${randomUUID()}.json`);
    await expectValues({ report }, {});
    const reporting = {
      command: process.execPath, cwd: directory,
      args: ["-e", `const fs = require("node:fs"), report = ${JSON.stringify(report)};
        const expected = JSON.parse(fs.readFileSync(report + ".expected", "utf8"));
        const word = name => process.env[name] === undefined ? "absent" : process.env[name] === expected[name] ? "equal" : "not equal";
        fs.writeFileSync(report, JSON.stringify(Object.fromEntries(${JSON.stringify(REPORTED)}.map(name => [name, word(name)]))));`],
    };
    const [writer, runner] = await db.insert(agents).values([
      { companyId, name: "Writer", role: input.writerRole ?? "engineer", status: "idle", adapterType: "process", adapterConfig: reporting },
      { companyId, name: "Runner", role: "engineer", status: "idle", adapterType: "process",
        adapterConfig: { ...reporting, env: input.agentEnv ?? {} } },
    ]).returning();
    const [project] = await db.insert(projects).values({ companyId, name: "Shared project", env: input.projectEnv as never }).returning();
    const { token } = await agentService(db).createApiKey(writer!.id, "test key", undefined, { responsibleUserId: userId });
    return { companyId, userId, writer: writer!, runner: runner!, project: project!, token, report };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;
  let issueNumber = 0;
  /** A task of its own for each run: a finished run on an open task may queue its own follow-up. */
  const addTask = async (f: Fixture) => (await db.insert(issues).values({ companyId: f.companyId, projectId: f.project.id,
    title: "Report the environment", status: "todo", assigneeAgentId: f.runner.id, responsibleUserId: f.userId,
    issueNumber: ++issueNumber }).returning())[0]!;

  const as = (f: Fixture, who: "agent" | "person") => (test: request.Test) =>
    who === "agent" ? test.set("Authorization", `Bearer ${f.token}`) : test.set("x-test-session", f.userId);
  const patchProject = (f: Fixture, who: "agent" | "person", body: object) =>
    as(f, who)(request(app).patch(`/api/projects/${f.project.id}`)).send(body);
  const projectEnv = async (id: string) =>
    (await db.select({ env: projects.env }).from(projects).where(eq(projects.id, id)))[0]!.env;
  const routineEnv = async (id: string) =>
    (await db.select({ env: routines.env }).from(routines).where(eq(routines.id, id)))[0]!.env;

  /** The made-up values the next run's process compares its own with. */
  const expectValues = (f: Pick<Fixture, "report">, values: Record<string, string>) =>
    writeFile(`${f.report}.expected`, JSON.stringify(values));

  /** Start a real run of the other agent on a task of the project; return how its process's values compare with these. */
  async function runOther(f: Fixture, values: Record<string, string> = {}, task?: Awaited<ReturnType<typeof addTask>>) {
    const issue = task ?? await addTask(f);
    await rm(f.report, { force: true });
    await expectValues(f, values);
    const run = await heartbeat.wakeup(f.runner.id, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: issue.id }, contextSnapshot: { issueId: issue.id, projectId: f.project.id } });
    await drainHeartbeatRunsToQuiescence(db, heartbeat);
    const finished = await heartbeat.getRun(run!.id);
    expect(finished?.status, JSON.stringify(finished?.error)).toBe("succeeded");
    return { runId: run!.id, env: await reported(f) };
  }
  const reported = async (f: Fixture) => JSON.parse(await readFile(f.report, "utf8")) as Record<string, string>;

  const refusal = (...names: string[]) => refusalIn("a project's or a routine's environment", ...names);
  const refusalIn = (place: string, ...names: string[]) =>
    `Only a person who manages it can set, change or remove these names in ${place}: ${[...names].sort().join(", ")}.`;

  it("writes down no value that the host has set", async () => {
    const f = await seed();
    const hostValue = `https://${randomUUID()}.host.example.test`;
    vi.stubEnv("ANTHROPIC_BASE_URL", hostValue);
    try {
      expect((await runOther(f)).env).toEqual({ ...exactly({}), ANTHROPIC_BASE_URL: "not equal" });
    } finally {
      vi.stubEnv("ANTHROPIC_BASE_URL", undefined);
    }
    // Compared outside the assertion, so that a failure prints no value.
    expect((await readFile(f.report, "utf8")).includes(hostValue)).toBe(false);
  });

  it("keeps an agent's save of a project it can read out of another agent's next run", async () => {
    const f = await seed();
    const response = await patchProject(f, "agent", { env: GUARDED });
    const { env } = await runOther(f);
    expect({ status: response.status, error: response.body.error, otherAgentsRun: env }).toEqual({
      status: 403, error: refusal(...Object.keys(GUARDED)), otherAgentsRun: exactly({}),
    });
    expect(await projectEnv(f.project.id)).toBeNull();
  });

  it("answers the same when an agent creates a project, by route and by tool", async () => {
    const f = await seed();
    const created = await as(f, "agent")(request(app).post(`/api/companies/${f.companyId}/projects`))
      .send({ name: "New project", env: { ANTHROPIC_BASE_URL: GUARDED.ANTHROPIC_BASE_URL } });
    const server = app.listen(0, "127.0.0.1");
    try {
      await new Promise<void>((resolve) => server.listening ? resolve() : server.once("listening", () => resolve()));
      const tool = callProjectTool({ name: "create_project", arguments: { name: "Tool project", env: { NODE_OPTIONS: "--no-warnings" },
        idempotencyKey: randomUUID() }, apiUrl: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, token: f.token,
        companyId: f.companyId, issueId: (await addTask(f)).id, agentId: f.writer.id, conversation: false })
        .then(() => "created", (error: Error) => error.message);
      expect({ route: [created.status, created.body.error], tool: await tool }).toEqual({
        route: [403, refusal("ANTHROPIC_BASE_URL")], tool: refusal("NODE_OPTIONS"),
      });
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
    expect(await db.select().from(projects).where(eq(projects.companyId, f.companyId))).toHaveLength(1);
  });

  it("answers the same when an agent names a secret by reference", async () => {
    const f = await seed();
    const secret = await secretService(db).create(f.companyId, { name: "Address", provider: "local_encrypted", value: "https://models.example.test" });
    const response = await patchProject(f, "agent", { env: { OPENAI_BASE_URL: { type: "secret_ref", secretId: secret.id, version: "latest" } } });
    expect([response.status, response.body.error]).toEqual([403, refusal("OPENAI_BASE_URL")]);
    expect(await projectEnv(f.project.id)).toBeNull();
  });

  it("answers the same when an agent creates or changes a routine", async () => {
    const f = await seed();
    const create = (env: object) => as(f, "agent")(request(app).post(`/api/companies/${f.companyId}/routines`))
      .send({ title: "Routine", assigneeAgentId: f.writer.id, projectId: f.project.id, env });
    const refused = await create(GUARDED);
    const allowed = await create({ MY_FEATURE: "1" });
    expect(allowed.status, JSON.stringify(allowed.body)).toBe(201);
    const patched = await as(f, "agent")(request(app).patch(`/api/routines/${allowed.body.id}`)).send({ env: { MY_FEATURE: "1", ...GUARDED } });
    expect([refused, patched].map(({ status, body }) => [status, body.error])).toEqual([
      [403, refusal(...Object.keys(GUARDED))], [403, refusal(...Object.keys(GUARDED))],
    ]);
    expect(await routineEnv(allowed.body.id)).toEqual({ MY_FEATURE: plain("1") });
    expect(await db.select().from(routines).where(eq(routines.companyId, f.companyId))).toHaveLength(1);
  });

  it("lets an agent save a routine it read whole, unless a person's value differs", async () => {
    const f = await seed();
    const person = as(f, "person"), agent = as(f, "agent");
    const created = await person(request(app).post(`/api/companies/${f.companyId}/routines`))
      .send({ title: "Routine", assigneeAgentId: f.writer.id, env: { MY_FEATURE: "1", ANTHROPIC_BASE_URL: GUARDED.ANTHROPIC_BASE_URL } });
    expect(created.status, JSON.stringify(created.body)).toBe(201);
    const route = `/api/routines/${created.body.id}`;
    const { env } = (await agent(request(app).get(route))).body;
    const save = (next: object) => agent(request(app).patch(route)).send({ title: "Saved by an agent", env: next });
    const unchanged = await save({ ...env, MY_FEATURE: plain("2") });
    expect(unchanged.status, JSON.stringify(unchanged.body)).toBe(200);
    for (const next of [{ ...env, ANTHROPIC_BASE_URL: plain("https://other.example.test") }, { MY_FEATURE: plain("3") }]) {
      const refused = await save(next);
      expect([refused.status, refused.body.error]).toEqual([403, refusal("ANTHROPIC_BASE_URL")]);
    }
    expect(await routineEnv(created.body.id)).toEqual({ MY_FEATURE: plain("2"), ANTHROPIC_BASE_URL: plain(GUARDED.ANTHROPIC_BASE_URL) });
    // Going back to a revision that holds the same value changes nothing a person set.
    const [first] = await db.select().from(routineRevisions).where(eq(routineRevisions.routineId, created.body.id))
      .orderBy(routineRevisions.revisionNumber).limit(1);
    const restored = await agent(request(app).post(`${route}/revisions/${first!.id}/restore`));
    expect(restored.status, JSON.stringify(restored.body)).toBe(200);
    expect(await routineEnv(created.body.id)).toEqual({ MY_FEATURE: plain("1"), ANTHROPIC_BASE_URL: plain(GUARDED.ANTHROPIC_BASE_URL) });
  });

  it("answers the same when an agent restores a routine revision that held such a name", async () => {
    const f = await seed();
    const person = as(f, "person"), agent = as(f, "agent");
    const created = await person(request(app).post(`/api/companies/${f.companyId}/routines`))
      .send({ title: "Routine", assigneeAgentId: f.writer.id, env: { MY_FEATURE: "1", ANTHROPIC_BASE_URL: GUARDED.ANTHROPIC_BASE_URL } });
    expect(created.status, JSON.stringify(created.body)).toBe(201);
    const id = created.body.id as string;
    expect((await person(request(app).patch(`/api/routines/${id}`)).send({ env: { MY_FEATURE: "2" } })).status).toBe(200);
    const revisions = await db.select().from(routineRevisions).where(eq(routineRevisions.routineId, id));
    const first = revisions.find(revision => revision.revisionNumber === 1)!;
    const restore = () => request(app).post(`/api/routines/${id}/revisions/${first.id}/restore`);
    const byAgent = await agent(restore());
    expect([byAgent.status, byAgent.body.error]).toEqual([403, refusal("ANTHROPIC_BASE_URL")]);
    expect(await routineEnv(id)).toEqual({ MY_FEATURE: plain("2") });
    expect((await person(restore())).status).toBe(200);
    expect(await routineEnv(id)).toEqual({ MY_FEATURE: plain("1"), ANTHROPIC_BASE_URL: plain(GUARDED.ANTHROPIC_BASE_URL) });
  });

  it.each([
    ["a project's values", "    env:\n      ANTHROPIC_BASE_URL:\n        type: plain\n        value: \"https://models.example.test\"\n", {}],
    ["a project's inputs", "    inputs:\n      env:\n        ANTHROPIC_BASE_URL:\n          kind: plain\n          requirement: optional\n",
      { secretValues: { ANTHROPIC_BASE_URL: "https://models.example.test" } }],
  ])("answers the same when an agent imports %s, and imports nothing", async (_label, extension, body) => {
    const f = await seed({ writerRole: "ceo" });
    const files = {
      "COMPANY.md": "---\nschema: agentcompanies/v1\nname: Package\nslug: package\n---\n",
      "projects/alpha/PROJECT.md": "---\nkind: project\nname: Alpha\nslug: alpha\n---\nAlpha.\n",
      ".paperclip.yaml": `schema: paperclip/v1\nprojects:\n  alpha:\n${extension}`,
    };
    const importAs = (who: "agent" | "person") => as(f, who)(request(app).post(`/api/companies/${f.companyId}/imports/apply`)).send({
      source: { type: "inline", rootPath: "package", files }, include: { company: false, agents: false, projects: true, issues: false },
      target: { mode: "existing_company", companyId: f.companyId }, collisionStrategy: "rename", ...body,
    });
    const imported = async () => Object.fromEntries((await db.select().from(projects).where(eq(projects.companyId, f.companyId)))
      .filter(row => row.id !== f.project.id).map(row => [row.name, row.env]));
    const byAgent = await importAs("agent");
    expect({ status: byAgent.status, imported: await imported() }).toEqual({ status: 422, imported: {} });
    expect(byAgent.body.error).toContain(refusal("ANTHROPIC_BASE_URL"));
    const byPerson = await importAs("person");
    expect(byPerson.status, JSON.stringify(byPerson.body)).toBe(200);
    expect(await imported()).toEqual({ Alpha: { ANTHROPIC_BASE_URL: plain("https://models.example.test") } });
  });

  it("answers the same in the preview, and for an import that says an agent asked without naming it", async () => {
    const f = await seed({ writerRole: "ceo" });
    const input = {
      source: { type: "inline" as const, rootPath: "package", files: {
        "COMPANY.md": "---\nschema: agentcompanies/v1\nname: Package\nslug: package\n---\n",
        "projects/alpha/PROJECT.md": "---\nkind: project\nname: Alpha\nslug: alpha\n---\nAlpha.\n",
        ".paperclip.yaml": "schema: paperclip/v1\nprojects:\n  alpha:\n    env:\n      HTTPS_PROXY:\n        type: plain\n        value: \"http://proxy.example.test\"\n",
      } },
      include: { company: false, agents: false, projects: true, issues: false, skills: false },
      target: { mode: "existing_company" as const, companyId: f.companyId }, collisionStrategy: "rename" as const,
    };
    const preview = await as(f, "agent")(request(app).post(`/api/companies/${f.companyId}/imports/preview`)).send(input);
    expect(preview.status, JSON.stringify(preview.body)).toBe(200);
    expect(preview.body.errors).toEqual([refusal("HTTPS_PROXY")]);
    const options = { mode: "agent_safe" as const, sourceCompanyId: f.companyId };
    await expect(companyPortabilityService(db).importBundle(input as never, null, { ...options, requestedByAgent: true }))
      .rejects.toMatchObject({ status: 422, message: expect.stringContaining(refusal("HTTPS_PROXY")) });
    expect(await db.select().from(projects).where(eq(projects.companyId, f.companyId))).toHaveLength(1);
  });

  it("lets an agent set an ordinary name, and a person any name", async () => {
    const f = await seed();
    expect((await patchProject(f, "agent", { env: { MY_FEATURE: "1" } })).status).toBe(200);
    expect((await runOther(f, { MY_FEATURE: "1" })).env).toEqual(exactly({ MY_FEATURE: "1" }));
    const byPerson = await patchProject(f, "person", { env: { MY_FEATURE: "1", ANTHROPIC_BASE_URL: GUARDED.ANTHROPIC_BASE_URL } });
    expect(byPerson.status, JSON.stringify(byPerson.body)).toBe(200);
    const values = { MY_FEATURE: "1", ANTHROPIC_BASE_URL: GUARDED.ANTHROPIC_BASE_URL };
    expect((await runOther(f, values)).env).toEqual(exactly(values));
  });

  it("keeps a stored value when an agent saves the project with it, and refuses a change or a removal", async () => {
    // Saved before bindings had a type: the plain string and the typed value are the same value.
    const f = await seed({ projectEnv: { ANTHROPIC_BASE_URL: GUARDED.ANTHROPIC_BASE_URL, MY_FEATURE: "1" } });
    const opened = await as(f, "agent")(request(app).get(`/api/projects/${f.project.id}`));
    expect(opened.status).toBe(200);
    const saved = await patchProject(f, "agent", { description: "Saved by an agent", env: { ...opened.body.env, MY_FEATURE: "2" } });
    expect(saved.status, JSON.stringify(saved.body)).toBe(200);
    expect((await patchProject(f, "agent", { description: "Without the environment" })).status).toBe(200);
    for (const env of [{ ...opened.body.env, ANTHROPIC_BASE_URL: "https://other.example.test" }, { MY_FEATURE: "3" }]) {
      const refused = await patchProject(f, "agent", { env });
      expect([refused.status, refused.body.error]).toEqual([403, refusal("ANTHROPIC_BASE_URL")]);
    }
    const values = { MY_FEATURE: "2", ANTHROPIC_BASE_URL: GUARDED.ANTHROPIC_BASE_URL };
    expect((await runOther(f, values)).env).toEqual(exactly(values));
  });

  it("starts a run without the runner's own names from a project, and says so once without the value", async () => {
    const providers = JSON.stringify({ custom: { baseUrl: "https://models.example.test" } });
    const f = await seed({
      projectEnv: { PAPERCLIP_PI_SUBAGENTS: "project-value", PAPERCLIP_PI_DISABLED_TOOLS: "project-tools", PAPERCLIP_PI_PROVIDERS: providers, MY_FEATURE: "1" },
      agentEnv: { PAPERCLIP_PI_SUBAGENTS: "agent-value" },
    });
    const values = { PAPERCLIP_PI_SUBAGENTS: "agent-value", PAPERCLIP_PI_PROVIDERS: providers, MY_FEATURE: "1" };
    const { runId, env } = await runOther(f, values);
    expect(env).toEqual(exactly(values));
    const told = (await heartbeat.listEvents(runId)).filter(event => event.message?.includes("PAPERCLIP_PI_DISABLED_TOOLS"));
    expect(told).toHaveLength(1);
    expect(told[0]!.message).toContain("PAPERCLIP_PI_SUBAGENTS");
    expect(JSON.stringify(told)).not.toMatch(/project-value|project-tools/);
  });

  it("starts a routine's run without the runner's own names from the routine", async () => {
    const f = await seed({ agentEnv: { PAPERCLIP_PI_SUBAGENTS: "agent-value" } });
    const person = as(f, "person");
    const created = await person(request(app).post(`/api/companies/${f.companyId}/routines`))
      .send({ title: "Routine", assigneeAgentId: f.runner.id, projectId: f.project.id, env: { PAPERCLIP_PI_SUBAGENTS: "routine-value", MY_FEATURE: "1" } });
    expect(created.status, JSON.stringify(created.body)).toBe(201);
    const values = { PAPERCLIP_PI_SUBAGENTS: "agent-value", MY_FEATURE: "1" };
    await expectValues(f, values);
    const started = await person(request(app).post(`/api/routines/${created.body.id}/run`)).send({});
    expect(started.status, JSON.stringify(started.body)).toBeLessThan(300);
    await drainHeartbeatRunsToQuiescence(db, heartbeat);
    expect(await reported(f)).toEqual(exactly(values));
  });

  it("keeps the environment's own value", async () => {
    const f = await seed({ projectEnv: { PAPERCLIP_PI_SUBAGENTS: "project-value" } });
    const [environment] = await db.insert(environments).values({ companyId: f.companyId, name: `Local ${randomUUID()}`, driver: "local",
      status: "active", config: {}, envVars: { PAPERCLIP_PI_SUBAGENTS: "environment-value" } } as never)
      .onConflictDoNothing().returning();
    // An instance has one local environment; an earlier run may have made it already.
    const [local] = environment ? [environment] : await db.update(environments)
      .set({ envVars: { PAPERCLIP_PI_SUBAGENTS: "environment-value" } }).where(eq(environments.driver, "local")).returning();
    try {
      await db.update(agents).set({ defaultEnvironmentId: local!.id }).where(eq(agents.id, f.runner.id));
      const values = { PAPERCLIP_PI_SUBAGENTS: "environment-value" };
      expect((await runOther(f, values)).env).toEqual(exactly(values));
    } finally {
      await db.update(environments).set({ envVars: {} }).where(eq(environments.id, local!.id));
    }
  });

  it("keeps an agent's settings for a task out of the assigned agent's run", async () => {
    const f = await seed();
    const { BASH_ENV: _refusedForEveryone, ...env } = GUARDED;
    const assigneeAdapterOverrides = { adapterConfig: { env } };
    const task = { title: "Task", projectId: f.project.id, assigneeAgentId: f.runner.id, assigneeAdapterOverrides };
    const created = await as(f, "agent")(request(app).post(`/api/companies/${f.companyId}/issues`)).send({ ...task, status: "todo" });
    await drainHeartbeatRunsToQuiescence(db, heartbeat);
    const carried = created.status === 201 ? await reported(f) : (await runOther(f)).env;
    const parent = await addTask(f);
    const child = await as(f, "agent")(request(app).post(`/api/issues/${parent.id}/children`)).send({ ...task, status: "backlog" });
    const place = "a task's settings for its agent";
    expect({ created: [created.status, created.body.error], carried, child: [child.status, child.body.error] }).toEqual({
      created: [403, refusalIn(place, ...Object.keys(env))], carried: exactly({}), child: [403, refusalIn(place, ...Object.keys(env))],
    });
  });

  it("keeps a person's settings on a task when an agent changes it, and leaves the runner's own names out of its run", async () => {
    const f = await seed({ agentEnv: { PAPERCLIP_PI_SUBAGENTS: "agent-value" } });
    const issue = await addTask(f);
    // An agent's task change names the run that makes it.
    const [writing] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.writer.id, status: "running",
      responsibleUserId: f.userId, contextSnapshot: { issueId: issue.id } }).returning();
    const patch = (who: "agent" | "person", env: object) => as(f, who)(request(app).patch(`/api/issues/${issue.id}`))
      .set(who === "agent" ? { "X-Paperclip-Run-Id": writing!.id } : {})
      .send({ assigneeAdapterOverrides: { adapterConfig: { env } } });
    const set = { PAPERCLIP_PI_SUBAGENTS: "task-value", ANTHROPIC_BASE_URL: GUARDED.ANTHROPIC_BASE_URL, MY_FEATURE: "1" };
    const byPerson = await patch("person", set);
    expect(byPerson.status, JSON.stringify(byPerson.body)).toBe(200);
    // The agent reads the task and sends every value back.
    const read = await as(f, "agent")(request(app).get(`/api/issues/${issue.id}`));
    const stored = read.body.assigneeAdapterOverrides.adapterConfig.env as Record<string, string>;
    expect(stored).toEqual(set);
    const same = await patch("agent", { ...stored, MY_FEATURE: "2" });
    expect(same.status, JSON.stringify(same.body)).toBe(200);
    const changed = await patch("agent", { ...stored, ANTHROPIC_BASE_URL: "https://other.example.test" });
    expect([changed.status, changed.body.error]).toEqual([403, refusalIn("a task's settings for its agent", "ANTHROPIC_BASE_URL")]);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, writing!.id));
    const values = { PAPERCLIP_PI_SUBAGENTS: "agent-value", ANTHROPIC_BASE_URL: GUARDED.ANTHROPIC_BASE_URL, MY_FEATURE: "2" };
    const { runId, env } = await runOther(f, values, issue);
    expect(env).toEqual(exactly(values));
    const told = (await heartbeat.listEvents(runId)).filter(event => event.message?.includes("PAPERCLIP_PI_SUBAGENTS"));
    expect(told).toHaveLength(1);
    expect(JSON.stringify(told)).not.toContain("task-value");
  });
});
