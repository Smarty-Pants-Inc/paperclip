import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companyMemberships, environments, heartbeatRuns, instanceUserRoles, projects, routines, userSecretDefinitions } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

/**
 * What a person may put into an agent's environment. A real server on a real database, a real sign-in, and an agent that
 * is a real process: it writes down the environment it was started with. Made-up values only.
 */
if (!support.supported) console.warn(`Skipping agent environment tests: ${support.reason}`);
describe.skipIf(!support.supported)("an agent's environment", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let companyId: string, projectId: string, person: string, cookie: string;

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    server = await startRunnerApiTestServer({ humanSessions: true });
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(server.root, "master.key"));
    ({ companyId, projectId } = await server.fixture({ disableWakeOnDemand: true }));
    person = `person-${randomUUID()}`;
    await server.db.insert(authUsers).values({ id: person, name: "A person", email: `${person}@example.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await server.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    await server.db.insert(instanceUserRoles).values({ userId: person, role: "instance_admin" });
    cookie = await server.humanSession(person);
  }, 90_000);
  afterAll(async () => {
    if (server) await heartbeatService(server.db).drainActiveRunExecutions();
    await server?.close();
    vi.unstubAllEnvs();
  });

  async function call(method: string, path: string, body?: unknown) {
    const response = await fetch(`${server.apiUrl}/api${path}`, { method,
      headers: { "Content-Type": "application/json", Cookie: cookie, Origin: server.apiUrl }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    return { status: response.status, body: await response.json() as any };
  }

  /** An agent that writes the environment it was started with into a file. */
  async function worker(env: Record<string, unknown>) {
    const file = join(server.root, `environment-${randomUUID()}`);
    const made = await call("POST", `/companies/${companyId}/agents`, { name: `Worker ${file.slice(-6)}`, role: "engineer", adapterType: "process",
      adapterConfig: { command: "/bin/sh", args: ["-c", `/usr/bin/env > ${file}.part && mv ${file}.part ${file}`], cwd: server.root, env },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
    expect(made.status, JSON.stringify(made.body)).toBe(201);
    const read = () => readFile(file, "utf8").catch(() => null);
    return { id: made.body.id as string, read, started: async () => {
      await expect.poll(read, { timeout: 30_000, message: "the agent's process starts" }).not.toBeNull();
      // Only what this test set: a failed comparison prints it, and the rest belongs to the computer that runs the test.
      return Object.fromEntries((await read())!.split("\n").map(line => [line.slice(0, line.indexOf("=")), line.slice(line.indexOf("=") + 1)] as const)
        .filter(([, value]) => /^(?:planted-in|set-in|made-up)-/.test(value)));
    } };
  }
  const savedEnv = async (table: typeof agents | typeof projects | typeof routines, id: string) => {
    const [row] = await server.db.select().from(table as typeof agents).where(eq((table as typeof agents).id, id));
    return ((row as any).adapterConfig?.env ?? (row as any).env ?? {}) as Record<string, unknown>;
  };

  it("starts without the variables that load code into a program, wherever they were set", async () => {
    // Each of these makes a program load a file, run a command or trust a certificate that somebody else chose.
    const dangerous = ["NODE_OPTIONS", "node_extra_ca_certs", "LD_PRELOAD", "LD_LIBRARY_PATH", "DYLD_INSERT_LIBRARIES", "DYLD_LIBRARY_PATH",
      "PYTHONPATH", "PYTHONSTARTUP", "RUBYOPT", "PERL5OPT", "ENV", "BASH_ENV", "CDPATH"];
    const env = (source: string) => ({ ...Object.fromEntries(dangerous.map(name => [name, `planted-in-${source}`])), [`FROM_${source.toUpperCase()}`]: `set-in-${source}` });
    const agent = await worker(env("agent"));
    expect((await call("PATCH", `/projects/${projectId}`, { env: env("project") })).status).toBe(200);
    const [local] = await server.db.select().from(environments).where(eq(environments.driver, "local"));
    const changed = await call("PATCH", `/environments/${local!.id}`, { envVars: env("environment") });
    expect(changed.status, JSON.stringify(changed.body)).toBe(200);
    expect((await call("PATCH", `/agents/${agent.id}`, { defaultEnvironmentId: local!.id })).status).toBe(200);
    const routine = await call("POST", `/companies/${companyId}/routines`, { projectId, title: "Write down your environment", assigneeAgentId: agent.id, env: env("routine") });
    expect(routine.status, JSON.stringify(routine.body)).toBe(201);
    expect((await call("POST", `/routines/${routine.body.id}/run`, {})).status).toBe(202);

    const got = await agent.started();
    // What's allowed arrives from all four places, and nothing else does.
    expect(got).toEqual({ FROM_AGENT: "set-in-agent", FROM_PROJECT: "set-in-project", FROM_ROUTINE: "set-in-routine", FROM_ENVIRONMENT: "set-in-environment" });
  }, 90_000);

  // The names under which the server keeps a person's sign-in to an app and to a model.
  const reserved = ["tool_app.made_up.token", "tool_oauth.made_up.access_token", `ai_${randomUUID()}`, `ai_${randomUUID().replaceAll("-", "_")}`, "TOOL_OAUTH.made_up.access_token"];
  const personal = (key: string) => ({ type: "user_secret_ref", key, version: "latest", required: true });
  async function personalSecret(key: string, value: string) {
    const definition = await call("POST", `/companies/${companyId}/user-secret-definitions`, { key, name: key });
    expect(definition.status, JSON.stringify(definition.body)).toBe(201);
    expect((await call("POST", `/companies/${companyId}/me/user-secrets`, { definitionId: definition.body.id, value })).status).toBe(201);
    return definition.body.id as string;
  }

  it("refuses to bind the key under which a person's sign-in is kept, and binds a key of their own", async () => {
    await personalSecret("mail_token", "made-up-mail-token");
    const agent = await worker({ KEPT: "as-it-was" });
    const project = await call("POST", `/companies/${companyId}/projects`, { name: "Bindings", env: { KEPT: "as-it-was" } });
    const routine = await call("POST", `/companies/${companyId}/routines`, { projectId, title: "Bindings", assigneeAgentId: agent.id, status: "paused", env: { KEPT: "as-it-was" } });
    expect([project.status, routine.status]).toEqual([201, 201]);
    for (const [table, path, id] of [[agents, "agents", agent.id], [projects, "projects", project.body.id], [routines, "routines", routine.body.id]] as const) {
      const save = (key: string) => call("PATCH", `/${path}/${id}`, path === "agents" ? { adapterConfig: { env: { TAKEN: personal(key) } } } : { env: { TAKEN: personal(key) } });
      for (const key of reserved) {
        const refused = await save(key);
        expect(refused.status, `${path} ${key}`).toBe(422);
        expect(refused.body.error).toContain("cannot be bound");
      }
      expect(await savedEnv(table, id), `${path} keeps what it had`).not.toHaveProperty("TAKEN");
      expect((await save("mail_token")).status, `${path} takes a person's own key`).toBe(200);
      expect(await savedEnv(table, id)).toMatchObject({ TAKEN: { key: "mail_token" } });
    }
  }, 60_000);

  it("gives a run no sign-in through a binding that was saved before the server refused it", async () => {
    const definitionId = await personalSecret("calendar_token", "made-up-calendar-token");
    const env = { TAKEN: personal("calendar_token"), FROM_AGENT: "set-in-agent" };
    const [allowed, old] = [await worker(env), await worker(env)];
    expect((await call("POST", `/agents/${allowed.id}/heartbeat/invoke`, {})).status).toBe(202);
    expect(await allowed.started(), "a person's own key arrives").toMatchObject({ TAKEN: "made-up-calendar-token", FROM_AGENT: "set-in-agent" });

    // The same secret under a reserved name, and the binding as an older server would have left it.
    await server.db.update(userSecretDefinitions).set({ key: reserved[1] }).where(eq(userSecretDefinitions.id, definitionId));
    const [row] = await server.db.select().from(agents).where(eq(agents.id, old.id));
    await server.db.update(agents).set({ adapterConfig: { ...row!.adapterConfig, env: { ...env, TAKEN: personal(reserved[1]!) } } }).where(eq(agents.id, old.id));
    const run = await call("POST", `/agents/${old.id}/heartbeat/invoke`, {});
    expect(run.status).toBe(202);
    const ended = async () => (await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.body.id)))[0]!;
    await expect.poll(async () => (await ended()).status, { timeout: 30_000 }).not.toMatch(/queued|running/);
    expect((await ended()).status).toBe("failed");
    expect((await ended()).error).toContain("cannot be bound");
    expect(await old.read(), "the agent's process never started").toBeNull();
  }, 90_000);
});
