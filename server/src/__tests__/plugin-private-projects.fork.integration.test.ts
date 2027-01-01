import { randomBytes, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import { type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { inspect } from "node:util";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { eq, sql } from "drizzle-orm";
import { createDb, instanceUserRoles, plugins } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { freePort, signUp, startServerProcess, STARTUP_DEADLINE_MS, type ServerProcess } from "./helpers/private-work-switch.js";

// A plugin is no member of any private project, so for a plugin a private project does not exist: it is left out of the
// list, and every call that takes a project's id answers as it does for an id that names nothing.
// The real server runs as its own process, with a real plugin installed from a folder and written with the plugin SDK.
// The plugin has one open, one private and one archived private project in its company, and must still find the open one.
// An open project of another company does not exist for a call about its own company either, as before.

const PLUGIN = "example.project-reader";
const REPOSITORY = "https://github.com/example-org/example-repository";
const CAPABILITIES = [
  "projects.read", "project.workspaces.read", "projects.instance-secrets", "projects.git-credentials", "projects.managed",
  "routines.managed", "issues.read", "issues.create", "issues.update", "events.subscribe",
  "authorization.policies.read", "authorization.policies.write", "authorization.audit.read",
];

describe("a plugin and the private projects of its company, on the running server", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let home: string;
  let server: ServerProcess;
  let cookie = "";
  let companyId = "";
  const id = { open: "", private: "", archived: "", foreign: "", missing: randomUUID() };
  const workspace: Record<string, string> = {};

  // Where the plugin reports what it was answered inside the host's own callback for a project, and each event it got.
  const reports = new Map<string, (answer: Answer) => void>();
  const events: Array<{ eventType: string; entityId: string; payload: unknown }> = [];
  let onEvent: () => void = () => {};
  const sink = createHttpServer(async (req, res) => {
    let text = "";
    for await (const chunk of req) text += chunk;
    res.writeHead(204).end();
    const report = JSON.parse(text) as { projectId: string; answer: Answer } | { event: (typeof events)[number] };
    if ("answer" in report) return reports.get(report.projectId)?.(report.answer);
    events.push(report.event);
    onEvent();
  });

  type Answer = { result?: any; error?: string };
  const api = (method: string, path: string, body?: unknown) => server.api(cookie, method, path, body);
  const make = async (path: string, body: unknown) => {
    const made = await api("POST", path, body);
    expect(made.status, JSON.stringify(made.body)).toBe(201);
    return made.body;
  };
  /** One call of the plugin's own `ctx`, made in its worker: its result or its error, as the plugin sees it. */
  const plugin = async (call: string, ...args: unknown[]): Promise<Answer> => {
    const action = await api("POST", `/plugins/${PLUGIN}/actions/call`, { companyId, params: { call, args } });
    expect(action.status, JSON.stringify(action.body)).toBe(200);
    return action.body.data;
  };
  /** The same call for each private project, another company's project and an id that names nothing: all are one answer. */
  const expectAsMissing = async (call: string, args: (projectId: string) => unknown[]) => {
    const words = (answer: Answer, projectId: string) => JSON.stringify(answer).replaceAll(projectId, "<id>");
    const missing = words(await plugin(call, ...args(id.missing)), id.missing);
    expect.soft(words(await plugin(call, ...args(id.private)), id.private), `${call}, private`).toBe(missing);
    expect.soft(words(await plugin(call, ...args(id.archived)), id.archived), `${call}, archived private`).toBe(missing);
    expect.soft(words(await plugin(call, ...args(id.foreign)), id.foreign), `${call}, another company's`).toBe(missing);
    return JSON.parse(missing) as Answer;
  };

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "plugin-private-projects-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    await new Promise<void>((resolve) => sink.listen(0, "127.0.0.1", resolve));
    database = await startEmbeddedPostgresTestDatabase("paperclip-plugin-private-projects-");
    server = await startServerProcess(database.connectionString, home, await freePort());
    const ada = await signUp(server, "ada");
    cookie = ada.cookie;
    await createDb(database.connectionString).insert(instanceUserRoles).values({ userId: ada.id, role: "instance_admin" });
    companyId = (await make("/companies", { name: "Private projects test" })).id;
    for (const [key, visibility] of [["open", "open"], ["private", "private"], ["archived", "private"]] as const) {
      const project = await make(`/companies/${companyId}/projects`, {
        name: `Name of ${key}`, description: `Description of ${key}`, visibility,
        env: { SETTING: { type: "plain", value: `value of ${key}` } }, workspace: {
          name: "Main", repoUrl: REPOSITORY, metadata: { githubRepositoryUrl: REPOSITORY, githubRepositoryPrivate: false },
        },
      });
      id[key] = project.id;
      workspace[project.id] = project.primaryWorkspace.id;
    }
    const otherCompanyId = (await make("/companies", { name: "Another company" })).id;
    id.foreign = (await make(`/companies/${otherCompanyId}/projects`, { name: "Name of foreign" })).id;
    const archived = await api("PATCH", `/projects/${id.archived}`, { archivedAt: new Date().toISOString() });
    expect(archived.status, JSON.stringify(archived.body)).toBe(200);

    const root = join(home, PLUGIN);
    await mkdir(root);
    await writeFile(join(root, "package.json"), JSON.stringify({
      name: PLUGIN, version: "1.0.0", type: "module", paperclipPlugin: { manifest: "./manifest.js", worker: "./worker.js" },
    }));
    await writeFile(join(root, "manifest.js"), `export default ${JSON.stringify({
      id: PLUGIN, apiVersion: 1, version: "1.0.0", displayName: "Project reader", description: "Reads projects",
      author: "Example", categories: ["automation"], entrypoints: { worker: "./worker.js" }, capabilities: CAPABILITIES,
      resourceLifecycle: ["project"],
      projects: [{ projectKey: "own", displayName: "The plugin's own project" }],
      routines: [
        { routineKey: "own", title: "The plugin's own routine", status: "paused" },
        ...["first", "second"].map((routineKey) => ({ routineKey, title: `The ${routineKey} routine in the plugin's own project`,
          status: "paused", projectRef: { resourceKind: "project", resourceKey: "own" },
          triggers: [{ kind: "schedule", cronExpression: "0 9 * * *", timezone: "UTC" }] })),
      ],
    })}`);
    const sdk = new URL("../../node_modules/@paperclipai/plugin-sdk/dist/index.js", import.meta.url);
    await writeFile(join(root, "worker.js"), `
      import { definePlugin, runWorker } from ${JSON.stringify(sdk.href)};
      let ctx;
      const call = async (path, args) => {
        try { return { result: await path.split(".").reduce((at, key) => at[key], ctx)(...args) }; }
        catch (error) { return { error: error.message }; }
      };
      const workspaces = ${JSON.stringify(workspace)};
      let reported = Promise.resolve();
      const report = (body) => reported = reported.then(() =>
        fetch("http://127.0.0.1:${(sink.address() as AddressInfo).port}/", { method: "POST", body: JSON.stringify(body) }));
      runWorker(definePlugin({
        async setup(context) {
          ctx = context;
          ctx.actions.register("call", ({ call: path, args }) => call(path, args));
          for (const name of ["project.created", "project.updated"]) ctx.events.on(name, (event) => report({ event }));
        },
        async onResourceLifecycle({ id: eventId, resourceId, companyId }) {
          const answer = await call("projects.resolveGitCredential", [resourceId, workspaces[resourceId], companyId]);
          await report({ projectId: resourceId, answer });
          return { eventId, status: "acknowledged" };
        },
      }), import.meta.url);
    `);
    const installed = await api("POST", "/plugins/install", { packageName: root, isLocalPath: true });
    expect(installed.status, JSON.stringify(installed.body)).toBe(200);
    expect(installed.body.status).toBe("ready");
    const configured = await api("POST", `/plugins/${PLUGIN}/config`, { companyId, configJson: {} });
    expect(configured.status, JSON.stringify(configured.body)).toBeLessThan(300);
  }, 2 * STARTUP_DEADLINE_MS);
  afterAll(async () => {
    await server?.stop();
    await new Promise<void>((resolve) => sink.close(() => resolve()));
    await database?.cleanup();
    if (home) await rm(home, { recursive: true, force: true });
  }, 60_000);

  it("P1 lists the open project only, also in a page of the list", async () => {
    const listed = await plugin("projects.list", { companyId });
    expect(listed.result.map((project: { id: string }) => project.id)).toEqual([id.open]);
    expect(JSON.stringify(listed)).not.toMatch(/of (private|archived|foreign)/);
    expect((await plugin("projects.list", { companyId, limit: 1, offset: 0 })).result).toHaveLength(1);
    expect((await plugin("projects.list", { companyId, limit: 1, offset: 1 })).result).toEqual([]);
  });

  it("P2 reads the open project and its workspaces, and answers for a private one as for none", async () => {
    expect((await plugin("projects.get", id.open, companyId)).result).toMatchObject({ id: id.open, name: "Name of open" });
    expect((await plugin("projects.listWorkspaces", id.open, companyId)).result).toMatchObject([{ projectId: id.open, repoUrl: REPOSITORY }]);
    expect((await plugin("projects.getPrimaryWorkspace", id.open, companyId)).result).toMatchObject({ projectId: id.open, repoUrl: REPOSITORY });
    expect(await expectAsMissing("projects.get", (projectId) => [projectId, companyId])).toEqual({ result: null });
    expect(await expectAsMissing("projects.listWorkspaces", (projectId) => [projectId, companyId])).toEqual({ result: [] });
    expect(await expectAsMissing("projects.getPrimaryWorkspace", (projectId) => [projectId, companyId])).toEqual({ result: null });
  });

  it("P3 gives the workspace of a task only when the plugin may read the task", async () => {
    const file = async (projectId: string, visibility: string) =>
      (await make(`/companies/${companyId}/issues`, { title: `Task ${randomUUID()}`, projectId, visibility })).id;
    const workspaceOf = async (issueId: string) => (await plugin("projects.getWorkspaceForIssue", issueId, companyId)).result;
    expect(await workspaceOf(await file(id.open, "open"))).toMatchObject({ projectId: id.open, repoUrl: REPOSITORY });
    expect(await workspaceOf(await file(id.open, "private"))).toBeNull();
    expect(await workspaceOf(await file(id.private, "open"))).toBeNull();
  });

  it("P4 keeps a private project's stored secrets and repository credential from the plugin", async () => {
    expect((await plugin("projects.getInstanceSecrets", id.open, companyId)).result).toEqual({});
    expect((await expectAsMissing("projects.getInstanceSecrets", (projectId) => [projectId, companyId])).error).toBeTruthy();
    expect((await plugin("projects.readSnapshots", [id.open], companyId, "settings")).result).toMatchObject([{ projectId: id.open }]);
    expect((await expectAsMissing("projects.readSnapshots", (projectId) => [[projectId], companyId, "settings"])).error).toBeTruthy();
    // The credential is given only inside the host's own callback for that project; an edit of the project starts one.
    const credential = async (projectId: string) => {
      const answered = new Promise<Answer>((resolve) => reports.set(projectId, resolve));
      const edited = await api("PATCH", `/projects/${projectId}`, { description: "Edited" });
      expect(edited.status, JSON.stringify(edited.body)).toBe(200);
      return answered;
    };
    expect(await credential(id.open)).toEqual({ result: null }); // a public repository needs none
    expect((await credential(id.private)).error).toContain("Active project not found");
  });

  it("P5 files and moves tasks and routines into the open project, never into a private one", async () => {
    const filed = await plugin("issues.create", { companyId, projectId: id.open, title: "Filed by the plugin" });
    expect(filed.result, JSON.stringify(filed)).toMatchObject({ projectId: id.open });
    expect((await expectAsMissing("issues.create", (projectId) => [{ companyId, projectId, title: "Not filed" }])).error).toContain("not found");
    expect((await expectAsMissing("issues.update", (projectId) => [filed.result.id, { projectId }, companyId])).error).toContain("not found");
    expect((await api("GET", `/issues/${filed.result.id}`)).body.projectId).toBe(id.open);
    const titles = (await api("GET", `/companies/${companyId}/issues`)).body.map((issue: { title: string }) => issue.title);
    expect(titles).not.toContain("Not filed");

    const { result: routine } = await plugin("routines.managed.reconcile", "own", companyId, { projectId: id.open });
    expect(routine.routine).toMatchObject({ projectId: id.open });
    for (const call of ["routines.managed.reset", "routines.managed.run"]) {
      expect((await expectAsMissing(call, (projectId) => ["own", companyId, { projectId }])).error, call).toContain("not found");
    }
    expect((await plugin("routines.managed.get", "own", companyId)).result.routine).toMatchObject({ projectId: id.open });
  });

  it("P6 neither reads, changes nor weighs the rules of a private project, and leaves it out of the audit", async () => {
    const target = (resourceId: string) => ({ companyId, resourceType: "project", resourceId });
    expect((await plugin("authorization.policies.get", target(id.open))).result).toMatchObject({ resourceId: id.open });
    expect(await expectAsMissing("authorization.policies.get", (projectId) => [target(projectId)])).toEqual({ result: null });
    expect((await plugin("authorization.policies.update", { ...target(id.open), policy: { note: "set" } })).result).toMatchObject({ policy: { note: "set" } });
    expect((await expectAsMissing("authorization.policies.update", (projectId) => [{ ...target(projectId), policy: { note: "set" } }])).error).toContain("not found");
    for (const call of ["authorization.policies.previewAssignment", "authorization.policies.explainAssignment"]) {
      const input = (projectId: string) => ({ companyId, actor: { type: "user", userId: "nobody" }, target: { projectId } });
      expect((await plugin(call, input(id.open))).result, call).toMatchObject({ action: "tasks:assign" });
      expect((await expectAsMissing(call, (projectId) => [input(projectId)])).error, call).toContain("not found");
    }
    // A private project that is deleted takes what its rows say about it along.
    const deleted = await make(`/companies/${companyId}/projects`, { name: "Deleted name", description: "Deleted words", visibility: "private" });
    expect((await api("PATCH", `/projects/${deleted.id}`, { description: "Deleted later" })).status).toBe(200);
    expect((await api("DELETE", `/projects/${deleted.id}`)).status).toBeLessThan(300);
    expect((await plugin("authorization.audit.search", { companyId, entityId: deleted.id })).result).toEqual([]);
    const audit = await plugin("authorization.audit.search", { companyId, entityType: "project", limit: 100 });
    expect(new Set(audit.result.map((row: { entityId: string }) => row.entityId))).toEqual(new Set([id.open]));
    expect(await expectAsMissing("authorization.audit.search", (projectId) => [{ companyId, entityId: projectId }])).toEqual({ result: [] });
  });

  it("P7 finds its own project while it is open, and leaves it alone once a person makes it private", async () => {
    const own = (await plugin("projects.managed.reconcile", "own", companyId)).result;
    expect(own.project).toMatchObject({ id: own.projectId, name: "The plugin's own project" });
    expect((await plugin("projects.managed.get", "own", companyId)).result.projectId).toBe(own.projectId);
    const first = (await plugin("routines.managed.reconcile", "first", companyId)).result;
    expect(first).toMatchObject({ status: "created", routine: { projectId: own.projectId } });
    const schedules = async () => (await api("GET", `/routines/${first.routineId}`)).body.triggers;
    const [schedule, ...more] = await schedules();
    expect([schedule.cronExpression, more]).toEqual(["0 9 * * *", []]);
    expect((await api("DELETE", `/routine-triggers/${schedule.id}`)).status).toBeLessThan(300);
    const closed = await api("PATCH", `/projects/${own.projectId}`, { visibility: "private", name: "Renamed by its owner" });
    expect(closed.status, JSON.stringify(closed.body)).toBe(200);
    for (const call of ["get", "reconcile", "reset"]) {
      expect((await plugin(`projects.managed.${call}`, "own", companyId)).result, call).toMatchObject({ status: "missing", projectId: null, project: null });
    }
    // A routine that belongs into that project finds it missing, too: a new one is not made, one that is there stays as it is.
    const routines = async () => (await api("GET", `/companies/${companyId}/routines`)).body
      .filter((routine: { projectId: string }) => routine.projectId === own.projectId).map((routine: { title: string }) => routine.title);
    const missingRefs = [{ resourceKind: "project", resourceKey: "own" }];
    expect((await plugin("routines.managed.reconcile", "second", companyId)).result).toMatchObject({ status: "missing_refs", routine: null, missingRefs });
    for (const call of ["reconcile", "reset"]) {
      expect((await plugin(`routines.managed.${call}`, "first", companyId)).result, call).toMatchObject({ status: "missing_refs", routineId: first.routineId, missingRefs });
      expect(await schedules(), `${call} brought the removed schedule back`).toEqual([]);
    }
    expect(await routines()).toEqual(["The first routine in the plugin's own project"]);
    // Once a person moves it into an open project, reconcile looks after it as before.
    expect((await api("PATCH", `/routines/${first.routineId}`, { projectId: id.open })).status).toBe(200);
    expect((await plugin("routines.managed.reconcile", "first", companyId)).result).toMatchObject({ status: "resolved", routine: { projectId: id.open } });
    expect(await schedules()).toHaveLength(1);
    expect((await api("GET", `/projects/${own.projectId}`)).body.name).toBe("Renamed by its owner");
    const names = (await api("GET", `/companies/${companyId}/projects?includeArchived=true`)).body.map((project: { name: string }) => project.name);
    expect(names).not.toContain("The plugin's own project");
  });

  it("P8 is told of an open project's changes in their order, and of none of a private one", async () => {
    events.length = 0;
    const hidden = await make(`/companies/${companyId}/projects`, { name: "Hidden name", description: "Hidden words", visibility: "private" });
    expect((await api("PATCH", `/projects/${hidden.id}`, { name: "Hidden still" })).status).toBe(200);
    const last = new Promise<void>((resolve) => { onEvent = () => { if (events.some((event) => JSON.stringify(event.payload).includes("\"status\""))) resolve(); }; });
    const shown = await make(`/companies/${companyId}/projects`, { name: "Shown name" });
    expect((await api("PATCH", `/projects/${shown.id}`, { name: "Shown still" })).status).toBe(200);
    expect((await api("PATCH", `/projects/${shown.id}`, { status: "completed" })).status).toBe(200);
    await last;
    expect(events.map((event) => [event.eventType, event.entityId])).toEqual(
      [["project.created", shown.id], ["project.updated", shown.id], ["project.updated", shown.id]]);
    expect(JSON.stringify(events)).not.toMatch(/Hidden/);
  });

  it("P9 changes nothing for the people of the project", async () => {
    for (const key of ["private", "archived"] as const) {
      expect((await api("GET", `/projects/${id[key]}`)).body).toMatchObject({ id: id[key], name: `Name of ${key}`, visibility: "private" });
    }
  });

  describe("when the database does not answer", () => {
    // The host's own event bus and services on this database, over one connection that can be made to fail and mended
    // again. They need no running server, so it is stopped first.
    const openHost = async () => {
      const { createPluginEventBus } = await import("../services/plugin-event-bus.js");
      const { buildHostServices } = await import("../services/plugin-host-services.js");
      const db = createDb(database.connectionString, { maxConnections: 1 });
      const [installed] = await db.select().from(plugins).where(eq(plugins.pluginKey, PLUGIN));
      const bus = createPluginEventBus();
      const told: string[] = [];
      let onTold: () => void = () => {};
      const host = buildHostServices(db, installed!.id, PLUGIN, bus, (_method, params) => {
        told.push((params as { event: { eventId: string } }).event.eventId);
        onTold();
      });
      for (const eventPattern of ["project.updated", "issue.created"]) await host.events.subscribe({ eventPattern });
      return {
        db, host, told,
        toldOf: (eventId: string) => new Promise<void>((resolve) => { onTold = () => { if (told.includes(eventId)) resolve(); }; }),
        event: (eventId: string, eventType: "project.updated" | "issue.created", entityId: string) => bus.emit({
          eventId, eventType, companyId, occurredAt: new Date().toISOString(), actorType: "system", actorId: "test",
          entityType: eventType.split(".")[0]!, entityId, payload: {},
        }),
        fail: async () => {
          await db.execute(sql`set search_path to pg_catalog`);
          await expect(db.select().from(plugins)).rejects.toThrow();
        },
        mend: () => db.execute(sql`set search_path to public`),
        close: async () => { host.dispose(); await db.$client.end(); },
      };
    };
    beforeAll(async () => { await server.stop(); });

    it("P10 is told of an open project's change later, in its place, and the log has no word of the failed question", async () => {
      const { logger } = await import("../middleware/logger.js");
      const warned = vi.spyOn(logger, "warn");
      const at = await openHost();
      try {
        await at.event("before", "project.updated", id.open);
        await at.fail();
        const waiting = [at.event("hidden", "project.updated", id.private), at.event("update", "project.updated", id.open), at.event("issue", "issue.created", randomUUID())];
        await at.db.execute(sql`select pg_sleep(0.3)`);
        expect(at.told).toEqual(["before"]);
        const last = at.toldOf("after");
        await at.mend();
        waiting.push(at.event("after", "project.updated", id.open));
        await last;
        expect(at.told).toEqual(["before", "update", "issue", "after"]);
        expect((await Promise.all(waiting)).flatMap((result) => result.errors)).toEqual([]);
        const logged = warned.mock.calls.filter(([fields]) => (fields as { eventId?: string }).eventId === "hidden");
        expect(logged[0]?.[0]).toEqual({ databaseCode: "42P01", pluginId: expect.any(String), eventType: "project.updated", eventId: "hidden" });
        expect(inspect(logged, { depth: 10 })).not.toMatch(new RegExp(`select|visibility|${id.private}|${companyId}`));
      } finally {
        warned.mockRestore();
        await at.close();
      }
    }, 120_000);

    it("P11 is told nothing more once its host is closed, also not of what was waiting", async () => {
      const at = await openHost();
      try {
        await at.event("before", "project.updated", id.open);
        await at.fail();
        const waiting = [at.event("update", "project.updated", id.open), at.event("issue", "issue.created", randomUUID())];
        at.host.dispose();
        await at.mend();
        expect((await Promise.all(waiting)).flatMap((result) => result.errors)).toEqual([]);
        expect(at.told).toEqual(["before"]);
      } finally {
        await at.close();
      }
    }, 120_000);
  });
});
