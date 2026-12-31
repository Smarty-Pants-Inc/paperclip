import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, companyMemberships, createDb } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { freePort, signUp, startServerProcess, STARTUP_DEADLINE_MS, type ServerProcess } from "./helpers/private-work-switch.js";
import { removeTestHome } from "./remove-test-home.js";

// Starts the real server as its own process and saves gateway and profile settings only through its HTTP API.
const support = await getEmbeddedPostgresTestSupport();
const CHANGES = 40;
const CASE_DEADLINE_MS = 60_000;

describe.skipIf(!support.supported)("gateway and profile settings on the running server", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let server: ServerProcess;
  let cookie: string;
  // The person's companies, one per use. They exist before the first call, because the server keeps a person's memberships for a while.
  const owned = Array.from({ length: 4 }, () => randomUUID());

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "connection-settings-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-connection-settings-");
    db = createDb(database.connectionString);
    server = await startServerProcess(database.connectionString, home, await freePort());
    const owner = await signUp(server, "owner");
    cookie = owner.cookie;
    await db.insert(companies).values(owned.map((id) => ({ id, name: "Settings", issuePrefix: `ST${id.slice(0, 6).toUpperCase()}` })));
    await db.insert(companyMemberships).values(owned.map((companyId) =>
      ({ companyId, principalType: "user" as const, principalId: owner.id, membershipRole: "owner" as const, status: "active" as const })));
  }, STARTUP_DEADLINE_MS + 60_000);
  afterAll(async () => {
    await server?.stop();
    await database?.cleanup();
    if (home) await removeTestHome(home);
  }, 60_000);

  const range = Array.from({ length: CHANGES }, (_, index) => index);
  const call = (method: string, path: string, body?: unknown) => server.api(cookie, method, path, body);
  async function ok(method: string, path: string, body?: unknown) {
    const reply = await call(method, path, body);
    expect(reply.status, JSON.stringify(reply.body)).toBeLessThan(300);
    return reply.body;
  }

  const company = () => owned.pop()!;
  const createProfile = (companyId: string, name: string) =>
    ok("POST", `/companies/${companyId}/tools/profiles`, { name, profileKey: `${name.toLowerCase().replaceAll(" ", "-")}-${randomUUID().slice(0, 8)}` });

  /** Every change is saved, and the server answers. */
  async function savedTogether(changes: Array<() => ReturnType<typeof call>>) {
    const saving = Promise.all(changes.map((change) => change()));
    const meanwhile = server.api(null, "GET", "/health");
    for (const reply of await saving) expect(reply.status, JSON.stringify(reply.body)).toBeLessThan(300);
    expect((await meanwhile).status).toBe(200);
    expect((await server.api(null, "GET", "/health")).status).toBe(200);
  }

  it("refuses a gateway context from outside the company and saves nothing of that change", async () => {
    const companyId = company();
    const elsewhere = company();
    const profile = await createProfile(companyId, "Reading");
    const otherProfile = await createProfile(elsewhere, "Reading");
    const otherProject = await ok("POST", `/companies/${elsewhere}/projects`, { name: "Elsewhere" });
    const otherTask = await ok("POST", `/companies/${elsewhere}/issues`, { title: "Elsewhere" });
    const gateway = await ok("POST", `/companies/${companyId}/tools/gateways`, { name: "Reader", profileId: profile.id });
    for (const context of [{ profileId: otherProfile.id }, { projectId: otherProject.id }, { issueId: otherTask.id }, { agentId: randomUUID() }]) {
      const refused = await call("PATCH", `/tool-gateway/gateways/${gateway.id}`, { companyId, name: "Changed", ...context });
      expect(refused.status, JSON.stringify(refused.body)).toBeGreaterThanOrEqual(400);
      expect(refused.status, JSON.stringify(refused.body)).toBeLessThan(500);
    }
    const { gateways } = await ok("GET", `/companies/${companyId}/tools/gateways`);
    expect(gateways[0]).toMatchObject({ name: "Reader", profileId: profile.id, projectId: null, issueId: null, agentId: null });
  }, CASE_DEADLINE_MS);

  it("saves gateway settings", async () => {
    const companyId = company();
    const profile = await createProfile(companyId, "Reading");
    const project = await ok("POST", `/companies/${companyId}/projects`, { name: "Library" });
    const [agent] = await db.insert(agents).values({ companyId, name: "Librarian", role: "engineer", status: "idle", adapterType: "process",
      adapterConfig: {}, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } }).returning();
    const task = await ok("POST", `/companies/${companyId}/issues`, { title: "Sort the shelves", projectId: project.id });
    // The gateway belongs to a profile, an agent, a project and a task, so each change checks all four.
    const gateway = await ok("POST", `/companies/${companyId}/tools/gateways`,
      { name: "Reader", profileId: profile.id, agentId: agent!.id, issueId: task.id });
    await savedTogether(range.map((index) => () => call("PATCH", `/tool-gateway/gateways/${gateway.id}`,
      { companyId, name: `Reader ${index}`, projectId: project.id })));
    const { gateways } = await ok("GET", `/companies/${companyId}/tools/gateways`);
    expect(gateways).toHaveLength(1);
    expect(gateways[0]).toMatchObject({ id: gateway.id, agentId: agent!.id, issueId: task.id, projectId: project.id, name: expect.stringMatching(/^Reader \d+$/) });
  }, CASE_DEADLINE_MS);

  it("saves profile entries and assignments, and deletes profiles", async () => {
    const companyId = company();
    const project = await ok("POST", `/companies/${companyId}/projects`, { name: "Library" });
    const target = { targetType: "project", targetId: project.id };
    const profiles: string[] = [];
    for (const index of range) profiles.push((await createProfile(companyId, `Set ${index}`)).id);
    const profile = (id: string) => `/companies/${companyId}/tools/profiles/${id}`;
    const listed = async () => (await ok("GET", `/companies/${companyId}/tools/profiles`)).profiles as Array<{ id: string; entries: Array<{ id: string; toolName: string }> }>;
    const entries = async () => {
      const all = await listed();
      return profiles.map((id) => all.find((item) => item.id === id)!.entries);
    };

    await savedTogether(profiles.map((id) => () => call("POST", `/tool-profiles/${id}/entries`, { selectorType: "tool_name", toolName: "read_page" })));
    const added = await entries();
    expect(added.map((list) => list.map((entry) => entry.toolName))).toEqual(profiles.map(() => ["read_page"]));
    const entryIds = added.map((list) => list[0]!.id);
    await savedTogether(entryIds.map((id) => () => call("PATCH", `/tool-profile-entries/${id}`, { toolName: "read_book" })));
    expect((await entries()).map((list) => list[0]!.toolName)).toEqual(profiles.map(() => "read_book"));
    await savedTogether(entryIds.map((id) => () => call("DELETE", `/tool-profile-entries/${id}`)));
    expect((await entries()).flat()).toEqual([]);

    await savedTogether(profiles.map((id) => () => call("POST", `${profile(id)}/bind`, target)));
    await savedTogether(profiles.map((id) => () => call("POST", `${profile(id)}/unbind`, target)));
    await savedTogether(profiles.map((id) => () => call("DELETE", `/tool-profiles/${id}`, { force: true })));
    expect((await listed()).filter((item) => profiles.includes(item.id))).toEqual([]);
  }, CASE_DEADLINE_MS);
});
