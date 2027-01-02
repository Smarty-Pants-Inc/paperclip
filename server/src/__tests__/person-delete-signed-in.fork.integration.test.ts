import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companyMemberships, createDb, heartbeatRuns, instanceUserRoles } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { freePort, signUp, startServerProcess, STARTUP_DEADLINE_MS, type ServerProcess } from "./helpers/private-work-switch.js";
import { removeTestHome } from "./remove-test-home.js";

describe("who may delete a task with a record, through HTTP", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let home: string;
  let port: number;
  let server: ServerProcess;
  let companyId: string;
  let otherCompanyId: string;
  let owner: Awaited<ReturnType<typeof signUp>>;
  let second: typeof owner;
  let service: typeof owner;
  let operator: typeof owner;
  let key: string;
  const runId = randomUUID();

  const post = async (cookie: string | null, path: string, body: object) => {
    const result = await server.api(cookie, "POST", path, body);
    expect(result.status, path).toBe(201);
    return result.body;
  };
  const open = async (cookie: string | null, company: string) => {
    const task = await post(cookie, `/companies/${company}/issues`, { title: `April figures ${randomUUID()}`, status: "backlog" });
    return `/issues/${task.id}`;
  };
  async function checkDelete(cookie: string | null, allowed: boolean, headers: Record<string, string> = {},
    company = companyId, creator: string | null = owner.cookie) {
    const path = await open(creator, company);
    const message = await post(creator, `${path}/comments`, { body: "Please keep the April figures." });
    const result = await server.api(cookie, "DELETE", path, undefined, headers);
    if (allowed) {
      expect(result.status).toBe(200);
      expect((await server.api(creator, "GET", path)).status).toBe(404);
      return;
    }
    expect([result.status, result.body.details]).toEqual([403, { code: "task_record_kept", kept: ["messages"] }]);
    const comments = await server.api(creator, "GET", `${path}/comments`);
    expect(comments.body).toContainEqual(expect.objectContaining({ id: message.id, body: message.body }));
    const activity = await server.api(creator, "GET", `${path}/activity`);
    expect(activity.body.map((row: { action: string }) => row.action)).not.toContain("issue.deleted");
    const empty = await open(creator, company);
    expect((await server.api(cookie, "DELETE", empty, undefined, headers)).status).toBe(200);
  }

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "person-delete-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-person-delete-");
    port = await freePort();
    server = await startServerProcess(database.connectionString, home, port);
    owner = await signUp(server, "owner");
    second = await signUp(server, "second");
    service = await signUp(server, "service");
    operator = await signUp(server, "operator");
    const db = createDb(database.connectionString);
    try {
      await db.insert(instanceUserRoles).values({ userId: owner.id, role: "instance_admin" });
      companyId = (await post(owner.cookie, "/companies", { name: "April" })).id;
      otherCompanyId = (await post(owner.cookie, "/companies", { name: "May" })).id;
      const agentId = randomUUID();
      await db.insert(agents).values({ id: agentId, companyId, name: "Reporter", role: "general", adapterType: "process" });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "manual", status: "succeeded" });
      await db.insert(companyMemberships).values([
        { companyId, principalType: "user", principalId: second.id, status: "active", membershipRole: "owner" },
        { companyId, principalType: "user", principalId: service.id, status: "active", membershipRole: "owner" },
        { companyId, principalType: "user", principalId: operator.id, status: "active", membershipRole: "operator" },
        { companyId: otherCompanyId, principalType: "user", principalId: service.id, status: "active", membershipRole: "owner" },
      ]);
    } finally {
      await db.$client.end();
    }
    const marked = await server.api(owner.cookie, "PATCH", `/companies/${companyId}`, { serviceAccountUserIds: [service.id, operator.id] });
    expect(marked.status).toBe(200);
    key = (await post(owner.cookie, "/board-api-keys", { name: "Test board key" })).token;
    expect(Boolean(key)).toBe(true);
  }, 2 * STARTUP_DEADLINE_MS);

  afterAll(async () => {
    await server?.stop();
    await database?.cleanup();
    if (home) removeTestHome(home);
  }, 60_000);

  describe.each([false, true])("signed in, with a server list: %s", (named) => {
    beforeAll(async () => {
      await server.stop();
      server = await startServerProcess(database.connectionString, home, port, undefined, named ? {
        PAPERCLIP_ERASING_USER_IDS: `${service.id}, ${owner.id}, ${operator.id}`,
      } : {});
    }, STARTUP_DEADLINE_MS);

    it("accepts the owner's own session", () => checkDelete(owner.cookie, true));
    it("checks another owner against the list", () => checkDelete(second.cookie, !named));
    it("refuses an operator service account", () => checkDelete(operator.cookie, false));
    it("refuses an owner service account", () => checkDelete(service.cookie, false));
    it("checks service status in the task's company only", () => checkDelete(service.cookie, true, {}, otherCompanyId));
    it("refuses the owner's board key", () => checkDelete(null, false, { authorization: `Bearer ${key}` }));
    it("refuses a run in the owner's session", () => checkDelete(owner.cookie, false, { "x-paperclip-run-id": runId }));
  });

  it.each([["", false], ["someone-else", false], ["someone-else, local-board", true]] as const)(
    "checks the local board against the server list %j (allowed: %s)", async (ids, allowed) => {
      await server.stop();
      server = await startServerProcess(database.connectionString, home, port, undefined, {
        PAPERCLIP_DEPLOYMENT_MODE: "local_trusted", PAPERCLIP_ERASING_USER_IDS: ids,
      });
      const company = await post(null, "/companies", { name: `Local ${randomUUID()}` });
      await checkDelete(null, allowed, {}, company.id, null);
    }, STARTUP_DEADLINE_MS);
});
