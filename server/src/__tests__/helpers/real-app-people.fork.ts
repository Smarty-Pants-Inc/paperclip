import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, vi } from "vitest";
import { authUsers, companies } from "@paperclipai/db";
import { createLocalAgentJwt } from "../../agent-auth-jwt.js";
import { accessService } from "../../services/access.js";
import { startRunnerApiTestServer } from "./runner-api-server.js";

/**
 * The assembled app on a real database, with one company per fixture: a running agent with its run and task, the
 * agent's token, and a signed-in person who may run the company's work. Nothing of the server is replaced.
 */
export function useRealAppWithPeople() {
  let server!: Awaited<ReturnType<typeof startRunnerApiTestServer>>;

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    vi.stubEnv("PAPERCLIP_AUTH_RATE_LIMIT_ENABLED", "false");
    server = await startRunnerApiTestServer({ authPublicBaseUrl: "https://paperclip.fixture.invalid", humanSessions: true });
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(server.root, "master.key"));
  }, 90_000);

  afterAll(async () => {
    await server?.close();
    vi.unstubAllEnvs();
  });

  /** A signed-in operator of the company, and the calls that person makes. */
  async function addOperator(companyId: string, userId = `person-${randomUUID()}`) {
    const db = server.db;
    await db.insert(authUsers).values({ id: userId, name: "Made-up person", email: `${userId}@fixture.invalid`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    const access = accessService(db);
    await access.ensureMembership(companyId, "user", userId, "operator", "active");
    await access.ensureRoleDefaultGrants(companyId, userId, "operator", userId);
    const cookie = await server.humanSession(userId);
    const call = async (method: string, path: string, body?: unknown) => {
      const response = await fetch(`${server.apiUrl}/api${path}`, { method,
        headers: { cookie, origin: server.apiUrl, "Content-Type": "application/json" },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
      return { status: response.status, body: await response.json().catch(() => null) as any };
    };
    return { userId, cookie, call };
  }

  async function fixture() {
    const base = await server.fixture({ connectionScenario: "fresh" });
    const person = await addOperator(base.companyId, base.responsibleUserId!);
    await server.db.update(companies).set({ requireBoardApprovalForNewAgents: false }).where(eq(companies.id, base.companyId));
    const jwt = createLocalAgentJwt(base.agentId, base.companyId, "paperclip_runner", base.runId, person.userId)!;
    const asAgent = async (method: string, path: string, body?: unknown) => {
      const response = await fetch(`${server.apiUrl}${path.startsWith("/mcp/") ? "" : "/api"}${path}`, { method,
        headers: { Authorization: `Bearer ${jwt}`, "Content-Type": "application/json" },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
      return { status: response.status, body: await response.json().catch(() => null) as any };
    };
    return { ...base, userId: person.userId, cookie: person.cookie, person: person.call, jwt, asAgent };
  }

  return {
    get server() {
      return server;
    },
    fixture,
    addOperator,
  };
}
