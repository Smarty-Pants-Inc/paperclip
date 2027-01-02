// test-budget:allow-standalone-db: signed-in people and agent keys need the assembled server; the chat harness has no HTTP side.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { and, asc, eq, like } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, authUsers } from "@paperclipai/db";
import { accessService } from "../services/access.js";
import { agentService } from "../services/agents.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

// Who may pause a GitHub connection's reviews, over HTTP with real sessions and keys: whoever may save its review
// settings, and nobody else. The server, its database and its sign-in are the product's own; nothing of it is replaced.
// The reviews themselves are in chat-channels/github-review-sweep.fork.integration.test.ts.
describe("pausing a GitHub connection's reviews", () => {
  let server!: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    vi.stubEnv("PAPERCLIP_AUTH_RATE_LIMIT_ENABLED", "false");
    server = await startRunnerApiTestServer({ authPublicBaseUrl: "https://paperclip.fixture.invalid", humanSessions: true });
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(server.root, "master.key"));
  }, 90_000);
  afterAll(async () => { await server?.close(); vi.unstubAllEnvs(); });

  /** A company with a person who manages connections, and that person's agent with a key. */
  async function company() {
    const base = await server.fixture({ connectionScenario: "fresh" }), userId = base.responsibleUserId!;
    const access = accessService(db());
    await access.ensureMembership(base.companyId, "user", userId, "operator", "active");
    await access.ensureRoleDefaultGrants(base.companyId, userId, "operator", userId);
    await access.ensureMembership(base.companyId, "agent", base.agentId, "member", "active");
    await access.setPrincipalPermission(base.companyId, "agent", base.agentId, "tools:manage_connections", true, userId);
    const key = await agentService(db()).createApiKey(base.agentId, "integration", { kind: "standard" }, { responsibleUserId: userId });
    return { ...base, userId, key, request: send({ Authorization: `Bearer ${key.token}` }) };
  }

  async function connection() {
    const f = await company();
    const created = await (await signedIn(f.userId))("POST", `/companies/${f.companyId}/chat-endpoints`, { provider: "github", assignedAgentId: f.agentId, name: "Reviewer" });
    expect(created, JSON.stringify(created)).toMatchObject({ status: 201 });
    const settings = `/chat-endpoints/${created.body.id}/github/configuration`, pause = `/chat-endpoints/${created.body.id}/github/review-pause`;
    return { ...f, endpointId: created.body.id as string, connectionId: created.body.connectionId as string, settings, pause };
  }

  const db = () => server.db;
  async function person(companyId: string, role: "operator" | "viewer") {
    const id = randomUUID(), now = new Date(), access = accessService(db());
    await db().insert(authUsers).values({ id, name: role, email: `${id}@example.com`, emailVerified: true, createdAt: now, updatedAt: now });
    await access.ensureMembership(companyId, "user", id, role, "active");
    await access.ensureRoleDefaultGrants(companyId, id, role, id);
    return id;
  }
  type Call = (method: string, path: string, body?: unknown) => Promise<{ status: number; body: any }>;
  const send = (headers: Record<string, string>): Call => async (method, path, body) => {
    const response = await fetch(`${server.apiUrl}/api${path}`, { method,
      headers: { ...headers, origin: server.apiUrl, "Content-Type": "application/json" }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    return { status: response.status, body: await response.json().catch(() => null) };
  };
  const signedIn = async (userId: string) => send({ cookie: await server.humanSession(userId) });

  it("lets exactly those pause and resume who may save the review settings", async () => {
    const f = await connection(), other = await company();
    const viewer = await person(f.companyId, "viewer"), withoutGrant = await person(f.companyId, "operator");
    await accessService(db()).setPrincipalPermission(f.companyId, "user", withoutGrant, "tools:manage_connections", false, f.userId);
    const viewersKey = await agentService(db()).createApiKey(f.agentId, "viewer", { kind: "standard" }, { responsibleUserId: viewer });
    const callers: Array<[string, boolean, Call]> = [
      ["a person who manages connections", true, await signedIn(f.userId)],
      ["that person's agent", true, send({ Authorization: `Bearer ${f.key.token}` })],
      ["a viewer", false, await signedIn(viewer)],
      ["a viewer's agent", false, send({ Authorization: `Bearer ${viewersKey.token}` })],
      ["a member who may not manage connections", false, await signedIn(withoutGrant)],
      ["a person of another company", false, await signedIn(other.userId)],
      ["another company's agent", false, send({ Authorization: `Bearer ${other.key.token}` })],
      ["nobody signed in", false, send({})],
    ];
    const state = async () => (await f.request("GET", f.pause)).body;
    for (const [name, allowed, call] of callers) {
      const { revision, configuration } = (await f.request("GET", f.settings)).body;
      const saved = await call("PUT", f.settings, { expectedRevision: revision, configuration });
      const said = `${name} saves the settings: ${JSON.stringify(saved.body)}`;
      if (allowed) expect(saved.status, said).toBe(200);
      else expect([401, 403, 404], said).toContain(saved.status);
      for (const paused of [true, false]) {
        const before = await state();
        const answer = await call("PUT", f.pause, { paused });
        // The same answer as for the settings, whoever asks.
        expect(answer.status, `${name} sends paused ${paused}: ${JSON.stringify(answer.body)}`).toBe(saved.status);
        if (allowed) expect(answer.body).toEqual({ endpointId: f.endpointId, paused, pausedAt: paused ? expect.any(String) : null });
        else expect(await state()).toEqual(before);
      }
      expect((await call("GET", f.pause)).status, `${name} reads the pause`).toBe(allowed ? 200 : saved.status);
    }
    const log = await db().select().from(activityLog).where(and(eq(activityLog.entityId, f.connectionId), like(activityLog.action, "chat_github.reviews_%")))
      .orderBy(asc(activityLog.createdAt));
    expect(log.map(row => [row.action, row.actorType])).toEqual([["chat_github.reviews_paused", "user"], ["chat_github.reviews_resumed", "user"],
      ["chat_github.reviews_paused", "agent"], ["chat_github.reviews_resumed", "agent"]]);
  });

  it("keeps the pause when settings are saved, and lets a draft from before the pause save", async () => {
    const f = await connection();
    // Nothing starts by itself before the first settings are saved, so there is nothing to pause.
    expect(await f.request("PUT", f.pause, { paused: true })).toMatchObject({ status: 409 });
    expect(await f.request("PUT", f.pause, { paused: "yes" })).toMatchObject({ status: 400 });
    const empty = (await f.request("GET", f.settings)).body;
    // A saved configuration starts no pause.
    const draft = (await f.request("PUT", f.settings, { expectedRevision: empty.revision,
      configuration: { ...empty.configuration, reviewsPausedAt: new Date().toISOString() } })).body;
    expect((await f.request("GET", f.pause)).body).toMatchObject({ paused: false, pausedAt: null, reviews: [], mergesCanWaitFor: [], startAfterPause: null });

    const paused = await f.request("PUT", f.pause, { paused: true });
    expect(paused).toMatchObject({ status: 200, body: { paused: true } });
    for (const sent of [undefined, "2020-01-01T00:00:00.000Z", paused.body.pausedAt]) {
      const { revision } = (await f.request("GET", f.settings)).body;
      const { reviewsPausedAt: _none, ...configuration } = draft.configuration;
      // The first of these was opened before the pause, at the same revision.
      const saved = await f.request("PUT", f.settings, { expectedRevision: sent === undefined ? draft.revision : revision,
        configuration: { ...configuration, memberAccess: "selected", ...(sent ? { reviewsPausedAt: sent } : {}) } });
      expect(saved, JSON.stringify(saved)).toMatchObject({ status: 200, body: { configuration: { memberAccess: "selected" } } });
      expect((await f.request("GET", f.pause)).body).toMatchObject(paused.body);
    }
    expect(await f.request("PUT", f.pause, { paused: false })).toMatchObject({ status: 200, body: { paused: false, pausedAt: null } });
    expect((await f.request("GET", f.settings)).body.configuration).toMatchObject({ memberAccess: "selected" });
  });
});
