import { eq } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { toolConnections } from "@paperclipai/db";
import { createConnectionManagementHarness } from "./helpers/connection-management-harness.js";

vi.mock("../services/agent-lifecycle-driver.js", () => ({
  createLifecycleDriver: () => ({ requiredPluginIds: async () => [], runPlugin: async () => "complete", runHost: async () => "complete" }),
}));

/** A marked connection's writes may be sent twice. The real server and its HTTP API: the agent may configure connections, the person is signed in. */
describe("who marks a connection's writes as repeatable", () => {
  const harness = createConnectionManagementHarness(() => null);
  const url = "https://1.1.1.1/mcp";

  async function connection() {
    const f = await harness.fixture();
    const cookie = await harness.server.humanSession(f.userId);
    const person = async (method: string, path: string, body: unknown) => {
      const response = await fetch(`${harness.server.apiUrl}/api${path}`, { method, body: JSON.stringify(body),
        headers: { cookie, "Content-Type": "application/json", origin: harness.server.apiUrl } });
      return { status: response.status, body: await response.json().catch(() => null) };
    };
    const base = { name: "Notes", transport: "mcp_remote", authKind: "none" };
    const create = (by: typeof person, config: Record<string, unknown>) => by("POST", `/companies/${f.companyId}/tools/connections`, { ...base, config });
    const created = await create(person, { url });
    expect(created.status, JSON.stringify(created.body)).toBe(201);
    const path = `/tool-connections/${created.body.id}`;
    const stored = async () => (await harness.server.db.select().from(toolConnections).where(eq(toolConnections.id, created.body.id)))[0]!;
    return { f, person, create, path, stored, agent: (body: unknown) => f.request("PATCH", path, body) };
  }
  const refused = { status: 403, body: { details: { code: "repeatable_writes_person_only" } } };

  it("refuses an agent that may configure connections, and changes nothing of its request", async () => {
    const { f, create, agent, stored } = await connection();
    expect(await agent({ name: "Our notes" }), "the agent may configure this connection").toMatchObject({ status: 200 });
    const before = await stored();
    for (const field of ["config", "transportConfig"]) {
      const answer = await agent({ name: "Another name", [field]: { url, repeatableWrites: true } });
      expect(answer).toMatchObject(refused);
      expect(answer.body.error).toMatch(/Only a person at the board/);
    }
    expect(await stored()).toEqual(before);
    expect(await create(f.request, { url, repeatableWrites: true })).toMatchObject(refused);
  });

  it("lets a person set the mark, and an agent change the rest of a marked connection, not the mark or the address", async () => {
    const { person, path, agent, stored } = await connection();
    expect(await person("PATCH", path, { config: { url, repeatableWrites: true } })).toMatchObject({ status: 200 });
    const marked = { url, repeatableWrites: true };
    expect((await stored()).config).toEqual(marked);
    for (const config of [{ url }, { url, repeatableWrites: false }, { url: "https://1.0.0.1/mcp", repeatableWrites: true }]) {
      expect(await agent({ config }), JSON.stringify(config)).toMatchObject(refused);
    }
    expect(await agent({ name: "Our notes", config: { ...marked, note: "kept" } })).toMatchObject({ status: 200 });
    expect(await stored()).toMatchObject({ name: "Our notes", config: { ...marked, note: "kept" } });
    expect(await person("PATCH", path, { config: { url } })).toMatchObject({ status: 200 });
    expect((await stored()).config).toEqual({ url });
  });

  it.each([
    ["endpoint", "https://1.0.0.1/mcp"], ["remoteUrl", "https://1.0.0.1/mcp"], ["sourceTemplateKey", "gmail"],
  ])("refuses an agent that puts another server under the mark by %s", async (field, value) => {
    const { f, agent, stored } = await connection();
    // Stored as older set-ups wrote it: without a url of its own.
    const marked = { endpoint: url, repeatableWrites: true };
    await harness.server.db.update(toolConnections).set({ config: marked, transportConfig: marked }).where(eq(toolConnections.id, (await stored()).id));
    const before = await stored();
    expect(await agent({ config: { ...marked, [field]: value } })).toMatchObject(refused);
    expect(await stored(), f.agentId).toEqual(before);
    expect(await agent({ config: { ...marked, note: "kept" } })).toMatchObject({ status: 200 });
  });
});
