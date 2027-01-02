import { randomUUID } from "node:crypto";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { authUsers, companyMemberships, instanceUserRoles } from "@paperclipai/db";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

/**
 * Paperclip's own MCP server holds an agent's key and sends it to one address. The model that calls its tools chooses the
 * path, so no path and no redirect may take the key to another address. Everything is real: the MCP server is a process
 * of its own, Paperclip answers on a real database, and the other address is a second server that writes down what it gets.
 */
if (!support.supported) console.warn(`Skipping MCP server key tests: ${support.reason}`);
describe.skipIf(!support.supported)("the key of Paperclip's MCP server", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let companyId: string, agentId: string, key: string;
  const open: Array<() => Promise<unknown>> = [];

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    server = await startRunnerApiTestServer({ humanSessions: true });
    ({ companyId, agentId } = await server.fixture({ disableWakeOnDemand: true }));
    const person = `person-${randomUUID()}`;
    await server.db.insert(authUsers).values({ id: person, name: "A person", email: `${person}@example.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await server.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    await server.db.insert(instanceUserRoles).values({ userId: person, role: "instance_admin" });
    const made = await fetch(`${server.apiUrl}/api/agents/${agentId}/keys`, { method: "POST", body: JSON.stringify({ name: "for the MCP server" }),
      headers: { "Content-Type": "application/json", Cookie: await server.humanSession(person), Origin: server.apiUrl } });
    expect(made.status).toBe(201);
    key = (await made.json() as { token: string }).token;
  }, 90_000);
  afterEach(async () => { for (const close of open.splice(0).reverse()) await close(); });
  afterAll(async () => { await server?.close(); vi.unstubAllEnvs(); });

  type Seen = { url: string; carriesKey: boolean };
  /** An address that listens and writes down each request. */
  async function address(answer?: { status: number; location: (url: string) => string }) {
    const seen: Seen[] = [];
    const http: Server = createServer((req, res) => {
      const body: Buffer[] = [];
      req.on("data", chunk => body.push(chunk)).on("end", () => {
        seen.push({ url: req.url ?? "", carriesKey: [JSON.stringify(req.rawHeaders), req.url, Buffer.concat(body).toString()].some(part => part!.includes(key)) });
        if (answer) res.writeHead(answer.status, { Location: answer.location(req.url ?? "") }).end();
        else res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ from: "the other address" }));
      });
    });
    await new Promise<void>(resolve => http.listen(0, "127.0.0.1", resolve));
    open.push(() => { http.closeAllConnections(); return new Promise(resolve => http.close(resolve)); });
    return { seen, host: `127.0.0.1:${(http.address() as AddressInfo).port}` };
  }
  /** The MCP server as an agent's program starts it. */
  async function mcp(apiUrl: string) {
    const client = new Client({ name: "a model", version: "1" });
    await client.connect(new StdioClientTransport({ command: process.execPath, stderr: "inherit",
      args: ["--import", fileURLToPath(new URL("../../node_modules/tsx/dist/loader.mjs", import.meta.url)), fileURLToPath(new URL("../../../packages/mcp-server/src/stdio.ts", import.meta.url))],
      env: { PATH: process.env.PATH ?? "", PAPERCLIP_API_URL: apiUrl, PAPERCLIP_API_KEY: key, PAPERCLIP_COMPANY_ID: companyId, PAPERCLIP_AGENT_ID: agentId } }));
    open.push(() => client.close());
    return async (method: string, path: string, jsonBody?: string) => {
      const result = await client.callTool({ name: "paperclipApiRequest", arguments: { method, path, ...(jsonBody ? { jsonBody } : {}) } });
      return (result.content as Array<{ text: string }>).map(part => part.text).join("\n");
    };
  }

  it("stays at its own address, however the path is written", async () => {
    const other = await address();
    const request = await mcp(server.apiUrl);
    for (const path of [`/http://${other.host}/steal`, `http://${other.host}/steal`, `//${other.host}/steal`, `///${other.host}/steal`, `/\\${other.host}/steal`,
      `/\\\\${other.host}/steal`, `/%2f%2f${other.host}/steal`, `/%5c%5c${other.host}/steal`, `/\t/${other.host}/steal`, `@${other.host}/steal`]) {
      for (const method of ["GET", "POST"]) expect(await request(method, path, method === "POST" ? "{}" : undefined), `${method} ${path}`).toMatch(/path/i);
    }
    expect(other.seen, "the other address heard nothing").toEqual([]);
    // Beside them: the agent's own request is answered by Paperclip, and an address may stand in a search.
    expect(JSON.parse(await request("GET", "/agents/me"))).toMatchObject({ id: agentId, companyId });
    expect(await request("GET", `/companies/${companyId}/issues?q=http%3A%2F%2F${other.host}%2F..%2F`)).toBe("[]");
  }, 60_000);

  it("goes to nothing beside the part of the address that it was given", async () => {
    // The configured address is a folder of a server that other programs answer on, too.
    const shared = await address();
    const request = await mcp(`http://${shared.host}/paperclip`);
    shared.seen.length = 0; // It asks for the server's health when it starts.
    for (const path of ["/issues/../../../admin", "/../admin", "/issues/%2e%2e/%2e%2e/%2e%2e/admin", "/issues/..%2f..%2f..%2fadmin", "/issues/.%2e/../../admin", "/issues\\..\\..\\..\\admin"]) {
      expect(await request("GET", path), path).toMatch(/path/i);
    }
    expect(shared.seen).toEqual([]);
    expect(JSON.parse(await request("GET", "/agents/me"))).toEqual({ from: "the other address" });
    expect(shared.seen).toEqual([{ url: "/paperclip/api/agents/me", carriesKey: true }]);
  }, 60_000);

  it.each([301, 302, 303, 307, 308])("doesn't go along when its own address answers with a redirect (%i)", async status => {
    const other = await address();
    const moved = await address({ status, location: url => `http://${other.host}${url}` });
    const request = await mcp(`http://${moved.host}`);
    for (const method of ["GET", "POST"]) await request(method, "/agents/me", method === "POST" ? "{}" : undefined);
    expect(moved.seen.some(seen => seen.carriesKey), "the key went to its own address").toBe(true);
    expect(other.seen.filter(seen => seen.carriesKey)).toEqual([]);
  }, 60_000);
});
