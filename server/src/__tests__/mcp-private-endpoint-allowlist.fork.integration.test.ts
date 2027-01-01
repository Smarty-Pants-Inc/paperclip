import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { createDb, instanceUserRoles } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The real server, started as its own process the way a public instance runs, with one private MCP server on the
// operator's list. The public MCP server has a public address. Paperclip reaches it through an outbound HTTP proxy that
// this test runs, so no request leaves the machine.
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const support = await getEmbeddedPostgresTestSupport();
const PUBLIC_ORIGIN = "http://93.184.216.34";
const KEY = randomBytes(24).toString("hex");

const listen = async (server: Server | ReturnType<typeof createNetServer>) => {
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  return (server.address() as AddressInfo).port;
};
const close = (server: Server) => new Promise<void>(resolve => { server.close(() => resolve()); server.closeAllConnections(); });

describe.skipIf(!support.supported)("a public instance with one private MCP server on the operator's list", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let home: string;
  let child: ChildProcess | undefined;
  let exited = false;
  let origin = "";
  let cookie = "";
  let companyId: string;
  let listedPort: number;
  let otherPort: number;
  let publicAnswer: "hint" | "redirect" = "hint";
  const output: string[] = [];
  const reached = { listed: [] as string[], other: [] as string[], public: [] as string[] };

  /** An MCP server with one tool that wants a key, and a record of every request that arrives. */
  const privateMcp = (record: string[]) => createServer(async (request, response) => {
    record.push(`${request.method} ${request.url}`);
    if (request.url === "/with-sign-in") {
      return void response.writeHead(401, { "www-authenticate": `Bearer resource_metadata="${PUBLIC_ORIGIN}/sign-in"` }).end();
    }
    if (request.headers.authorization !== `Bearer ${KEY}`) return void response.writeHead(401).end();
    const mcp = new McpServer({ name: "notes", version: "1.0.0" });
    mcp.registerTool("find_note", { description: "Find a note" }, async () => ({ content: [{ type: "text", text: "found" }] }));
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined, enableJsonResponse: true });
    await mcp.connect(transport);
    await transport.handleRequest(request, response);
  });
  const listed = privateMcp(reached.listed);
  const other = privateMcp(reached.other);
  /**
   * The proxy and, behind it, the public MCP server. It asks for a sign-in and names an address on the listed one.
   * Its `/sign-in` is the public sign-in that the listed server can name.
   */
  const outside = createServer((request: IncomingMessage, response: ServerResponse) => {
    reached.public.push(`${request.method} ${new URL(request.url ?? "/", PUBLIC_ORIGIN).pathname}`);
    if (request.method === "POST") {
      const hint = publicAnswer === "hint" ? ` resource_metadata="http://127.0.0.1:${listedPort}/from-a-hint"` : "";
      return void response.writeHead(401, { "www-authenticate": `Bearer${hint}` }).end();
    }
    if (new URL(request.url ?? "/", PUBLIC_ORIGIN).pathname === "/sign-in") {
      return void response.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({
        authorization_endpoint: "https://login.example.test/authorize", token_endpoint: "https://login.example.test/token" }));
    }
    if (publicAnswer === "redirect") {
      return void response.writeHead(302, { location: `http://127.0.0.1:${listedPort}/from-a-redirect` }).end();
    }
    response.writeHead(404).end();
  });
  outside.on("connect", (_request, socket) => {
    socket.write("HTTP/1.1 200 Connection Established\r\n\r\n");
    outside.emit("connection", socket);
  });

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("mcp-private-endpoint-");
    home = await mkdtemp(join(tmpdir(), "mcp-private-endpoint-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    listedPort = await listen(listed);
    otherPort = await listen(other);
    const proxyPort = await listen(outside);
    const reservation = createNetServer();
    const port = await listen(reservation);
    await new Promise<void>(resolve => reservation.close(() => resolve()));
    origin = `http://127.0.0.1:${port}`;
    const configPath = join(home, "config.json");
    await writeFile(configPath, JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
      logging: { mode: "file", logDir: join(home, "logs") },
      server: { deploymentMode: "authenticated", exposure: "public", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "explicit", publicBaseUrl: origin, disableSignUp: false },
      storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "test",
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "mcp-private-endpoint",
        DATABASE_URL: database.connectionString, PAPERCLIP_PUBLIC_URL: origin, PAPERCLIP_AUTH_RATE_LIMIT_ENABLED: "false",
        PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
        PAPERCLIP_MCP_PRIVATE_ENDPOINT_ALLOWLIST: `http://127.0.0.1:${listedPort}`,
        NODE_USE_ENV_PROXY: "1", HTTP_PROXY: `http://127.0.0.1:${proxyPort}`, NO_PROXY: "127.0.0.1",
      },
    });
    child.once("exit", () => { exited = true; });
    await new Promise<void>((resolve, reject) => {
      const fail = (why: string) => reject(new Error(`${why}:\n${output.slice(-40).join("\n")}`));
      const timer = setTimeout(() => fail("Server not ready by the deadline"), 180_000);
      child!.once("exit", () => { clearTimeout(timer); fail("Server exited before it was ready"); });
      for (const stream of [child!.stdout!, child!.stderr!]) {
        createInterface({ input: stream }).on("line", text => {
          output.push(text.slice(0, 300));
          if (output.length > 200) output.shift();
          if (text.includes("Server startup recovery complete")) { clearTimeout(timer); resolve(); }
        });
      }
    });
    const signUp = await fetch(`${origin}/api/auth/sign-up/email`, { method: "POST", redirect: "manual",
      headers: { "content-type": "application/json", origin },
      body: JSON.stringify({ name: "Owner", email: "owner@example.test", password: randomUUID() }) });
    expect(signUp.status).toBe(200);
    cookie = signUp.headers.getSetCookie().map(value => value.split(";")[0]).join("; ");
    const { user } = await signUp.json() as { user: { id: string } };
    await createDb(database.connectionString).insert(instanceUserRoles).values({ userId: user.id, role: "instance_admin" });
    const created = await post("/companies", { name: "Made-up company" });
    expect(created.status).toBe(201);
    companyId = created.body.id;
  }, 240_000);

  afterAll(async () => {
    if (child && !exited) {
      child.kill("SIGTERM");
      await new Promise<void>(resolve => child!.once("exit", () => resolve()));
    }
    await Promise.all([listed, other, outside].filter(server => server.listening).map(close));
    await database?.cleanup();
    if (home) await rm(home, { recursive: true, force: true });
  }, 120_000);

  beforeEach(() => { for (const record of Object.values(reached)) record.length = 0; });

  async function post(path: string, body: unknown): Promise<{ status: number; body: any }> {
    const response = await fetch(`${origin}/api${path}`, { method: "POST", headers: { cookie, origin, "content-type": "application/json" }, body: JSON.stringify(body) });
    return { status: response.status, body: await response.json().catch(() => null) };
  }
  const connect = (link: string) => post(`/companies/${companyId}/tools/apps/connect`,
    { link, name: "Notes", authMode: "bearer", credentialValues: { "credentials.authorization": KEY } });

  it("recognizes the listed server's bearer challenge without a key", async () => {
    const reply = await post(`/companies/${companyId}/tools/apps/probe-mcp`, { link: `http://127.0.0.1:${listedPort}/mcp` });
    expect(reply).toMatchObject({ status: 200, body: { detectedAuth: "bearer" } });
    expect(reached.listed).toContain("POST /mcp");
    expect(reached.listed.every(request => request === "POST /mcp")).toBe(true);
  }, 60_000);

  it("offers the listed server's OAuth sign-in when that runs on public addresses", async () => {
    const reply = await post(`/companies/${companyId}/tools/apps/probe-mcp`, { link: `http://127.0.0.1:${listedPort}/with-sign-in` });
    expect(reply).toMatchObject({ status: 200, body: { detectedAuth: "oauth_manual", authorizationHost: "login.example.test" } });
    expect(reached.public).toEqual(["GET /sign-in"]);
    expect(reached.listed.every(request => request === "POST /with-sign-in")).toBe(true);
  }, 60_000);

  it("keeps the built-in Workspace connector on the public-address policy", async () => {
    const settings = await fetch(`${origin}/api/instance/settings/experimental`, {
      method: "PATCH", headers: { cookie, origin, "content-type": "application/json" },
      body: JSON.stringify({ enableGoogleWorkspaceConnector: true }),
    });
    expect(settings.status).toBe(200);
    const reply = await post(`/companies/${companyId}/tools/connections`, {
      name: "Test Workspace", transport: "mcp_remote",
      config: { sourceTemplateKey: "google-workspace", url: `http://127.0.0.1:${listedPort}/mcp` },
    });
    expect(reply.status).toBe(400);
    expect(reply.body.details.code).toBe("remote_http_private_endpoint");
  }, 60_000);

  it("connects the listed server and lists its tools", async () => {
    const reply = await connect(`http://127.0.0.1:${listedPort}/mcp`);
    expect(reply.status).toBe(201);
    expect(reply.body.catalog.map((tool: { toolName: string }) => tool.toolName)).toEqual(["find_note"]);
    expect(reached.listed).toContain("POST /mcp");
  }, 60_000);

  it.each([
    ["another port of the same machine", () => `http://127.0.0.1:${otherPort}/mcp`],
    ["another private address", () => `http://127.0.0.2:${listedPort}/mcp`],
  ])("refuses %s before it asks for anything", async (_name, link) => {
    const reply = await connect(link());
    expect(reply).toMatchObject({ status: 400, body: { details: { code: "remote_http_private_endpoint" } } });
    expect(reached).toEqual({ listed: [], other: [], public: [] });
  }, 60_000);

  it.each(["hint", "redirect"] as const)("asks only the public server when its sign-in %s names the listed one", async answer => {
    publicAnswer = answer;
    const reply = await post(`/companies/${companyId}/tools/apps/probe-mcp`, { link: `${PUBLIC_ORIGIN}/mcp` });
    expect(reply).toMatchObject({ status: 200, body: { detectedAuth: "bearer" } });
    expect(reached.public).toContain("POST /mcp");
    if (answer === "redirect") expect(reached.public.some(request => request.startsWith("GET /.well-known/"))).toBe(true);
    expect(reached.listed).toEqual([]);
  }, 60_000);
});
