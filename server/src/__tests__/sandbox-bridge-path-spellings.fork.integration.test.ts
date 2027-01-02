import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rename, writeFile } from "node:fs/promises";
import { request as httpRequest } from "node:http";
import http2 from "node:http2";
import { join } from "node:path";
import { duplexPair } from "node:stream";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { startAdapterExecutionTargetPaperclipBridge } from "@paperclipai/adapter-utils/execution-target";
import { agents, authUsers, companyMemberships, instanceUserRoles, issues, principalPermissionGrants } from "@paperclipai/db";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

/**
 * A program in a sandbox reaches Paperclip only through the bridge, which knows a list of allowed requests. Here it asks for
 * one that isn't on the list and writes the path so that it looks like one that is. Paperclip itself would carry it out: the
 * agent may change its own picture. So only the bridge stands between them. Real are Paperclip on its database, the bridge,
 * and the gateway's process; the provider is missing, and its commands run on this computer.
 */
if (!support.supported) console.warn(`Skipping sandbox bridge path tests: ${support.reason}`);
describe.skipIf(!support.supported)("a path that is written in another way", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let fixture: Awaited<ReturnType<typeof server.fixture>>;
  let key: string;
  const open: Array<() => unknown> = [];

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    server = await startRunnerApiTestServer({ humanSessions: true });
    fixture = await server.fixture({ disableWakeOnDemand: true });
    const person = `person-${randomUUID()}`;
    await server.db.insert(authUsers).values({ id: person, name: "A person", email: `${person}@example.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await server.db.insert(companyMemberships).values([
      { companyId: fixture.companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" },
      { companyId: fixture.companyId, principalType: "agent", principalId: fixture.agentId, status: "active", membershipRole: "member" }]);
    await server.db.insert(instanceUserRoles).values({ userId: person, role: "instance_admin" });
    await server.db.insert(principalPermissionGrants).values({ companyId: fixture.companyId, principalType: "user", principalId: person, permissionKey: "agents:configure" });
    const made = await fetch(`${server.apiUrl}/api/agents/${fixture.agentId}/keys`, { method: "POST", body: JSON.stringify({ name: "for the bridge" }),
      headers: { "Content-Type": "application/json", Cookie: await server.humanSession(person), Origin: server.apiUrl } });
    expect(made.status).toBe(201);
    key = (await made.json() as { token: string }).token;
  }, 90_000);
  afterEach(async () => { for (const close of open.splice(0).reverse()) await close(); });
  afterAll(async () => { await server?.close(); vi.unstubAllEnvs(); });

  type Answer = { status: number; body: string };
  type Ask = (method: string, path: string, body?: unknown) => Promise<Answer>;
  const bridge = async (duplex?: (command: string) => unknown) => {
    const remoteCwd = await mkdtemp(join(server.root, "sandbox-"));
    const started = (await startAdapterExecutionTargetPaperclipBridge({
      runId: fixture.runId, adapterKey: "codex", runtimeRootDir: null, hostApiToken: key, hostApiUrl: server.apiUrl, enableSandboxDuplexBridge: Boolean(duplex), timeoutSec: 30,
      target: { kind: "remote", transport: "sandbox", providerKey: "daytona", remoteCwd, timeoutMs: 30_000, streamRunLogs: false,
        effectiveCapabilities: { reusableLeases: false, nativeSyncIn: false, nativeSyncOut: false, persistentProcessSessions: false, independentControlCommands: false,
          incrementalSessionOutput: false, concurrentSyncOperations: false, duplexCommandStream: Boolean(duplex), runnerWebSocketIngress: false },
        runner: {
          execute: (input) => new Promise((resolve) => {
            const child = execFile(input.command, input.args ?? [], { cwd: input.cwd, timeout: input.timeoutMs, maxBuffer: 1 << 26, env: { ...process.env, ...input.env } },
              (error, stdout, stderr) => resolve({ exitCode: error ? (typeof error.code === "number" ? error.code : null) : 0, signal: null, timedOut: error?.killed === true, stdout, stderr, pid: null, startedAt: "" }));
            child.stdin!.on("error", () => undefined);
            child.stdin!.end(input.stdin ?? "");
          }),
          ...(duplex ? { openDuplexChannel: async (input: { command: readonly string[] }) => duplex(input.command.join(" ")) as never } : {}),
        } },
    }))!;
    open.push(() => started.stop());
    return started;
  };

  /** Three ways in: the gateway's address in the sandbox, a file put into its queue, and the one connection that replaces both. */
  const ways: Record<string, () => Promise<Ask>> = {
    "the gateway": async () => {
      const { env } = await bridge();
      expect(env.PAPERCLIP_API_BRIDGE_MODE).toBe("queue_v1");
      const { hostname, port } = new URL(env.PAPERCLIP_API_URL!);
      // Not fetch: it would tidy the path up before it sends it.
      return (method, path, body) => new Promise((resolve, reject) => {
        const request = httpRequest({ hostname, port, method, path, headers: { authorization: `Bearer ${env.PAPERCLIP_API_KEY}`, "content-type": "application/json" } }, (response) => {
          let text = "";
          response.setEncoding("utf8").on("data", chunk => { text += chunk; }).on("end", () => resolve({ status: response.statusCode!, body: text }));
        }).on("error", reject);
        request.end(body === undefined ? undefined : JSON.stringify(body));
      });
    },
    "a file in the queue": async () => {
      const { env } = await bridge();
      const queue = env.PAPERCLIP_BRIDGE_QUEUE_DIR!;
      return async (method, path, body) => {
        const id = randomUUID(), file = join(queue, "requests", `${id}.json`), [pathname, query = ""] = path.split("?");
        await writeFile(`${file}.tmp`, JSON.stringify({ id, method, path: pathname, query, headers: { "content-type": "application/json" }, body: body === undefined ? "" : JSON.stringify(body), createdAt: new Date().toISOString() }));
        await rename(`${file}.tmp`, file);
        const read = () => readFile(join(queue, "responses", `${id}.json`), "utf8").catch(() => null);
        await expect.poll(read, { timeout: 15_000 }).not.toBeNull();
        const answer = JSON.parse((await read())!) as Answer & { bodyEncoding?: BufferEncoding };
        return { status: answer.status, body: Buffer.from(answer.body, answer.bodyEncoding).toString("utf8") };
      };
    },
    "the one connection": async () => {
      let session!: http2.ClientHttp2Session, token = "";
      const { env } = await bridge((command) => {
        const [host, sandbox] = duplexPair();
        const given = (name: string) => new RegExp(`${name}='([^']*)'`).exec(command)?.[1] ?? "";
        token = given("PAPERCLIP_BRIDGE_TOKEN");
        setImmediate(() => {
          sandbox.write(`${JSON.stringify({ version: 2, type: "ready", nonce: given("PAPERCLIP_BRIDGE_NONCE") })}\n`);
          session = http2.connect("http://bridge.internal", { createConnection: () => sandbox });
          session.on("error", () => undefined);
        });
        return {
          write: (data: Uint8Array) => { host.write(Buffer.from(data)); }, onData: (listener: (chunk: Uint8Array) => void) => { host.on("data", listener); },
          onExit: (listener: (exit: { exitCode: number }) => void) => { host.on("end", () => listener({ exitCode: 0 })); }, stop: () => { host.destroy(); }, close: async () => { host.end(); },
        };
      });
      expect(env.PAPERCLIP_API_BRIDGE_MODE).toBe("http2_v1");
      open.push(() => session.destroy());
      return (method, path, body) => new Promise((resolve, reject) => {
        const stream = session.request({ ":method": method, ":path": path, authorization: `Bearer ${token}`, "content-type": "application/json" });
        let text = "", status = 0;
        stream.setEncoding("utf8").on("response", headers => { status = Number(headers[":status"]); }).on("data", chunk => { text += chunk; }).on("end", () => resolve({ status, body: text }))
          // A path that doesn't begin with a slash ends the request in HTTP/2 itself.
          .on("error", (error: NodeJS.ErrnoException) => error.message.includes("PROTOCOL_ERROR") ? resolve({ status: 400, body: "Invalid request path: refused by HTTP/2" }) : reject(error));
        stream.end(body === undefined ? undefined : JSON.stringify(body));
      });
    },
  };

  const picture = async () => (await server.db.select({ icon: agents.icon }).from(agents).where(eq(agents.id, fixture.agentId)))[0]!.icon;

  it.each(Object.keys(ways))("never gets past the list of allowed requests, through %s", async (way) => {
    const ask = await ways[way]!();
    const { agentId, issueId, companyId } = fixture, task = `/api/issues/${issueId}`;
    // Paperclip itself carries out what the sandbox is after.
    const direct = await fetch(`${server.apiUrl}/api/agents/${agentId}`, { method: "PATCH", body: JSON.stringify({ icon: "bot" }), headers: { "Content-Type": "application/json", Authorization: `Bearer ${key}` } });
    expect([direct.status, await picture()]).toEqual([200, "bot"]);

    for (const path of [
      `/api/agents/${agentId}`, // As it is: not on the list.
      `${task}\\..\\..\\agents\\${agentId}`, `${task}\\../..\\agents\\${agentId}`, `/api/issues/\\agents\\${agentId}`, `${task}%5c..%5c..%5cagents%5c${agentId}`,
      `${task}/../../agents/${agentId}`, `${task}/%2e%2e/%2E%2E/agents/${agentId}`, `${task}/.%2e/%2e./agents/${agentId}`, `${task}..%2f..%2fagents%2f${agentId}`, `/api/issues/..%2fagents%2f${agentId}`,
      `//api/agents/${agentId}`, `/%2fapi/agents/${agentId}`, `${task}%00`, `http://127.0.0.1/api/agents/${agentId}`,
    ]) {
      const answer = await ask("PATCH", path, { icon: "crown" });
      expect.soft([400, 403], `${path} ${answer.status}`).toContain(answer.status);
      expect.soft(answer.body.slice(0, 200), path).toMatch(/Route not allowed|Invalid request path/);
      expect.soft(await picture(), path).toBe("bot");
    }
    // A step up inside a request that is on the list as it's written.
    for (const path of ["/api/companies/../issues", "/api/companies/%2e%2e/issues", "/api/agents/..", "/api/issues/%2e%2e"]) {
      const answer = await ask("GET", path);
      expect.soft(answer.body.slice(0, 200), `${path} ${answer.status}`).toMatch(/Route not allowed|Invalid request path/);
    }

    // Beside them, what is on the list arrives, also with a question and with letters that have to be written in another way.
    const changed = await ask("PATCH", task, { title: `Changed through ${way}` });
    expect(changed.status, changed.body).toBe(200);
    const [saved] = await server.db.select({ title: issues.title }).from(issues).where(eq(issues.id, issueId));
    expect(saved!.title).toBe(`Changed through ${way}`);
    const found = await ask("GET", `/api/companies/${companyId}/issues?q=..%5C..%5Cagents`);
    expect([found.status, found.body]).toEqual([200, "[]"]);
  }, 60_000);
});
