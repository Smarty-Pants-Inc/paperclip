import { spawn, type ChildProcess } from "node:child_process";
import { generateKeyPairSync, randomBytes, randomUUID, verify } from "node:crypto";
import { EventEmitter } from "node:events";
import { mkdir, mkdtemp, stat, writeFile } from "node:fs/promises";
import { createServer as createHttpServer, type Server } from "node:http";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, assets, companies, companyMemberships, connectionGrants, createDb, heartbeatRunEvents,
  heartbeatRuns, issues, runnerApiResponseReservations, storedObjectDeletions, toolApplications, toolConnectionContentDeletions,
  toolConnections, toolInvocations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { removeNativeHarnessBackup } from "../services/native-runtime/native-harness-backup-cleanup.js";

// Deletion of what agents read through a connection is off unless it is switched on. These tests start the real
// server as its own process, with the switch not set at all, and act on it only through its HTTP API. With the switch
// at its default no start of a deletion deletes or queues anything; each start is recorded with the access change, and
// the server's own connection content deletion worker, already running, makes it one task for the named agent and
// wakes that agent. Each task is awaited by the server's own log line for it, with one deadline.
const support = await getEmbeddedPostgresTestSupport();
const READ = "Board notes read from the shared drive";
const STAYS = "What was read through this connection stays in the run transcripts, tool results and records until the product owner decides.";
const SAME_HOUR = "This case goes to the product owner the same hour.";
const RAISED_LOG = "Connection content deletion case raised";
// One instance's stable signing key, kept across the restarts below as a real instance keeps it.
const DECISION_SIGNING_SECRET = `${randomUUID()}${randomUUID()}`;
const FAILED_LOG = "Could not write the connection content deletion case; it stays owed and is retried";
const SKIPPED_LOG = "An agent named in PAPERCLIP_CONNECTION_CONTENT_DELETION_CASE_AGENTS could not be assigned work and was skipped";
const MANY_LOG = "More than one assignable agent of this company is named in PAPERCLIP_CONNECTION_CONTENT_DELETION_CASE_AGENTS; the case went to the first of them in the setting's order";
const REPEATED = "tool_connection.content_deletion_case_repeated";
const OWED = "tool_connection.content_deletion_case_owed";
// Every connection the tests make has this display name. A task is visible to the whole company; a connection's name
// and full id are not, so neither is in a task.
const CONNECTION_NAME = "Board drive (draft)";
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const DEADLINE_MS = 60_000;

type LogLine = { msg?: string; connectionId?: string; companyId?: string; caseKey?: string; issueId?: string; agentId?: string; start?: string };

/** The real server, started as a child process on a free loopback port, with its JSON log lines observable. */
async function startServerProcess(databaseUrl: string, home: string, env: Record<string, string>) {
  const reservation = createNetServer();
  await new Promise<void>((resolve) => reservation.listen(0, "127.0.0.1", resolve));
  const port = (reservation.address() as AddressInfo).port;
  await new Promise<void>((resolve) => reservation.close(() => resolve()));
  const configPath = join(home, "config.json");
  await writeFile(configPath, JSON.stringify({
    $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
    database: { mode: "postgres", connectionString: databaseUrl, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
    logging: { mode: "file", logDir: join(home, "logs") },
    server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
    storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
    secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
    telemetry: { enabled: false }, updates: { checkEnabled: false },
  }), { mode: 0o600 });
  const child: ChildProcess = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
    cwd: serverRoot,
    stdio: ["ignore", "pipe", "pipe"],
    env: {
      PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "production",
      PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "content-deletion-default-off",
      PAPERCLIP_RUNNER_STATE_DIR: join(home, "durable-sessions"), CODEX_HOME: join(home, "codex"),
      DATABASE_URL: databaseUrl, PAPERCLIP_PUBLIC_URL: `http://127.0.0.1:${port}`,
      PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: DECISION_SIGNING_SECRET,
      PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
      PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
      PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
      ...env,
    },
  });
  const lines: LogLine[] = [];
  const output: string[] = [];
  const events = new EventEmitter();
  events.setMaxListeners(0);
  let exited: { code: number | null; signal: NodeJS.Signals | null } | null = null;
  for (const stream of [child.stdout!, child.stderr!]) {
    createInterface({ input: stream }).on("line", (text) => {
      let line: LogLine;
      try { line = JSON.parse(text) as LogLine; } catch { output.push(text.slice(0, 300)); return; }
      // Only each line's message is kept for a failure's report.
      output.push(`${line.msg ?? ""}`.slice(0, 300));
      if (output.length > 400) output.shift();
      lines.push(line);
      events.emit("line", line);
    });
  }
  const exit = new Promise<void>((resolve) => child.once("exit", (code, signal) => {
    exited = { code, signal };
    events.emit("exit");
    resolve();
  }));

  /**
   * Resolves once `count` log lines match (or, with `key`, `count` distinct keys of matching lines), counting lines
   * already seen; fails at the deadline or if the server exits.
   */
  function waitForLines(match: (line: LogLine) => boolean, count = 1, ms = DEADLINE_MS, key?: (line: LogLine) => unknown): Promise<LogLine[]> {
    return new Promise((resolve, reject) => {
      const found = () => {
        const matching = lines.filter(match);
        if (!key) return matching;
        const seen = new Map<unknown, LogLine>();
        for (const line of matching) if (!seen.has(key(line))) seen.set(key(line), line);
        return [...seen.values()];
      };
      const done = (error?: Error) => {
        clearTimeout(timer);
        events.off("line", onLine);
        events.off("exit", onExit);
        if (error) reject(error); else resolve(found());
      };
      const onLine = () => { if (found().length >= count) done(); };
      const onExit = () => done(new Error(`Server exited (${JSON.stringify(exited)}) before ${count} matching log lines:\n${output.slice(-60).join("\n")}`));
      const timer = setTimeout(() => done(new Error(`Saw ${found().length} of ${count} matching log lines by the deadline:\n${output.slice(-60).join("\n")}`)), ms);
      events.on("line", onLine);
      events.on("exit", onExit);
      if (exited) onExit(); else onLine();
    });
  }

  await waitForLines((line) => typeof line.msg === "string" && line.msg.startsWith("Server startup recovery complete"), 1, 180_000);
  const origin = `http://127.0.0.1:${port}`;
  return {
    origin,
    lines,
    waitForLines,
    async api(method: string, path: string, body?: unknown) {
      const response = await fetch(`${origin}/api${path}`, {
        method,
        headers: body === undefined ? {} : { "content-type": "application/json" },
        body: body === undefined ? undefined : JSON.stringify(body),
        redirect: "manual",
      });
      const text = await response.text();
      let json: unknown = null;
      try { json = JSON.parse(text); } catch { json = text; }
      return { status: response.status, body: json as Record<string, any> };
    },
    async stop() {
      if (exited) return;
      child.kill("SIGTERM");
      await exit;
    },
  };
}

describe.skipIf(!support.supported)("connection content deletion, left at its default, on the running server", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let server: Awaited<ReturnType<typeof startServerProcess>>;
  // The agents named in the setting: one per company the tests make, fixed before the server starts.
  const caseAgentIds = Array.from({ length: 40 }, () => randomUUID());
  let nextCaseAgent = 0;
  // One agent is named in the setting in capital letters; the database keeps every id in lowercase.
  const capitalizedCaseAgentId = randomUUID();
  // The provider and MCP server a connection is made to through OAuth. Once access has ended, it refuses every
  // refresh the way Google's token endpoint does (RFC 6749 section 5.2: HTTP 400 and error "invalid_grant").
  let providerOrigin = "";
  let accessEnded = false;
  const provider: Server = createHttpServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    const path = new URL(req.url!, providerOrigin).pathname;
    const json = (value: unknown, status = 200) => { res.writeHead(status, { "content-type": "application/json" }); res.end(JSON.stringify(value)); };
    if (path.startsWith("/.well-known/oauth-protected-resource")) return json({ resource: `${providerOrigin}/mcp`, authorization_servers: [providerOrigin] });
    if (path === "/.well-known/oauth-authorization-server") {
      return json({ issuer: providerOrigin, authorization_endpoint: `${providerOrigin}/authorize`, token_endpoint: `${providerOrigin}/token`,
        registration_endpoint: `${providerOrigin}/register`, code_challenge_methods_supported: ["S256"],
        token_endpoint_auth_methods_supported: ["none"], scopes_supported: ["docs.read", "offline_access"],
        grant_types_supported: ["authorization_code", "refresh_token"] });
    }
    if (path === "/register") return json({ ...JSON.parse(body), client_id: "fixture-client" });
    if (path === "/token") {
      if (new URLSearchParams(body).get("grant_type") === "refresh_token" && accessEnded) {
        return json({ error: "invalid_grant", error_description: "Token has been expired or revoked." }, 400);
      }
      // A short-lived access token, so the next use of the connection refreshes it.
      return json({ access_token: "fixture-access", refresh_token: "fixture-refresh", expires_in: 1, token_type: "Bearer", scope: "docs.read offline_access" });
    }
    if (path === "/mcp") {
      if (req.headers.authorization !== "Bearer fixture-access") {
        res.setHeader("www-authenticate", `Bearer resource_metadata="${providerOrigin}/.well-known/oauth-protected-resource/mcp"`);
        return json({}, 401);
      }
      const rpc = JSON.parse(body);
      if (rpc.method === "notifications/initialized") { res.writeHead(202).end(); return; }
      return json({ jsonrpc: "2.0", id: rpc.id, result: rpc.method === "initialize"
        ? { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "fixture", version: "1" } }
        : { tools: [{ name: "read_doc", description: "Read a document", inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: true } }] } });
    }
    json({}, 404);
  });

  const serverEnv = () => ({
    PAPERCLIP_CONNECTION_CONTENT_DELETION_CASE_AGENTS: [capitalizedCaseAgentId.toUpperCase(), ...caseAgentIds].join(","),
  });

  // A Paperclip Cloud connector over local HTTP. It checks that each request is signed with this instance's key, and
  // answers the instance status: active, until the test has Paperclip Cloud report this instance removed.
  const signing = generateKeyPairSync("ed25519");
  const sealing = generateKeyPairSync("x25519");
  let connectorOrigin = "";
  let instanceRemoved = false;
  const connectorOperations: string[] = [];
  const connector: Server = createHttpServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    const json = (value: unknown, status = 200) => { res.writeHead(status, { "content-type": "application/json" }); res.end(JSON.stringify(value)); };
    try {
      const [header, payload, signature] = String((JSON.parse(body) as { request?: string }).request).split(".");
      if (!verify(null, Buffer.from(`${header}.${payload}`), signing.publicKey, Buffer.from(signature!, "base64url"))) return json({ error: "bad_signature" }, 401);
      const claims = JSON.parse(Buffer.from(payload!, "base64url").toString("utf8")) as { op?: string; iss?: string };
      if (claims.iss !== "content-deletion-instance") return json({ error: "unknown_instance" }, 401);
      connectorOperations.push(String(claims.op));
      if (claims.op === "status") {
        return json(instanceRemoved ? { active: false, status: "removed" } : { active: true, status: "active", profiles: [] });
      }
      return json({ error: "fixture_not_offered" }, 503);
    } catch {
      return json({ error: "bad_request" }, 400);
    }
  });
  const connectorEnv = () => ({
    ...serverEnv(),
    PAPERCLIP_CLOUD_CONNECTOR_BASE_URL: connectorOrigin,
    PAPERCLIP_CLOUD_CONNECTOR_INSTANCE_ID: "content-deletion-instance",
    PAPERCLIP_CLOUD_CONNECTOR_ENVIRONMENT: "test",
    PAPERCLIP_CLOUD_CONNECTOR_SIGN_PRIVATE_KEY: signing.privateKey.export({ format: "jwk" }).d!,
    PAPERCLIP_CLOUD_CONNECTOR_SEAL_PRIVATE_KEY: sealing.privateKey.export({ format: "jwk" }).d!,
  });

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "connection-deletion-default-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-connection-deletion-default-");
    db = createDb(database.connectionString);
    await new Promise<void>((resolve) => provider.listen(0, "127.0.0.1", resolve));
    providerOrigin = `http://127.0.0.1:${(provider.address() as AddressInfo).port}`;
    await new Promise<void>((resolve) => connector.listen(0, "127.0.0.1", resolve));
    connectorOrigin = `http://127.0.0.1:${(connector.address() as AddressInfo).port}`;
    server = await startServerProcess(database.connectionString, home, serverEnv());
  }, 240_000);
  afterAll(async () => {
    await server?.stop();
    await new Promise<void>((resolve) => provider.close(() => resolve()));
    await new Promise<void>((resolve) => connector.close(() => resolve()));
    await database?.cleanup();
    // The fixture home now contains sealed runtime skill directories.
    if (home) await removeNativeHarnessBackup(home);
  }, 60_000);

  async function company(caseAgentId: string = caseAgentIds[nextCaseAgent++]!) {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Deletion default", issuePrefix: `DD${companyId.slice(0, 6).toUpperCase()}` });
    const [caseAgent, reader] = await db.insert(agents).values([
      { id: caseAgentId, companyId, name: "Case owner", role: "general", status: "idle", adapterType: "process", adapterConfig: {}, runtimeConfig: {} },
      { companyId, name: "Reader", role: "engineer", status: "idle", adapterType: "process", adapterConfig: {}, runtimeConfig: {} },
    ]).returning();
    return { companyId, caseAgent: caseAgent!, reader: reader! };
  }

  /** A finished run that read through the connection: its record, log reference, event and saved result. */
  async function seedRead(companyId: string, connectionId: string, readerId: string) {
    const [run] = await db.insert(heartbeatRuns).values({
      companyId, agentId: readerId, status: "succeeded", finishedAt: new Date(Date.now() - 60_000),
      logStore: "local_file", logRef: `${companyId}/${connectionId}.ndjson`, logBytes: 64, stdoutExcerpt: READ, resultJson: { summary: READ },
    }).returning();
    await db.insert(toolInvocations).values({
      companyId, connectionId, runId: run!.id, toolName: "read_doc", status: "succeeded",
      resultSummary: { summary: READ, sizeBytes: 38, sha256: "read-hash", redactedFields: [] }, createdAt: new Date(Date.now() - 90_000),
    });
    await db.insert(heartbeatRunEvents).values({
      companyId, runId: run!.id, agentId: readerId, seq: 1, eventType: "tool.execution.completed", message: READ, payload: { output: READ },
    });
    const stored = async () => ({
      deletions: await db.select().from(toolConnectionContentDeletions).where(eq(toolConnectionContentDeletions.connectionId, connectionId)),
      run: (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id)))[0],
      calls: await db.select().from(toolInvocations).where(eq(toolInvocations.runId, run!.id)),
      events: await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run!.id)),
    });
    return { before: await stored(), stored };
  }

  /** A Google Workspace connection that an agent has read through. Every one has the same display name. */
  async function googleConnection(companyId: string, readerId: string, options: { oauth?: boolean } = {}) {
    const applicationId = randomUUID();
    await db.insert(toolApplications).values({ id: applicationId, companyId, name: `Google Workspace ${applicationId}`, type: "mcp_http" });
    const connectionId = randomUUID();
    const name = CONNECTION_NAME;
    await db.insert(toolConnections).values({
      id: connectionId, companyId, applicationId, name, uid: randomUUID(), transport: "mcp_remote", status: "active",
      ...(options.oauth ? { authKind: "oauth" as const } : {}),
      config: { sourceTemplateKey: "google-workspace", ...(options.oauth ? { oauth: { strategy: "paperclip_cloud_connector" } } : {}) },
    });
    const read = await seedRead(companyId, connectionId, readerId);
    return { connectionId, name, url: `/tool-connections/${connectionId}`, ...read };
  }

  async function fixture(options: { oauth?: boolean; caseAgentId?: string } = {}) {
    const owner = await company(options.caseAgentId);
    return { ...owner, ...(await googleConnection(owner.companyId, owner.reader.id, options)) };
  }

  type Read = Awaited<ReturnType<typeof seedRead>>;

  async function expectNothingDeleted(read: Read) {
    const after = await read.stored();
    expect(after.deletions).toEqual([]);
    expect(after.run).toEqual(read.before.run);
    expect(after.run).toMatchObject({ stdoutExcerpt: READ, resultJson: { summary: READ } });
    expect(after.run?.logRef).toBeTruthy();
    expect(after.calls).toEqual(read.before.calls);
    expect(after.events).toEqual(read.before.events);
  }

  const tasksOf = (companyId: string) => db.select().from(issues).where(eq(issues.companyId, companyId)).orderBy(issues.createdAt);
  /** A connection's case rows of one action, by the connection's id, whatever entity type they are filed under. */
  const recordedOn = (connectionId: string, action: string) => db.select().from(activityLog)
    .where(and(eq(activityLog.entityId, connectionId), eq(activityLog.action, action)));
  /** Closes a raised task through the API, as its assignee would once the case is decided. */
  const closeTask = async (issueId: string) => {
    const closed = await server.api("PATCH", `/issues/${issueId}`, { status: "cancelled" });
    expect(closed.status, JSON.stringify(closed.body)).toBe(200);
    expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]?.status).toBe("cancelled");
  };
  /** Resolves once `check` holds; fails at the one deadline. It waits on the outcome itself, not on elapsed time. */
  async function until(check: () => Promise<boolean>, what: string, ms = DEADLINE_MS) {
    const deadline = Date.now() + ms;
    while (!(await check())) {
      if (Date.now() > deadline) throw new Error(`Not reached by the deadline: ${what}`);
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  }
  const raisedFor = (connectionId: string) => (line: LogLine) => line.msg === RAISED_LOG && line.connectionId === connectionId;

  /** Waits for the running server to raise `count` cases for the connection, then checks one task per event. */
  async function expectCases(f: { companyId: string; connectionId: string; name: string; caseAgent: { id: string } }, start: string, count: number) {
    const logged = await server.waitForLines((line) => raisedFor(f.connectionId)(line) && line.start === start, count);
    expect(logged).toHaveLength(count);
    const raised = (await tasksOf(f.companyId)).filter((task) =>
      task.title.includes(f.connectionId.slice(0, 8)) && task.description?.includes(`Start: \`${start}\``));
    expect(raised).toHaveLength(count);
    expect(new Set(logged.map((line) => line.issueId))).toEqual(new Set(raised.map((task) => task.id)));
    for (const task of raised) {
      expect(task).toMatchObject({ assigneeAgentId: f.caseAgent.id, priority: "high" });
      // Raised as todo; the woken assignee may already have started on it, or the test closed it.
      expect(["todo", "in_progress", "cancelled"]).toContain(task.status);
      expect(task.title).toContain(`connection ${f.connectionId.slice(0, 8)}`);
      expect(task.description).toContain(`\`${f.connectionId.slice(0, 8)}\``);
      // Named by its id prefix only: neither its name nor its full id is in the task.
      for (const text of [task.title, task.description ?? ""]) {
        expect(text).not.toContain(f.name);
        expect(text).not.toContain(f.connectionId);
      }
      expect(task.description).toContain(`Start: \`${start}\``);
      expect(task.description).toContain(STAYS);
      expect(task.description).toContain(SAME_HOUR);
    }
    // The assignee is woken for each task: the server claims a run of that agent on it.
    for (const task of raised) {
      await server.waitForLines((line) => line.msg === "claimQueuedRun timing" && line.issueId === task.id && line.agentId === f.caseAgent.id);
      const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.caseAgent.id));
      expect(wakes.some((wake) => wake.reason === "issue_assigned" && (wake.payload as { issueId?: string } | null)?.issueId === task.id)).toBe(true);
    }
    return raised;
  }

  it("refuses Delete data each time, deletes nothing, and raises one task per connection while it is open, also for two connections of one name", async () => {
    const f = await fixture();
    const twin = { ...f, ...(await googleConnection(f.companyId, f.reader.id)) };
    const refuse = async (target: typeof f) => {
      const response = await server.api("POST", `${target.url}/stored-content/deletion`);
      expect(response.status).toBe(403);
      expect(response.body.error).toBe("Deletion is switched off on this server; nothing was removed. The request was raised for a decision.");
    };
    for (const target of [f, f, twin]) await refuse(target);
    // One case for the connection, though Delete data was asked twice.
    expect(await recordedOn(f.connectionId, OWED)).toHaveLength(1);
    const [first] = await expectCases(f, "requested", 1);
    await expectCases(twin, "requested", 1);
    // The case rows carry the connection's full id and link it to the case task: they stay out of the company
    // activity feed, whose readers need not be allowed to see the connection.
    const feed = await server.api("GET", `/companies/${f.companyId}/activity`);
    expect(feed.status).toBe(200);
    expect(JSON.stringify(feed.body)).not.toContain(f.connectionId);
    expect(JSON.stringify(feed.body)).not.toContain("content_deletion_case");
    // So does the all-actors audit feed the activity page reads, as a list and as CSV.
    for (const path of [`/companies/${f.companyId}/audit/agent-actions?actorScope=all`, `/companies/${f.companyId}/audit/agent-actions.csv?actorScope=all`]) {
      const audit = await server.api("GET", path);
      expect(audit.status).toBe(200);
      expect(JSON.stringify(audit.body)).not.toContain(f.connectionId);
      expect(JSON.stringify(audit.body)).not.toContain("content_deletion_case");
    }
    expect(await tasksOf(f.companyId)).toHaveLength(2);
    // The second request is recorded on the connection as repeated, with the open case's task.
    const repeated = await recordedOn(f.connectionId, REPEATED);
    expect(repeated).toHaveLength(1);
    expect(repeated[0]!.details).toMatchObject({ reason: "requested" });
    // Once the task is closed, a new request raises a new task.
    await closeTask(first!.id);
    await refuse(f);
    await expectCases(f, "requested", 2);
    expect(await tasksOf(f.companyId)).toHaveLength(3);
    await expectNothingDeleted(f);
    await expectNothingDeleted(twin);
  }, 120_000);

  it("refuses removing a connection together with its data, keeps the connection, and raises the request", async () => {
    const f = await fixture();
    const response = await server.api("DELETE", `${f.url}?deleteStoredContent=true`);
    expect(response.status).toBe(403);
    const [connection] = await db.select().from(toolConnections).where(eq(toolConnections.id, f.connectionId));
    expect(connection?.status).toBe("active");
    await expectCases(f, "requested", 1);
    await expectNothingDeleted(f);
  }, 120_000);

  it("tells the app page the button is off", async () => {
    const f = await fixture();
    const stored = await server.api("GET", `${f.url}/stored-content`);
    expect(stored.status).toBe(200);
    expect(stored.body).toMatchObject({ contentDeletionDisabled: true });
    const listed = await server.api("GET", `/companies/${f.companyId}/tools/connections`);
    expect(listed.status).toBe(200);
    expect(JSON.stringify(listed.body)).toContain('"contentDeletionDisabled":true');
  });

  it("revokes two Google grants without deleting what was read, raises access_revoked once while it is open, and starts nothing for a grant already revoked", async () => {
    const f = await fixture();
    const grantIds = [randomUUID(), randomUUID()];
    for (const grantId of grantIds) {
      await db.insert(connectionGrants).values({ id: grantId, companyId: f.companyId, connectionId: f.connectionId, kind: "organization", status: "active" });
      expect((await server.api("DELETE", `${f.url}/grants/${grantId}`)).status).toBe(200);
      const [revoked] = await db.select().from(connectionGrants).where(eq(connectionGrants.id, grantId));
      expect(revoked?.status).toBe("revoked");
    }
    // Revoking the first grant again ends no access.
    expect((await server.api("DELETE", `${f.url}/grants/${grantIds[0]}`)).status).toBe(200);
    expect(await recordedOn(f.connectionId, OWED)).toHaveLength(1);
    await expectCases(f, "access_revoked", 1);
    // The second grant's revocation is recorded as repeated; the repeat of the first is not recorded at all.
    expect(await recordedOn(f.connectionId, REPEATED)).toHaveLength(1);
    expect(await tasksOf(f.companyId)).toHaveLength(1);
    await expectNothingDeleted(f);
  }, 120_000);

  it("raises a different start for a connection as its own task, and a repeat of either start raises none", async () => {
    const f = await fixture();
    expect((await server.api("POST", `${f.url}/stored-content/deletion`)).status).toBe(403);
    await expectCases(f, "requested", 1);
    const grantId = randomUUID();
    await db.insert(connectionGrants).values({ id: grantId, companyId: f.companyId, connectionId: f.connectionId, kind: "organization", status: "active" });
    expect((await server.api("DELETE", `${f.url}/grants/${grantId}`)).status).toBe(200);
    // An access end is not a request: it is a case of its own, with its own task and wake.
    expect(await recordedOn(f.connectionId, OWED)).toHaveLength(2);
    await expectCases(f, "access_revoked", 1);
    // Delete data asked again while its task is open: recorded as repeated, no task.
    expect((await server.api("POST", `${f.url}/stored-content/deletion`)).status).toBe(403);
    expect(await recordedOn(f.connectionId, OWED)).toHaveLength(2);
    expect(await recordedOn(f.connectionId, REPEATED)).toHaveLength(1);
    expect(await tasksOf(f.companyId)).toHaveLength(2);
    await expectNothingDeleted(f);
  }, 120_000);

  it("removes a Google connection without deleting what was read, and raises connection_removed", async () => {
    const f = await fixture();
    expect((await server.api("DELETE", f.url)).status).toBe(200);
    const [connection] = await db.select().from(toolConnections).where(eq(toolConnections.id, f.connectionId));
    expect(connection?.status).toBe("archived");
    await expectCases(f, "connection_removed", 1);
    await expectNothingDeleted(f);
  }, 120_000);

  it("removes the member who connected Google without deleting what was read, and raises member_removed", async () => {
    const f = await fixture();
    const userId = `leaving-${randomUUID()}`;
    const [membership] = await db.insert(companyMemberships).values([
      { companyId: f.companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "member" },
      { companyId: f.companyId, principalType: "user", principalId: `staying-${randomUUID()}`, status: "active", membershipRole: "owner" },
    ]).returning();
    await db.insert(connectionGrants).values({
      companyId: f.companyId, connectionId: f.connectionId, kind: "user", subjectUserId: userId, status: "active",
    });
    const archived = await server.api("POST", `/companies/${f.companyId}/members/${membership!.id}/archive`, {});
    expect(archived.status, JSON.stringify(archived.body)).toBe(200);
    const [grant] = await db.select().from(connectionGrants).where(eq(connectionGrants.subjectUserId, userId));
    expect(grant?.status).toBe("revoked");
    await expectCases(f, "member_removed", 1);
    await expectNothingDeleted(f);
  }, 120_000);

  it("deletes nothing when the provider refuses a token refresh with invalid_grant, and raises provider_access_ended", async () => {
    const { companyId, caseAgent, reader } = await company();
    // The board user of a local server, as an owner of this company.
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "local-board", status: "active", membershipRole: "owner" });
    accessEnded = false;
    const connected = await server.api("POST", `/companies/${companyId}/tools/apps/connect`,
      { link: `${providerOrigin}/mcp`, name: "Google Workspace", grantKind: "organization" });
    expect(connected.status, JSON.stringify(connected.body)).toBe(201);
    const state = new URL(connected.body.auth.startUrl).searchParams.get("state")!;
    const completed = await server.api("GET", `/tools/oauth/callback?${new URLSearchParams({ state, code: "fixture-code", iss: providerOrigin })}`);
    expect([200, 302, 303], JSON.stringify(completed.body)).toContain(completed.status);
    const connectionId: string = connected.body.connectionId;
    const catalog = await server.api("GET", `/tool-connections/${connectionId}/catalog`);
    expect(catalog.status, JSON.stringify(catalog.body)).toBe(200);
    const entries = (Array.isArray(catalog.body) ? catalog.body : catalog.body.entries ?? catalog.body.catalog ?? []) as Array<{ id: string }>;
    const finished = await server.api("POST", `/companies/${companyId}/tools/apps/${connectionId}/finish`,
      { enabledCatalogEntryIds: entries.map((entry) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents" });
    expect(finished.status, JSON.stringify(finished.body)).toBe(200);
    // Made a Google Workspace connection by the same field the product reads for one; a Google endpoint is not
    // reachable from a test.
    await db.update(toolConnections).set({ config: sql`${toolConnections.config} || '{"sourceTemplateKey":"google-workspace"}'::jsonb` as never })
      .where(eq(toolConnections.id, connectionId));
    const [grant] = await db.select().from(connectionGrants).where(and(eq(connectionGrants.connectionId, connectionId), eq(connectionGrants.kind, "organization")));
    const read = await seedRead(companyId, connectionId, reader.id);

    accessEnded = true;
    // The next use of the connection refreshes its expired token, and the provider refuses.
    await server.api("POST", `/tool-connections/${connectionId}/health-check`);
    const [ended] = await db.select().from(connectionGrants).where(eq(connectionGrants.id, grant!.id));
    expect(ended?.status).toBe("needs_reauthorization");
    await expectCases({ companyId, connectionId, name: "Google Workspace", caseAgent }, "provider_access_ended", 1);
    await expectNothingDeleted(read);
  }, 120_000);

  it("skips a named agent that cannot be assigned work now, and raises the case to the next named agent", async () => {
    // Both are named in the setting, the one pending approval first.
    const pendingId = caseAgentIds[nextCaseAgent++]!;
    const nextId = caseAgentIds[nextCaseAgent++]!;
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Deletion default", issuePrefix: `DD${companyId.slice(0, 6).toUpperCase()}` });
    const [, next, reader] = await db.insert(agents).values([
      { id: pendingId, companyId, name: "Case owner, pending", role: "general", status: "pending_approval", adapterType: "process", adapterConfig: {}, runtimeConfig: {} },
      { id: nextId, companyId, name: "Case owner", role: "general", status: "idle", adapterType: "process", adapterConfig: {}, runtimeConfig: {} },
      { companyId, name: "Reader", role: "engineer", status: "idle", adapterType: "process", adapterConfig: {}, runtimeConfig: {} },
    ]).returning();
    const f = { companyId, caseAgent: next!, reader: reader!, ...(await googleConnection(companyId, reader!.id)) };
    expect((await server.api("POST", `${f.url}/stored-content/deletion`)).status).toBe(403);
    // The first outcome for this connection is the raised case, not a failed write held up by the pending agent.
    const [first] = await server.waitForLines((line) => line.connectionId === f.connectionId && (line.msg === RAISED_LOG || line.msg === FAILED_LOG));
    expect(first!.msg).toBe(RAISED_LOG);
    await expectCases(f, "requested", 1);
    // The warning names the pending agent as skipped and the agent the task actually went to; nothing claims the
    // case went to the first named agent.
    const [skipped] = await server.waitForLines((line) => line.msg === SKIPPED_LOG && line.connectionId === f.connectionId);
    expect(skipped).toMatchObject({ skippedAgentIds: [pendingId], assigneeAgentId: nextId });
    expect(server.lines.filter((line) => line.connectionId === f.connectionId && typeof line.msg === "string"
      && (line.msg === MANY_LOG || line.msg.includes("first named")))).toEqual([]);
    await expectNothingDeleted(f);
  }, 120_000);

  it("skips a paused named agent, whose runs would not start, and raises the case to the next named agent", async () => {
    const pausedId = caseAgentIds[nextCaseAgent++]!;
    const nextId = caseAgentIds[nextCaseAgent++]!;
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Deletion default", issuePrefix: `DD${companyId.slice(0, 6).toUpperCase()}` });
    const [, next, reader] = await db.insert(agents).values([
      { id: pausedId, companyId, name: "Case owner, paused", role: "general", status: "paused", adapterType: "process", adapterConfig: {}, runtimeConfig: {} },
      { id: nextId, companyId, name: "Case owner", role: "general", status: "idle", adapterType: "process", adapterConfig: {}, runtimeConfig: {} },
      { companyId, name: "Reader", role: "engineer", status: "idle", adapterType: "process", adapterConfig: {}, runtimeConfig: {} },
    ]).returning();
    const f = { companyId, caseAgent: next!, reader: reader!, ...(await googleConnection(companyId, reader!.id)) };
    expect((await server.api("POST", `${f.url}/stored-content/deletion`)).status).toBe(403);
    await expectCases(f, "requested", 1);
    const [skipped] = await server.waitForLines((line) => line.msg === SKIPPED_LOG && line.connectionId === f.connectionId);
    expect(skipped).toMatchObject({ skippedAgentIds: [pausedId], assigneeAgentId: nextId });
    await expectNothingDeleted(f);
  }, 120_000);

  it("raises the case unassigned, with a warning, when the only named agent cannot be assigned work now", async () => {
    const pendingId = caseAgentIds[nextCaseAgent++]!;
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Deletion default", issuePrefix: `DD${companyId.slice(0, 6).toUpperCase()}` });
    const [, reader] = await db.insert(agents).values([
      { id: pendingId, companyId, name: "Case owner, pending", role: "general", status: "pending_approval", adapterType: "process", adapterConfig: {}, runtimeConfig: {} },
      { companyId, name: "Reader", role: "engineer", status: "idle", adapterType: "process", adapterConfig: {}, runtimeConfig: {} },
    ]).returning();
    const f = { companyId, reader: reader!, ...(await googleConnection(companyId, reader!.id)) };
    expect((await server.api("POST", `${f.url}/stored-content/deletion`)).status).toBe(403);
    const [first] = await server.waitForLines((line) => line.connectionId === f.connectionId && (line.msg === RAISED_LOG || line.msg === FAILED_LOG));
    expect(first).toMatchObject({ msg: RAISED_LOG, assigneeAgentId: null });
    const [task] = (await tasksOf(companyId)).filter((candidate) => candidate.id === first!.issueId);
    expect(task).toMatchObject({ assigneeAgentId: null, priority: "high" });
    const [skipped] = await server.waitForLines((line) => line.msg === SKIPPED_LOG && line.connectionId === f.connectionId);
    expect(skipped).toMatchObject({ skippedAgentIds: [pendingId], assigneeAgentId: null });
    await server.waitForLines((line) => line.connectionId === f.connectionId && typeof line.msg === "string"
      && line.msg.startsWith("Connection content deletion case raised with no assignee"));
    await expectNothingDeleted(f);
  }, 120_000);

  it("refuses activity rows that would forge a case, and raises no task for them", async () => {
    const f = await fixture();
    // A board user may post company activity, but not the server's own case rows: a forged owed row would raise a
    // task for a connection that never asked, and a forged raised row could hide a real case.
    const forgedConnectionId = randomUUID();
    for (const action of ["tool_connection.content_deletion_case_owed", "tool_connection.content_deletion_case_raised"]) {
      const forged = await server.api("POST", `/companies/${f.companyId}/activity`, {
        actorType: "system", actorId: "connection-content-deletion", action,
        entityType: "connection_content_deletion_case", entityId: forgedConnectionId,
        details: { reason: "requested", caseKey: randomUUID() },
      });
      // Soft, so that a refusal missing still shows below what the forgery does.
      expect.soft(forged.status).toBe(403);
    }
    // A real case afterwards is raised; the worker's pass, which reads every owed row, raises nothing for the forgery.
    expect((await server.api("POST", `${f.url}/stored-content/deletion`)).status).toBe(403);
    await expectCases(f, "requested", 1);
    expect.soft(server.lines.filter((line) => line.connectionId === forgedConnectionId).map((line) => line.msg)).toEqual([]);
    expect.soft(await tasksOf(f.companyId)).toHaveLength(1);
    expect(await recordedOn(forgedConnectionId, "tool_connection.content_deletion_case_owed")).toEqual([]);
  }, 120_000);

  it("raises no task from case rows already in the activity history, and still raises the real case", async () => {
    const f = await fixture();
    // Rows of the case rows' shape that an earlier version accepted as posted company activity: one for a connection
    // that never asked, and one for this connection, which would stand in for its real case.
    const strangerId = randomUUID();
    const historicalKey = randomUUID();
    await db.insert(activityLog).values([strangerId, f.connectionId].map((entityId) => ({
      companyId: f.companyId, actorType: "system", actorId: "connection-content-deletion",
      action: "tool_connection.content_deletion_case_owed", entityType: "connection_content_deletion_case", entityId,
      details: { reason: "requested", caseKey: historicalKey },
    })));
    // A row of that shape whose entity id is free text, as posted activity could carry. The server logs that it is not
    // sealed, without copying the row's own text into the log.
    const marker = `historical-text-${randomUUID()}`;
    const [freeText] = await db.insert(activityLog).values({
      companyId: f.companyId, actorType: "system", actorId: "connection-content-deletion",
      action: "tool_connection.content_deletion_case_owed", entityType: "connection_content_deletion_case", entityId: marker,
      details: { reason: "requested", caseKey: randomUUID() },
    }).returning({ id: activityLog.id });
    // A real case on a second connection of the company wakes the worker, whose pass reads every owed row.
    const other = { ...f, ...(await googleConnection(f.companyId, f.reader.id)) };
    expect((await server.api("POST", `${other.url}/stored-content/deletion`)).status).toBe(403);
    await expectCases(other, "requested", 1);
    // This connection's own request is its own case, not a repeat of the historical row.
    expect((await server.api("POST", `${f.url}/stored-content/deletion`)).status).toBe(403);
    const [raised] = await server.waitForLines((line) => raisedFor(f.connectionId)(line));
    expect.soft(raised!.caseKey).not.toBe(historicalKey);
    expect.soft(server.lines.filter((line) => line.connectionId === strangerId && line.msg === RAISED_LOG)).toEqual([]);
    expect.soft(await tasksOf(f.companyId)).toHaveLength(2);
    expect(await recordedOn(f.connectionId, "tool_connection.content_deletion_case_repeated")).toEqual([]);
    await server.waitForLines((line) => (line as LogLine & { rowId?: string }).rowId === freeText!.id
      && line.msg === "An owed connection content deletion case row is not sealed by this server; it raises no task");
    expect(server.lines.filter((line) => JSON.stringify(line).includes(marker))).toEqual([]);
  }, 120_000);

  it("raises the case to the agent named in the setting, whatever the letter case of its id", async () => {
    const f = await fixture({ caseAgentId: capitalizedCaseAgentId });
    expect((await server.api("POST", `${f.url}/stored-content/deletion`)).status).toBe(403);
    await expectCases(f, "requested", 1);
    await expectNothingDeleted(f);
  }, 120_000);

  it("ends Google access when Paperclip Cloud reports this instance removed, deletes nothing, and raises instance_removed", async () => {
    const f = await fixture({ oauth: true });
    // This instance is enrolled with Paperclip Cloud: the server runs with its connector settings.
    await server.stop();
    server = await startServerProcess(database.connectionString, home, connectorEnv());
    try {
      // Delete data was asked for this connection first, and its task is still open.
      expect((await server.api("POST", `${f.url}/stored-content/deletion`)).status).toBe(403);
      await expectCases(f, "requested", 1);
      instanceRemoved = true;
      const enrollment = await server.api("GET", "/tools/oauth/cloud-connector/enrollment");
      expect(enrollment.status, JSON.stringify(enrollment.body)).toBe(200);
      expect(connectorOperations).toContain("status");
      await expectNothingDeleted(f);
      // The connections page reads the enrollment on each load. The instance was removed once: reading it again,
      // also after the task is closed, raises no other task.
      expect((await server.api("GET", "/tools/oauth/cloud-connector/enrollment")).status).toBe(200);
      // The removal is its own case, once: the request's case does not absorb it.
      expect(await recordedOn(f.connectionId, OWED)).toHaveLength(2);
      const [task] = await expectCases(f, "instance_removed", 1);
      await closeTask(task!.id);
      expect((await server.api("GET", "/tools/oauth/cloud-connector/enrollment")).status).toBe(200);
      expect(await recordedOn(f.connectionId, OWED)).toHaveLength(2);
      expect(await recordedOn(f.connectionId, REPEATED)).toHaveLength(2);
      // A task is only ever written for an owed case, and both owed cases are raised: no other task can follow.
      expect(await tasksOf(f.companyId)).toHaveLength(2);
      await expectNothingDeleted(f);
    } finally {
      instanceRemoved = false;
      await server.stop();
      server = await startServerProcess(database.connectionString, home, serverEnv());
      // A server answers its first request only after the work of its start. That wait belongs to this restart, not to the next case.
      expect((await server.api("GET", "/health")).status).toBe(200);
    }
  }, 300_000);

  it("writes the access change and its owed case together: if the case cannot be recorded, the revocation fails too", async () => {
    const f = await fixture();
    await db.execute(sql.raw(`
      create function refuse_owed_case() returns trigger language plpgsql as $$
      begin raise exception 'owed case refused for this test'; end $$;
      create trigger refuse_owed_case before insert on activity_log for each row
        when (new.company_id = '${f.companyId}' and new.action = 'tool_connection.content_deletion_case_owed')
        execute function refuse_owed_case();`));
    try {
      const grantId = randomUUID();
      await db.insert(connectionGrants).values({ id: grantId, companyId: f.companyId, connectionId: f.connectionId, kind: "organization", status: "active" });
      const response = await server.api("DELETE", `${f.url}/grants/${grantId}`);
      expect(response.status).toBe(500);
      const [kept] = await db.select().from(connectionGrants).where(eq(connectionGrants.id, grantId));
      expect(kept?.status).toBe("active");
      expect(await db.select().from(activityLog).where(and(eq(activityLog.entityId, f.connectionId),
        eq(activityLog.action, "tool_connection.content_deletion_case_owed")))).toEqual([]);
      await expectNothingDeleted(f);
    } finally {
      await db.execute(sql.raw("drop trigger refuse_owed_case on activity_log; drop function refuse_owed_case();"));
    }
  });

  it("raises a later case while earlier ones cannot be written, logs no task text for them, and writes those once each after a restart", async () => {
    const blocked = await fixture();
    // 26 connections of one company, each with one case.
    const blockedConnections = [blocked, ...await Promise.all(Array.from({ length: 25 }, async () => ({
      ...blocked, ...(await googleConnection(blocked.companyId, blocked.reader.id)) })))];
    const healthy = await fixture();
    // The tasks of the first company cannot be written, by a refusal in the database itself.
    await db.execute(sql.raw(`
      create function refuse_case_task() returns trigger language plpgsql as $$
      begin raise exception 'task refused for this test'; end $$;
      create trigger refuse_case_task before insert on issues for each row
        when (new.company_id = '${blocked.companyId}') execute function refuse_case_task();`));
    let dropped = false;
    try {
      // More cases than the worker reads at once, all older than the healthy one.
      for (const target of blockedConnections) {
        expect((await server.api("POST", `${target.url}/stored-content/deletion`)).status).toBe(403);
      }
      expect((await server.api("POST", `${healthy.url}/stored-content/deletion`)).status).toBe(403);
      const blockedIds = new Set<string>(blockedConnections.map((target) => target.connectionId));
      // One deadline for 26 distinct cases: a retried case cannot fill the count early.
      const failed = await server.waitForLines((line) => line.msg === FAILED_LOG && blockedIds.has(line.connectionId ?? ""), 26,
        DEADLINE_MS, (line) => line.caseKey);
      expect(new Set(failed.map((line) => line.caseKey)).size).toBe(26);
      // A failure is logged by bounded fields: no query, no parameters, no task text.
      for (const line of failed) {
        const logged = JSON.stringify(line);
        expect(logged).not.toContain("Delete data is off");
        expect(logged).not.toContain(SAME_HOUR);
        expect(logged).not.toContain("params");
      }
      await expectCases(healthy, "requested", 1);
      expect(await tasksOf(blocked.companyId)).toEqual([]);

      // The server stops with the 26 cases owed. The refusal is lifted while it is down.
      await server.stop();
      await db.execute(sql.raw("drop trigger refuse_case_task on issues; drop function refuse_case_task();"));
      dropped = true;
      server = await startServerProcess(database.connectionString, home, serverEnv());
      const raised = [];
      for (const target of blockedConnections) raised.push(...await expectCases(target, "requested", 1));
      expect(new Set(raised.map((task) => task.id)).size).toBe(26);
      expect(await tasksOf(blocked.companyId)).toHaveLength(26);
      // Nothing is raised twice, and the healthy case is not raised again.
      expect(await tasksOf(healthy.companyId)).toHaveLength(1);
      await expectNothingDeleted(blocked);
      await expectNothingDeleted(healthy);
    } finally {
      if (!dropped) await db.execute(sql.raw("drop trigger refuse_case_task on issues; drop function refuse_case_task();"));
    }
  }, 300_000);

  it("keeps ordinary storage cleanup running, and deletes no run log or saved response, when a company is deleted", async () => {
    const storageRoot = join(home, "storage");
    const put = async (objectKey: string) => {
      await mkdir(dirname(join(storageRoot, objectKey)), { recursive: true });
      await writeFile(join(storageRoot, objectKey), READ);
      return objectKey;
    };
    const exists = (objectKey: string) => stat(join(storageRoot, objectKey)).then(() => true, () => false);
    const queued = (companyId: string) => db.select().from(storedObjectDeletions).where(eq(storedObjectDeletions.companyId, companyId));

    // A company with run history is never deleted (fix-line's company deletion): its run log and saved response
    // stay, and nothing is queued.
    {
      const { companyId, reader } = await company();
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "local-board", status: "active", membershipRole: "owner" });
      const savedResponse = await put(`${companyId}/runner-api-responses/response.json`);
      const [run] = await db.insert(heartbeatRuns).values({
        companyId, agentId: reader.id, status: "succeeded", finishedAt: new Date(), logStore: "local_file", logRef: `${companyId}/run.ndjson`, logBytes: 64,
      }).returning();
      const [saved] = await db.insert(assets).values(
        { companyId, provider: "local_disk", objectKey: savedResponse, contentType: "application/json", byteSize: READ.length, sha256: "saved" },
      ).returning();
      await db.insert(runnerApiResponseReservations).values({ companyId, runId: run!.id, assetId: saved!.id, reservedBytes: READ.length });
      const refused = await server.api("DELETE", `/companies/${companyId}`);
      expect(refused.status, JSON.stringify(refused.body)).toBe(409);
      expect(await queued(companyId)).toEqual([]);
      expect(await exists(savedResponse)).toBe(true);
    }

    // A company without run history is deleted: its uploaded file goes; its saved responses, which a run's capture
    // left behind, stay.
    const { companyId } = await company();
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "local-board", status: "active", membershipRole: "owner" });
    // A file a member uploaded, and a runner API response a capture saved.
    const uploaded = await put(`${companyId}/uploads/notes.txt`);
    const savedResponse = await put(`${companyId}/runner-api-responses/response.json`);
    // A runner API response known only by its object key's namespace, as the asset-content access check knows it.
    const namespacedResponse = await put(`${companyId}/runner-api/namespaced.json`);
    // The same, in the namespace's other key form.
    const nestedResponse = await put(`${companyId}/assets/runner-api/nested.json`);
    const [, saved] = await db.insert(assets).values([
      { companyId, provider: "local_disk", objectKey: uploaded, contentType: "text/plain", byteSize: READ.length, sha256: "uploaded" },
      { companyId, provider: "local_disk", objectKey: savedResponse, contentType: "application/json", byteSize: READ.length, sha256: "saved" },
      { companyId, provider: "local_disk", objectKey: namespacedResponse, contentType: "application/json", byteSize: READ.length, sha256: "namespaced" },
      { companyId, provider: "local_disk", objectKey: nestedResponse, contentType: "application/json", byteSize: READ.length, sha256: "nested" },
    ]).returning();
    await db.insert(runnerApiResponseReservations).values({ companyId, runId: null, assetId: saved!.id, reservedBytes: READ.length });

    // Queued before this change by the earlier writer, whose kind ("asset") cannot tell a file from a saved response,
    // for a company already deleted: nothing about it says it is safe to delete.
    const goneCompanyId = randomUUID();
    const legacy = await put(`${goneCompanyId}/runner-api-responses/earlier.json`);
    await db.insert(storedObjectDeletions).values({ companyId: goneCompanyId, kind: "asset", objectKey: legacy });

    const removed = await server.api("DELETE", `/companies/${companyId}`);
    expect(removed.status, JSON.stringify(removed.body)).toBe(200);
    // The uploaded file is deleted by the server's own worker, with its queue row: both, under one deadline.
    await until(async () => !(await exists(uploaded)) && !(await queued(companyId)).some((row) => row.objectKey === uploaded),
      "the uploaded file and its queue row deleted");
    const left = await queued(companyId);
    // The saved responses stay queued, and their files stay.
    expect(left.map((row) => row.objectKey).sort()).toEqual([savedResponse, namespacedResponse, nestedResponse].sort());
    expect(await exists(namespacedResponse)).toBe(true);
    expect(await exists(nestedResponse)).toBe(true);
    expect(await exists(savedResponse)).toBe(true);
    // The earlier, ambiguous row stays queued and its object stays.
    expect((await db.select().from(storedObjectDeletions).where(eq(storedObjectDeletions.companyId, goneCompanyId)))
      .map((row) => row.objectKey)).toEqual([legacy]);
    expect(await exists(legacy)).toBe(true);
  }, 120_000);
});
