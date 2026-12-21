import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect } from "vitest";
import { agents, companies, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { aiConnectionService } from "../services/ai-connections.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { fakeCodexAppServer, realProcessIt } from "./helpers/native-restart.js";

// The real server, started as its own process in the authenticated mode, with the fork's fake provider as its AI command.
// Two people sign up through the server's own route and comment on one task whose agent runs on the company's shared API-key
// connection. The second person's run cannot continue the first person's conversation, so it starts a new one. The test
// reads the thread back through the server's route, as a person's page does, and checks the "New session" line's reason.
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const stopLoader = fileURLToPath(new URL("../../../tests/e2e/fixtures/composer-stop-codex-loader.mjs", import.meta.url));
const DEADLINE_MS = 120_000;

type Notice = { body: string; presentation?: { kind?: string } | null; metadata?: { sourceRunId?: string; sections?: { rows: { type: string; value?: string }[] }[] } | null };

describe("the New session line on a real server process", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let home: string;
  let child: ChildProcess | undefined;
  let origin = "";
  let exited = false;
  const output: string[] = [];
  const savedKeyFile = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("new-session-reason-server-");
    home = await mkdtemp(join(tmpdir(), "new-session-reason-"));
    await mkdir(join(home, "bin"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    // The fake provider, as the Codex command the server runs.
    await writeFile(join(home, "bin", "codex"), `#!/bin/sh\nexec ${JSON.stringify(fakeCodexAppServer)} --state-file ${JSON.stringify(home)}/state-$$.json "$@"\n`);
    await chmod(join(home, "bin", "codex"), 0o755);
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = join(home, "master.key");
    const reservation = createNetServer();
    await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
    const port = (reservation.address() as AddressInfo).port;
    await new Promise<void>(resolve => reservation.close(() => resolve()));
    origin = `http://127.0.0.1:${port}`;
    const configPath = join(home, "config.json");
    await writeFile(configPath, JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
      logging: { mode: "file", logDir: join(home, "logs") },
      server: { deploymentMode: "authenticated", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    child = spawn(process.execPath, ["--import", stopLoader, "--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: `${join(home, "bin")}:${process.env.PATH}`, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "test",
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "new-session-reason",
        PAPERCLIP_RUNNER_STATE_DIR: join(home, "durable-sessions"), CODEX_HOME: join(home, "codex"), OPENAI_API_KEY: "fixture-key",
        PAPERCLIP_STOP_CODEX_COMMAND: join(home, "bin", "codex"),
        DATABASE_URL: database.connectionString, PAPERCLIP_PUBLIC_URL: origin,
        PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info", HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000",
      },
    });
    child.once("exit", () => { exited = true; });
    const ready = new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`Server not ready by the deadline:\n${output.slice(-40).join("\n")}`)), 180_000);
      child!.once("exit", () => { clearTimeout(timer); reject(new Error(`Server exited before it was ready:\n${output.slice(-40).join("\n")}`)); });
      for (const stream of [child!.stdout!, child!.stderr!]) {
        createInterface({ input: stream }).on("line", text => {
          output.push(text.slice(0, 300));
          if (output.length > 200) output.shift();
          if (text.includes("Server startup recovery complete")) { clearTimeout(timer); resolve(); }
        });
      }
    });
    await ready;
  }, 240_000);

  afterAll(async () => {
    if (child && !exited) {
      child.kill("SIGTERM");
      await new Promise<void>(resolve => child!.once("exit", () => resolve()));
    }
    if (savedKeyFile === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE; else process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = savedKeyFile;
    await database?.cleanup();
    // The server keeps some of its files read-only.
    if (home) { execFileSync("chmod", ["-R", "u+w", home]); await rm(home, { recursive: true, force: true }); }
  }, 120_000);

  async function signUp(name: string) {
    const response = await fetch(`${origin}/api/auth/sign-up/email`, { method: "POST", redirect: "manual",
      headers: { "content-type": "application/json", origin },
      body: JSON.stringify({ name, email: `${name.toLowerCase()}-${randomUUID().slice(0, 6)}@example.test`, password: randomUUID() }) });
    expect(response.status).toBe(200);
    const body = await response.json() as { user: { id: string } };
    return { id: body.user.id, cookie: response.headers.getSetCookie().map(value => value.split(";")[0]).join("; ") };
  }

  async function api(person: { cookie: string }, method: string, path: string, body?: unknown) {
    const response = await fetch(`${origin}/api${path}`, { method, headers: { cookie: person.cookie, origin, "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body) });
    expect(response.ok, `${method} ${path}: ${response.status}`).toBe(true);
    return await response.json() as unknown;
  }

  realProcessIt("a different person's comment starts a new conversation and the line in the thread names why", async () => {
    const db = createDb(database.connectionString);
    const sally = await signUp("Sally");
    const pat = await signUp("Pat");
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Made-up company", issuePrefix: "MUC" });
    await db.insert(companyMemberships).values([
      { companyId, principalId: sally.id, principalType: "user", status: "active", membershipRole: "owner" },
      { companyId, principalId: pat.id, principalType: "user", status: "active", membershipRole: "member" },
    ]);
    const shared = await aiConnectionService(db).save(companyId, sally.id, { provider: "openai", method: "api_key", ownership: "shared",
      name: "Company key", apiKey: "fixture-shared", agentIds: [], allAgents: true }, "fixture-shared");
    // The first person also holds a personal AI account in the company, as real people here do.
    await aiConnectionService(db).save(companyId, sally.id, { provider: "openai", method: "api_key", ownership: "personal",
      name: "Own key", apiKey: "fixture-personal", agentIds: [], allAgents: false }, "fixture-personal");
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" },
      runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "shared", ...shared } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: sally.id, createdByUserId: sally.id });
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId)));
    const settled = (count: number) => expect.poll(async () => {
      const rows = await runs();
      return rows.length === count && rows.every(row => row.status === "succeeded");
    }, { timeout: DEADLINE_MS }).toBe(true);

    await api(sally, "POST", `/issues/${issueId}/comments`, { body: "Please check March." });
    await settled(1);
    const [first] = await runs();
    expect(first!.responsibleUserId).toBe(sally.id);
    await api(pat, "POST", `/issues/${issueId}/comments`, { body: "Here is the file you asked for." });
    await settled(2);
    const next = (await runs()).find(row => row.id !== first!.id)!;
    expect(next.responsibleUserId).toBe(pat.id);
    expect(next.nativeSessionId).not.toBe(first!.nativeSessionId);

    // The thread, read back through the server's route.
    const thread = await api(sally, "GET", `/issues/${issueId}/comments`) as Notice[] | { comments?: Notice[]; items?: Notice[] };
    const comments = Array.isArray(thread) ? thread : thread.comments ?? thread.items ?? [];
    // The first run had no conversation before it, so the only notice is the second run's.
    const notices = comments.filter(comment => comment.presentation?.kind === "system_notice");
    expect(notices).toHaveLength(1);
    expect(notices[0]!.body).toContain("New session");
    const reasons = (notices[0]!.metadata?.sections ?? []).flatMap(section => section.rows).filter(row => row.type === "key_value").map(row => row.value);
    expect(reasons).toEqual(["this run acts for a different person than the saved conversation"]);
  }, 300_000);
});
