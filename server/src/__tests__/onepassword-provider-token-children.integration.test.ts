/**
 * The 1Password provider's service-account token never reaches a process the server starts, and never a log. The
 * server is started through its real entry point (`startServer`, in a child process of this test) with a harmless
 * marker as the token, never a real one. First, before anything reads the provider's settings, a board member starts
 * an execution workspace's runtime services through the real route; its provision command and its service each write
 * only what this test checks (a few named variables, whether the token's setting is present, and whether any value
 * equals the marker, compared by SHA-256), never their environment. So only the server's startup can have moved the
 * token. Then, through the real routes, the server still holds the token: the provider is ready, and a vault health
 * check hands the marker to the provider's worker, whose SDK refuses it.
 *
 * Some modules start a process while the server is still being imported (`getconf`, and `git describe` in a checkout),
 * before `startServer` runs. So the server finds this test's own `getconf` and `git` first in its PATH: each notes
 * whether it got the token, then runs the real command. The server runs twice, with the token in its environment and in
 * its `.env` file. Then the server and each maintenance program are loaded the same way from the runtime bundle, made
 * by the image's own bundler: it orders modules differently than the source does. Each load must come to its expected
 * end, so that a broken one can't pass for a clean one. Nothing in the server is replaced.
 */
import { execFileSync, fork, spawnSync, type ChildProcess } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { companies, createDb, executionWorkspaces, projects } from "@paperclipai/db";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { startRecoveryPostgres } from "./helpers/recovery-postgres.js";

// Not a 1Password token: a marker no account accepts, so finding it anywhere is the leak itself.
const MARKER_PREFIX = "harmless-marker-not-a-1password-token-";
const MARKER = `${MARKER_PREFIX}${randomBytes(8).toString("hex")}`;
const TOKEN_ENV = "PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN";
const TSX_LOADER = fileURLToPath(new URL("../../node_modules/tsx/dist/loader.mjs", import.meta.url));
const VAULT = "v".repeat(26);
const REFUSED_ITEM = "r".repeat(26);
const REPO_ROOT = fileURLToPath(new URL("../../..", import.meta.url));

type Reply = { status: number; body: any };

async function freePort(): Promise<number> {
  const reservation = createServer();
  await new Promise<void>((resolve, reject) => {
    reservation.once("error", reject);
    reservation.listen(0, "127.0.0.1", () => resolve());
  });
  const address = reservation.address();
  await new Promise<void>((resolve) => reservation.close(() => resolve()));
  if (!address || typeof address === "string") throw new Error("No free port");
  return address.port;
}

async function filesUnder(directory: string): Promise<string[]> {
  const entries = await readdir(directory, { withFileTypes: true, recursive: true }).catch(() => []);
  return entries.filter((entry) => entry.isFile()).map((entry) => path.join(entry.parentPath, entry.name));
}

/**
 * A directory with a `getconf` and a `git` that note, one line per call, whether they got the token's setting or the
 * marker under any name, and then run the real command.
 */
async function watchedCommands(directory: string): Promise<{ path: string; calls: () => Promise<string[]> }> {
  await mkdir(directory, { recursive: true });
  const log = path.join(directory, "calls.txt");
  await writeFile(log, "");
  for (const command of ["getconf", "git"]) {
    const real = execFileSync("sh", ["-c", `command -v ${command}`], { encoding: "utf8" }).trim();
    await writeFile(path.join(directory, command), [
      "#!/bin/sh",
      `setting=\${${TOKEN_ENV}+token-setting}`,
      `marker=$(env | grep -q ${MARKER_PREFIX} && echo marker)`,
      `echo "${command} $1 \${setting:-clean}\${marker:+ $marker}" >> '${log}'`,
      `exec '${real}' "$@"`,
      "",
    ].join("\n"), { mode: 0o755 });
  }
  return {
    path: `${directory}${path.delimiter}${process.env.PATH ?? ""}`,
    calls: async () => (await readFile(log, "utf8")).split("\n").filter(Boolean),
  };
}

describe.each([
  { source: "its environment", inFile: false },
  { source: "its .env file", inFile: true },
])("the 1Password provider's token, from $source, and the processes the server starts", ({ inFile }) => {
  let database: { connectionString: string; cleanup: () => Promise<void> };
  let home: string;
  let workspace: string;
  let child: ChildProcess;
  let watched: Awaited<ReturnType<typeof watchedCommands>>;
  let output = "";
  let apiUrl: string;
  const companyId = randomUUID();
  const projectId = randomUUID();
  const executionWorkspaceId = randomUUID();

  async function api(method: string, route: string, body?: unknown): Promise<Reply> {
    const response = await fetch(`${apiUrl}/api${route}`, {
      method,
      headers: { origin: apiUrl, ...(body === undefined ? {} : { "Content-Type": "application/json" }) },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      signal: AbortSignal.timeout(60_000),
    });
    const text = await response.text();
    let parsed: unknown = text;
    try { parsed = JSON.parse(text); } catch { /* not JSON */ }
    return { status: response.status, body: parsed };
  }

  beforeAll(async () => {
    database = await startRecoveryPostgres("paperclip-onepassword-token-db-");
    home = await mkdtemp(path.join(tmpdir(), "paperclip-onepassword-token-"));
    workspace = await mkdtemp(path.join(home, "workspace-"));

    // Setup goes straight into the database: a company, its project, and an execution workspace whose runtime
    // services have a provision command, as an operator would configure them.
    const db = createDb(database.connectionString);
    const node = JSON.stringify(process.execPath);
    // Each child writes only the facts checked below. The marker is not in the commands: only its SHA-256 is.
    const markerSha256 = createHash("sha256").update(MARKER, "utf8").digest("hex");
    const facts = (file: string, names: string[]) => [
      "const env = process.env;",
      `const markerPresent = Object.values(env).some((value) => require('node:crypto').createHash('sha256').update(String(value), 'utf8').digest('hex') === ${JSON.stringify(markerSha256)});`,
      `const named = Object.fromEntries(${JSON.stringify(names)}.map((name) => [name, env[name] ?? null]));`,
      `require('node:fs').writeFileSync(${JSON.stringify(file)}, JSON.stringify({ ...named, tokenSettingPresent: 'PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN' in env, markerPresent }));`,
    ].join(" ");
    const provision = `${node} -e ${JSON.stringify(
      `${facts("provision-facts.json", ["PAPERCLIP_WORKSPACE_CWD", "PAPERCLIP_COMPANY_ID"])} process.stdout.write('provision facts written');`,
    )}`;
    const service = `${node} -e ${JSON.stringify([
      facts("service-facts.json", ["PORT"]),
      "require('node:http').createServer((_req, res) => res.end('ok')).listen(Number(process.env.PORT), '127.0.0.1');",
    ].join(" "))}`;
    await db.insert(companies).values({ id: companyId, name: "Token boundary", issuePrefix: `T${companyId.replaceAll("-", "").slice(0, 7).toUpperCase()}` });
    await db.insert(projects).values({ id: projectId, companyId, name: "Workspace with a provision command", status: "in_progress" });
    await db.insert(executionWorkspaces).values({
      id: executionWorkspaceId, companyId, projectId, mode: "shared_workspace", strategyType: "project_primary",
      name: "Provisioned workspace", status: "active", cwd: workspace,
      metadata: {
        config: {
          runtimeProvisionCommand: provision,
          workspaceRuntime: {
            services: [{
              name: "web", command: service, lifecycle: "shared", reuseScope: "execution_workspace",
              port: { type: "auto", envKey: "PORT" }, expose: { urlTemplate: "http://127.0.0.1:{{port}}" },
              readiness: { type: "http", intervalMs: 50, timeoutSec: 30 }, stopPolicy: { type: "manual" },
            }],
          },
        },
      },
    });
    await db.$client.end();

    const port = await freePort();
    apiUrl = `http://127.0.0.1:${port}`;
    const configPath = path.join(home, "config.json");
    await writeFile(configPath, JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: path.join(home, "backups") } },
      logging: { mode: "file", logDir: path.join(home, "logs") },
      server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      storage: { provider: "local_disk", localDisk: { baseDir: path.join(home, "storage") } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: path.join(home, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });

    // The server reads the `.env` beside its config file. The setting it was started with wins over the file's, so a
    // blank one there must not take the token away.
    await writeFile(path.join(home, ".env"), `${TOKEN_ENV}=${inFile ? MARKER : ""}\n`, { mode: 0o600 });
    watched = await watchedCommands(path.join(home, "bin"));

    child = fork(fileURLToPath(new URL("./helpers/real-entry-server-child.ts", import.meta.url)), [], {
      cwd: REPO_ROOT,
      execArgv: ["--import", TSX_LOADER],
      env: {
        PATH: watched.path, TMPDIR: process.env.TMPDIR, NODE_ENV: "production",
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "onepassword-token-test",
        PAPERCLIP_RUNNER_STATE_DIR: path.join(home, "durable-sessions"), CODEX_HOME: path.join(home, "codex"),
        DATABASE_URL: database.connectionString,
        PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: randomUUID(),
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
        HEARTBEAT_SCHEDULER_ENABLED: "false", PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false",
        PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_MANAGED_RUNTIME_HTTPS: "off",
        PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_MIGRATION_AUTO_APPLY: "true",
        // The provider's three settings, as an operator sets them in the server's environment.
        ...(inFile ? {} : { [TOKEN_ENV]: MARKER }),
        PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS: `${companyId}:${VAULT}`,
        PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS: REFUSED_ITEM,
      },
      stdio: ["ignore", "pipe", "pipe", "ipc"],
    });
    child.stdout?.on("data", (chunk) => { output += String(chunk); });
    child.stderr?.on("data", (chunk) => { output += String(chunk); });
    await new Promise<void>((resolve, reject) => {
      const deadline = setTimeout(() => reject(new Error(`The server did not start: ${output.slice(-8_000)}`)), 150_000);
      child.on("message", (message: { kind?: string; error?: string }) => {
        if (message.kind === "ready") { clearTimeout(deadline); resolve(); }
        if (message.kind === "error") { clearTimeout(deadline); reject(new Error(`${message.error}\n${output.slice(-8_000)}`)); }
      });
      child.once("exit", (code, signal) => { clearTimeout(deadline); reject(new Error(`The server exited (${code}/${signal}): ${output.slice(-8_000)}`)); });
    });
  }, 240_000);

  afterAll(async () => {
    try {
      if (child && child.exitCode === null && child.signalCode === null) {
        const exited = new Promise<void>((resolve) => child.once("exit", () => resolve()));
        child.send("shutdown");
        const deadline = setTimeout(() => child.kill("SIGKILL"), 60_000);
        await exited;
        clearTimeout(deadline);
      }
    } finally {
      await database?.cleanup();
      if (home) await rm(home, { recursive: true, force: true });
    }
  }, 120_000);

  it("is held by the server alone: no child process or log receives it, and the provider still uses it", async () => {
    // While the server was imported and started, it ran `getconf` (on Linux) and `git describe` (in a checkout), and
    // neither got the token.
    const calls = await watched.calls();
    if (process.platform === "linux") expect(calls).toContain("getconf GNU_LIBC_VERSION clean");
    expect(calls).toContain("git describe clean");
    expect(calls.filter((call) => !call.endsWith(" clean"))).toEqual([]);

    // Before any route reads the provider's settings: a board member starts the workspace's runtime services.
    // The provision command runs first, then the service.
    const started = await api("POST", `/execution-workspaces/${executionWorkspaceId}/runtime-services/start`, {});
    expect(started.status, JSON.stringify(started.body)).toBe(200);
    const provisionFacts = JSON.parse(await readFile(path.join(workspace, "provision-facts.json"), "utf8"));
    const serviceFacts = JSON.parse(await readFile(path.join(workspace, "service-facts.json"), "utf8"));
    // Each file is from the process the server started, with the environment the server gave it.
    expect(provisionFacts).toEqual({
      PAPERCLIP_WORKSPACE_CWD: workspace, PAPERCLIP_COMPANY_ID: companyId, tokenSettingPresent: false, markerPresent: false,
    });
    expect(serviceFacts).toMatchObject({ tokenSettingPresent: false, markerPresent: false });
    expect(serviceFacts.PORT).toEqual(expect.any(String));

    // The provision command's output, kept in the workspace operation's log and read back through its route.
    const operations = await api("GET", `/execution-workspaces/${executionWorkspaceId}/workspace-operations`);
    expect(operations.status, JSON.stringify(operations.body)).toBe(200);
    const provisionOperation = (operations.body as any[]).find((operation) => operation.phase === "workspace_runtime_provision");
    expect(provisionOperation, JSON.stringify(operations.body)).toBeTruthy();
    const log = await api("GET", `/workspace-operations/${provisionOperation.id}/log`);
    expect(log.status, JSON.stringify(log.body)).toBe(200);
    expect(JSON.stringify(log.body)).toContain("provision facts written");
    expect(JSON.stringify(log.body)).not.toContain(MARKER);

    const stopped = await api("POST", `/execution-workspaces/${executionWorkspaceId}/runtime-services/stop`, {});
    expect(stopped.status, JSON.stringify(stopped.body)).toBe(200);

    // Then: the server still holds the token after it left the environment. The provider is ready.
    const health = await api("GET", `/companies/${companyId}/secret-providers/health`);
    expect(health.status, JSON.stringify(health.body)).toBe(200);
    expect((health.body.providers as any[]).find((provider) => provider.provider === "onepassword")).toMatchObject({
      details: { ready: true, tokenPresent: true },
    });

    // A vault health check hands the token to the provider's worker; the SDK refuses the marker as a credential.
    const vault = await api("POST", `/companies/${companyId}/secret-provider-configs`, {
      provider: "onepassword", displayName: "Marker vault", status: "ready", config: { vaultId: VAULT },
    });
    expect(vault.status, JSON.stringify(vault.body)).toBe(201);
    const vaultHealth = await api("POST", `/secret-provider-configs/${vault.body.id}/health`);
    expect(vaultHealth.status, JSON.stringify(vaultHealth.body)).toBe(200);
    expect(vaultHealth.body).toMatchObject({
      status: "error",
      details: { code: "access_denied", onePassword: { tokenPresent: true, vaultMapped: true, vaultVisible: false } },
    });
    expect(JSON.stringify(vaultHealth.body)).not.toContain(MARKER);

    // No process it started since then got it either.
    expect((await watched.calls()).filter((call) => !call.endsWith(" clean"))).toEqual([]);

    // No log the server wrote holds it: its output, and every file under its home (its log files among them). Only the
    // operator's own `.env` file does.
    expect(output).not.toContain(MARKER);
    for (const file of await filesUnder(home)) {
      if (file === path.join(home, ".env")) continue;
      const text = await readFile(file).then((buffer) => buffer.toString("latin1"), () => "");
      expect(text.includes(MARKER), file).toBe(false);
    }
  }, 240_000);
});

describe("the 1Password provider's token and the server's runtime bundle", () => {
  let home: string;
  let bundle: string;

  beforeAll(async () => {
    home = await mkdtemp(path.join(tmpdir(), "paperclip-onepassword-bundle-"));
    // Inside the server's package, so that the bundle finds the packages it leaves outside itself.
    const cache = fileURLToPath(new URL("../../node_modules/.cache/", import.meta.url));
    await mkdir(cache, { recursive: true });
    bundle = await mkdtemp(path.join(cache, "onepassword-token-bundle-"));
    const { bundleRuntime } = await import(new URL("../../scripts/bundle-runtime.mjs", import.meta.url).href);
    const source = (file: string) => fileURLToPath(new URL(`../${file}`, import.meta.url));
    await bundleRuntime({
      entry: source("index.ts"), outdir: bundle, maintenanceEntry: source("maintenance/agent-files.ts"),
      ephemeralMigrationEntry: source("maintenance/ephemeral-migration.ts"),
      nativeHarnessPrestageEntry: source("maintenance/native-harness-prestage.ts"),
      onlineWorkspaceMigrationEntry: source("maintenance/online-workspace-migration.ts"),
    });
  }, 180_000);

  afterAll(async () => {
    for (const directory of [home, bundle]) if (directory) await rm(directory, { recursive: true, force: true });
  });

  // How each entry's load ends without its own settings. Loading `server` starts no server, and the online migration does
  // nothing until it is asked. Each other program refuses at once, with its own message: it touches no database and no
  // storage. Any other end means that the load broke, and that what it would have started was never seen.
  it.each([
    { entry: "server", refusal: null },
    { entry: "agent-files", refusal: "DATABASE_URL must explicitly select the database" },
    { entry: "ephemeral-migration", refusal: "Explicit maintenance mode is required" },
    { entry: "native-harness-prestage", refusal: "Explicit harness pre-copy mode is required" },
    { entry: "online-workspace-migration", refusal: null },
  ])(
    "$entry starts no process with it while it loads, and loads to its expected end", async ({ entry, refusal }) => {
      const watched = await watchedCommands(path.join(home, entry));
      const url = pathToFileURL(path.join(bundle, `${entry}.mjs`)).href;
      const result = spawnSync(process.execPath, [
        "--import", TSX_LOADER, "--input-type=module", "-e", [
          "let end = 'loaded';",
          `try { await import(${JSON.stringify(url)}); } catch (error) {`,
          // Only fixed words leave the child, with an unexpected error's class and code: never its text.
          `  end = error?.message === ${JSON.stringify(refusal)} ? 'refused as expected' : 'broke: ' + error?.name + ' ' + error?.code;`,
          "}",
          "process.stdout.write('\\nend of load: ' + end + '\\n', () => process.exit(0));",
        ].join("\n"),
      ], {
        cwd: REPO_ROOT, encoding: "utf8", timeout: 120_000,
        env: {
          PATH: watched.path, TMPDIR: process.env.TMPDIR, NODE_ENV: "production", PAPERCLIP_HOME: home,
          PAPERCLIP_DISABLE_CWD_ENV_FILE: "true", [TOKEN_ENV]: MARKER,
        },
      });
      expect(result.status, result.stderr).toBe(0);
      expect(result.stdout.match(/^end of load: .*$/gm), result.stderr)
        .toEqual([`end of load: ${refusal === null ? "loaded" : "refused as expected"}`]);
      const calls = await watched.calls();
      if (process.platform === "linux") expect(calls, result.stderr).toContain("getconf GNU_LIBC_VERSION clean");
      expect(calls, result.stderr).toContain("git describe clean");
      expect(calls.filter((call) => !call.endsWith(" clean"))).toEqual([]);
      expect(`${result.stdout}${result.stderr}`).not.toContain(MARKER);
    }, 150_000);
});
