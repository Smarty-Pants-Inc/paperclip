import { generateKeyPairSync, randomUUID } from "node:crypto";
import { execFile, spawn } from "node:child_process";
import { createServer, type Server } from "node:http";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { promisify } from "node:util";
import { and, eq } from "drizzle-orm";
import type { CommandManagedDuplexChannel } from "@paperclipai/adapter-utils/command-managed-runtime";
import { startAdapterExecutionTargetPaperclipBridge } from "@paperclipai/adapter-utils/execution-target";
import { beforeAll, afterAll, expect, vi } from "vitest";
import {
  agents,
  authUsers,
  companyMemberships,
  companies,
  companyObservability,
  companySecrets,
  connectionGrants,
  createDb,
  heartbeatRuns,
  issueComments,
  issues,
  toolApplications,
  toolConnectionInstalls,
  toolConnections,
} from "@paperclipai/db";
import { DEFAULT_AGENT_OBSERVABILITY_CAPTURE } from "@paperclipai/shared";
import { createRunnerdCodexTransport } from "../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../realtime/runner-prp-ws.js";
import { resolveManagedGitHubIdentitySelection } from "../services/git-credentials.js";
import { resolveGitHubOperationCredentials, runHasLiveGitHubGrant } from "../services/github-operation-credentials.js";
import { subscribeGitHubAccessChange } from "../services/github-connection-notifications.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { startCrossProcessWork } from "../services/cross-process-work.js";
import { secretService } from "../services/secrets.js";
import { toolAccessService } from "../services/tool-access.js";
import { createAgentGrantStore } from "../services/tool-access/connections/agent-grant.js";
import { registerAssignedMcpGateway } from "../services/native-runtime/assigned-mcp-tools.js";
import { githubCredentialsFixture } from "./helpers/github-credentials-fixture.js";
import { createTestToolGatewayService } from "./helpers/tool-gateway-service-harness.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, waitForCondition } from "./helpers/native-restart.js";
import { heartbeatService } from "../services/heartbeat.js";
import { accessService } from "../services/access.js";
import { createNativeGitHubAccess } from "../services/native-runtime/native-github-access.js";
import { initializeRunIdentity, reconcileSteeredIdentity, reserveSteeredIdentity } from "../services/run-identity.js";

// The one seam: the Runner starts a stand-in for the Codex program, for which the product has no setting. Everything
// asserted comes from that program's own process, from the launchers or from the sandbox.
const runnerHooks = vi.hoisted(() => ({
  transport: null as null | ((options: any, actual: typeof createRunnerdCodexTransport) => any),
}));
vi.mock("../vendor/paperclip-runner/index.js", async (original) => {
  const actual = await original<typeof import("../vendor/paperclip-runner/index.js")>();
  return {
    ...actual,
    createRunnerdCodexTransport: (options: Parameters<typeof actual.createRunnerdCodexTransport>[0]) =>
      runnerHooks.transport ? runnerHooks.transport(options, actual.createRunnerdCodexTransport) : actual.createRunnerdCodexTransport(options),
  };
});
/** GitHub itself, on a local port: it knows installations and mints a token that names the installation asked for.
 * It never sees a grant, a run or a person, so it cannot decide who gets a token. */
const gitHub = {
  installations: new Map<string, string>(),
  origin: "",
  server: undefined as Server | undefined,
  privateKey: generateKeyPairSync("rsa", {
    modulusLength: 2048, privateKeyEncoding: { type: "pkcs8", format: "pem" }, publicKeyEncoding: { type: "spki", format: "pem" },
  }).privateKey,
  async start() {
    this.server = createServer((req, res) => {
      req.resume();
      const answer = (status: number, body: unknown) => { res.writeHead(status, { "content-type": "application/json" }); res.end(JSON.stringify(body)); };
      const path = decodeURIComponent(req.url ?? "");
      const [, id, tokens] = /^\/app\/installations\/(\d+)(\/access_tokens)?$/.exec(path) ?? [];
      const login = id ? this.installations.get(id) : undefined;
      if (login && tokens && req.method === "POST") {
        return answer(201, { token: `installation-token-${id}`, expires_at: new Date(Date.now() + 3_600_000).toISOString() });
      }
      if (login && !tokens) return answer(200, { account: { login }, app_slug: "fixture-app", repository_selection: "all" });
      if (path === "/users/fixture-app[bot]") return answer(200, { id: 7, login: "fixture-app[bot]", type: "Bot" });
      answer(404, { message: "Not Found" });
    });
    await new Promise<void>(resolve => this.server!.listen(0, "127.0.0.1", resolve));
    const address = this.server.address();
    if (!address || typeof address === "string") throw new Error("The local GitHub did not listen");
    this.origin = `http://127.0.0.1:${address.port}`;
    const network = globalThis.fetch;
    vi.stubGlobal("fetch", ((input, init) => network(
      typeof input === "string" && input.startsWith("https://api.github.com/") ? input.replace("https://api.github.com", this.origin) : input,
      init,
    )) as typeof fetch);
  },
  async stop() {
    vi.unstubAllGlobals();
    this.server?.closeAllConnections();
    await new Promise<void>(resolve => this.server ? this.server.close(() => resolve()) : resolve());
  },
};

const SCHEMA_VERSION = 1;
const OWNER = "grant-owner";
const USER_A = "grant-user-a";
const USER_B = "grant-user-b";

type Scenario = {
  mode: "probe" | "steer";
  outFile: string;
  beforeFile?: string;
  afterFile?: string;
  readyFile?: string;
  goFile?: string;
  doneFile?: string;
  ghArgs: string[];
};

// Real heartbeat, real runnerd, real PRP and real provider process. The provider proxy is only the
// protocol boundary: it first runs `gh` inside the run's own environment and then hands stdio to the
// fake Codex app-server, so the launcher, broker and operation credential path are the product's.
describeEmbeddedPostgres("native GitHub launchers and lazy bridge for run grants", () => {
  const fixture = nativeRestartFixture();
  let originalPath: string | undefined;
  let originalHome: string | undefined;
  let stubBin: string;
  let ambientHome: string;

  async function membership(db: ReturnType<typeof createDb>, userId: string) {
    await db.insert(authUsers).values({
      id: userId, name: userId, email: `${userId}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date(),
    }).onConflictDoNothing();
    await db.insert(companyMemberships).values({
      companyId: fixture.current.companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "member",
    }).onConflictDoNothing();
  }

  async function configuredConnection(db: ReturnType<typeof createDb>) {
    const companyId = fixture.current.companyId;
    const applicationId = randomUUID();
    const connectionId = randomUUID();
    await db.insert(toolApplications).values({ id: applicationId, companyId, name: `GitHub ${applicationId}`, type: "mcp_http" });
    await db.insert(toolConnections).values({
      id: connectionId, companyId, applicationId, name: `GitHub ${connectionId}`, uid: connectionId,
      transport: "mcp_remote", status: "active", enabled: true,
      config: { sourceTemplateKey: "github" },
    });
    await db.insert(toolConnectionInstalls).values({
      companyId, connectionId, targetType: "company", targetId: companyId,
    });
    return { companyId, connectionId };
  }

  async function secret(db: ReturnType<typeof createDb>, companyId: string, value: string) {
    const secretId = randomUUID();
    await db.insert(companySecrets).values({
      id: secretId, companyId, key: secretId, name: `Test GitHub secret ${secretId}`, scope: "company",
    });
    await secretService(db).rotate(secretId, { value });
    return secretId;
  }

  // The address of GitHub's own endpoint is checked without asking a name server.
  const connections = (db: ReturnType<typeof createDb>) => toolAccessService(db, {
    remoteHttpEndpointLookup: async () => [{ address: "140.82.112.21", family: 4 }],
  });
  const appConfig = (installationId: string, repositories: string) => ({
    url: "https://api.githubcopilot.com/mcp/", sourceTemplateKey: "github", connectionMethodKey: "app-installation",
    methodConfig: { appId: "123", installationId, repositories, permissionProfile: "author" },
  });
  let nextInstallation = 1000;

  /** A company-wide GitHub App: its connection, its private key and, by the real writers, its grant. */
  async function sharedApp(db: ReturnType<typeof createDb>, input: { companyId: string }, repositories: string, createdAt: Date) {
    const { connectionId } = await configuredConnection(db);
    const installationId = String(nextInstallation += 1);
    gitHub.installations.set(installationId, repositories.trim().split("/")[0]!);
    await db.update(toolConnections).set({ credentialPolicy: "shared", createdAt }).where(eq(toolConnections.id, connectionId));
    const secretId = await secret(db, input.companyId, gitHub.privateKey);
    const access = connections(db);
    await access.updateConnection(connectionId, { config: appConfig(installationId, repositories) });
    const grant = await access.addConnectionInstallation(connectionId, {
      isDefault: true, credentialSecretRefs: [{ secretId, configPath: "credentials.privateKey", versionSelector: "latest" }],
    });
    return { id: grant.id, connectionId, installationId, token: `installation-token-${installationId}` };
  }

  /** The agent's own GitHub sign-in on an existing connection, through the writer that connecting uses. */
  async function dedicatedGrant(db: ReturnType<typeof createDb>, connectionId: string, token: string) {
    const { companyId, agentId } = fixture.current;
    const secretId = await secret(db, companyId, token);
    // The account GitHub reported at sign-in is there before the grant is active, as the OAuth callback writes both at once.
    const [draft] = await db.insert(connectionGrants).values({
      companyId, connectionId, kind: "agent", subjectAgentId: agentId, status: "revoked", credentialSecretRefs: [],
      providerTenant: { github: { userId: USER_A, login: USER_A, installationCount: 1, repositoryCount: 1,
        repositorySelection: "selected", installationIds: ["1"], installationOwnerLogins: [USER_A] } },
    }).onConflictDoNothing().returning();
    const [connection] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
    const { current } = await createAgentGrantStore(db).upsertConnectAgentGrant({
      companyId, connection: connection!, subjectAgentId: agentId,
      credentialSecretRefs: [{ secretId, configPath: "oauth.access_token", versionSelector: "latest" }],
    });
    expect(draft ? current.id : draft).toBe(draft?.id);
    return current;
  }

  /** People, no GitHub grant left from another case, and one running run. */
  async function seedRun(db: ReturnType<typeof createDb>, responsibleUserId = USER_A) {
    const { companyId, agentId } = fixture.current;
    await db.update(companies).set({ defaultResponsibleUserId: OWNER }).where(eq(companies.id, companyId));
    await membership(db, OWNER); await membership(db, USER_A); await membership(db, USER_B);
    await db.delete(toolConnections).where(eq(toolConnections.companyId, companyId));
    const issueId = await seedIssue(db, responsibleUserId);
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, issueId, status: "running", contextSnapshot: { issueId },
    });
    await initializeRunIdentity(db, { companyId, runId, issueId, responsibleUserId, cause: "instruction" });
    return { companyId, agentId, issueId, runId };
  }

  type DuplexFixture = { fallbackUnavailable?: boolean };
  /** The run's GitHub access in a sandbox, wired as the executor wires it: the grant is read, never supplied. */
  async function openAccess(db: ReturnType<typeof createDb>, binding: Awaited<ReturnType<typeof seedRun>>,
    options: { root?: string; launcherKey?: string; duplex?: DuplexFixture; beforeActivation?: () => Promise<unknown>;
      /** Stands before the read of the grant, as a slow or failing database does. */
      firstRead?: () => Promise<unknown>;
      /** Stands before the start of the file bridge, as a slow sandbox does. */
      fileBridge?: () => Promise<unknown>;
      /** Stands before (`waiting`) or within (`writing`) the sandbox's command that writes the launchers. */
      launcherWrite?: { at: "waiting" | "writing"; pass: () => Promise<unknown> } } = {}) {
    let reads = 0, answered = 0;
    const root = options.root ?? await mkdtemp(join(tmpdir(), "github-grant-access-"));
    const commands: string[] = [];
    const channels: CommandManagedDuplexChannel[] = [];
    const started: (string | undefined)[] = [];
    const plain = remoteTarget(root, commands);
    const base = options.launcherWrite?.at !== "writing" ? plain : { ...plain, runner: { ...plain.runner,
      execute: async (input: Parameters<typeof plain.runner.execute>[0]) => {
        if (JSON.stringify([input.args, input.stdin]).includes(".broker.json.lock")) await options.launcherWrite!.pass();
        return plain.runner.execute(input);
      } } };
    const target = options.duplex ? { ...base, enableSandboxDuplexBridge: true,
      effectiveCapabilities: { ...base.effectiveCapabilities, duplexCommandStream: true },
      runner: { ...base.runner, openDuplexChannel: async (input: { command: readonly string[] }) => {
        const channel = localDuplexChannel(input.command, root);
        channels.push(channel);
        return channel;
      } } } : base;
    const access = await createNativeGitHubAccess({
      scope: binding, target: target as never, cwd: root, env: { PATH: process.env.PATH ?? "/usr/bin:/bin" },
      resolveCredentials: request => resolveGitHubOperationCredentials(db, request),
      hasLiveGitHubGrant: async request => {
        if (reads++ === 0) await options.firstRead?.();
        return runHasLiveGitHubGrant(db, request).finally(() => { answered++; });
      },
      time: async (step, work) => {
        if (step === "github_access_launchers" && options.launcherWrite?.at === "waiting") await options.launcherWrite.pass();
        return work();
      },
      onGitHubAccessChange: (request, listener) => subscribeGitHubAccessChange(db, request, listener),
      launcherKey: options.launcherKey ?? randomUUID(), onLog: async () => undefined, deferTransportCheck: true,
    }, async input => {
      if (options.duplex?.fallbackUnavailable && input.enableSandboxDuplexBridge === false) {
        started.push("refused");
        throw new Error("fixture file bridge unavailable");
      }
      if (input.enableSandboxDuplexBridge === false) await options.fileBridge?.();
      const bridge = await startAdapterExecutionTargetPaperclipBridge(input);
      started.push(bridge?.env.PAPERCLIP_API_BRIDGE_MODE);
      // The HTTP/2 channel greets and is then lost, before it carries a request.
      if (bridge?.env.PAPERCLIP_API_BRIDGE_MODE === "http2_v1") {
        channels.at(-1)!.stop();
        await waitForCondition("the lost HTTP/2 channel to be seen", () => bridge.readRunDisposition?.().failed === true);
      }
      return bridge;
    });
    await options.beforeActivation?.();
    const release = access.activate(binding);
    const broker = () => {
      try { return JSON.parse(readFileSync(join(access.env.PAPERCLIP_GITHUB_LAUNCHER_DIR!, "broker.json"), "utf8")) as { url: string; token: string }; }
      catch { return { url: "", token: "" }; }
    };
    return {
      access, root, commands, started, release, answered: () => answered,
      gh: (repository = "example-org/app") => runLauncherGh(root, access.env, ["api", `repos/${repository}`]),
      polls: () => commands.filter(command =>
        command.includes("paperclip-bridge/queue/requests") && command.includes('basename "$file"')).length,
      bridgeStarted: () => commands.some(command => command.includes("paperclip-bridge") && command.includes("ready.json")),
      published: () => waitForCondition("the GitHub broker to be published", () => Boolean(broker().url && broker().token), 20_000),
      /** The host asks the sandbox for no more requests. */
      async quiet() {
        const count = () => commands.filter(command => command.includes("paperclip-bridge/queue/requests")).length;
        let seen = -1;
        await waitForCondition("the host to stop polling", async () => {
          const before = seen;
          seen = count();
          if (before === seen) return true;
          await new Promise(resolve => setTimeout(resolve, 1_500));
          return false;
        }, 20_000);
      },
      withdrawn: () => waitForCondition("the GitHub broker to be withdrawn", () => !broker().url && !broker().token, 20_000),
      async close(closeOptions: { keepRoot?: boolean } = {}) {
        release();
        await access.stop();
        if (!closeOptions.keepRoot) await rm(root, { recursive: true, force: true });
      },
    };
  }

  function localDuplexChannel(command: readonly string[], cwd: string): CommandManagedDuplexChannel {
    const child = spawn(command[0]!, command.slice(1), { cwd, stdio: ["pipe", "pipe", "pipe"] });
    const buffered: Buffer[] = [];
    let onData: ((chunk: Uint8Array) => void) | undefined;
    let onExit: ((exit: { exitCode: number | null }) => void) | undefined;
    let exit: { exitCode: number | null } | undefined;
    child.stdin.on("error", () => undefined);
    child.stderr.resume();
    child.stdout.on("data", (chunk: Buffer) => onData ? onData(chunk) : buffered.push(chunk));
    const closed = new Promise<void>(resolve => child.once("close", code => { exit = { exitCode: code }; onExit?.(exit); resolve(); }));
    return {
      write: data => { child.stdin.write(data); },
      onData: listener => { onData = listener; for (const chunk of buffered.splice(0)) listener(chunk); },
      onExit: listener => { onExit = listener; if (exit) listener(exit); },
      stop: () => { child.kill(); },
      close: async () => { child.kill(); await closed; },
    };
  }

  const credentials = githubCredentialsFixture(() => createDb(fixture.current.temporary.connectionString));

  function writeStubGh() {
    writeFileSync(join(stubBin, "gh"), `#!/bin/sh
printf 'token=[%s]\\n' "\${GH_TOKEN-}"
printf 'config=[%s]\\n' "\${GH_CONFIG_DIR-}"
printf 'home=[%s]\\n' "\${HOME-}"
printf 'args=[%s]\\n' "$*"
`, { mode: 0o700 });
  }

  function proxySource(config: Scenario, configPath: string, report: string) {
    return `#!${process.execPath}
const { spawn, execFileSync } = require('node:child_process');
const fs = require('node:fs');
const config = { ...${JSON.stringify({ ...config, fakeCodex: fakeCodexAppServer, terminalReport: report })}, ...JSON.parse(fs.readFileSync(${JSON.stringify(configPath)}, 'utf8')) };
function probe(outFile) {
  let ghPath = '';
  try {
    ghPath = execFileSync('/bin/sh', ['-c', 'command -v gh'], { env: process.env, encoding: 'utf8' }).trim();
  } catch {}
  let stdout = '', stderr = '', status = 0;
  try {
    stdout = execFileSync('gh', config.ghArgs, { env: process.env, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
  } catch (error) {
    stdout = error && error.stdout ? String(error.stdout) : '';
    stderr = error && error.stderr ? String(error.stderr) : String(error);
    status = typeof error?.status === 'number' ? error.status : 1;
  }
  fs.writeFileSync(outFile, JSON.stringify({
    ghPath, stdout, stderr, status,
    GH_CONFIG_DIR: process.env.GH_CONFIG_DIR ?? null,
    HOME: process.env.HOME ?? null,
    PATH: process.env.PATH ?? '',
    environment: Object.fromEntries(['OTEL_EXPORTER_OTLP_LOGS_TIMEOUT', 'OTEL_EXPORTER_OTLP_TRACES_TIMEOUT', 'PAPERCLIP_GITHUB_LAUNCHER_DIR']
      .map(name => [name, process.env[name] ?? null])),
  }));
}
function launch() {
  const child = spawn(config.fakeCodex, process.argv.slice(2), { stdio: 'inherit' });
  child.on('exit', code => process.exit(code ?? 0));
  child.on('error', () => process.exit(1));
}
if (config.mode === 'steer') {
  probe(config.beforeFile);
  fs.writeFileSync(config.readyFile, 'ready');
  (async () => {
    while (!fs.existsSync(config.goFile)) await new Promise(resolve => setTimeout(resolve, 20));
    probe(config.afterFile);
    fs.writeFileSync(config.doneFile, 'done');
    launch();
  })();
} else {
  probe(config.outFile);
  launch();
}
`;
  }

  async function seedIssue(db: ReturnType<typeof createDb>, responsibleUserId: string) {
    const companyId = fixture.current.companyId;
    const agentId = fixture.current.agentId;
    const issueId = randomUUID();
    await db.insert(issues).values({
      id: issueId, companyId, title: `GitHub grant case ${issueId.slice(0, 8)}`,
      status: "in_progress", priority: "medium", workMode: "standard",
      assigneeAgentId: agentId, responsibleUserId, createdByUserId: responsibleUserId,
    });
    return issueId;
  }

  type RunHarness = {
    scenario: Scenario;
    root: string;
    transports: ReturnType<typeof createRunnerdCodexTransport>[];
  };
  let activeHarness: RunHarness | undefined;

  async function runHeartbeat(db: ReturnType<typeof createDb>, issueId: string, scenario: Scenario) {
    const agentId = fixture.current.agentId;
    const root = await mkdtemp(join(tmpdir(), "github-grant-run-"));
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const harness: RunHarness = { scenario, root, transports };
    activeHarness = harness;
    registerAssignedMcpGateway(db, createTestToolGatewayService(db));
    const heartbeat = heartbeatService(db);
    try {
      await heartbeat.wakeup(agentId, {
        source: "on_demand", triggerDetail: "manual", reason: "manual",
        payload: { issueId }, contextSnapshot: { issueId, taskId: issueId },
      });
      await heartbeat.drainActiveRunExecutions();
      const [run] = await db.select().from(heartbeatRuns)
        .where(eq(heartbeatRuns.issueId, issueId))
        .limit(1);
      return { run };
    } finally {
      for (const bundle of transports.splice(0)) await bundle.transport.close().catch(() => undefined);
      if (activeHarness === harness) activeHarness = undefined;
      await rm(root, { recursive: true, force: true });
    }
  }

  runnerHooks.transport = (options, actual) => {
    const harness = activeHarness;
    const runId = options?.prpIdentity?.runId;
    if (!harness || !runId) return actual(options);
    const runRoot = join(fixture.current.runtimeRoot, `github-grant-${runId}`);
    mkdirSync(runRoot, { recursive: true });
    const report = join(runRoot, "report.json");
    const configPath = join(runRoot, "probe-config.json");
    writeFileSync(configPath, JSON.stringify({}));
    const proxyPath = join(runRoot, "provider-proxy");
    writeFileSync(proxyPath, proxySource(harness.scenario, configPath, report), { mode: 0o700 });
    const criterionIds: string[] = options.resumeCompletionContract?.criterionIds ?? [];
    writeFileSync(report, JSON.stringify({
      schema: `paperclip.run_result.v${SCHEMA_VERSION}`,
      reportedWorkDisposition: "done",
      summary: "GitHub probe checked.",
      completionClaim: {
        contractRevision: options.resumeCompletionContract?.revision,
        objectiveSatisfied: true,
        criteria: criterionIds.map(criterionId => ({ criterionId, status: "satisfied", evidenceRefs: [] })),
        remainingWork: [],
      },
      evidence: [], verification: [], artifacts: [], attentionRequests: [],
    }));
    const bundle = actual({
      ...options,
      codexCommand: proxyPath,
      codexArgs: [
        "--state-file", join(runRoot, "provider.json"),
        "--terminal-result-file", report,
        "--durable-turn-ids",
      ],
    });
    harness.transports.push(bundle);
    return bundle;
  };

  function readProbe(path: string) {
    return JSON.parse(existsSync(path) ? readFileSync(path, "utf8") : "{}");
  }

  function remoteTarget(root: string, commands: string[] = []) {
    const runner = {
      execute: async (input: { command: string; args?: string[]; cwd?: string; env?: Record<string, string>; stdin?: string }) => {
        commands.push([input.command, ...(input.args ?? [])].join(" "));
        const startedAt = new Date().toISOString();
        const child = promisify(execFile)(input.command, input.args ?? [], {
          cwd: input.cwd ?? root, env: { ...process.env, ...input.env },
          timeout: 15_000, maxBuffer: 4 * 1024 * 1024,
        });
        child.child.stdin?.on("error", () => undefined);
        child.child.stdin?.end(input.stdin ?? "");
        try {
          const result = await child;
          return { ...result, exitCode: 0, signal: null, timedOut: false, pid: child.child.pid ?? null, startedAt };
        } catch (error) {
          const failure = error as { code?: number | string; signal?: string | null; stdout?: string; stderr?: string };
          return { exitCode: typeof failure.code === "number" ? failure.code : 1, signal: failure.signal ?? null,
            timedOut: false, stdout: failure.stdout ?? "", stderr: failure.stderr ?? String(error),
            pid: child.child.pid ?? null, startedAt };
        }
      },
    };
    return {
      kind: "remote" as const, transport: "sandbox" as const, environmentId: randomUUID(), leaseId: randomUUID(),
      providerKey: "fixture", remoteCwd: root, streamRunLogs: false,
      effectiveCapabilities: {
        reusableLeases: true, nativeSyncIn: false, nativeSyncOut: false, persistentProcessSessions: false,
        independentControlCommands: true, incrementalSessionOutput: false, concurrentSyncOperations: false,
        duplexCommandStream: false, runnerWebSocketIngress: false,
      },
      sandboxLeaseAcquisition: { outcome: "created" as const, providerLeaseId: "fixture-sandbox" },
      runner,
    };
  }

  async function runLauncherGh(root: string, env: Record<string, string>, args: string[]) {
    try {
      const result = await promisify(execFile)(join(env.PAPERCLIP_GITHUB_LAUNCHER_DIR!, "gh"), args, {
        cwd: root, env: { ...process.env, ...env }, timeout: 15_000, maxBuffer: 4 * 1024 * 1024,
      });
      return { stdout: result.stdout, stderr: result.stderr, exitCode: 0 };
    } catch (error) {
      const failure = error as { code?: number | string; stdout?: string; stderr?: string };
      return { stdout: failure.stdout ?? "", stderr: failure.stderr ?? String(error),
        exitCode: typeof failure.code === "number" ? failure.code : 1 };
    }
  }

  beforeAll(async () => {
      await gitHub.start();
      originalPath = process.env.PATH;
      originalHome = process.env.HOME;
      stubBin = mkdtempSync(join(tmpdir(), "github-gh-stub-"));
      ambientHome = mkdtempSync(join(tmpdir(), "github-ambient-home-"));
      mkdirSync(join(ambientHome, ".config", "gh"), { recursive: true });
      writeFileSync(join(ambientHome, ".config", "gh", "hosts.yml"),
        "github.com:\n    oauth_token: ambient-token\n    user: ambient-user\n", { mode: 0o600 });
      writeStubGh();
      const cleanedPath = (originalPath ?? "").split(":").filter(entry =>
        !entry.includes(".paperclip-runtime/paperclip-runner/github/")).join(":");
      process.env.PATH = `${stubBin}:${cleanedPath}`;
      process.env.HOME = ambientHome;
      vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", "test-native-github-grant-signing-secret");
    });
  afterAll(async () => {
    process.env.PATH = originalPath ?? process.env.PATH;
    process.env.HOME = originalHome ?? process.env.HOME;
    vi.unstubAllEnvs();
    await gitHub.stop();
    await rm(stubBin, { recursive: true, force: true });
    await rm(ambientHome, { recursive: true, force: true });
  });

  realProcessIt("keep anonymous launchers and isolation for an ungranted run", async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    try {
      const { companyId, agentId } = fixture.current;
      await db.update(companies).set({ defaultResponsibleUserId: OWNER }).where(eq(companies.id, companyId));
      await membership(db, OWNER); await membership(db, USER_A); await membership(db, USER_B);
      await configuredConnection(db);
      const issueId = await seedIssue(db, USER_A);
      const root = await mkdtemp(join(tmpdir(), "github-grant-probe-"));
      const outFile = join(root, "probe.json");
      const result = await runHeartbeat(db, issueId, { mode: "probe", outFile, ghArgs: ["api", "repos/example-org/app"] });
      const probe = readProbe(outFile);
      expect(result.run, JSON.stringify(result.run)).toBeTruthy();
      expect(probe.ghPath, JSON.stringify({ run: result.run, probe })).toBeTruthy();
      expect(probe.ghPath).not.toBe(join(stubBin, "gh"));
      expect(probe.ghPath).toMatch(/(?:^|\/)github\/|paperclip-github-runtime\/native-github-/);
      expect(probe.ghPath.endsWith("/gh")).toBe(true);
      expect(probe.GH_CONFIG_DIR).toMatch(/(?:^|\/)github\/|paperclip-github-runtime\/native-github-/);
      expect(probe.GH_CONFIG_DIR).not.toContain(ambientHome);
      expect(probe.stdout).not.toContain("ambient-token");
      expect(probe.stdout).toContain("token=[]");
      await rm(root, { recursive: true, force: true });
    } finally { await db.$client.end({ timeout: 1 }); }
  }, 120_000);

  realProcessIt("serve the second owner's repository when the older shared App grant is revoked", async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    try {
      const { companyId } = fixture.current;
      await db.update(companies).set({ defaultResponsibleUserId: OWNER }).where(eq(companies.id, companyId));
      await membership(db, OWNER); await membership(db, USER_A); await membership(db, USER_B);
      const input = { companyId, agentId: fixture.current.agentId };
      await db.delete(toolConnections).where(eq(toolConnections.companyId, companyId));
      const older = await sharedApp(db, input, "example-org/app", new Date("2026-01-01"));
      const newer = await sharedApp(db, input, "second-org/app", new Date("2026-02-01"));
      await connections(db).revokeConnectionGrant(older.connectionId, older.id);
      const selection = await resolveManagedGitHubIdentitySelection(db, companyId, {
        agentId: input.agentId, responsibleUserId: USER_A,
      });
      expect(selection.grant).toBeUndefined();
      expect(selection.error).toBeTruthy();
      const issueId = await seedIssue(db, USER_A);
      const root = await mkdtemp(join(tmpdir(), "github-grant-probe-"));
      const outFile = join(root, "probe.json");
      await runHeartbeat(db, issueId, {
        mode: "probe", outFile, ghArgs: ["api", "repos/second-org/app/pulls"],
      });
      const probe = readProbe(outFile);
      expect(probe.ghPath).toMatch(/(?:^|\/)github\/|paperclip-github-runtime\/native-github-/);
      expect(probe.stdout).toContain(`token=[${newer.token}]`);
      await rm(root, { recursive: true, force: true });
    } finally { await db.$client.end({ timeout: 1 }); }
  }, 120_000);

  realProcessIt("serve a personal grant after a Steer identity change is accepted", async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    try {
      const { companyId } = fixture.current;
      await db.update(companies).set({ defaultResponsibleUserId: OWNER }).where(eq(companies.id, companyId));
      await membership(db, OWNER); await membership(db, USER_A); await membership(db, USER_B);
      await configuredConnection(db);
      const input = { companyId, agentId: fixture.current.agentId };
      const personal = await credentials.grant({ ...input, runId: randomUUID(), issueId: randomUUID() } as never, USER_B);
      expect(personal.id).toBeTruthy();
      await secretService(db).rotate(personal.secretId, { value: `personal-token-${USER_B}` });
      const issueId = await seedIssue(db, USER_A);
      const root = await mkdtemp(join(tmpdir(), "github-grant-probe-"));
      const beforeFile = join(root, "before.json");
      const afterFile = join(root, "after.json");
      const readyFile = join(root, "ready");
      const goFile = join(root, "go");
      const doneFile = join(root, "done");
      const runPromise = runHeartbeat(db, issueId, {
        mode: "steer", outFile: join(root, "unused.json"), beforeFile, afterFile, readyFile, goFile, doneFile,
        ghArgs: ["api", "repos/example-org/app"],
      });
      await vi.waitFor(() => expect(existsSync(readyFile)).toBe(true), { timeout: 60_000 });
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId)).limit(1);
      expect(run?.status).toBe("running");
      const commentId = randomUUID();
      await db.insert(issueComments).values({
        id: commentId, companyId, issueId, authorUserId: USER_B, body: "Use my personal GitHub grant",
      });
      const pending = await reserveSteeredIdentity(db, { companyId, runId: run!.id, issueId, messageId: commentId });
      expect(pending).toBeTruthy();
      await reconcileSteeredIdentity(db, pending!);
      await writeFile(goFile, "go");
      await runPromise;
      await vi.waitFor(() => expect(existsSync(doneFile)).toBe(true), { timeout: 30_000 });
      const before = readProbe(beforeFile);
      const after = readProbe(afterFile);
      expect(before.stdout).toContain("token=[]");
      expect(after.stdout).toContain(`token=[personal-token-${USER_B}]`);
      await rm(root, { recursive: true, force: true });
    } finally { await db.$client.end({ timeout: 1 }); }
  }, 150_000);
  realProcessIt("ungranted idle run makes 0 bridge polls while a granted run polls", async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    try {
      const binding = await seedRun(db);
      const { connectionId } = await configuredConnection(db);
      const ungranted = await openAccess(db, binding);
      try {
        expect((await ungranted.gh()).stdout).toContain("token=[]");
        const idle = { bridgeStarted: ungranted.bridgeStarted(), polls: ungranted.polls() };
        await ungranted.close();
        await dedicatedGrant(db, connectionId, "granted-token");
        const granted = await openAccess(db, binding);
        try {
          await waitForCondition("the granted run's bridge to poll", () => granted.polls() >= 3, 20_000);
          expect((await granted.gh()).stdout).toContain("token=[granted-token]");
          expect(idle).toEqual({ bridgeStarted: false, polls: 0 });
          console.log("POLL_COUNTS", JSON.stringify({ grantedPolls: granted.polls(), ungrantedPolls: idle.polls }));
        } finally { await granted.close(); }
      } finally { await ungranted.close(); }
    } finally { await db.$client.end({ timeout: 1 }); }
  }, 120_000);

  realProcessIt("the provider's process gets the GitHub launchers beside the company's observability settings", async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    try {
      const { companyId } = fixture.current;
      await db.update(companies).set({ defaultResponsibleUserId: OWNER }).where(eq(companies.id, companyId));
      await membership(db, OWNER); await membership(db, USER_A); await membership(db, USER_B);
      await configuredConnection(db);
      await db.update(connectionGrants).set({ status: "revoked" }).where(eq(connectionGrants.companyId, companyId));
      const observation = {
        companyId, revision: randomUUID(), enabled: true,
        destination: { provider: "otlp" as const, endpointBaseUrl: "http://127.0.0.1:4318" },
        capture: DEFAULT_AGENT_OBSERVABILITY_CAPTURE,
      };
      await db.insert(companyObservability).values(observation).onConflictDoUpdate({
        target: companyObservability.companyId,
        set: { ...observation, updatedAt: new Date() },
      });
      const issueId = await seedIssue(db, USER_A);
      const root = await mkdtemp(join(tmpdir(), "github-grant-env-"));
      const outFile = join(root, "probe.json");
      const result = await runHeartbeat(db, issueId, { mode: "probe", outFile, ghArgs: ["api", "repos/example-org/app"] });
      const probe = readProbe(outFile);
      expect(result.run, JSON.stringify(result.run)).toBeTruthy();
      expect(probe.environment).toEqual({ OTEL_EXPORTER_OTLP_LOGS_TIMEOUT: "3000", OTEL_EXPORTER_OTLP_TRACES_TIMEOUT: "3000",
        PAPERCLIP_GITHUB_LAUNCHER_DIR: expect.stringMatching(/\S/) });
      expect(probe.GH_CONFIG_DIR).toBeTruthy();
      await rm(root, { recursive: true, force: true });
    } finally { await db.$client.end({ timeout: 1 }); }
  }, 150_000);

  realProcessIt("a grant activated mid-run lets the active run get a token without a new run or Steer", async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    try {
      const binding = await seedRun(db);
      const { connectionId } = await configuredConnection(db);
      const run = await openAccess(db, binding);
      try {
        expect((await run.gh()).stdout).toContain("token=[]");
        expect(run.bridgeStarted()).toBe(false);
        await dedicatedGrant(db, connectionId, "shared-token");
        await run.published();
        expect((await run.gh()).stdout).toContain("token=[shared-token]");
        const [sameRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, binding.issueId));
        expect(sameRun?.id).toBe(binding.runId);
        expect(await db.select().from(issueComments).where(eq(issueComments.issueId, binding.issueId))).toHaveLength(0);
      } finally { await run.close(); }
    } finally { await db.$client.end({ timeout: 1 }); }
  }, 150_000);

  // A second createDb on the same database is what another server process has: its writes reach this one only
  // through PostgreSQL, and here no notice crosses.
  realProcessIt("a grant revoked over another database connection refuses the next operation and ends the started bridge", async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    const elsewhere = createDb(fixture.current.temporary.connectionString);
    try {
      const binding = await seedRun(db);
      const { connectionId } = await configuredConnection(db);
      const grant = await dedicatedGrant(db, connectionId, "revocable-token");
      const run = await openAccess(db, binding);
      try {
        await run.published();
        expect((await run.gh()).stdout).toContain("token=[revocable-token]");
        await connections(elsewhere).revokeConnectionGrant(connectionId, grant.id);
        const refused = await run.gh();
        console.log("REVOKED_NEXT_OPERATION", JSON.stringify({ stdout: refused.stdout.split("\n")[0], stderr: refused.stderr }));
        expect(refused.stdout).toContain("token=[]");
        expect(refused.stderr).toContain("GitHub access unavailable");
        // The refused operation, not a notice, shows this process that its started bridge is out of date.
        await run.withdrawn();
        await waitForCondition("the host to stop polling", async () => {
          const polls = run.polls();
          expect((await run.gh()).stdout).toContain("token=[]");
          return run.polls() === polls;
        });
        // Signed in again, the same run gets a new bridge.
        await dedicatedGrant(db, connectionId, "renewed-token");
        await run.published();
        expect((await run.gh()).stdout).toContain("token=[renewed-token]");
      } finally { await run.close(); }
    } finally { await elsewhere.$client.end({ timeout: 1 }); await db.$client.end({ timeout: 1 }); }
  }, 150_000);

  for (const [what, firstRead] of [
    ["takes longer than the start waits for it", () => new Promise(resolve => setTimeout(resolve, 3_000))],
    ["fails once", async () => { throw new Error("fixture database unavailable"); }],
  ] as const) {
    realProcessIt(`the first command of a granted run has GitHub when the first read of the grant ${what}`, async () => {
      const db = createDb(fixture.current.temporary.connectionString);
      try {
        const binding = await seedRun(db);
        const { connectionId } = await configuredConnection(db);
        await dedicatedGrant(db, connectionId, "first-command-token");
        const run = await openAccess(db, binding, { firstRead });
        try { expect((await run.gh()).stdout).toContain("token=[first-command-token]"); } finally { await run.close(); }
      } finally { await db.$client.end({ timeout: 1 }); }
    }, 150_000);

    realProcessIt(`an ungranted run ends its bridge again when the first read of the grant ${what}`, async () => {
      const db = createDb(fixture.current.temporary.connectionString);
      try {
        const run = await openAccess(db, await seedRun(db), { firstRead });
        try {
          await run.withdrawn();
          await run.quiet();
          expect((await run.gh()).stdout).toContain("token=[]");
        } finally { await run.close(); }
      } finally { await db.$client.end({ timeout: 1 }); }
    }, 150_000);
  }

  realProcessIt("a grant revoked between the session's start and its run ends the bridge without a request", async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    const elsewhere = createDb(fixture.current.temporary.connectionString);
    try {
      const binding = await seedRun(db);
      const { connectionId } = await configuredConnection(db);
      const grant = await dedicatedGrant(db, connectionId, "early-token");
      const run = await openAccess(db, binding, { beforeActivation: () => connections(elsewhere).revokeConnectionGrant(connectionId, grant.id) });
      try {
        await run.withdrawn();
        await run.quiet();
      } finally { await run.close(); }
    } finally { await elsewhere.$client.end({ timeout: 1 }); await db.$client.end({ timeout: 1 }); }
  }, 150_000);

  realProcessIt("a personal grant whose owner becomes a viewer is refused at the next operation and ends the bridge", async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    try {
      const binding = await seedRun(db, USER_B);
      const personal = await credentials.grant(binding as never, USER_B);
      await secretService(db).rotate(personal.secretId, { value: "member-token" });
      const run = await openAccess(db, binding);
      const members = and(eq(companyMemberships.companyId, binding.companyId), eq(companyMemberships.principalId, USER_B));
      try {
        await run.published();
        expect((await run.gh()).stdout).toContain("token=[member-token]");
        const [member] = await db.select().from(companyMemberships).where(members);
        await accessService(db).updateMember(binding.companyId, member!.id, { membershipRole: "viewer" });
        expect((await run.gh()).stdout).toContain("token=[]");
        await run.withdrawn();
        await run.quiet();
        expect(await db.select({ status: connectionGrants.status }).from(connectionGrants).where(eq(connectionGrants.id, personal.id))).toEqual([{ status: "active" }]);
      } finally {
        await run.close();
        await db.update(companyMemberships).set({ membershipRole: "member" }).where(members);
      }
    } finally { await db.$client.end({ timeout: 1 }); }
  }, 150_000);

  realProcessIt("a run whose only grant is a shared GitHub App gets the App's token", async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    try {
      const binding = await seedRun(db);
      const app = await sharedApp(db, binding, "example-org/app", new Date("2026-01-01"));
      const run = await openAccess(db, binding);
      try {
        expect((await run.gh()).stdout).toContain(`token=[${app.token}]`);
      } finally { await run.close(); }
    } finally { await db.$client.end({ timeout: 1 }); }
  }, 150_000);

  realProcessIt("a grant moved to another App installation serves only the new installation at the next operation", async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    const elsewhere = createDb(fixture.current.temporary.connectionString);
    try {
      const binding = await seedRun(db);
      const app = await sharedApp(db, binding, "example-org/app", new Date("2026-01-01"));
      const run = await openAccess(db, binding);
      try {
        await run.published();
        expect((await run.gh()).stdout).toContain(`token=[${app.token}]`);
        gitHub.installations.set("2002", "example-org");
        await connections(elsewhere).updateConnection(app.connectionId, { config: appConfig("2002", "example-org/app") });
        expect((await run.gh()).stdout).toContain("token=[installation-token-2002]");
        // Moved to an installation of another owner, the grant no longer covers this repository: no token at all.
        gitHub.installations.set("3003", "second-org");
        await connections(elsewhere).updateConnection(app.connectionId, { config: appConfig("3003", "second-org/app") });
        expect((await run.gh()).stdout).toContain("token=[]");
        expect((await run.gh("second-org/app")).stdout).toContain("token=[installation-token-3003]");
      } finally { await run.close(); }
    } finally { await elsewhere.$client.end({ timeout: 1 }); await db.$client.end({ timeout: 1 }); }
  }, 150_000);

  for (const fallbackUnavailable of [false, true]) {
    realProcessIt(`an idle bridge woken by a grant tries the file bridge once after HTTP/2 is lost (file bridge ${fallbackUnavailable ? "refused" : "works"})`, async () => {
      const db = createDb(fixture.current.temporary.connectionString);
      try {
        const binding = await seedRun(db);
        const { connectionId } = await configuredConnection(db);
        const run = await openAccess(db, binding, { duplex: { fallbackUnavailable } });
        try {
          expect((await run.gh()).stdout).toContain("token=[]");
          expect(run.started).toEqual([]);
          expect(run.access.ready).toBe(true);
          await dedicatedGrant(db, connectionId, "fallback-token");
          if (fallbackUnavailable) {
            // Like a failed start at session creation: anonymous now, and the next run gets a new session.
            await waitForCondition("both transports to fail", () => run.started.length > 1 && !run.access.ready, 20_000);
            expect((await run.gh()).stdout).toContain("token=[]");
            expect(run.started).toEqual(["http2_v1", "refused"]);
          } else {
            await waitForCondition("the file bridge to serve", async () => (await run.gh()).stdout.includes("token=[fallback-token]"), 30_000);
            expect(run.started).toEqual(["http2_v1", "queue_v1"]);
            expect(run.access.ready).toBe(true);
          }
        } finally { await run.close(); }
      } finally { await db.$client.end({ timeout: 1 }); }
    }, 150_000);
  }

  realProcessIt("a grant activated in another server process wakes the idle bridge", async () => {
    const url = fixture.current.temporary.connectionString;
    const db = createDb(url);
    // What a server does at startup when its database work crosses processes.
    const coordinator = createDeliveryWorkCoordinator({
      owner: db, crossProcessQueues: true, canRun: () => true, onError: error => { throw error; },
    });
    const stopListening = await startCrossProcessWork(db, url);
    try {
      const binding = await seedRun(db);
      const { connectionId } = await configuredConnection(db);
      // The person signed in before; the other process makes that sign-in the agent's active grant again.
      const grant = await dedicatedGrant(db, connectionId, "elsewhere-token");
      await connections(db).revokeConnectionGrant(connectionId, grant.id);
      const run = await openAccess(db, binding);
      try {
        expect((await run.gh()).stdout).toContain("token=[]");
        expect(run.bridgeStarted()).toBe(false);
        // The database address may hold a login: it goes through a pipe, and a failure is reported without the child's words.
        const child = promisify(execFile)(process.execPath, ["--import", "tsx", "--input-type=module", "-e", `
          import { text } from "node:stream/consumers";
          import { createDb, toolConnections } from "@paperclipai/db";
          import { eq } from "drizzle-orm";
          const { createDeliveryWorkCoordinator } = await import("./src/services/delivery-work-coordinator.ts");
          const { startCrossProcessWork } = await import("./src/services/cross-process-work.ts");
          const { createAgentGrantStore } = await import("./src/services/tool-access/connections/agent-grant.ts");
          const { url, companyId, agentId, connectionId, credentialSecretRefs } = JSON.parse(await text(process.stdin));
          const db = createDb(url);
          const coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: true, canRun: () => true, onError: error => { throw error; } });
          const stop = await startCrossProcessWork(db, url);
          const [connection] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
          const { current } = await createAgentGrantStore(db).upsertConnectAgentGrant({ companyId, connection, subjectAgentId: agentId, credentialSecretRefs });
          console.log("ACTIVATED " + current.id + " by " + process.pid);
          await stop(); await coordinator.stop(); await db.$client.end({ timeout: 1 });
        `], { cwd: resolve(import.meta.dirname, "../.."), env: process.env, timeout: 90_000 });
        child.child.stdin?.on("error", () => undefined);
        child.child.stdin?.end(JSON.stringify({ url, companyId: binding.companyId, agentId: binding.agentId, connectionId, credentialSecretRefs: grant.credentialSecretRefs }));
        const { stdout } = await child.catch(() => { throw new Error("The second server process did not activate the grant"); });
        expect(stdout).toContain(`ACTIVATED ${grant.id} by `);
        expect(stdout).not.toContain(`by ${process.pid}`);
        await run.published();
        expect((await run.gh()).stdout).toContain("token=[elsewhere-token]");
      } finally { await run.close(); }
    } finally {
      await stopListening();
      await coordinator.stop();
      await db.$client.end({ timeout: 1 });
    }
  }, 150_000);

  for (const granted of [true, false]) {
    realProcessIt(`a command during a pending Steer waits for its acceptance, and ${granted ? "gets the new person's grant" : "the bridge ends when that person has none"}`, async () => {
      const db = createDb(fixture.current.temporary.connectionString);
      try {
        const binding = await seedRun(db);
        if (granted) {
          const personal = await credentials.grant(binding as never, USER_B);
          await secretService(db).rotate(personal.secretId, { value: "steered-token" });
        }
        const commentId = randomUUID();
        await db.insert(issueComments).values({
          id: commentId, companyId: binding.companyId, issueId: binding.issueId, authorUserId: USER_B, body: "Use my GitHub",
        });
        const pending = await reserveSteeredIdentity(db, { companyId: binding.companyId, runId: binding.runId, issueId: binding.issueId, messageId: commentId });
        const run = await openAccess(db, binding);
        try {
          let answered = false;
          const first = run.gh().finally(() => { answered = true; });
          await run.published();
          await new Promise(resolve => setTimeout(resolve, 750));
          expect(answered).toBe(false);
          await reconcileSteeredIdentity(db, pending!);
          expect((await first).stdout).toContain(granted ? "token=[steered-token]" : "token=[]");
          if (granted) expect((await run.gh()).stdout).toContain("token=[steered-token]");
          else { await run.withdrawn(); await run.quiet(); }
        } finally { await run.close(); }
      } finally { await db.$client.end({ timeout: 1 }); }
    }, 150_000);
  }

  /** Holds whoever passes it from `close` to `open`. */
  function gate() {
    let open = () => {}, held = 0, wait: Promise<void> | undefined;
    return { close: () => { wait = new Promise(resolve => { open = resolve; }); }, open: () => { open(); wait = undefined; },
      pass: async () => { if (wait) { held++; await wait; } }, held: () => held };
  }

  for (const early of [false, true]) {
    realProcessIt(`a run that starts while the file bridge replaces a lost HTTP/2 one has one bridge, and it ends with the session (${early ? "closed during the change" : "closed after a request"})`, async () => {
      const db = createDb(fixture.current.temporary.connectionString);
      const change = gate();
      try {
        const binding = await seedRun(db);
        const { connectionId } = await configuredConnection(db);
        await dedicatedGrant(db, connectionId, "changing-token");
        change.close();
        const run = await openAccess(db, binding, { duplex: {}, fileBridge: change.pass,
          beforeActivation: () => waitForCondition("the file bridge to be asked for", () => change.held() === 1, 30_000) });
        try {
          // The session's own read, and the one behind the activation.
          await waitForCondition("the run's read of its grant", () => run.answered() >= 2);
          await new Promise(resolve => setImmediate(resolve));
          if (early) {
            const closed = run.close({ keepRoot: true });
            change.open();
            await closed;
          } else {
            change.open();
            await run.published();
            expect((await run.gh()).stdout).toContain("token=[changing-token]");
            await run.close({ keepRoot: true });
          }
          expect(run.started).toEqual(["http2_v1", "queue_v1"]);
          await run.quiet();
        } finally { change.open(); await run.close(); }
      } finally { change.open(); await db.$client.end({ timeout: 1 }); }
    }, 150_000);
  }

  for (const at of ["waiting", "writing"] as const) {
    realProcessIt(`a withdrawal that is slow ${at === "waiting" ? "before" : "within"} its write leaves the successor's launchers as they are`, async () => {
      const db = createDb(fixture.current.temporary.connectionString);
      const write = gate();
      try {
        const binding = await seedRun(db);
        const { connectionId } = await configuredConnection(db);
        const first = await dedicatedGrant(db, connectionId, "first-token");
        const launcherKey = randomUUID();
        const superseded = await openAccess(db, binding, { launcherKey, launcherWrite: { at, pass: write.pass } });
        let successor: Awaited<ReturnType<typeof openAccess>> | undefined;
        try {
          await superseded.published();
          expect((await superseded.gh()).stdout).toContain("token=[first-token]");
          write.close();
          await connections(db).revokeConnectionGrant(connectionId, first.id);
          await waitForCondition("the withdrawal to reach its write", () => write.held() === 1);
          await dedicatedGrant(db, connectionId, "successor-token");
          const opening = openAccess(db, binding, { launcherKey, root: superseded.root });
          // The successor either works by now, or it waits for the write that is in progress.
          const working = opening.then(async access => { await access.published(); return access.gh(); });
          await Promise.race([working, new Promise(resolve => setTimeout(resolve, 4_000))]);
          write.open();
          successor = await opening;
          expect((await working).stdout).toContain("token=[successor-token]");
          await superseded.close({ keepRoot: true });
          expect((await successor.gh()).stdout).toContain("token=[successor-token]");
        } finally { write.open(); await superseded.close({ keepRoot: true }); await successor?.close(); }
      } finally { await db.$client.end({ timeout: 1 }); }
    }, 150_000);
  }

  realProcessIt("a superseded idle session does not take back or remove its successor's launchers", async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    try {
      const binding = await seedRun(db);
      const { connectionId } = await configuredConnection(db);
      const launcherKey = randomUUID();
      const superseded = await openAccess(db, binding, { launcherKey });
      const successor = await openAccess(db, binding, { launcherKey, root: superseded.root });
      try {
        await dedicatedGrant(db, connectionId, "successor-token");
        await successor.published();
        await superseded.close({ keepRoot: true });
        expect((await successor.gh()).stdout).toContain("token=[successor-token]");
        expect(superseded.started).toEqual([]);
      } finally { await superseded.close({ keepRoot: true }); await successor.close(); }
    } finally { await db.$client.end({ timeout: 1 }); }
  }, 150_000);
});
