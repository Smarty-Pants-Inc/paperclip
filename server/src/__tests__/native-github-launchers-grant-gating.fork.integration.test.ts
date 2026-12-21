import { randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { eq } from "drizzle-orm";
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
import { createAgentGrantStore } from "../services/tool-access/connections/agent-grant.js";
import { registerAssignedMcpGateway } from "../services/native-runtime/assigned-mcp-tools.js";
import { githubCredentialsFixture } from "./helpers/github-credentials-fixture.js";
import { createTestToolGatewayService } from "./helpers/tool-gateway-service-harness.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, waitForCondition } from "./helpers/native-restart.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createNativeGitHubAccess } from "../services/native-runtime/native-github-access.js";
import { initializeRunIdentity, reconcileSteeredIdentity, reserveSteeredIdentity } from "../services/run-identity.js";

const vault = vi.hoisted(() => ({
  installations: new Map<string, { account: { login: string }; repository_selection: "all" | "selected" }>(),
  resolveUserSecretValue: vi.fn(async (_company: string, input: { responsibleUserId: string }) => ({
    value: `personal-token-${input.responsibleUserId}`,
  })),
  resolveSecretValue: vi.fn(async () => "shared-token"),
}));
const runnerHooks = vi.hoisted(() => ({
  execute: null as null | ((input: any, callActual: (input: any) => Promise<any>) => Promise<any>),
  transport: null as null | ((options: any, actual: typeof createRunnerdCodexTransport) => any),
}));
vi.mock("../services/secrets.js", async (original) => {
  const actual = await original<typeof import("../services/secrets.js")>();
  return {
    ...actual,
    secretService: (db: Parameters<typeof actual.secretService>[0]) => ({
      ...actual.secretService(db),
      resolveSecretValue: vault.resolveSecretValue,
      resolveUserSecretValue: vault.resolveUserSecretValue,
    }),
  };
});
vi.mock("../vendor/paperclip-runner/index.js", async (original) => {
  const actual = await original<typeof import("../vendor/paperclip-runner/index.js")>();
  return {
    ...actual,
    createRunnerdCodexTransport: (options: Parameters<typeof actual.createRunnerdCodexTransport>[0]) =>
      runnerHooks.transport ? runnerHooks.transport(options, actual.createRunnerdCodexTransport) : actual.createRunnerdCodexTransport(options),
  };
});
vi.mock("../services/native-runtime/native-session-executor.js", async (original) => {
  const actual = await original<typeof import("../services/native-runtime/native-session-executor.js")>();
  return {
    ...actual,
    executePaperclipNativeSession: (input: Parameters<typeof actual.executePaperclipNativeSession>[0]) =>
      runnerHooks.execute ? runnerHooks.execute(input, actual.executePaperclipNativeSession) : actual.executePaperclipNativeSession(input),
  };
});
vi.mock("../services/github-app-credentials.js", async (original) => ({
  ...await original<typeof import("../services/github-app-credentials.js")>(),
  resolveGitHubAppCredential: vi.fn(async (_db, connection: { id: string }) => ({
    token: `app-token-${connection.id}`, expiresAt: Date.now() + 3_600_000,
  })),
  resolveGitHubAppInstallation: vi.fn(async (_db, connection: { id: string }) => vault.installations.get(connection.id)),
}));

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

  async function sharedApp(db: ReturnType<typeof createDb>, input: { companyId: string; agentId: string },
    repositories: string, createdAt: Date) {
    // The fixture's grant() takes a seed()-shaped input (UUID-typed ids); it reads only companyId and agentId, so the run and task ids are fresh.
    const seeded = { ...input, runId: randomUUID(), issueId: randomUUID() } as Parameters<typeof credentials.grant>[0];
    const selected = await credentials.grant(seeded, "App", true);
    vault.installations.set(selected.connectionId, {
      account: { login: repositories.trim().split("/")[0]! }, repository_selection: "all",
    });
    await db.update(toolConnections).set({
      credentialPolicy: "shared", createdAt,
      config: { sourceTemplateKey: "github", connectionMethodKey: "app-installation", methodConfig: { repositories } },
    }).where(eq(toolConnections.id, selected.connectionId));
    await db.update(connectionGrants).set({
      kind: "organization", subjectAgentId: null, providerTenant: {},
      credentialSecretRefs: [{ secretId: selected.secretId, configPath: "credentials.privateKey", versionSelector: "latest" }],
    }).where(eq(connectionGrants.id, selected.id));
    await db.update(toolConnectionInstalls).set({ targetType: "company", targetId: input.companyId })
      .where(eq(toolConnectionInstalls.connectionId, selected.connectionId));
    return selected;
  }

  // Imported lazily after mocks are registered.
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
    observedEnvironment?: Record<string, string>;
    callerEnvironmentReference?: Record<string, string>;
    callerEnvironmentSnapshot?: Record<string, string>;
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
      return {
        run, root, transports, heartbeat,
        observedEnvironment: harness.observedEnvironment,
        callerEnvironmentReference: harness.callerEnvironmentReference,
        callerEnvironmentSnapshot: harness.callerEnvironmentSnapshot,
      };
    } finally {
      for (const bundle of transports.splice(0)) await bundle.transport.close().catch(() => undefined);
      if (activeHarness === harness) activeHarness = undefined;
      await rm(root, { recursive: true, force: true });
    }
  }

  runnerHooks.execute = (input, callActual) => {
    const harness = activeHarness;
    if (harness && input?.runnerEnvironment && !harness.callerEnvironmentSnapshot) {
      harness.callerEnvironmentReference = input.runnerEnvironment;
      harness.callerEnvironmentSnapshot = { ...input.runnerEnvironment };
    }
    return callActual(input);
  };
  runnerHooks.transport = (options, actual) => {
    const harness = activeHarness;
    const runId = options?.prpIdentity?.runId;
    if (!harness || !runId) return actual(options);
    if (!harness.observedEnvironment) harness.observedEnvironment = { ...(options.environment ?? {}) };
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

  beforeAll(() => {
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
      const older = await sharedApp(db, input, "example-org/app", new Date("2026-01-01"));
      const newer = await sharedApp(db, input, "second-org/app", new Date("2026-02-01"));
      await db.update(connectionGrants).set({ status: "revoked" }).where(eq(connectionGrants.id, older.id));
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
      expect(probe.stdout).toContain(`token=[app-token-${newer.connectionId}]`);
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
      const actualSecrets = await vi.importActual<typeof import("../services/secrets.js")>("../services/secrets.js");
      await actualSecrets.secretService(db).rotate(personal.secretId, { value: `personal-token-${USER_B}` });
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
    const open = async (live: boolean) => {
      const root = await mkdtemp(join(tmpdir(), "github-poll-probe-"));
      const commands: string[] = [];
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
      const scope = { companyId: fixture.current.companyId, agentId: fixture.current.agentId, issueId: randomUUID() };
      const target = {
        kind: "remote" as const, transport: "sandbox" as const, environmentId: randomUUID(), leaseId: randomUUID(),
        providerKey: "fixture", remoteCwd: root, streamRunLogs: false,
        effectiveCapabilities: {
          reusableLeases: true, nativeSyncIn: false, nativeSyncOut: false, persistentProcessSessions: false,
          independentControlCommands: true, incrementalSessionOutput: false, concurrentSyncOperations: false,
          duplexCommandStream: false, runnerWebSocketIngress: false,
        },
        sandboxLeaseAcquisition: { outcome: "created", providerLeaseId: "fixture-sandbox" },
        runner,
      };
      const access = await createNativeGitHubAccess({
        scope, target: target as never, cwd: root, env: { PATH: process.env.PATH ?? "/usr/bin:/bin" },
        resolveCredentials: async () => ({ status: "available", env: { GH_TOKEN: "granted-token" } }),
        hasLiveGitHubGrant: async () => live,
        launcherKey: randomUUID(), onLog: async () => undefined,
      });
      const release = access.activate({ ...scope, runId: randomUUID() });
      const polls = () => commands.filter(command =>
        command.includes("paperclip-bridge/queue/requests") && command.includes('basename "$file"')).length;
      const bridgeStarted = () => commands.some(command =>
        command.includes("paperclip-bridge") && command.includes("ready.json"));
      return { root, access, release, polls, bridgeStarted };
    };
    const granted = await open(true);
    const ungranted = await open(false);
    try {
      await vi.waitFor(() => expect(granted.polls()).toBeGreaterThanOrEqual(3), { timeout: 20_000 });
      expect(granted.bridgeStarted()).toBe(true);
      expect(ungranted.bridgeStarted()).toBe(false);
      expect(ungranted.polls()).toBe(0);
      console.log("POLL_COUNTS", JSON.stringify({ grantedPolls: granted.polls(), ungrantedPolls: ungranted.polls() }));
    } finally {
      granted.release(); ungranted.release();
      await Promise.allSettled([granted.access.stop(), ungranted.access.stop()]);
      await Promise.allSettled([rm(granted.root, { recursive: true, force: true }), rm(ungranted.root, { recursive: true, force: true })]);
    }
  }, 120_000);

  realProcessIt("setup keeps the caller runnerEnvironment unchanged and the Runner request carries observability and GitHub keys", async () => {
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
      const caller = result.callerEnvironmentReference!;
      const snapshot = result.callerEnvironmentSnapshot!;
      const observed = result.observedEnvironment!;
      expect(result.run, JSON.stringify(result.run)).toBeTruthy();
      expect(caller).toBeTruthy();
      expect(Object.keys(caller).sort()).toEqual(Object.keys(snapshot).sort());
      expect({ ...caller }).toEqual(snapshot);
      expect(snapshot.OTEL_EXPORTER_OTLP_LOGS_TIMEOUT).toBeUndefined();
      expect(snapshot.PAPERCLIP_GITHUB_LAUNCHER_DIR).toBeUndefined();
      expect(observed.OTEL_EXPORTER_OTLP_LOGS_TIMEOUT).toBe("3000");
      expect(observed.OTEL_EXPORTER_OTLP_TRACES_TIMEOUT).toBe("3000");
      expect(observed.PAPERCLIP_GITHUB_LAUNCHER_DIR).toBeTruthy();
      expect(observed.GH_CONFIG_DIR).toBeTruthy();
      await rm(root, { recursive: true, force: true });
    } finally { await db.$client.end({ timeout: 1 }); }
  }, 150_000);

  realProcessIt("a grant activated mid-run lets the active run get a token without a new run or Steer", async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    try {
      const { companyId, agentId } = fixture.current;
      await db.update(companies).set({ defaultResponsibleUserId: OWNER }).where(eq(companies.id, companyId));
      await membership(db, OWNER); await membership(db, USER_A); await membership(db, USER_B);
      await db.update(connectionGrants).set({ status: "revoked" }).where(eq(connectionGrants.companyId, companyId));
      const { connectionId } = await configuredConnection(db);
      const issueId = await seedIssue(db, USER_A);
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({
        id: runId, companyId, agentId, issueId, status: "running", contextSnapshot: { issueId },
      });
      await initializeRunIdentity(db, { companyId, runId, issueId, responsibleUserId: USER_A, cause: "instruction" });
      const root = await mkdtemp(join(tmpdir(), "github-grant-live-"));
      const commands: string[] = [];
      const target = remoteTarget(root, commands);
      const access = await createNativeGitHubAccess({
        scope: { companyId, agentId, issueId, runId },
        target: target as never,
        cwd: root,
        env: { PATH: process.env.PATH ?? "/usr/bin:/bin" },
        resolveCredentials: binding => resolveGitHubOperationCredentials(db, binding),
        hasLiveGitHubGrant: (binding, responsibleUserId) => runHasLiveGitHubGrant(db, { ...binding, responsibleUserId }),
        launcherKey: randomUUID(),
        onLog: async () => undefined,
      });
      const release = access.activate({ companyId, agentId, issueId, runId });
      try {
        const before = await runLauncherGh(root, access.env, ["api", "repos/example-org/app"]);
        expect(before.stdout).toContain("token=[]");
        expect(commands.some(command => command.includes("paperclip-bridge") && command.includes("ready.json"))).toBe(false);

        const secretId = randomUUID();
        await db.insert(companySecrets).values({
          id: secretId, companyId, key: secretId, name: "Test GitHub token", scope: "company",
        });
        const actualSecrets = await vi.importActual<typeof import("../services/secrets.js")>("../services/secrets.js");
        await actualSecrets.secretService(db).rotate(secretId, { value: "shared-token" });
        const [connection] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
        const { current } = await createAgentGrantStore(db).upsertConnectAgentGrant({
          companyId,
          connection: connection!,
          subjectAgentId: agentId,
          credentialSecretRefs: [{ secretId, configPath: "oauth.access_token", versionSelector: "latest" }],
        });
        await db.update(connectionGrants).set({
          providerTenant: { github: { userId: USER_A, login: USER_A, installationCount: 1, repositoryCount: 1,
            repositorySelection: "selected", installationIds: ["1"], installationOwnerLogins: [USER_A] } },
        }).where(eq(connectionGrants.id, current.id));

        const launcherDirectory = access.env.PAPERCLIP_GITHUB_LAUNCHER_DIR!;
        await waitForCondition("lazy GitHub transport to publish its broker", () => {
          try {
            const broker = JSON.parse(readFileSync(join(launcherDirectory, "broker.json"), "utf8"));
            return Boolean(broker.url && broker.token);
          } catch { return false; }
        }, 20_000);
        const after = await runLauncherGh(root, access.env, ["api", "repos/example-org/app"]);
        expect(after.stdout).toContain("token=[shared-token]");
        const [sameRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
        expect(sameRun?.id).toBe(runId);
        const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
        expect(comments).toHaveLength(0);
      } finally {
        release();
        await access.stop();
        await rm(root, { recursive: true, force: true });
      }
    } finally { await db.$client.end({ timeout: 1 }); }
  }, 150_000);

});
