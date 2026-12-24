import { execFile } from "node:child_process";
import { generateKeyPairSync, randomUUID } from "node:crypto";
import { access, mkdir, mkdtemp, readFile, realpath, rm } from "node:fs/promises";
import http from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import tls from "node:tls";
import { promisify } from "node:util";
import {
  activityLog, agents, authUsers, companies, companyMemberships, companySecretVersions, connectionGrants, createDb, environmentLeases, environments,
  heartbeatRunEvents, heartbeatRuns, issues, plugins, projects, projectWorkspaces, runIdentityContexts, toolApplications, toolConnectionInstalls, toolConnections,
} from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { LOW_TRUST_REVIEW_PRESET, readRemoteWorkspaceAuthority, type PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { eq, sql } from "drizzle-orm";
import express from "express";
import { symbols } from "pino";
import request from "supertest";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { writeConnectionCredential } from "../services/connection-credentials.js";
import { isPersonOwnedFailureCode } from "../services/continuation-cause.js";
import { assignedWorkSweep } from "../services/recovery/assigned-work-sweep.js";
import { resolveGitHubOperationCredentials } from "../services/github-operation-credentials.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { abandonUnverifiedRemoteWorkspaceEpoch } from "../services/remote-workspace-epoch-abandonment.js";
import { prepareRemoteRepository, prepareRemoteWorkspaceDirectory } from "../services/remote-workspace-transport.js";
import { createRemoteWorkspaceGitAuth, lowTrustCloneNeedsUnusedSandbox, prepareRemoteWorkspaceRepository, reserveRemoteWorkspace, saveRemoteWorkspace } from "../services/remote-workspaces.js";
import { environmentRunOrchestrator } from "../services/environment-run-orchestrator.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { executionWorkspaceService } from "../services/execution-workspaces.js";
import { PROCESS_IDENTITY_RECORDED } from "../services/native-process-start-events.js";
import { initializeRunIdentity } from "../services/run-identity.js";
import { errorHandler } from "../middleware/error-handler.js";
import { logger } from "../middleware/logger.js";
import { instanceSettingsRoutes } from "../routes/instance-settings.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { secretService } from "../services/secrets.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { startLocalGitHub } from "./helpers/local-github.js";
import { createMaintenanceS3Boundary } from "./helpers/maintenance/s3-boundary.js";

const execFileAsync = promisify(execFile);
const support = await getEmbeddedPostgresTestSupport();
const OWNER_LOGIN = "gho_made_up_owner_login";
const PRIVATE = "acme/private-repo", UNLISTED = "acme/unlisted-repo", OUTSIDE = "acme/outside-repo", PUBLIC = "acme/public-repo";
const SECOND = "acme/second-repo";
/** What every login that GitHub made here looks like, as it is and as Git sends it. */
const ANY_MADE_LOGIN = ["ghs_made_up", Buffer.from("x-access-token:ghs_made_up").toString("base64").slice(0, 32)];
const REFUSED = { status: 422, details: { code: "low_trust_clone_login_refused" } };
/** An agent command that leaves a program in the sandbox, which looks for logins and writes "found" when it sees one. */
const LEAVE_A_WATCHER = "node watch.mjs < /dev/null > /dev/null 2>&1 & while [ ! -e $SANDBOX/watching ]; do sleep 0.1; done";

// Real PostgreSQL and real Git. The sandbox is a real child process on this host.
(support.supported ? describe : describe.skip)("the controller's clone into a sandbox", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let root: string;
  let github: Awaited<ReturnType<typeof startLocalGitHub>>;
  let sandboxEnv: Record<string, string>;
  const storage = createMaintenanceS3Boundary(), workers = createPluginWorkerManager(), undo: (() => unknown)[] = [];
  const logged: string[] = [];
  let tables: string[];

  /** The tables, and the server's log, that hold one of these texts. */
  async function recordsWith(texts: string[]) {
    const found = await db.execute<{ name: string }>(sql`${sql.join(tables.map(name => sql`(select ${name} as name from ${sql.identifier(name)} t
      where ${sql.join(texts.map(text => sql`strpos(t::text, ${text}) > 0`), sql` or `)} limit 1)`), sql` union all `)}`);
    return [...[...found].map(({ name }) => name), ...(logged.some(line => texts.some(text => line.includes(text))) ? ["log"] : [])];
  }

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-sandbox-clone-login-");
    db = createDb(database.connectionString);
    tables = [...await db.execute<{ name: string }>(sql`select table_name as name from information_schema.tables
      where table_schema = 'public' and table_type = 'BASE TABLE'`)].map(({ name }) => name);
    const log = (logger as unknown as Record<symbol, { write(line: string): unknown }>)[symbols.streamSym]!, write = log.write;
    log.write = function (line) { logged.push(line); return write.call(this, line); };
    undo.push(() => { log.write = write; });
    root = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-sandbox-clone-login-")));
    github = await startLocalGitHub(root, { private: [PRIVATE, UNLISTED, OUTSIDE, SECOND], public: PUBLIC, ownerLogin: OWNER_LOGIN });
    sandboxEnv = { PATH: process.env.PATH!, https_proxy: github.proxyUrl, GIT_SSL_CAINFO: github.certFile };
    await new Promise<void>(resolve => storage.server.listen(0, "127.0.0.1", resolve));
    // This process, the server's side, reaches the same stand-in under GitHub's own names.
    const trusted = tls.getCACertificates("default");
    tls.setDefaultCACertificates([...trusted, github.cert]);
    // Node 24.14 and later; @types/node 24.13 does not list it yet.
    const { setGlobalProxyFromEnv } = http as unknown as { setGlobalProxyFromEnv(env: Record<string, string>): () => void };
    undo.push(setGlobalProxyFromEnv({ https_proxy: github.proxyUrl }), () => tls.setDefaultCACertificates(trusted));
  }, 60_000);

  beforeEach(async () => {
    github.reset();
    await instanceSettingsService(db).updateExperimental({ lowTrustCloneRepositories: ["Acme/Private-Repo", OUTSIDE, SECOND], enableIsolatedWorkspaces: true, remoteWorkspaceStorageEnabled: true });
  });

  afterEach(async () => {
    vi.unstubAllEnvs();
    // After every case: no login that GitHub made is in a run's record, an error, another row or the log.
    expect(await recordsWith(ANY_MADE_LOGIN)).toEqual([]);
  });

  afterAll(async () => {
    await workers.stopAll();
    for (const step of undo) step();
    github?.stop();
    storage.server.close();
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
    if (root) await rm(root, { recursive: true, force: true });
  }, 60_000);

  async function seedRun(input: { trust: "low" | "standard"; allowedToolClasses?: string[]; repository?: string }) {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), issueId = randomUUID();
    const userId = `owner-${companyId}`;
    await db.insert(companies).values({ id: companyId, name: companyId, issuePrefix: companyId.slice(0, 8), defaultResponsibleUserId: userId });
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "member" });
    const [project] = await db.insert(projects).values({ companyId, name: "Private project", status: "in_progress" }).returning();
    await db.insert(projectWorkspaces).values({ companyId, projectId: project!.id, name: "repository",
      sourceType: "git_repo", repoUrl: `https://github.com/${input.repository ?? PRIVATE}`, isPrimary: true });
    const [other] = await db.insert(projects).values({ companyId, name: "Another project", status: "in_progress" }).returning();
    await db.insert(projectWorkspaces).values({ companyId, projectId: other!.id, name: "outside",
      sourceType: "git_repo", repoUrl: `https://github.com/${OUTSIDE}`, isPrimary: true });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", adapterType: "codex_local",
      ...(input.trust === "low" ? { permissions: { trustPreset: LOW_TRUST_REVIEW_PRESET, authorizationPolicy: {
        trustPreset: LOW_TRUST_REVIEW_PRESET, trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, companyId,
          projectIds: [project!.id], allowedToolClasses: input.allowedToolClasses ?? ["git.read"] } } } } : {}) });
    await db.insert(issues).values({ id: issueId, companyId, projectId: project!.id, title: "Read the repository" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running",
      responsibleUserId: userId, contextSnapshot: { issueId } });
    await initializeRunIdentity(db, { companyId, runId, responsibleUserId: userId, cause: "instruction" });
    return { companyId, agentId, runId, userId };
  }
  type Run = Awaited<ReturnType<typeof seedRun>>;

  /** What the run's record says about its agent's own GitHub login. */
  const agentLogin = async ({ runId }: Run) =>
    (await db.select({ github: runIdentityContexts.github }).from(runIdentityContexts).where(eq(runIdentityContexts.runId, runId)))[0]?.github;
  const NO_LOGIN = { status: "unavailable", reason: expect.stringContaining("not available to low-trust") };

  async function addOwnerLogin({ companyId, agentId, userId }: Run) {
    const applicationId = randomUUID(), connectionId = randomUUID();
    await db.insert(toolApplications).values({ id: applicationId, companyId, name: `github-${applicationId}`, type: "mcp_http" });
    const stored = await writeConnectionCredential(db, { companyId, connectionName: `github-${connectionId}`,
      configPath: "oauth.access_token", label: "GitHub login", value: OWNER_LOGIN, ownerUserId: userId });
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: `github-${connectionId}`,
      uid: `github-${connectionId}`, transport: "mcp_remote", authKind: "oauth", status: "active", enabled: true,
      credentialPolicy: "per_user", config: { sourceTemplateKey: "github" } });
    await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "agent", targetId: agentId });
    await db.insert(connectionGrants).values({ companyId, connectionId, kind: "user", subjectUserId: userId, status: "active",
      credentialSecretRefs: [{ configPath: "oauth.access_token", secretId: stored.secret.id, versionSelector: "latest" }],
      providerTenant: {
        github: { userId: "1", login: "owner-login", installationCount: 1, repositoryCount: 1,
          repositorySelection: "selected" as const, installationIds: ["1"], installationOwnerLogins: ["owner-login"] },
        oauth: { accessTokenExpiresAt: "2099-01-01T00:00:00.000Z", refreshedAt: "2099-01-01T00:00:00.000Z" },
      } });
  }

  /** A GitHub App installation shared with the whole company, as the connection's own setup saves it. */
  async function addSharedApp({ companyId }: Run, input: { installationId: string; repositories: string[]; createdAt: Date; permissions?: string;
    revoked?: true; privateKey?: string }) {
    const applicationId = randomUUID(), connectionId = randomUUID();
    const { privateKey } = generateKeyPairSync("rsa", { modulusLength: 2048,
      privateKeyEncoding: { type: "pkcs8", format: "pem" }, publicKeyEncoding: { type: "spki", format: "pem" } });
    await db.insert(toolApplications).values({ id: applicationId, companyId, name: `github-${applicationId}`, type: "mcp_http" });
    const stored = await writeConnectionCredential(db, { companyId, connectionName: `github-${connectionId}`,
      configPath: "credentials.privateKey", label: "GitHub App key", value: input.privateKey ?? privateKey });
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: `github-${connectionId}`,
      uid: `github-${connectionId}`, transport: "mcp_remote", authKind: "api_key", status: "active", enabled: true,
      credentialPolicy: "shared", createdAt: input.createdAt,
      config: { sourceTemplateKey: "github", connectionMethodKey: "app-installation", methodConfig: { appId: "1234",
        installationId: input.installationId, repositories: input.repositories.join(","),
        ...(input.permissions ? { permissionProfile: "custom", customPermissions: input.permissions } : { permissionProfile: "author" }) } } });
    await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "company", targetId: companyId });
    await db.insert(connectionGrants).values({ companyId, connectionId, kind: "organization", isDefault: true, status: input.revoked ? "revoked" : "active",
      credentialSecretRefs: [{ configPath: "credentials.privateKey", secretId: stored.secret.id, versionSelector: "latest" }] });
  }

  function addOnlyApp(input: { permissions?: string; revoked?: true; privateKey?: string }) {
    return (run: Run) => addSharedApp(run, { installationId: "202", repositories: [PRIVATE], createdAt: new Date("2026-02-01"), ...input });
  }

  /** The two logins that a standard run falls back to. */
  async function addServerLogins({ companyId }: Run) {
    await secretService(db).create(companyId, { name: "GITHUB_TOKEN", provider: "local_encrypted", value: OWNER_LOGIN });
    // Not the same login, so that a clone shows which of the two it used. GitHub knows only the company's.
    vi.stubEnv("GITHUB_TOKEN", "gho_made_up_server_login");
  }

  /** The older App is installed on all repositories but saved for another one; the newer one serves the task's repository and three more. */
  async function addTwoSharedApps(run: Run) {
    await addSharedApp(run, { installationId: "101", repositories: ["acme/other-repo"], createdAt: new Date("2026-01-01") });
    await addSharedApp(run, { installationId: "202", repositories: [PRIVATE, UNLISTED, OUTSIDE, SECOND], createdAt: new Date("2026-02-01") });
  }

  /** A sandbox of its own: a folder that holds the workspace, the home folder and the temp folder of its processes. */
  async function newSandbox() {
    const box = path.join(root, `sandbox-${randomUUID()}`), commands: string[] = [];
    for (const name of ["tmp", "work"]) await mkdir(path.join(box, name), { recursive: true });
    await github.copyHome(path.join(box, "home"));
    const env = { ...sandboxEnv, SANDBOX: box, HOME: path.join(box, "home"), TMPDIR: path.join(box, "tmp") };
    const run = async (command: string, args: string[], extra: Record<string, string> = {}, cwd = box) => {
      commands.push([command, ...args].join(" "));
      try {
        return { exitCode: 0, signal: null, timedOut: false, ...await execFileAsync(command, args, { cwd, env: { ...env, ...extra } }) };
      } catch (error) {
        const { code, stdout, stderr } = error as { code: number; stdout: string; stderr: string };
        return { exitCode: code, signal: null, timedOut: false, stdout, stderr };
      }
    };
    return { box, commands, run, folder: path.join(box, "work", "task") };
  }
  type Sandbox = Awaited<ReturnType<typeof newSandbox>>;

  /** The clone the controller runs before the agent starts, for the task's folder or a further repository. */
  async function cloneIntoSandbox(run: Pick<Run, "companyId" | "runId">, input: { repository?: string; ref?: string; further?: boolean;
    sandbox?: Sandbox; whileSignedIn?: (login: Record<string, string>, sandbox: Sandbox) => Promise<void> } = {}) {
    const sandbox = input.sandbox ?? await newSandbox();
    const target = { kind: "remote", transport: "sandbox", remoteCwd: sandbox.box, runner: {
      execute: async ({ command, args, env }: { command: string; args: string[]; env?: Record<string, string> }) => {
        const result = await sandbox.run(command, args, env);
        if (env?.PAPERCLIP_GIT_TOKEN) await input.whileSignedIn?.(env, sandbox);
        return result;
      },
    } } as unknown as Parameters<typeof prepareRemoteWorkspaceDirectory>[0]["target"];
    const repoUrl = `https://github.com/${input.repository ?? PRIVATE}`, ref = input.ref ?? "main", remoteCwd = sandbox.folder;
    // Every sandbox here is new, so nothing has run in it.
    const resolveGitAuth = await createRemoteWorkspaceGitAuth(db, run.companyId, run.runId, undefined, async () => undefined);
    if (input.further) await prepareRemoteRepository({ target, remoteCwd, repoUrl, ref, resolveGitAuth });
    else await prepareRemoteWorkspaceDirectory({ target, remoteCwd, source: { kind: "git", repoUrl, ref }, resolveGitAuth,
      preparationIdentity: "a".repeat(64) });
    expect(await readFile(path.join(remoteCwd, "README.md"), "utf8")).toBe("repository content\n");
    return sandbox;
  }

  const push = (login: Record<string, string>, { run, folder }: Sandbox) =>
    run("git", ["-c", "submodule.recurse=false", "push", "-q", "origin", `HEAD:refs/heads/${randomUUID()}`], login, folder);

  /** Nothing in the sandbox holds the login: no file, no Git setting, no command line. No program of the repository ran. */
  async function expectNoLoginLeft(sandbox: Sandbox, token: string) {
    // Exit 1: grep read every file, .git/config too, and found nothing. An unreadable file is exit 2.
    expect(await sandbox.run("grep", ["-rlaF", "--", token.slice(4), sandbox.box])).toMatchObject({ exitCode: 1, stdout: "", stderr: "" });
    expect(sandbox.commands.filter(command => command.includes(token))).toEqual([]);
    await expect(access(path.join(sandbox.box, "ran"))).rejects.toMatchObject({ code: "ENOENT" });
  }

  it.each([["the task's folder", false], ["a further repository", true]] as const)(
    "clones a low-trust run's private repository into %s with a login for that clone alone", async (_label, further) => {
      const run = await seedRun({ trust: "low" });
      await addTwoSharedApps(run);
      const pushes: string[] = [], logins: Record<string, string>[] = [], agentAsks: unknown[] = [];
      const askAsAgent = () => resolveGitHubOperationCredentials(db, { companyId: run.companyId, agentId: run.agentId, runId: run.runId, repository: PRIVATE });
      const clone = () => cloneIntoSandbox(run, { further, whileSignedIn: async (login, sandbox) => {
        logins.push(login);
        pushes.push((await push(login, sandbox)).stderr);
        agentAsks.push(await askAsAgent());
      } });
      const sandboxes = [await clone(), await clone()];
      // Each clone asked the App that serves the repository for its own login: that repository, to read.
      expect(github.made.map(({ token: _token, ...asked }) => asked)).toEqual(Array.from({ length: 2 }, () => (
        { installation: "202", repositories: ["private-repo"], permissions: { contents: "read" } })));
      const tokens = github.made.map(login => login.token);
      expect(github.cloned()).toEqual(tokens);
      // It could not write, and it is gone when the clone ends.
      expect(pushes).toEqual(Array.from({ length: 2 }, () => expect.stringContaining("The requested URL returned error: 403")));
      expect(github.ended).toEqual(tokens);
      for (const [index, sandbox] of sandboxes.entries()) {
        expect((await sandbox.run("git", ["ls-remote", "origin"], logins[index], sandbox.folder)).exitCode).toBe(128);
        await expectNoLoginLeft(sandbox, tokens[index]!);
        expect((await sandbox.run("git", ["remote", "get-url", "origin"], {}, sandbox.folder)).stdout).toBe(`https://github.com/${PRIVATE}\n`);
      }
      // The clone asked for no submodule. The hook and the filter of this repository do run once Git reads the sandbox's settings.
      expect([...new Set(github.asked.map(request => request.repository))]).toEqual([PRIVATE]);
      await sandboxes[0]!.run("git", ["checkout", "-q", "HEAD~1"], {}, sandboxes[0]!.folder);
      await sandboxes[0]!.run("git", ["checkout", "-q", "HEAD", "--", "README.md"], {}, sandboxes[0]!.folder);
      expect(await readFile(path.join(sandboxes[0]!.box, "ran"), "utf8")).toContain("hook");
      // The run's record says that its agent has no login, and the agent's own GitHub requests are refused, while a login lives and after.
      expect(await agentLogin(run)).toEqual(NO_LOGIN);
      expect([...agentAsks, await askAsAgent()]).toEqual(Array.from({ length: 3 }, () => expect.objectContaining({ status: "unavailable", env: {} })));
    });

  it.each([
    ["at a branch that does not exist", { ref: "no-such-branch" }, "stage=checkout_ref"],
    ["with an error text that repeats the login", {}, "stage=clone git=network"],
  ])("ends a low-trust run's login when the clone fails half way %s", async (_label, input, stage) => {
    const run = await seedRun({ trust: "low" });
    await addTwoSharedApps(run);
    if (!("ref" in input)) github.answer.broken = PRIVATE;
    const sandbox = await newSandbox();
    const error = await cloneIntoSandbox(run, { sandbox, ...input }).then(() => null, (reason: Error) => reason);
    expect(error?.message).toContain(stage);
    expect(github.made).toHaveLength(1);
    const { token } = github.made[0]!;
    expect(error?.message).not.toContain(token);
    expect(github.ended).toEqual([token]);
    await expectNoLoginLeft(sandbox, token);
  });

  it("keeps a finished clone when GitHub does not answer the request to end its login", async () => {
    const run = await seedRun({ trust: "low" });
    await addTwoSharedApps(run);
    github.answer.revokeFails = true;
    const sandbox = await cloneIntoSandbox(run);
    await expectNoLoginLeft(sandbox, github.made[0]!.token);
  });

  it.each([
    ["another repository too", { repositories: ["private-repo", "unlisted-repo"] }],
    ["write access", { permissions: { contents: "write" } }],
  ])("refuses the clone and ends the login when GitHub's answer covers %s", async (_label, wider) => {
    const run = await seedRun({ trust: "low" });
    await addTwoSharedApps(run);
    github.answer.wider = wider;
    const sandbox = await newSandbox();
    await expect(cloneIntoSandbox(run, { sandbox })).rejects.toMatchObject(REFUSED);
    expect(sandbox.commands).toEqual([expect.stringContaining('"probeOnly":true')]);
    expect(github.made).toHaveLength(1);
    expect(github.ended).toEqual([github.made[0]!.token]);
  });

  it.each([
    ["the instance's list does not name its repository", { repository: UNLISTED }, addTwoSharedApps],
    ["another project has its repository", { clone: OUTSIDE }, addTwoSharedApps],
    ["its boundary omits git.read", { allowedToolClasses: ["tests.local"] }, addTwoSharedApps],
    ["only a person's login could sign it in", {}, addOwnerLogin],
    ["only a company secret or the server's own token could sign it in", {}, addServerLogins],
    ["its task is quarantined", { quarantined: true }, addTwoSharedApps],
    ["no connection serves the repository", {}, async () => undefined],
    ["the only App that lists the repository is revoked", {}, addOnlyApp({ revoked: true })],
    ["the only App that lists the repository cannot read contents", {}, addOnlyApp({ permissions: '{"issues":"read"}' })],
    ["the only App that lists the repository has a key that is not a key", {}, addOnlyApp({ privateKey: "not a key" })],
  ] as const)("refuses a low-trust run's private clone before any login or Git when %s", async (_label, input, connect) => {
    const { repository, clone, allowedToolClasses, quarantined } = input as { repository?: string; clone?: string; allowedToolClasses?: string[]; quarantined?: true };
    const run = await seedRun({ trust: "low", repository, allowedToolClasses });
    if (quarantined) await db.update(issues).set({ sourceTrust: { preset: LOW_TRUST_REVIEW_PRESET, disposition: "quarantined" } }).where(eq(issues.companyId, run.companyId));
    await connect(run);
    const sandbox = await newSandbox();
    await expect(cloneIntoSandbox(run, { sandbox, repository: clone ?? repository })).rejects.toMatchObject(REFUSED);
    expect(github.made).toEqual([]);
    // The sandbox ran one command, which only looks whether the folder is there.
    expect(sandbox.commands).toEqual([expect.stringContaining('"probeOnly":true')]);
    expect(github.asked).toEqual([]);
    expect(await agentLogin(run)).toEqual(NO_LOGIN);
  });

  it.each([
    ["cannot read contents", { permissions: '{"issues":"read"}' }],
    ["is revoked", { revoked: true }],
    ["does not answer", { failing: true }],
    ["has a key that is not a key", { privateKey: "not a key" }],
  ])("uses the newer App that can read the repository when the older one that lists it %s", async (_label, older) => {
    const { failing, ...app } = older as { failing?: true; permissions?: string; revoked?: true; privateKey?: string };
    const run = await seedRun({ trust: "low" });
    await addSharedApp(run, { installationId: "303", repositories: [PRIVATE], createdAt: new Date("2025-12-01"), ...app });
    await addTwoSharedApps(run);
    if (failing) github.answer.failingInstallation = "303";
    await cloneIntoSandbox(run);
    expect(github.made).toMatchObject([{ installation: "202", repositories: ["private-repo"], permissions: { contents: "read" } }]);
    expect(github.cloned()).toEqual([github.made[0]!.token]);
  });

  it("uses the App that serves the repository when the responsible person has a login too", async () => {
    const run = await seedRun({ trust: "low" });
    await addOwnerLogin(run);
    await addTwoSharedApps(run);
    await cloneIntoSandbox(run);
    expect(github.made).toMatchObject([{ installation: "202", repositories: ["private-repo"], permissions: { contents: "read" } }]);
    expect(github.cloned()).toEqual([github.made[0]!.token]);
  });

  it("lets only an instance admin set and see the list, and refuses every private clone without one", async () => {
    const run = await seedRun({ trust: "low" });
    await addTwoSharedApps(run);
    const api = (isInstanceAdmin: boolean) => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = { type: "board", source: "session", userId: run.userId, companyIds: [run.companyId], isInstanceAdmin,
          memberships: [{ companyId: run.companyId, status: "active", membershipRole: "owner" }] };
        next();
      });
      app.use("/api", instanceSettingsRoutes(db));
      app.use(errorHandler);
      return request(app);
    };
    const settings = "/api/instance/settings/experimental";
    await api(true).patch(settings).send({ lowTrustCloneRepositories: null }).expect(200);
    await expect(cloneIntoSandbox(run)).rejects.toMatchObject(REFUSED);
    await api(false).patch(settings).send({ lowTrustCloneRepositories: [PRIVATE] }).expect(403);
    await api(true).patch(settings).send({ lowTrustCloneRepositories: ["not a repository"] }).expect(400);
    await expect(cloneIntoSandbox(run)).rejects.toMatchObject(REFUSED);
    expect(github.made).toEqual([]);
    await api(true).patch(settings).send({ lowTrustCloneRepositories: [PRIVATE] }).expect(200);
    await cloneIntoSandbox(run);
    expect((await api(true).get(settings)).body.lowTrustCloneRepositories).toEqual([PRIVATE]);
    expect((await api(false).get(settings)).body).not.toHaveProperty("lowTrustCloneRepositories");
    expect((await api(false).get("/api/instance/settings")).body.experimental).not.toHaveProperty("lowTrustCloneRepositories");
    const history = await db.select().from(activityLog).where(eq(activityLog.companyId, run.companyId));
    expect(history.length).toBeGreaterThan(0);
    expect(JSON.stringify(history)).not.toContain(PRIVATE);
  });

  it("clones a public repository for a low-trust run without a login", async () => {
    const run = await seedRun({ trust: "low", repository: PUBLIC });
    await cloneIntoSandbox(run, { repository: PUBLIC });
    expect(github.made).toEqual([]);
    expect(github.cloned()).toEqual([null]);
    expect(await agentLogin(run)).toEqual(NO_LOGIN);
  });

  it("still signs a standard run in with its responsible person's login", async () => {
    const run = await seedRun({ trust: "standard" });
    await addOwnerLogin(run);
    await cloneIntoSandbox(run);
    expect(github.cloned()).toEqual([OWNER_LOGIN]);
  });

  it("still signs a standard run in with a company secret when nothing else can", async () => {
    const run = await seedRun({ trust: "standard" });
    await addServerLogins(run);
    await cloneIntoSandbox(run);
    expect(github.cloned()).toEqual([OWNER_LOGIN]);
  });

  it("still signs a standard run in with the shared App that serves the repository, not the oldest one", async () => {
    const run = await seedRun({ trust: "standard" });
    await addTwoSharedApps(run);
    const pushes: Awaited<ReturnType<typeof push>>[] = [];
    await cloneIntoSandbox(run, { whileSignedIn: async (login, sandbox) => { pushes.push(await push(login, sandbox)); } });
    expect(pushes).toMatchObject([{ exitCode: 0, stderr: "" }]);
    expect(github.made).toMatchObject([{ installation: "202", repositories: ["outside-repo", "private-repo", "second-repo", "unlisted-repo"],
      permissions: { contents: "write", pull_requests: "write", issues: "read" } }]);
    expect(github.cloned()).toContain(github.made[0]!.token);
    // The standard login is the connection's own, shared with the run's later Git work, so the clone does not end it.
    expect(github.ended).toEqual([]);
  });

  /**
   * The worker of the other cases, now with the native Runner in the sandbox of a real provider plugin. Its runs go
   * from their wake through the heartbeat to that sandbox, with the workspace saved in object storage.
   */
  async function sandboxedWorker(seeded: Run, input: { reuseLease?: boolean } = {}) {
    const { companyId, agentId, userId } = seeded;
    const directory = await mkdtemp(path.join(root, "provider-")), pluginId = randomUUID(), driverKey = "folder";
    const manifest: PaperclipPluginManifestV1 = { id: `test.sandbox.${pluginId}`, apiVersion: 1, version: "1.0.0", displayName: "Folder sandbox",
      description: "Folder sandbox", author: "Paperclip", categories: ["automation"], capabilities: ["environment.drivers.register"],
      entrypoints: { worker: "folder-sandbox.fork.mjs" }, environmentDrivers: [{ driverKey, kind: "sandbox_provider", displayName: "Folder",
        supportsReusableLeases: true, configSchema: { type: "object" } }] };
    await workers.startWorker(pluginId, { entrypointPath: path.join(import.meta.dirname, "fixtures", "folder-sandbox.fork.mjs"), manifest, config: {},
      execArgv: ["--import", import.meta.resolve("tsx")], instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" }, apiVersion: 1, hostHandlers: {} });
    await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: "@test/sandbox", version: manifest.version, apiVersion: 1,
      categories: manifest.categories, status: "ready", manifestJson: manifest });
    const [environment] = await db.insert(environments).values({ name: manifest.id, driver: "sandbox", status: "active",
      config: { provider: driverKey, root: directory, home: github.home, env: sandboxEnv, reuseLease: input.reuseLease === true } }).returning();
    for (const [name, value] of Object.entries({ DATABASE_URL: database.connectionString, PAPERCLIP_STORAGE_PROVIDER: "s3",
      PAPERCLIP_STORAGE_S3_ENDPOINT: `http://127.0.0.1:${(storage.server.address() as AddressInfo).port}`, PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test",
      PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true", AWS_ACCESS_KEY_ID: "made-up", AWS_SECRET_ACCESS_KEY: "made-up" })) vi.stubEnv(name, value);
    const projectId = (await db.select().from(issues).where(eq(issues.companyId, companyId)))[0]!.projectId!;
    await db.update(projects).set({ executionWorkspacePolicy: { enabled: true, defaultMode: "isolated_workspace" } }).where(eq(projects.id, projectId));
    await db.update(agents).set({ status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.4" },
      defaultEnvironmentId: environment!.id }).where(eq(agents.id, agentId));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, seeded.runId));
    const [task] = await db.insert(issues).values({ companyId, projectId, title: "Set the sandbox up", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId }).returning();
    const heartbeat = heartbeatService(db, { pluginWorkerManager: workers });
    return { heartbeat, environmentId: environment!.id, projectId, taskId: task!.id,
      /** One run of the task, from its wake to its end. */
      async run() {
        const wake = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
          payload: { issueId: task!.id }, contextSnapshot: { issueId: task!.id, taskId: task!.id } });
        await heartbeat.drainActiveRunExecutions();
        return (await heartbeat.getRun(wake!.id))!;
      },
      /** Every command that a sandbox was given, in order. */
      commands: async () => (await readFile(path.join(directory, "commands.jsonl"), "utf8")).trim().split("\n")
        .map(line => JSON.parse(line) as { box: string; args: string[]; env: Record<string, string> }) };
  }

  /** Turns of one task as the heartbeat takes them: reserve the workspace, get a sandbox, clone into it, run the agent, save, let go. */
  async function taskTurns(seeded: Run) {
    const { companyId, agentId } = seeded;
    const { environmentId, projectId, taskId: issueId, commands } = await sandboxedWorker(seeded, { reuseLease: true });
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: workers }), workspaces = executionWorkspaceService(db);
    const orchestrator = environmentRunOrchestrator(db, { pluginWorkerManager: workers, environmentRuntime: runtime });
    const boundTo = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!.executionWorkspaceId;
    const turn = async (input: { agent?: string; further?: string[]; late?: string; keepSandbox?: true; stopBeforeSave?: "sandbox lost" | "sandbox kept";
      /** The turn runs in a Runner. Its session is never saved, or only before the run's last turn. */ leavesSession?: "never saved" | "saved midway"; endsWhilePreparing?: true }) => {
      const runId = randomUUID(), end = (status: "succeeded" | "failed") =>
        db.update(heartbeatRuns).set({ status, finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId, startedAt: new Date(),
        responsibleUserId: seeded.userId, contextSnapshot: { issueId } });
      await initializeRunIdentity(db, { companyId, runId, responsibleUserId: seeded.userId, cause: "instruction" });
      const source = { kind: "git" as const, repoUrl: `https://github.com/${PRIVATE}`, ref: "main", repositories: (input.further ?? []).map((name, index) => ({
        id: `further-${index}`, relativePath: `.paperclip-repositories/further-${index}`, repoUrl: `https://github.com/${name}`, ref: "main" })) };
      try {
        const reserved = await reserveRemoteWorkspace({ db, companyId, issueId, runId, agentId, environmentId, projectId, projectWorkspaceId: null,
          existingWorkspaceId: await boundTo(), source });
        const unusedSandboxOnly = !input.keepSandbox && await lowTrustCloneNeedsUnusedSandbox(db, { workspace: reserved, source, runId });
        const run = { companyId, issueId, heartbeatRunId: runId, adapterType: "paperclip_runner" };
        const { environment, lease } = await orchestrator.acquireForRun({ ...run, agentId, selectedEnvironmentId: environmentId, localEnvironmentId: randomUUID(),
          persistedExecutionWorkspace: reserved as never, executionWorkspaceSettings: null, unusedSandboxOnly });
        if (input.endsWhilePreparing) return void await end("failed");
        if (input.leavesSession) await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: PROCESS_IDENTITY_RECORDED });
        if (input.leavesSession === "saved midway") {
          const normalizedSessionId = randomUUID(), completedAt = new Date(Date.now() + 1).toISOString();
          await db.update(heartbeatRuns).set({ nativeSessionId: normalizedSessionId }).where(eq(heartbeatRuns.id, runId));
          await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ nativeHarnessBackup: {
            schema: "paperclip.native-harness-backup-stamp.v2", normalizedSessionId, runnerInstanceId: randomUUID(), sessionScopeSha256: "a".repeat(64),
            sourceProviderLeaseId: lease.providerLeaseId, authorizedProviderLeaseId: lease.providerLeaseId, manifestSha256: `sha256:${"b".repeat(64)}`,
            completedAt } })}::jsonb` }).where(eq(environmentLeases.id, lease.id));
          await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 2, eventType: "turn.started", createdAt: new Date(Date.now() + 1_000) });
        }
        const ready = await orchestrator.realizeForRun({ ...run, environment, lease, executionWorkspace: { cwd: reserved.cwd } as never, deferInitialSave: input.stopBeforeSave !== undefined,
          effectiveExecutionWorkspaceMode: "isolated_workspace", persistedExecutionWorkspace: await workspaces.getStoredById(companyId, reserved.id) });
        const target = ready.executionTarget as Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
        const workspace = (await workspaces.getStoredById(companyId, reserved.id))!;
        if (input.agent) expect(await target.runner!.execute({ command: "sh", args: ["-c", input.agent], cwd: target.remoteCwd })).toMatchObject({ exitCode: 0 });
        if (input.stopBeforeSave) {
          // The turn ends before its first save, so the workspace has to be made again from its source.
          if (input.stopBeforeSave === "sandbox lost") await rm(path.resolve(target.remoteCwd, "../../.."), { recursive: true, force: true });
          await end("failed");
          await runtime.releaseRunLeases(runId, "released", undefined, "stop_and_retain");
          // A kept sandbox is one that a later run could take again, so that the next turn's choice is a real one.
          if (input.stopBeforeSave === "sandbox kept") expect(await db.select().from(environmentLeases).where(eq(environmentLeases.id, lease.id)))
            .toMatchObject([{ status: "released", leasePolicy: "reuse_by_environment", metadata: { remoteExecutionTermination: { state: "stopped" } } }]);
          const authority = readRemoteWorkspaceAuthority(workspace.metadata)!;
          await db.transaction(tx => abandonUnverifiedRemoteWorkspaceEpoch(tx, { companyId, workspaceId: workspace.id, runId, epoch: authority.epoch,
            snapshotId: null, location: authority.location! }));
          return;
        }
        const saving = { db, workspace, runId, lease: ready.lease, target };
        // A repository that arrives after the workspace is in use, as after the project's own setup command.
        if (input.late) await expect(prepareRemoteWorkspaceRepository({ ...saving, repository: { id: "late", relativePath: "late", repoUrl: `https://github.com/${input.late}`, ref: "main" } }))
          .rejects.toMatchObject({ status: 422, message: "A sandbox in use gets no GitHub login for a clone." });
        await saveRemoteWorkspace({ ...saving, assertOwned: async () => undefined });
        await end("succeeded");
      } catch (error) {
        await end("failed");
        throw error;
      } finally {
        await runtime.releaseRunLeases(runId);
      }
    };
    return { turn, addToProject: (name: string) => db.insert(projectWorkspaces).values({ companyId, projectId, name, sourceType: "git_repo", repoUrl: `https://github.com/${name}` }),
      clones: async () => (await commands()).filter(({ env }) => env?.PAPERCLIP_GIT_TOKEN).map(({ box, env }) => ({ box, token: env.PAPERCLIP_GIT_TOKEN! })) };
  }

  it("brings no login into a sandbox where the agent left a program, and clones in a new one instead", async () => {
    const seeded = await seedRun({ trust: "low" });
    await addTwoSharedApps(seeded);
    const { turn, clones, addToProject } = await taskTurns(seeded);
    // The first turn clones into a new sandbox, and its agent leaves a program there that looks for logins.
    await turn({ agent: LEAVE_A_WATCHER, late: PRIVATE });
    const [{ box: used }, ...more] = await clones() as [{ box: string; token: string }];
    expect(more).toEqual([]);
    // Later turns use the same sandbox, until the task gets another private repository.
    await turn({ agent: "test -e $SANDBOX/watching" });
    await addToProject(SECOND);
    // Even if a run still got that sandbox, the clone would get no login there.
    await expect(turn({ agent: "true", further: [SECOND], keepSandbox: true })).rejects.toMatchObject({ status: 422,
      message: "This clone needs a sandbox in which nothing has run yet.", details: { retryable: true } });
    expect(github.made).toHaveLength(1);
    // The run gets a new sandbox instead, with the saved work and both repositories, and stays there.
    await turn({ agent: "test ! -e $SANDBOX/watching && cat README.md .paperclip-repositories/further-0/README.md", further: [SECOND] });
    // The program still runs in the old sandbox, and it found nothing.
    process.kill(Number(await readFile(path.join(used, "watching"), "utf8")), 0);
    await expect(access(path.join(used, "found"))).rejects.toMatchObject({ code: "ENOENT" });
    await turn({ agent: "cat .paperclip-repositories/further-0/README.md", further: [SECOND] });
    // A further repository after that means one more new sandbox, not the first one, which is still kept.
    await addToProject(OUTSIDE);
    await turn({ agent: "cat .paperclip-repositories/further-1/README.md", further: [SECOND, OUTSIDE] });
    const boxes = (await clones()).map(({ box }) => box);
    expect([boxes.length, new Set(boxes).size, boxes[0]]).toEqual([3, 3, used]);
    expect(github.made.map(({ repositories }) => repositories)).toEqual([["private-repo"], ["second-repo"], ["outside-repo"]]);
    expect(github.live.size).toBe(0);
  }, 120_000);

  it.each(["never saved", "saved midway"] as const)("keeps the sandbox that holds the only copy of the agent's last turn, also when a later run took it over and did nothing: %s", async leavesSession => {
    const seeded = await seedRun({ trust: "low" });
    await addTwoSharedApps(seeded);
    const { turn, clones, addToProject } = await taskTurns(seeded);
    await turn({ agent: "true", leavesSession });
    await addToProject(SECOND);
    const needsClone = { agent: "true", further: [SECOND] }, refused = { status: 422, message: "This clone needs a sandbox in which nothing has run yet." };
    await expect(turn(needsClone)).rejects.toMatchObject(refused);
    await turn({ endsWhilePreparing: true });
    await expect(turn(needsClone)).rejects.toMatchObject(refused);
    expect(await clones()).toHaveLength(1);
    expect(github.made.map(({ repositories }) => repositories)).toEqual([["private-repo"]]);
  }, 120_000);

  it("takes a new sandbox when an earlier run held the kept one, even if that run got no further than its clone", async () => {
    const seeded = await seedRun({ trust: "low" });
    await addTwoSharedApps(seeded);
    const { turn, clones } = await taskTurns(seeded);
    github.answer.broken = PRIVATE;
    await expect(turn({ agent: "true" })).rejects.toThrow();
    github.reset();
    await turn({ agent: "cat README.md" });
    const boxes = (await clones()).map(({ box }) => box);
    expect(new Set(boxes).size).toBe(2);
    expect(github.live.size).toBe(0);
  }, 120_000);

  it("makes a workspace again in a new sandbox when its first turn stopped before the first save", async () => {
    const seeded = await seedRun({ trust: "low" });
    await addTwoSharedApps(seeded);
    const { turn, clones } = await taskTurns(seeded);
    await turn({ stopBeforeSave: "sandbox kept", agent: LEAVE_A_WATCHER });
    // The next turn clones the task's own repository again. The stopped sandbox could still be used, and its program runs.
    await turn({ agent: "test ! -e $SANDBOX/watching && cat README.md" });
    const boxes = (await clones()).map(({ box }) => box);
    expect([boxes.length, new Set(boxes).size]).toEqual([2, 2]);
    process.kill(Number(await readFile(path.join(boxes[0]!, "watching"), "utf8")), 0);
    await expect(access(path.join(boxes[0]!, "found"))).rejects.toMatchObject({ code: "ENOENT" });
    expect(github.made.map(({ repositories }) => repositories)).toEqual([["private-repo"], ["private-repo"]]);
    expect(github.live.size).toBe(0);
  }, 120_000);

  it.each([
    ["clones a repository that was added to a lost workspace while it is made again", SECOND],
    ["refuses one there that the instance's list does not name, under the same code", UNLISTED],
  ])("%s", async (_label, added) => {
    const seeded = await seedRun({ trust: "low" });
    await addTwoSharedApps(seeded);
    const { turn, addToProject } = await taskTurns(seeded);
    await turn({ stopBeforeSave: "sandbox lost" });
    await addToProject(added);
    github.reset();
    const next = turn({ agent: "cat .paperclip-repositories/further-0/README.md", further: [added] });
    if (added === UNLISTED) await expect(next).rejects.toMatchObject({ message: expect.stringContaining("Additional repository pending"), cause: REFUSED });
    else await next;
    expect(github.made.map(({ repositories }) => repositories)).toEqual([["private-repo"], ...(added === SECOND ? [["second-repo"]] : [])]);
    expect(github.live.size).toBe(0);
  }, 120_000);

  it("keeps the login out of the run's record, its error and the server's log when GitHub's error repeats it", async () => {
    const seeded = await seedRun({ trust: "low" });
    await addTwoSharedApps(seeded);
    const { run } = await sandboxedWorker(seeded);
    github.answer.broken = PRIVATE;
    const failed = await run();
    expect(failed).toMatchObject({ status: "failed", error: expect.stringContaining("git=network") });
    expect(github.made.length).toBeGreaterThan(0);
    expect(github.ended).toEqual(github.made.map(({ token }) => token));
    // The same search does find what these places hold.
    expect(await recordsWith([failed.error!])).toEqual(expect.arrayContaining(["heartbeat_runs", "heartbeat_run_events"]));
    expect(await recordsWith([failed.id])).toContain("log");
    expect(await recordsWith(ANY_MADE_LOGIN)).toEqual([]);
  }, 120_000);

  it.each([
    ["stops at a refused clone, under a code of its own, and starts no further run", "refused"],
    ["tries again when GitHub did not answer for the App that serves the repository, instead of refusing", "no answer"],
    ["tries again when GitHub limits the question whether the repository is public, instead of refusing", "limited"],
    ["tries again when the App's key cannot be read, and records nothing of the key store's own error", "unreadable key"],
    ["tries again when the key of an App that GitHub knows already cannot be read", "unreadable key later"],
  ] as const)("%s", async (_label, cause) => {
    const seeded = await seedRun({ trust: "low" }), { companyId } = seeded;
    if (cause !== "refused" && cause !== "limited") await addTwoSharedApps(seeded);
    if (cause === "no answer") {
      github.answer.failingInstallation = "202";
      // This App lists the repository and answers, but it was set up for issues only.
      await addSharedApp(seeded, { installationId: "303", repositories: [PRIVATE], createdAt: new Date("2026-03-01"), permissions: '{"issues":"read"}' });
    }
    github.answer.visibilityLimited = cause === "limited";
    if (cause === "unreadable key later") await cloneIntoSandbox(seeded);
    if (cause.startsWith("unreadable key")) for (const { id, material } of await db.select().from(companySecretVersions))
      await db.update(companySecretVersions).set({ material: { ...material, ciphertext: Buffer.from("not the key").toString("base64") } })
        .where(eq(companySecretVersions.id, id));
    github.asked.length = 0;
    const { heartbeat, taskId, run, commands } = await sandboxedWorker(seeded);
    const failed = await run();
    expect(failed).toMatchObject({ status: "failed", errorCode: cause === "refused" ? "low_trust_clone_login_refused" : "setup_failed",
      error: expect.stringContaining(cause === "refused" ? "Paperclip did not start the clone."
        : cause === "limited" ? "GitHub did not say whether this repository is public." : "The GitHub login for this clone is temporarily unavailable."),
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    expect(isPersonOwnedFailureCode(failed.errorCode)).toBe(false);
    // The run got as far as its sandbox, looked for the folder there, and ran no clone.
    expect((await commands()).map(({ args }) => args.join(" ")).filter(command => command.includes(PRIVATE))).toEqual([expect.stringContaining('"probeOnly":true')]);
    expect(github.asked).toEqual([]);
    const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, failed.id));
    expect(events.map(event => event.message)).toContain(failed.error);
    expect(JSON.stringify([failed, events])).not.toMatch(/master key|decryption/i);
    // The sweep that restarts work which stopped for a passing cause, for the next three hours.
    const sweep = (minutes: number) => assignedWorkSweep(db, { enqueueWakeup: heartbeat.wakeup,
      now: () => new Date(Date.now() + minutes * 60_000) }).checkIssue({ companyId, issueId: taskId });
    const outcomes: (string | undefined)[] = [];
    for (const minutes of [20, 90, 180]) {
      await heartbeat.reconcileStrandedAssignedIssues();
      outcomes.push((await sweep(minutes))?.outcome);
      await heartbeat.drainActiveRunExecutions();
    }
    const runs = await db.select({ code: heartbeatRuns.errorCode }).from(heartbeatRuns).where(eq(heartbeatRuns.issueId, taskId));
    if (cause === "refused") {
      expect(runs).toEqual([{ code: "low_trust_clone_login_refused" }]);
      expect(outcomes).toEqual(["left_to_hold_owner", "left_to_hold_owner", "left_to_hold_owner"]);
    } else {
      expect(runs.length).toBeGreaterThan(1);
      expect(outcomes[0]).toBe("repaired");
    }
  }, 120_000);
});
