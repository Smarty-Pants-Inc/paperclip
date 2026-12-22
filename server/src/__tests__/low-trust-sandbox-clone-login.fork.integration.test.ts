import { execFile, execFileSync, spawn } from "node:child_process";
import { generateKeyPairSync, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import https from "node:https";
import net, { type AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import tls from "node:tls";
import { promisify } from "node:util";
import {
  activityLog, agents, authUsers, companies, companyMemberships, companySecretVersions, connectionGrants, createDb, environments,
  heartbeatRunEvents, heartbeatRuns, issues, projects, projectWorkspaces, runIdentityContexts, toolApplications, toolConnectionInstalls, toolConnections,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { writeConnectionCredential } from "../services/connection-credentials.js";
import { isPersonOwnedFailureCode } from "../services/continuation-cause.js";
import { assignedWorkSweep } from "../services/recovery/assigned-work-sweep.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { resolveGitHubOperationCredentials } from "../services/github-operation-credentials.js";
import { heartbeatService } from "../services/heartbeat.js";
import { prepareRemoteRepository, prepareRemoteWorkspaceDirectory } from "../services/remote-workspace-transport.js";
import { createRemoteWorkspaceGitAuth } from "../services/remote-workspaces.js";
import { initializeRunIdentity } from "../services/run-identity.js";
import { errorHandler } from "../middleware/error-handler.js";
import { instanceSettingsRoutes } from "../routes/instance-settings.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const execFileAsync = promisify(execFile);
const support = await getEmbeddedPostgresTestSupport();
const OWNER_LOGIN = "gho_made_up_owner_login";
const PRIVATE = "acme/private-repo", UNLISTED = "acme/unlisted-repo", OUTSIDE = "acme/outside-repo", PUBLIC = "acme/public-repo";
const REFUSED = { status: 422, details: { code: "low_trust_clone_login_refused" } };

const listen = (server: http.Server | https.Server) => new Promise<number>(resolve =>
  server.listen(0, "127.0.0.1", () => resolve((server.address() as AddressInfo).port)));

type Login = { token: string; installation: string; repositories: string[]; permissions: Record<string, string> };

/**
 * A local stand-in for GitHub: the App endpoints of api.github.com, and github.com's Git over HTTPS (Git's own
 * http-backend). A private repository answers only a live login that may read it, and a push only one that may
 * write. The server's requests and the sandbox's real Git reach it over HTTPS through a proxy setting, under
 * GitHub's own names.
 */
async function startGitHub(directory: string) {
  const keyFile = path.join(directory, "tls.key"), certFile = path.join(directory, "tls.crt");
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-keyout", keyFile, "-out", certFile,
    "-subj", "/CN=github.com", "-addext", "subjectAltName=DNS:github.com,DNS:api.github.com"], { stdio: "ignore" });
  const cert = await readFile(certFile, "utf8");
  const made: Login[] = [], live = new Map<string, Login>(), ended: string[] = [], cloned: (string | null)[] = [];
  const answer: { wider?: Partial<Login>; revokeFails?: boolean; failingInstallation?: string; visibilityLimited?: boolean } = {};

  const api = (request: http.IncomingMessage, body: string): [number, unknown?] => {
    const bearer = /^Bearer (.+)$/.exec(request.headers.authorization ?? "")?.[1];
    if (request.method === "DELETE" && request.url === "/installation/token") {
      if (answer.revokeFails) return [503, { message: "Service unavailable" }];
      if (!bearer || !live.delete(bearer)) return [401, { message: "Bad credentials" }];
      ended.push(bearer);
      return [204];
    }
    if (answer.visibilityLimited && request.url?.startsWith("/repos/")) return [403, { message: "You have exceeded a secondary rate limit." }];
    if (request.url === `/repos/${PUBLIC}`) return [200, { full_name: PUBLIC, private: false }];
    const [, installation, mint] = /^\/app\/installations\/(\d+)(\/access_tokens)?$/.exec(request.url ?? "") ?? [];
    if (!installation) return [404, { message: "Not Found" }];
    if (!mint && answer.failingInstallation === installation) return [503, { message: "Service unavailable" }];
    if (!mint) return [200, { id: Number(installation), account: { login: "acme" }, app_slug: "made-up-app",
      repository_selection: installation === "101" ? "all" : "selected" }];
    const asked = JSON.parse(body) as { repositories: string[]; permissions: Record<string, string> };
    const login = { token: `ghs_made_up_${installation}_${randomUUID()}`, installation, ...asked };
    const given = { ...login, ...answer.wider };
    made.push(login);
    live.set(login.token, given);
    return [201, { token: login.token, expires_at: new Date(Date.now() + 3_600_000).toISOString(),
      permissions: { ...given.permissions, metadata: "read" },
      repositories: given.repositories.map(name => ({ name, full_name: `acme/${name}` })) }];
  };

  const git = (request: http.IncomingMessage, response: http.ServerResponse) => {
    const url = new URL(request.url!, "https://github.com");
    const repository = /^\/(acme\/[a-z-]+?)(?:\.git)?\//.exec(url.pathname)?.[1] ?? "";
    const password = Buffer.from(/^Basic (.+)$/.exec(request.headers.authorization ?? "")?.[1] ?? "", "base64").toString().split(":")[1] || null;
    const login = password ? live.get(password) : undefined;
    const pushing = url.pathname.endsWith("/git-receive-pack") || url.searchParams.get("service") === "git-receive-pack";
    const allowed = (repository === PUBLIC && !pushing) || password === OWNER_LOGIN
      || (login && login.repositories.includes(repository.split("/")[1]!)
        && (pushing ? login.permissions.contents === "write" : login.permissions.contents));
    if (login && !allowed) {
      response.writeHead(403);
      return response.end("Write access to repository not granted.");
    }
    if (!allowed) {
      response.writeHead(401, { "www-authenticate": 'Basic realm="GitHub"' });
      return response.end("Repository not found.");
    }
    if (url.pathname.endsWith("/git-upload-pack")) cloned.push(password);
    const backend = spawn("git", ["http-backend"], { env: { PATH: process.env.PATH, GIT_HTTP_EXPORT_ALL: "1",
      GIT_CONFIG_COUNT: "2", GIT_CONFIG_KEY_0: "safe.directory", GIT_CONFIG_VALUE_0: "*",
      GIT_CONFIG_KEY_1: "http.receivepack", GIT_CONFIG_VALUE_1: "true",
      GIT_PROJECT_ROOT: path.join(directory, "origin"), PATH_INFO: url.pathname.replace(/^(\/acme\/[a-z-]+)\//, "$1.git/"),
      QUERY_STRING: url.search.slice(1), REQUEST_METHOD: request.method, CONTENT_TYPE: request.headers["content-type"] ?? "",
      HTTP_CONTENT_ENCODING: String(request.headers["content-encoding"] ?? ""),
      GIT_PROTOCOL: String(request.headers["git-protocol"] ?? "") } });
    request.pipe(backend.stdin);
    const chunks: Buffer[] = [];
    backend.stdout.on("data", (chunk: Buffer) => chunks.push(chunk));
    backend.on("close", () => {
      const output = Buffer.concat(chunks), end = output.indexOf("\r\n\r\n");
      const headers = Object.fromEntries(output.subarray(0, end).toString().split("\r\n").map(line => line.split(/: (.*)/s)));
      response.writeHead(Number.parseInt(headers.Status ?? "200", 10), headers);
      response.end(output.subarray(end + 4));
    });
  };

  const server = https.createServer({ key: await readFile(keyFile, "utf8"), cert }, async (request, response) => {
    if (request.headers.host !== "api.github.com") return void git(request, response);
    let body = "";
    for await (const chunk of request) body += String(chunk);
    const [status, answer] = api(request, body);
    response.writeHead(status, { "content-type": "application/json" });
    response.end(answer === undefined ? undefined : JSON.stringify(answer));
  });
  const port = await listen(server);
  const proxy = http.createServer().on("connect", (_request, socket, head) => {
    const upstream = net.connect(port, "127.0.0.1", () => {
      socket.write("HTTP/1.1 200 Connection Established\r\n\r\n");
      upstream.write(head);
      upstream.pipe(socket).pipe(upstream);
    });
    upstream.on("error", () => socket.destroy());
    socket.on("error", () => upstream.destroy());
  });
  const proxyUrl = `http://127.0.0.1:${await listen(proxy)}`;
  const trusted = tls.getCACertificates("default");
  tls.setDefaultCACertificates([...trusted, cert]);
  // Node 24.14 and later; @types/node 24.13 does not list it yet.
  const { setGlobalProxyFromEnv } = http as unknown as { setGlobalProxyFromEnv(env: Record<string, string>): () => void };
  const restoreProxy = setGlobalProxyFromEnv({ https_proxy: proxyUrl });
  return { made, live, ended, cloned, answer, sandboxEnv: { https_proxy: proxyUrl, GIT_SSL_CAINFO: certFile },
    stop() {
      restoreProxy();
      tls.setDefaultCACertificates(trusted);
      server.closeAllConnections();
      server.close();
      proxy.close();
    } };
}

// Real PostgreSQL and real Git. The sandbox is a real child process on this host.
(support.supported ? describe : describe.skip)("the controller's clone into a sandbox", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let root: string;
  let github: Awaited<ReturnType<typeof startGitHub>>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-sandbox-clone-login-");
    db = createDb(database.connectionString);
    root = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-sandbox-clone-login-")));
    const seed = path.join(root, "seed");
    execFileSync("git", ["init", "-q", "-b", "main", seed]);
    await writeFile(path.join(seed, "README.md"), "repository content\n", "utf8");
    execFileSync("git", ["-C", seed, "add", "README.md"]);
    execFileSync("git", ["-C", seed, "-c", "user.name=Owner", "-c", "user.email=owner@example.test", "commit", "-qm", "first"]);
    for (const name of [PRIVATE, UNLISTED, OUTSIDE, PUBLIC])
      execFileSync("git", ["clone", "-q", "--bare", seed, path.join(root, "origin", `${name}.git`)]);
    github = await startGitHub(root);
  }, 60_000);

  beforeEach(async () => {
    for (const list of [github.made, github.ended, github.cloned]) list.length = 0;
    github.live.clear();
    delete github.answer.wider;
    delete github.answer.revokeFails;
    delete github.answer.failingInstallation;
    delete github.answer.visibilityLimited;
    await instanceSettingsService(db).updateExperimental({ lowTrustCloneRepositories: ["Acme/Private-Repo", OUTSIDE] });
  });

  afterAll(async () => {
    github?.stop();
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
  async function addSharedApp({ companyId }: Run, input: { installationId: string; repositories: string[]; createdAt: Date }) {
    const applicationId = randomUUID(), connectionId = randomUUID();
    const { privateKey } = generateKeyPairSync("rsa", { modulusLength: 2048,
      privateKeyEncoding: { type: "pkcs8", format: "pem" }, publicKeyEncoding: { type: "spki", format: "pem" } });
    await db.insert(toolApplications).values({ id: applicationId, companyId, name: `github-${applicationId}`, type: "mcp_http" });
    const stored = await writeConnectionCredential(db, { companyId, connectionName: `github-${connectionId}`,
      configPath: "credentials.privateKey", label: "GitHub App key", value: privateKey });
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: `github-${connectionId}`,
      uid: `github-${connectionId}`, transport: "mcp_remote", authKind: "api_key", status: "active", enabled: true,
      credentialPolicy: "shared", createdAt: input.createdAt,
      config: { sourceTemplateKey: "github", connectionMethodKey: "app-installation", methodConfig: { appId: "1234",
        installationId: input.installationId, repositories: input.repositories.join(","), permissionProfile: "author" } } });
    await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "company", targetId: companyId });
    await db.insert(connectionGrants).values({ companyId, connectionId, kind: "organization", isDefault: true, status: "active",
      credentialSecretRefs: [{ configPath: "credentials.privateKey", secretId: stored.secret.id, versionSelector: "latest" }] });
  }

  /** The older App is installed on all repositories but saved for another one; the newer one serves the task's repository and two more. */
  async function addTwoSharedApps(run: Run) {
    await addSharedApp(run, { installationId: "101", repositories: ["acme/other-repo"], createdAt: new Date("2026-01-01") });
    await addSharedApp(run, { installationId: "202", repositories: [PRIVATE, UNLISTED, OUTSIDE], createdAt: new Date("2026-02-01") });
  }

  /** A sandbox of its own: a folder that holds the workspace, the home folder and the temp folder of its processes. */
  async function newSandbox() {
    const box = path.join(root, `sandbox-${randomUUID()}`), commands: string[] = [];
    for (const name of ["home", "tmp", "work"]) await mkdir(path.join(box, name), { recursive: true });
    const env = { PATH: process.env.PATH, HOME: path.join(box, "home"), TMPDIR: path.join(box, "tmp"), ...github.sandboxEnv };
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
    const resolveGitAuth = await createRemoteWorkspaceGitAuth(db, run.companyId, run.runId);
    if (input.further) await prepareRemoteRepository({ target, remoteCwd, repoUrl, ref, resolveGitAuth });
    else await prepareRemoteWorkspaceDirectory({ target, remoteCwd, source: { kind: "git", repoUrl, ref }, resolveGitAuth,
      preparationIdentity: "a".repeat(64) });
    expect(await readFile(path.join(remoteCwd, "README.md"), "utf8")).toBe("repository content\n");
    return sandbox;
  }

  const push = (login: Record<string, string>, { run, folder }: Sandbox) =>
    run("git", ["push", "-q", "origin", `HEAD:refs/heads/${randomUUID()}`], login, folder);

  /** Nothing in the sandbox holds the login: no file, no Git setting, no command line. */
  async function expectNoLoginLeft(sandbox: Sandbox, token: string) {
    // Exit 1: grep read every file, .git/config too, and found nothing. An unreadable file is exit 2.
    expect(await sandbox.run("grep", ["-rlaF", "--", token.slice(4), sandbox.box])).toMatchObject({ exitCode: 1, stdout: "", stderr: "" });
    expect(sandbox.commands.filter(command => command.includes(token))).toEqual([]);
  }

  it.each([["the task's folder", false], ["a further repository", true]] as const)(
    "clones a low-trust run's private repository into %s with a login for that clone alone", async (_label, further) => {
      const run = await seedRun({ trust: "low" });
      await addTwoSharedApps(run);
      const pushes: string[] = [], logins: Record<string, string>[] = [];
      const clone = () => cloneIntoSandbox(run, { further, whileSignedIn: async (login, sandbox) => {
        logins.push(login);
        pushes.push((await push(login, sandbox)).stderr);
      } });
      const sandboxes = [await clone(), await clone()];
      // Each clone asked the App that serves the repository for its own login: that repository, to read.
      expect(github.made.map(({ token: _token, ...asked }) => asked)).toEqual(Array.from({ length: 2 }, () => (
        { installation: "202", repositories: ["private-repo"], permissions: { contents: "read" } })));
      const tokens = github.made.map(login => login.token);
      expect([...new Set(github.cloned)]).toEqual(tokens);
      // It could not write, and it is gone when the clone ends.
      expect(pushes).toEqual(Array.from({ length: 2 }, () => expect.stringContaining("The requested URL returned error: 403")));
      expect(github.ended).toEqual(tokens);
      for (const [index, sandbox] of sandboxes.entries()) {
        expect((await sandbox.run("git", ["ls-remote", "origin"], logins[index], sandbox.folder)).exitCode).toBe(128);
        await expectNoLoginLeft(sandbox, tokens[index]!);
      }
      // The run's record says that its agent has no login, and the agent's own GitHub requests stay refused.
      expect(await agentLogin(run)).toEqual(NO_LOGIN);
      expect(await resolveGitHubOperationCredentials(db, { companyId: run.companyId, agentId: run.agentId,
        runId: run.runId, repository: PRIVATE })).toMatchObject({ status: "unavailable", env: {} });
    });

  it("ends a low-trust run's login when the clone fails half way", async () => {
    const run = await seedRun({ trust: "low" });
    await addTwoSharedApps(run);
    const sandbox = await newSandbox();
    const error = await cloneIntoSandbox(run, { sandbox, ref: "no-such-branch" }).then(() => null, (reason: Error) => reason);
    expect(error?.message).toContain("stage=checkout_ref");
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
    ["no connection serves the repository", {}, async () => undefined],
  ] as const)("refuses a low-trust run's private clone before any login or Git when %s", async (_label, input, connect) => {
    const { repository, clone, allowedToolClasses } = input as { repository?: string; clone?: string; allowedToolClasses?: string[] };
    const run = await seedRun({ trust: "low", repository, allowedToolClasses });
    await connect(run);
    const sandbox = await newSandbox();
    await expect(cloneIntoSandbox(run, { sandbox, repository: clone ?? repository })).rejects.toMatchObject(REFUSED);
    expect(github.made).toEqual([]);
    // The sandbox ran one command, which only looks whether the folder is there.
    expect(sandbox.commands).toEqual([expect.stringContaining('"probeOnly":true')]);
    expect(github.cloned).toEqual([]);
    expect(await agentLogin(run)).toEqual(NO_LOGIN);
  });

  it("uses the App that serves the repository when the responsible person has a login too", async () => {
    const run = await seedRun({ trust: "low" });
    await addOwnerLogin(run);
    await addTwoSharedApps(run);
    await cloneIntoSandbox(run);
    expect(github.made).toMatchObject([{ installation: "202", repositories: ["private-repo"], permissions: { contents: "read" } }]);
    expect([...new Set(github.cloned)]).toEqual([github.made[0]!.token]);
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
    expect([...new Set(github.cloned)]).toEqual([null]);
    expect(await agentLogin(run)).toEqual(NO_LOGIN);
  });

  it("still signs a standard run in with its responsible person's login", async () => {
    const run = await seedRun({ trust: "standard" });
    await addOwnerLogin(run);
    await cloneIntoSandbox(run);
    expect([...new Set(github.cloned)]).toEqual([OWNER_LOGIN]);
  });

  it("still signs a standard run in with the shared App that serves the repository, not the oldest one", async () => {
    const run = await seedRun({ trust: "standard" });
    await addTwoSharedApps(run);
    const pushes: number[] = [];
    await cloneIntoSandbox(run, { whileSignedIn: async (login, sandbox) => { pushes.push((await push(login, sandbox)).exitCode); } });
    expect(pushes).toEqual([0]);
    expect(github.made).toMatchObject([{ installation: "202", repositories: ["outside-repo", "private-repo", "unlisted-repo"],
      permissions: { contents: "write", pull_requests: "write", issues: "read" } }]);
    expect(github.cloned).toContain(github.made[0]!.token);
    // The standard login is the connection's own, shared with the run's later Git work, so the clone does not end it.
    expect(github.ended).toEqual([]);
  });

  it.each([
    ["stops at a refused clone, under a code of its own, and starts no further run", "refused"],
    ["tries again when GitHub did not answer for the App that serves the repository, instead of refusing", "no answer"],
    ["tries again when GitHub limits the question whether the repository is public, instead of refusing", "limited"],
    ["tries again when the App's key cannot be read, and records nothing of the key store's own error", "unreadable key"],
  ] as const)("%s", async (_label, cause) => {
    const { companyId, runId, userId, ...run } = await seedRun({ trust: "low" });
    const noApp = cause === "refused" || cause === "limited";
    if (!noApp) await addTwoSharedApps({ companyId, runId, userId, ...run });
    if (cause === "no answer") github.answer.failingInstallation = "202";
    github.answer.visibilityLimited = cause === "limited";
    // Another worker's real heartbeat meets the clone while it sets its sandbox up, so the real setup catch records it.
    const local = environmentRuntimeService(db).getDriver("local")!;
    const heartbeat = heartbeatService(db, { environmentRuntime: environmentRuntimeService(db, { drivers: [{ ...local,
      async realizeWorkspace(request) {
        await cloneIntoSandbox({ companyId, runId });
        return local.realizeWorkspace!(request);
      } }] }) });
    if (cause === "unreadable key") {
      // GitHub knows the installation already; then the stored key no longer decrypts.
      await cloneIntoSandbox({ companyId, runId });
      const versions = await db.select().from(companySecretVersions);
      for (const { id, material } of versions) await db.update(companySecretVersions).set({ material: { ...material,
        ciphertext: Buffer.from("not the key").toString("base64") } }).where(eq(companySecretVersions.id, id));
      github.cloned.length = 0;
    }
    const [environment] = await db.select().from(environments).where(eq(environments.driver, "local"));
    const [agent] = await db.insert(agents).values({ companyId, name: "Local worker", status: "idle", defaultEnvironmentId: environment!.id,
      adapterType: "process", adapterConfig: { command: "false", cwd: root } }).returning();
    const [task] = await db.insert(issues).values({ companyId, title: "Set the sandbox up", status: "in_progress",
      assigneeAgentId: agent!.id, responsibleUserId: userId }).returning();
    const wake = await heartbeat.wakeup(agent!.id, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: task!.id }, contextSnapshot: { issueId: task!.id, taskId: task!.id } });
    await heartbeat.drainActiveRunExecutions();
    const failed = await heartbeat.getRun(wake!.id);
    expect(failed).toMatchObject({ status: "failed", errorCode: cause === "refused" ? "low_trust_clone_login_refused" : "setup_failed",
      error: expect.stringContaining(cause === "refused" ? "Paperclip did not start the clone."
        : cause === "limited" ? "GitHub did not say whether this repository is public." : "The GitHub login for this clone is temporarily unavailable."),
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    expect(isPersonOwnedFailureCode(failed!.errorCode)).toBe(false);
    expect(github.cloned).toEqual([]);
    const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, wake!.id));
    expect(events.map(event => event.message)).toContain(failed!.error);
    expect(JSON.stringify([failed, events])).not.toMatch(/master key|decryption/i);
    // The sweep that restarts work which stopped for a passing cause, for the next three hours.
    const sweep = (minutes: number) => assignedWorkSweep(db, { enqueueWakeup: heartbeat.wakeup,
      now: () => new Date(Date.now() + minutes * 60_000) }).checkIssue({ companyId, issueId: task!.id });
    const outcomes: (string | undefined)[] = [];
    for (const minutes of [20, 90, 180]) {
      await heartbeat.reconcileStrandedAssignedIssues();
      outcomes.push((await sweep(minutes))?.outcome);
      await heartbeat.drainActiveRunExecutions();
    }
    const runs = await db.select({ code: heartbeatRuns.errorCode }).from(heartbeatRuns).where(eq(heartbeatRuns.issueId, task!.id));
    if (cause === "refused") {
      expect(runs).toEqual([{ code: "low_trust_clone_login_refused" }]);
      expect(outcomes).toEqual(["left_to_hold_owner", "left_to_hold_owner", "left_to_hold_owner"]);
    } else {
      expect(runs.length).toBeGreaterThan(1);
      expect(outcomes[0]).toBe("repaired");
    }
  }, 120_000);
});
