import { execFile, execFileSync } from "node:child_process";
import { generateKeyPairSync, randomUUID } from "node:crypto";
import { mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import https from "node:https";
import net, { type AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import tls from "node:tls";
import { promisify } from "node:util";
import {
  agents, companies, companyMemberships, connectionGrants, createDb, heartbeatRuns, issues, projects,
  projectWorkspaces, toolApplications, toolConnectionInstalls, toolConnections,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { writeConnectionCredential } from "../services/connection-credentials.js";
import { resolveGitHubOperationCredentials } from "../services/github-operation-credentials.js";
import { prepareRemoteWorkspaceDirectory } from "../services/remote-workspace-transport.js";
import { createRemoteWorkspaceGitAuth } from "../services/remote-workspaces.js";
import { initializeRunIdentity } from "../services/run-identity.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const execFileAsync = promisify(execFile);
const support = await getEmbeddedPostgresTestSupport();
const TOKEN = "gho_made_up_sandbox_clone_login";
const REPO = "https://github.com/acme/private-repo";

const listen = (server: http.Server | https.Server) => new Promise<number>(resolve =>
  server.listen(0, "127.0.0.1", () => resolve((server.address() as AddressInfo).port)));

/** A local stand-in for GitHub's App endpoints. The code under test sends its own real HTTPS requests to
 * api.github.com; Node's proxy setting carries them here. Each installation's token names the installation. */
async function startGitHubAppApi(directory: string) {
  const keyFile = path.join(directory, "tls.key"), certFile = path.join(directory, "tls.crt");
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-keyout", keyFile, "-out", certFile,
    "-subj", "/CN=api.github.com", "-addext", "subjectAltName=DNS:api.github.com"], { stdio: "ignore" });
  const cert = await readFile(certFile, "utf8");
  const api = https.createServer({ key: await readFile(keyFile, "utf8"), cert }, (request, response) => {
    const [, installationId, token] = /^\/app\/installations\/(\d+)(\/access_tokens)?$/.exec(request.url ?? "") ?? [];
    response.writeHead(installationId ? token ? 201 : 200 : 404, { "content-type": "application/json" });
    response.end(JSON.stringify(!installationId ? { message: "Not Found" }
      : token ? { token: `ghs_made_up_installation_${installationId}`, expires_at: "2099-01-01T00:00:00Z" }
      : { id: Number(installationId), account: { login: "acme" }, app_slug: "made-up-app", repository_selection: "selected" }));
  });
  const apiPort = await listen(api);
  const proxy = http.createServer().on("connect", (_request, socket, head) => {
    const upstream = net.connect(apiPort, "127.0.0.1", () => {
      socket.write("HTTP/1.1 200 Connection Established\r\n\r\n");
      upstream.write(head);
      upstream.pipe(socket).pipe(upstream);
    });
    upstream.on("error", () => socket.destroy());
    socket.on("error", () => upstream.destroy());
  });
  const trusted = tls.getCACertificates("default");
  tls.setDefaultCACertificates([...trusted, cert]);
  // Node 24.14 and later; @types/node 24.13 does not list it yet.
  const { setGlobalProxyFromEnv } = http as unknown as { setGlobalProxyFromEnv(env: Record<string, string>): () => void };
  const restoreProxy = setGlobalProxyFromEnv({ https_proxy: `http://127.0.0.1:${await listen(proxy)}` });
  return () => {
    restoreProxy();
    tls.setDefaultCACertificates(trusted);
    api.closeAllConnections();
    api.close();
    proxy.close();
  };
}

// Real PostgreSQL and real Git. The sandbox is a real child process on this host.
(support.supported ? describe : describe.skip)("the controller's clone into a sandbox", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let root: string;
  let origin: string;
  let stopGitHubAppApi: (() => void) | undefined;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-sandbox-clone-login-");
    db = createDb(database.connectionString);
    root = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-sandbox-clone-login-")));
    const seed = path.join(root, "seed");
    origin = path.join(root, "origin.git");
    execFileSync("git", ["init", "-q", "-b", "main", seed]);
    await writeFile(path.join(seed, "README.md"), "private content\n", "utf8");
    execFileSync("git", ["-C", seed, "add", "README.md"]);
    execFileSync("git", ["-C", seed, "-c", "user.name=Owner", "-c", "user.email=owner@example.test", "commit", "-qm", "first"]);
    execFileSync("git", ["clone", "-q", "--bare", seed, origin]);
    stopGitHubAppApi = await startGitHubAppApi(root);
  }, 60_000);

  afterAll(async () => {
    stopGitHubAppApi?.();
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
    if (root) await rm(root, { recursive: true, force: true });
  }, 60_000);

  async function seedRun(input: { trust: "low" | "standard"; allowedToolClasses?: string[] }) {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), issueId = randomUUID();
    const userId = `owner-${companyId}`;
    await db.insert(companies).values({ id: companyId, name: companyId, issuePrefix: companyId.slice(0, 8) });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "member" });
    const [project] = await db.insert(projects).values({ companyId, name: "Private project", status: "in_progress" }).returning();
    await db.insert(projectWorkspaces).values({ companyId, projectId: project!.id, name: "private-repo",
      sourceType: "git_repo", repoUrl: REPO, isPrimary: true });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", adapterType: "codex_local",
      ...(input.trust === "low" ? { permissions: { trustPreset: LOW_TRUST_REVIEW_PRESET, authorizationPolicy: {
        trustPreset: LOW_TRUST_REVIEW_PRESET, trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, companyId,
          projectIds: [project!.id], allowedToolClasses: input.allowedToolClasses ?? ["git.read"] } } } } : {}) });
    await db.insert(issues).values({ id: issueId, companyId, projectId: project!.id, title: "Read the private repository" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running",
      responsibleUserId: userId, contextSnapshot: { issueId } });
    await initializeRunIdentity(db, { companyId, runId, responsibleUserId: userId, cause: "instruction" });
    return { companyId, agentId, runId, userId };
  }

  async function addOwnerLogin({ companyId, agentId, userId }: Awaited<ReturnType<typeof seedRun>>) {
    const applicationId = randomUUID(), connectionId = randomUUID();
    await db.insert(toolApplications).values({ id: applicationId, companyId, name: `github-${applicationId}`, type: "mcp_http" });
    const stored = await writeConnectionCredential(db, { companyId, connectionName: `github-${connectionId}`,
      configPath: "oauth.access_token", label: "GitHub login", value: TOKEN, ownerUserId: userId });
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
  async function addSharedApp({ companyId }: Awaited<ReturnType<typeof seedRun>>, input: { installationId: string;
    repository: string; createdAt: Date }) {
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
        installationId: input.installationId, repositories: input.repository, permissionProfile: "read" } } });
    await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "company", targetId: companyId });
    await db.insert(connectionGrants).values({ companyId, connectionId, kind: "organization", isDefault: true, status: "active",
      credentialSecretRefs: [{ configPath: "credentials.privateKey", secretId: stored.secret.id, versionSelector: "latest" }] });
  }

  async function addTwoSharedApps(run: Awaited<ReturnType<typeof seedRun>>) {
    await addSharedApp(run, { installationId: "101", repository: "acme/other-repo", createdAt: new Date("2026-01-01") });
    await addSharedApp(run, { installationId: "202", repository: "acme/private-repo", createdAt: new Date("2026-02-01") });
  }

  async function cloneIntoSandbox(run: { companyId: string; runId: string }) {
    const logins = new Set<string>();
    const remoteCwd = path.join(root, `sandbox-${run.runId}`);
    const auth = await createRemoteWorkspaceGitAuth(db, run.companyId, run.runId);
    await prepareRemoteWorkspaceDirectory({
      target: { kind: "remote", transport: "sandbox", remoteCwd: root, runner: {
        execute: async ({ command, args, env }: { command: string; args: string[]; env?: Record<string, string> }) => {
          if (env?.PAPERCLIP_GIT_TOKEN) logins.add(env.PAPERCLIP_GIT_TOKEN);
          const { stdout, stderr } = await execFileAsync(command, args, { env: { ...process.env, ...env } });
          return { exitCode: 0, signal: null, timedOut: false, stdout, stderr };
        },
      } } as unknown as Parameters<typeof prepareRemoteWorkspaceDirectory>[0]["target"],
      remoteCwd, source: { kind: "git", repoUrl: origin, ref: "main" },
      resolveGitAuth: () => auth(REPO), preparationIdentity: "a".repeat(64),
    });
    return { logins: [...logins], remoteCwd };
  }

  it("signs in for a low-trust run's in-boundary repository and leaves no login behind", async () => {
    const run = await seedRun({ trust: "low" });
    await addOwnerLogin(run);
    const { logins, remoteCwd } = await cloneIntoSandbox(run);
    expect(logins).toEqual([TOKEN]);
    expect(await readFile(path.join(remoteCwd, "README.md"), "utf8")).toBe("private content\n");
    expect(await readFile(path.join(remoteCwd, ".git", "config"), "utf8")).not.toContain(TOKEN);
    const own = await resolveGitHubOperationCredentials(db, { companyId: run.companyId, agentId: run.agentId,
      runId: run.runId, repository: "acme/private-repo" });
    expect(own).toMatchObject({ status: "unavailable", env: {} });
  });

  it("does not sign in for a low-trust run whose boundary omits git.read", async () => {
    const run = await seedRun({ trust: "low", allowedToolClasses: ["tests.local"] });
    await addOwnerLogin(run);
    expect((await cloneIntoSandbox(run)).logins).toEqual([]);
  });

  it("still signs in for a standard run", async () => {
    const run = await seedRun({ trust: "standard" });
    await addOwnerLogin(run);
    expect((await cloneIntoSandbox(run)).logins).toEqual([TOKEN]);
  });

  it.each(["standard", "low"] as const)("signs a %s-trust run in with the shared App that serves the repository, not the oldest one", async trust => {
    const run = await seedRun({ trust });
    await addTwoSharedApps(run);
    expect((await cloneIntoSandbox(run)).logins).toEqual(["ghs_made_up_installation_202"]);
  });
});
