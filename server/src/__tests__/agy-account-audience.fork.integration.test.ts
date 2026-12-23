import { randomBytes, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, realpath, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { buildSshEnvLabFixtureConfig, stopSshEnvLabFixture } from "@paperclipai/adapter-utils/ssh";
import { agents, companies, companyMemberships, connectionGrantMembers, createDb, environments, instanceUserRoles,
  startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { createBetterAuthHandler, createBetterAuthInstance, resolveBetterAuthSession } from "../auth/better-auth.js";
import type { Config } from "../config.js";
import { actorMiddleware } from "../middleware/auth.js";
import { boardMutationGuard } from "../middleware/board-mutation-guard.js";
import { errorHandler } from "../middleware/error-handler.js";
import { aiConnectionRoutes } from "../routes/ai-connections.js";
import { collectEnvironmentSecretRefs, normalizeEnvironmentConfigForPersistence } from "../services/environment-config.js";
import { secretService } from "../services/secrets.js";
import { installAgyPack, startAgyHost } from "./helpers/agy-ssh.fork.js";

const companyId = randomUUID(), agentId = randomUUID(), otherAgent = randomUUID();
const base = `/api/companies/${companyId}/ai-connections`;
const root = await realpath(await mkdtemp(join(tmpdir(), "agy-audience-")));
const home = join(root, "account");
const cli = join(home, ".gemini/antigravity-cli/settings.json");
const shared = join(home, ".gemini/config/config.json");
const canary = randomUUID();
const signInCommand = "ssh -t operator@target.invalid 'agy login --no-browser'";
const origin = "http://127.0.0.1:3100";
const app = express();
const owner = request.agent(app).set("Origin", origin), second = request.agent(app).set("Origin", origin);
const assignment = { companyId, agentId, agyOsUser: "test-account", agyHome: home, agyEnvironmentId: randomUUID(),
  agyPath: join(home, "agy"), signInCommand };
const configure = (entries: unknown[]) => vi.stubEnv("PAPERCLIP_AGY_SIGN_INS", JSON.stringify(entries));
let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let connectionId: string;
let grantId: string;
let ownerUserId: string;
let secondUserId: string;
let host: Awaited<ReturnType<typeof startAgyHost>> | undefined;
let stored: Record<string, unknown>;
const supportsSsh = process.platform === "linux" && existsSync("/usr/sbin/sshd") && existsSync("/usr/bin/bwrap");

async function member(browser: typeof owner, name: string) {
  const res = await browser.post("/api/auth/sign-up/email").send({ name, email: `${name}@example.test`, password: randomUUID() }).expect(200);
  return res.body.user.id as string;
}

async function setAudience(subjectIds: string[]) {
  await db.delete(connectionGrantMembers).where(and(
    eq(connectionGrantMembers.companyId, companyId), eq(connectionGrantMembers.grantId, grantId),
  ));
  if (subjectIds.length) {
    await db.insert(connectionGrantMembers).values(subjectIds.map(subjectId => ({
      companyId, grantId, subjectType: "user" as const, subjectId,
    })));
  }
}

async function prepareAccountFiles() {
  await rm(join(home, "signed-in"), { force: true });
  await writeFile(cli, JSON.stringify({ useG1Credits: true, other: 3 }));
  await writeFile(shared, JSON.stringify({ userSettings: { useAiCredits: true, theme: "dark" }, unrelated: true }));
}

beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("agy-audience-", { localOnly: true });
  db = createDb(database.connectionString);
  vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
  vi.stubEnv("BETTER_AUTH_SECRET", randomBytes(32).toString("hex"));
  const auth = createBetterAuthInstance(db, { deploymentMode: "authenticated", deploymentExposure: "private",
    authBaseUrlMode: "explicit", authPublicBaseUrl: origin, authDisableSignUp: false, allowedHostnames: ["127.0.0.1"], port: 3100 } as Config, [origin]);
  app.all("/api/auth/{*authPath}", createBetterAuthHandler(auth));
  app.use(express.json());
  app.use(actorMiddleware(db, { deploymentMode: "authenticated", resolveSession: req => resolveBetterAuthSession(auth, req) }));
  app.use("/api", boardMutationGuard(), aiConnectionRoutes(db));
  app.use(errorHandler);
  ownerUserId = await member(owner, "creator");
  secondUserId = await member(second, "manager");
  expect(await db.select({ role: instanceUserRoles.role }).from(instanceUserRoles)).toEqual([]);
  await db.insert(companies).values({ id: companyId, name: "Test", issuePrefix: "AGY", defaultResponsibleUserId: ownerUserId });
  await db.insert(companyMemberships).values([ownerUserId, secondUserId].map(principalId => ({
    companyId, principalId, principalType: "user" as const, membershipRole: "owner", status: "active",
  })));
  await db.insert(agents).values([agentId, otherAgent].map((id, i) => ({
    id, companyId, name: `Agent ${i}`, adapterType: "paperclip_runner",
  })));
  if (supportsSsh) {
    host = await startAgyHost(root);
    const config = await buildSshEnvLabFixtureConfig(host.sshd);
    assignment.agyOsUser = config.username;
    stored = await normalizeEnvironmentConfigForPersistence({ db, companyId, driver: "ssh", environmentName: "Assigned host",
      secretProvider: "local_encrypted", config: { ...config, useHostAuth: false } });
    expect(stored.privateKey).toBeNull();
    expect(Boolean(stored.privateKeySecretRef)).toBe(true);
  } else {
    stored = { host: "target.invalid", username: assignment.agyOsUser, remoteWorkspacePath: "/workspace" };
  }
  const [environment] = await db.insert(environments).values({ id: assignment.agyEnvironmentId,
    driver: "ssh", name: "Assigned host", config: stored }).returning();
  await secretService(db).replaceSecretRefsForInstanceTarget({ targetType: "environment", targetId: environment!.id },
    await collectEnvironmentSecretRefs({ db, environment: { id: environment!.id, driver: "ssh", config: stored } }));
  configure([assignment]);
  const create = (id: string) => owner.post(base).send({ provider: "google", method: "subscription", name: "Test account",
    ownership: "shared", agentIds: [id], agyOsUser: assignment.agyOsUser, agyEnvironmentId: assignment.agyEnvironmentId,
    agyPath: assignment.agyPath, agyAccountEmail: "account@example.test" });
  await create(otherAgent).expect(403);
  const created = await create(agentId).expect(201);
  connectionId = created.body.connectionId;
  grantId = created.body.grantId;
  if (supportsSsh) {
    const controller = join(root, "controller");
    const pack = await installAgyPack(home, controller);
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", JSON.stringify({ [assignment.agyEnvironmentId]: controller }));
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH", join(root, "unassigned"));
    await mkdir(join(home, ".gemini/antigravity-cli"), { recursive: true });
    await mkdir(join(home, ".gemini/config"), { recursive: true });
    await symlink(join(pack, "node_modules/node/bin/node"), join(home, "node"));
    await writeFile(assignment.agyPath, `#!${join(home, "node")}
const fs = require('node:fs');
const os = require('node:os');
if (process.cwd() !== ${JSON.stringify(home)} || os.userInfo().homedir !== process.cwd() || process.env.HOME !== process.cwd()) process.exit(21);
if (process.argv[2] === '--version') { console.log('1.6.1'); process.exit(0); }
if (process.argv[2] !== 'login' || process.argv[3] !== '--status') process.exit(22);
console.log('${canary}'); console.error('${canary}');
process.exit(fs.existsSync('signed-in') ? 0 : 1);
`, { mode: 0o500 });
  }
}, 120_000);

afterAll(async () => {
  try {
    if (host) await stopSshEnvLabFixture(host.sshd);
    await rm(root, { recursive: true, force: true });
  } finally {
    await db?.$client.end();
    await database?.cleanup();
    vi.unstubAllEnvs();
  }
});

beforeEach(async () => {
  await prepareAccountFiles();
  await setAudience([secondUserId]);
});

it.runIf(supportsSsh)("hides the account and its command from a manager outside the grant audience", async () => {
  await owner.get(`${base}/agy`).expect(200, []);
});

it.runIf(supportsSsh)("refuses status for a manager outside the grant audience", async () => {
  await owner.get(`${base}/${connectionId}/agy/status`).expect(403);
});

it.runIf(supportsSsh)("refuses preference writes for a manager outside the grant audience", async () => {
  await owner.post(`${base}/${connectionId}/agy/credits-off`).send({}).expect(403);
  expect(JSON.parse(await readFile(shared, "utf8")).userSettings.useAiCredits).toBe(true);
});

// The grant audience only narrows who may use the account. A manager inside the
// audience who did not create the account is still refused; the creator inside
// the same audience keeps list, status and preference write.
it.runIf(supportsSsh)("still refuses list, status and preference write to a non-creator manager inside the grant audience", async () => {
  await setAudience([ownerUserId, secondUserId]);
  await second.get(`${base}/agy`).expect(200, []);
  await second.get(`${base}/${connectionId}/agy/status`).expect(403);
  await second.post(`${base}/${connectionId}/agy/credits-off`).send({}).expect(403);
  expect(JSON.parse(await readFile(shared, "utf8")).userSettings.useAiCredits).toBe(true);
});

it.runIf(supportsSsh)("shows the account, its command, status and preference write to the creator inside the grant audience", async () => {
  await setAudience([ownerUserId, secondUserId]);
  const listed = await owner.get(`${base}/agy`).expect(200);
  expect(listed.body).toEqual([{ connectionId, agentId, agentName: "Agent 0", osUser: assignment.agyOsUser,
    environmentName: "Assigned host", account: "account@example.test", terminalCommand: signInCommand, needsDirectAccess: false }]);
  await owner.get(`${base}/${connectionId}/agy/status`).expect(200, { signedIn: null, creditsOff: false, reason: "credits_on" });
  await owner.post(`${base}/${connectionId}/agy/credits-off`).send({}).expect(200, { signedIn: false, creditsOff: true });
  await owner.get(`${base}/${connectionId}/agy/status`).expect(200, { signedIn: false, creditsOff: true });
  expect(JSON.parse(await readFile(shared, "utf8"))).toEqual({ userSettings: { useAiCredits: false, theme: "dark" }, unrelated: true });
});

it.runIf(supportsSsh)("keeps the account visible when the grant audience includes everyone and the manager is the creator", async () => {
  await setAudience([]);
  const listed = await owner.get(`${base}/agy`).expect(200);
  expect(listed.body).toEqual([{ connectionId, agentId, agentName: "Agent 0", osUser: assignment.agyOsUser,
    environmentName: "Assigned host", account: "account@example.test", terminalCommand: signInCommand, needsDirectAccess: false }]);
  await owner.get(`${base}/${connectionId}/agy/status`).expect(200, { signedIn: null, creditsOff: false, reason: "credits_on" });
});
