import { randomBytes, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { chmod, mkdir, mkdtemp, readFile, realpath, rm, symlink, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { Writable } from "node:stream";
import { eq } from "drizzle-orm";
import express from "express";
import pino from "pino";
import request from "supertest";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { buildSshEnvLabFixtureConfig, stopSshEnvLabFixture } from "@paperclipai/adapter-utils/ssh";
import { activityLog, agents, companies, companyMemberships, connectionGrantMembers, connectionGrants, createDb, environments, instanceUserRoles,
  startEmbeddedPostgresTestDatabase, toolConnectionInstalls, toolConnections } from "@paperclipai/db";
import { createBetterAuthHandler, createBetterAuthInstance, resolveBetterAuthSession } from "../auth/better-auth.js";
import type { Config } from "../config.js";
import { actorMiddleware } from "../middleware/auth.js";
import { boardMutationGuard } from "../middleware/board-mutation-guard.js";
import { errorHandler } from "../middleware/error-handler.js";
import { HTTP_LOG_REDACT_PATHS } from "../middleware/http-log-redaction.js";
import { createHttpLogger } from "../middleware/logger.js";
import { aiConnectionRoutes } from "../routes/ai-connections.js";
import { collectEnvironmentSecretRefs, normalizeEnvironmentConfigForPersistence } from "../services/environment-config.js";
import { secretService } from "../services/secrets.js";
import { installAgyPack, startAgyHost } from "./helpers/agy-ssh.fork.js";

const companyId = randomUUID(), otherCompany = randomUUID(), agentId = randomUUID(), otherAgent = randomUUID();
const base = `/api/companies/${companyId}/ai-connections`;
const root = await realpath(await mkdtemp(join(tmpdir(), "agy-board-")));
const home = join(root, "account");
const cli = join(home, ".gemini/antigravity-cli/settings.json");
const shared = join(home, ".gemini/config/config.json");
const canary = randomUUID();
const origin = "http://127.0.0.1:3100";
const app = express();
const owner = request.agent(app).set("Origin", origin), second = request.agent(app).set("Origin", origin);
const assignment = { companyId, agentId, agyOsUser: "test-account", agyHome: home, agyEnvironmentId: randomUUID(), agyPath: join(home, "agy") };
const configure = (entries: unknown[]) => vi.stubEnv("PAPERCLIP_AGY_SIGN_INS", JSON.stringify(entries));
const logs: string[] = [];
const replies: string[] = [];
let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let connectionId: string;
let grantId: string;
let ownerUserId: string;
let host: Awaited<ReturnType<typeof startAgyHost>> | undefined;
let stored: Record<string, unknown>;
let keyFragment: string;
const supportsSsh = process.platform === "linux" && existsSync("/usr/sbin/sshd") && existsSync("/usr/bin/bwrap");

async function member(browser: typeof owner, name: string) {
  const res = await browser.post("/api/auth/sign-up/email").send({ name, email: `${name}@example.test`, password: randomUUID() }).expect(200);
  browser.on("response", (reply: request.Response) => { replies.push(reply.text); });
  return res.body.user.id as string;
}

beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("agy-login-", { localOnly: true });
  db = createDb(database.connectionString);
  vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
  vi.stubEnv("BETTER_AUTH_SECRET", randomBytes(32).toString("hex"));
  const auth = createBetterAuthInstance(db, { deploymentMode: "authenticated", deploymentExposure: "private",
    authBaseUrlMode: "explicit", authPublicBaseUrl: origin, authDisableSignUp: false, allowedHostnames: ["127.0.0.1"], port: 3100 } as Config, [origin]);
  app.all("/api/auth/{*authPath}", createBetterAuthHandler(auth));
  app.use(express.json());
  const stream = new Writable({ write(chunk, _encoding, callback) { logs.push(chunk.toString()); callback(); } });
  app.use(createHttpLogger(pino({ redact: [...HTTP_LOG_REDACT_PATHS] }, stream)));
  app.use(actorMiddleware(db, { deploymentMode: "authenticated", resolveSession: req => resolveBetterAuthSession(auth, req) }));
  app.use("/api", boardMutationGuard(), aiConnectionRoutes(db));
  app.use(errorHandler);
  ownerUserId = await member(owner, "creator");
  const otherUser = await member(second, "manager");
  expect(await db.select({ role: instanceUserRoles.role }).from(instanceUserRoles)).toEqual([]);
  await db.insert(companies).values([
    { id: companyId, name: "Test", issuePrefix: "AGY", defaultResponsibleUserId: ownerUserId },
    { id: otherCompany, name: "Other", issuePrefix: "OTH", defaultResponsibleUserId: ownerUserId },
  ]);
  await db.insert(companyMemberships).values([{ companyId, principalId: ownerUserId }, { companyId, principalId: otherUser },
    { companyId: otherCompany, principalId: ownerUserId }].map(row => ({ ...row, principalType: "user", membershipRole: "owner", status: "active" })));
  await db.insert(agents).values([agentId, otherAgent].map((id, i) => ({ id, companyId, name: `Agent ${i}`, adapterType: "paperclip_runner" })));
  if (supportsSsh) {
    host = await startAgyHost(root);
    const config = await buildSshEnvLabFixtureConfig(host.sshd);
    assignment.agyOsUser = config.username;
    keyFragment = config.privateKey!.split("\n")[2]!.slice(0, 48);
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
  await db.insert(connectionGrantMembers).values({ companyId, grantId, subjectType: "user", subjectId: ownerUserId });
}, 90_000);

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

const status = () => owner.get(`${base}/${connectionId}/agy/status`);
const turnOff = () => owner.post(`${base}/${connectionId}/agy/credits-off`).send({});

it("keeps one visible, owner-only grant when two forms submit the same assignment", async () => {
  const pending = { ...assignment, agyOsUser: "pending-user", agyHome: join(root, "pending"), agyEnvironmentId: randomUUID(), agentId: otherAgent };
  await db.insert(environments).values({ id: pending.agyEnvironmentId, name: "New account", driver: "ssh",
    config: { username: pending.agyOsUser, host: "target.invalid", remoteWorkspacePath: "/workspace" } });
  configure([pending]);
  try {
    await owner.get(`${base}/agy`).expect(200, [{ connectionId: null, environmentId: pending.agyEnvironmentId,
      agentId: otherAgent, osUser: pending.agyOsUser, agentName: "Agent 1", environmentName: "New account" }]);
    const input = { provider: "google", method: "subscription", name: "New account", ownership: "shared",
      agentIds: [otherAgent], agyOsUser: pending.agyOsUser, agyEnvironmentId: pending.agyEnvironmentId, agyAccountEmail: "new@example.test" };
    const [created, repeated] = await Promise.all([owner.post(base).send(input).expect(201), owner.post(base).send(input).expect(201)]);
    expect(repeated.body).toEqual(created.body);
    await db.insert(connectionGrantMembers).values({ companyId, grantId: created.body.grantId, subjectType: "user", subjectId: ownerUserId });
    await second.post(base).send(input).expect(403);
    const grants = await db.select({ grantId: connectionGrants.id, connectionId: connectionGrants.connectionId })
      .from(connectionGrants).innerJoin(toolConnectionInstalls, eq(toolConnectionInstalls.connectionId, connectionGrants.connectionId))
      .where(eq(toolConnectionInstalls.targetId, otherAgent));
    expect(grants).toEqual([created.body]);
    const listed = await owner.get(`${base}/agy`).expect(200);
    expect(listed.body).toMatchObject([{ connectionId: created.body.connectionId, account: input.agyAccountEmail }]);
    const [saved] = await db.select().from(toolConnections).where(eq(toolConnections.id, created.body.connectionId));
    expect(saved!.config.ai).toMatchObject({ agyPath: pending.agyPath, agyAgentId: otherAgent });
    configure([{ ...pending, agyPath: join(root, "another-binary") }]);
    await owner.post(base).send(input).expect(403);
  } finally { configure([assignment]); }
});

it("uses the authenticated board identity and the current company, assignment and install", async () => {
  await request(app).get(`${base}/agy`).expect(401);
  const elsewhere = `/api/companies/${otherCompany}/ai-connections`;
  await owner.get(`${elsewhere}/agy`).expect(200, []);
  expect([403, 404]).toContain((await owner.get(`${elsewhere}/${connectionId}/agy/status`)).status);
  await second.get(`${base}/agy`).expect(200, []);
  await second.get(`${base}/${connectionId}/agy/status`).expect(403);
  await second.post(`${base}/${connectionId}/agy/credits-off`).send({}).expect(403);
  await owner.post(`${base}/${connectionId}/agy/credits-off`).set("Origin", "https://untrusted.invalid").send({}).expect(403);
  configure([]);
  try {
    await owner.get(`${base}/agy`).expect(200, []);
    await status().expect(403);
    await turnOff().expect(403);
  } finally { configure([assignment]); }
  const reassign = (targetId: string) => db.update(toolConnectionInstalls).set({ targetId }).where(eq(toolConnectionInstalls.connectionId, connectionId));
  await reassign(otherAgent);
  try { await status().expect(403); } finally { await reassign(agentId); }
  const local = await owner.post(base).send({ name: "Local", ownership: "shared", provider: "openai", method: "api_key", allAgents: true,
    routing: { kind: "local", protocol: "responses", baseUrl: "http://localhost:5555", auth: "none" },
  }).expect(201);
  await owner.get(`${base}/${local.body.connectionId}/agy/status`).expect(403);
});

it("shows only the assigned terminal command and rejects invalid operator input", async () => {
  const signInCommand = "ssh -t operator@target.invalid 'agy login --no-browser'";
  configure([{ ...assignment, signInCommand }]);
  try {
    const list = await owner.get(`${base}/agy`).expect(200);
    expect(list.body).toEqual([{ connectionId, agentId, agentName: "Agent 0", osUser: assignment.agyOsUser, environmentName: "Assigned host",
      account: "account@example.test", terminalCommand: signInCommand, needsDirectAccess: false }]);
    await second.get(`${base}/agy`).expect(200, []);
    const [saved] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
    expect(JSON.stringify(saved!.config)).not.toContain("operator@target.invalid");
    configure([{ ...assignment, signInCommand: "not\none line" }]);
    await owner.get(`${base}/agy`).expect(422);
  } finally { configure([assignment]); }
  const setHost = (address: string) => db.update(environments).set({ config: { ...stored, host: address, port: 2201 } })
    .where(eq(environments.id, assignment.agyEnvironmentId));
  try {
    await setHost("other.invalid");
    const row = (await owner.get(`${base}/agy`).expect(200)).body[0];
    expect(row.terminalCommand).toBe(`ssh -t -p 2201 ${assignment.agyOsUser}@other.invalid '${assignment.agyPath} login --no-browser'`);
    await setHost("not a host");
    expect((await owner.get(`${base}/agy`).expect(200)).body[0].terminalCommand).toBeNull();
  } finally { await db.update(environments).set({ config: stored }).where(eq(environments.id, assignment.agyEnvironmentId)); }
});

it.runIf(supportsSsh)("uses the assigned SSH key, verifies the pack and account, and keeps the key and CLI output private", async () => {
  const controller = join(root, "controller");
  const pack = await installAgyPack(home, controller);
  vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", JSON.stringify({ [assignment.agyEnvironmentId]: controller }));
  vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH", join(root, "unassigned"));
  await mkdir(join(home, ".gemini/antigravity-cli"), { recursive: true });
  await mkdir(join(home, ".gemini/config"));
  await symlink(join(pack, "node_modules/node/bin/node"), join(home, "node"));
  await writeFile(assignment.agyPath, `#!${join(home, "node")}
const fs = require('node:fs');
const os = require('node:os');
if (process.cwd() !== ${JSON.stringify(home)} || os.userInfo().homedir !== process.cwd() || process.env.HOME !== process.cwd()) process.exit(21);
if (process.argv[2] === '--version') { console.log('1.6.1'); process.exit(0); }
if (process.argv[2] === 'usage') {
  console.log(JSON.stringify({status:'SUCCESS',command:{name:'usage',data:{groups:[{name:'Test',buckets:[{id:'test',window:'5h',remaining_fraction:0.75}]}]}}}));
  process.exit(0);
}
if (process.argv[2] !== 'login' || process.argv[3] !== '--status') process.exit(22);
fs.appendFileSync('status-checks', '.');
console.log('${canary}'); console.error('${canary}');
if (fs.existsSync('status-unknown')) process.exit(7);
process.exit(fs.existsSync('signed-in') ? 0 : 1);
`, { mode: 0o500 });
  await writeFile(cli, JSON.stringify({ useG1Credits: false, other: 3 }));
  await writeFile(shared, JSON.stringify({ userSettings: { useAiCredits: true, theme: "dark" }, unrelated: true }));
  expect((await owner.get(`${base}/${connectionId}/usage`).expect(200)).body).toMatchObject({ status: "error", source: null, limits: [] });
  const denied = await second.post(`${base}/${connectionId}/agy/credits-off`).send({});
  const initial = await status();
  expect(JSON.parse(await readFile(shared, "utf8")).userSettings.useAiCredits).toBe(true);
  const written = await turnOff();
  expect({ otherManager: denied.status, status: initial.status, write: written.status }).toEqual({ otherManager: 403, status: 200, write: 200 });
  expect(initial.body).toEqual({ signedIn: null, creditsOff: false, reason: "credits_on" });
  expect(written.body).toEqual({ signedIn: false, creditsOff: true });
  expect(JSON.parse(await readFile(cli, "utf8"))).toEqual({ useG1Credits: false, other: 3 });
  expect(JSON.parse(await readFile(shared, "utf8"))).toEqual({ userSettings: { useAiCredits: false, theme: "dark" }, unrelated: true });
  const usage = await owner.get(`${base}/${connectionId}/usage`).expect(200);
  expect(usage.body).toMatchObject({ status: "ok", source: "agy_usage", limits: [{ remainingPercent: 75 }] });
  const creditActivity = async () => (await db.select().from(activityLog).where(eq(activityLog.entityId, connectionId)))
    .filter(row => row.action.startsWith("ai_connection.agy_credits_off"));
  const success = await creditActivity();
  const requestId = success.find(row => row.action === "ai_connection.agy_credits_off_requested")!.id;
  expect(success).toHaveLength(3);
  for (const preference of ["useG1Credits", "userSettings.useAiCredits"]) {
    expect(success).toContainEqual(expect.objectContaining({ action: "ai_connection.agy_credits_off",
      details: expect.objectContaining({ attemptId: requestId, preference, creditsOff: true }) }));
  }

  // Both files are readable, but the second directory cannot accept the rename.
  await writeFile(cli, JSON.stringify({ useG1Credits: true, other: 3 }));
  await writeFile(shared, JSON.stringify({ userSettings: { useAiCredits: true } }));
  await chmod(dirname(shared), 0o500);
  try { await turnOff().expect(422); } finally { await chmod(dirname(shared), 0o700); }
  expect(JSON.parse(await readFile(cli, "utf8"))).toEqual({ useG1Credits: false, other: 3 });
  expect(JSON.parse(await readFile(shared, "utf8"))).toEqual({ userSettings: { useAiCredits: true } });
  const partial = (await creditActivity()).filter(row => !success.some(previous => previous.id === row.id));
  const attempt = partial.find(row => row.action === "ai_connection.agy_credits_off_requested")!;
  expect(partial.filter(row => row.action === "ai_connection.agy_credits_off")).toMatchObject([{
    companyId, actorType: "user", actorId: attempt.actorId, details: { attemptId: attempt.id, preference: "useG1Credits", creditsOff: null },
  }]);
  expect(partial.filter(row => row.action === "ai_connection.agy_credits_off_unconfirmed"))
    .toMatchObject([{ details: { attemptId: attempt.id } }]);
  await writeFile(cli, "{}");
  await status().expect(200, { signedIn: null, creditsOff: false, reason: "credits_on" });
  await writeFile(shared, "invalid");
  await turnOff().expect(422);
  expect(await readFile(shared, "utf8")).toBe("invalid");
  expect(await readFile(cli, "utf8")).toBe("{}");
  // An unreadable setting is not credits on: the board says credits are not confirmed off, and nothing launches.
  await status().expect(200, { signedIn: null, creditsOff: false, reason: "credits_unconfirmed" });
  await writeFile(shared, "{}");
  await turnOff().expect(200, { signedIn: false, creditsOff: true });
  // agy drops useG1Credits at startup, because off is Google's default. That account still checks sign-in.
  await writeFile(cli, JSON.stringify({ other: 3 }));
  await status().expect(200, { signedIn: false, creditsOff: true });
  await writeFile(join(home, "signed-in"), "fixture only");
  await status().expect(200, { signedIn: true, creditsOff: true });
  // Google documents only exit 0 (signed in) and 1 (not signed in); any other
  // ending of the status check leaves the sign-in unknown, not signed out.
  await writeFile(join(home, "status-unknown"), "fixture only");
  try { await status().expect(200, { signedIn: null, creditsOff: true, reason: "status_unanswered" }); }
  finally { await rm(join(home, "status-unknown"), { force: true }); }
  const checks = await readFile(join(home, "status-checks"), "utf8");
  expect(checks.length).toBeGreaterThan(0);
  const socket = createServer();
  await new Promise<void>((resolve, reject) => socket.on("error", reject).listen(host!.bus, resolve));
  try { await status().expect(200, { signedIn: null, creditsOff: true, reason: "session_bus" }); }
  finally { await new Promise<void>(resolve => socket.close(() => resolve())); }
  const update = (config: Record<string, unknown>) => db.update(environments).set({ config }).where(eq(environments.id, assignment.agyEnvironmentId));
  await update({ ...stored, privateKeySecretRef: { type: "secret_ref", secretId: randomUUID(), version: "latest" } });
  try { await status().expect(422); } finally { await update(stored); }
  configure([{ ...assignment, agyHome: join(root, "wrong-home") }]);
  try { await turnOff().expect(422); } finally { configure([assignment]); }
  const entry = join(pack, "dist/cli/agy-login.js");
  const bytes = await readFile(entry);
  await writeFile(entry, Buffer.concat([bytes, Buffer.from("\n")]));
  try { await status().expect(422); } finally { await writeFile(entry, bytes); }
  expect(await readFile(join(home, "status-checks"), "utf8")).toBe(checks);
  await status().expect(200, { signedIn: true, creditsOff: true });
  const sshLog = await readFile(host!.sshd.sshdLogPath, "utf8");
  expect(sshLog.includes("Accepted publickey")).toBe(true);
  expect(logs.some(line => line.includes("/agy/credits-off"))).toBe(true);
  const activities = await db.select().from(activityLog).where(eq(activityLog.companyId, companyId));
  expect(activities.some(row => row.action === "ai_connection.agy_credits_off")).toBe(true);
  expect(replies.some(reply => reply.includes('"signedIn":true'))).toBe(true);
  const output = [sshLog, ...logs, ...replies, JSON.stringify(activities)].join("\n");
  for (const value of [canary, keyFragment, "BEGIN OPENSSH PRIVATE KEY"]) expect(output.includes(value)).toBe(false);
}, 90_000);
