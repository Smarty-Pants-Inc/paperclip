import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, environments, startEmbeddedPostgresTestDatabase, toolConnectionInstalls } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { aiConnectionRoutes } from "../routes/ai-connections.js";

// test-budget:allow-standalone-db: the board must use the current installed grant, not a browser-supplied target.
const companyId = randomUUID(), userId = randomUUID(), agentId = randomUUID(), other = randomUUID();
const otherUser = randomUUID();
let actor = userId;
const assignment = { companyId, agentId, agyOsUser: "test-seat", agyHome: "/home/test-seat", agyEnvironmentId: randomUUID(), agyPath: "/opt/test/agy" };
const intent = { provider: "google", method: "subscription", name: "Test seat", ownership: "shared", agentIds: [agentId] };
const base = `/api/companies/${companyId}/ai-connections`;
const app = express();
const home = await realpath(await mkdtemp(join(tmpdir(), "agy-seat-")));
const cli = join(home, ".gemini/antigravity-cli/settings.json");
const shared = join(home, ".gemini/config/config.json");
const path = join(home, "peer.cjs");
const peer = `#!${process.execPath}
if (process.argv[2] === '--version') { console.log('1.6.1'); process.exit(0); }
if (process.argv[2] !== 'login') process.exit(17);
const fs = require('node:fs');
if (process.argv[3] === '--status') {
  console.log('private status output');
  process.exit(fs.existsSync('signed-in') ? 0 : 1);
}
process.exit(18);
`;
const agy = { path, home, osUser: assignment.agyOsUser, size: Buffer.byteLength(peer), sha256: createHash("sha256").update(peer).digest("hex") };
// Substitute only the external SSH destination. Run the pack entry point and
// real descriptor-bound subprocesses with a disposable home, never an OS account.
const entry = new URL("../../../packages/paperclip-runner/src/cli/agy-login.ts", import.meta.url).href;
let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let connectionId: string;

beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("agy-login-", { localOnly: true });
  db = createDb(database.connectionString);
  await db.insert(authUsers).values([userId, otherUser].map(id => ({ id, name: "Board", email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date() })));
  await db.insert(companies).values({ id: companyId, name: "Test", issuePrefix: "AGY", defaultResponsibleUserId: userId });
  await db.insert(companyMemberships).values([userId, otherUser].map(principalId => ({ companyId, principalType: "user", principalId, membershipRole: "owner", status: "active" })));
  await db.insert(agents).values([agentId, other].map((id, i) => ({ id, companyId, name: `Agent ${i}`, adapterType: "paperclip_runner" })));
  await db.insert(environments).values({ id: assignment.agyEnvironmentId, driver: "ssh", name: "Test server",
    config: { host: "target.invalid", username: assignment.agyOsUser, remoteWorkspacePath: "/workspace" } });
  vi.stubEnv("PAPERCLIP_AGY_SIGN_INS", JSON.stringify([assignment]));
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = { type: "board", userId: actor, source: "local_implicit", isInstanceAdmin: true, companyIds: [companyId] };
    next();
  });
  await mkdir(join(home, ".gemini/antigravity-cli"), { recursive: true });
  await mkdir(join(home, ".gemini/config"));
  await writeFile(path, peer, { mode: 0o500 });
  app.use("/api", aiConnectionRoutes(db, { agyTarget: async (_, company, seat, action) => {
    expect(company).toBe(companyId);
    expect(seat.agyOsUser).toBe(assignment.agyOsUser);
    return { command: process.execPath, args: ["--import", import.meta.resolve("tsx"), "--input-type=module", "-e",
      `import {runAgyLogin} from ${JSON.stringify(entry)}; await runAgyLogin(${JSON.stringify(agy)}, ${JSON.stringify(action)});`],
      stdinPrefix: "", cleanup: async () => {} };
  } }));
  app.use(errorHandler);
  const create = (id: string) => request(app).post(base).send({ ...intent, agentIds: [id], agyOsUser: assignment.agyOsUser,
    agyEnvironmentId: assignment.agyEnvironmentId, agyAccountEmail: "seat@example.test" });
  await request(app).get(`${base}/agy`).expect(200, [{ connectionId: null, environmentId: assignment.agyEnvironmentId,
    agentId, osUser: "test-seat", agentName: "Agent 0", environmentName: "Test server" }]);
  await create(other).expect(403);
  connectionId = (await create(agentId).expect(201)).body.connectionId;
}, 90_000);

afterAll(async () => {
  vi.unstubAllEnvs();
  await db?.$client.end();
  await database?.cleanup();
  await rm(home, { recursive: true, force: true });
});

it("lists only assigned accounts without exposing the operator home or executable", async () => {
  const accounts = await request(app).get(`${base}/agy`).expect(200);
  expect(accounts.body).toEqual([{ connectionId, agentId, agentName: "Agent 0", osUser: "test-seat", environmentName: "Test server", account: "seat@example.test" }]);
  vi.stubEnv("PAPERCLIP_AGY_SIGN_INS", "[]");
  try {
    await request(app).get(`${base}/agy`).expect(200, []);
    await request(app).get(`${base}/${connectionId}/agy/status`).expect(403);
  } finally { vi.stubEnv("PAPERCLIP_AGY_SIGN_INS", JSON.stringify([assignment])); }
});

it("does not offer someone else’s account, a different agent’s install or a non-agy connection", async () => {
  const check = () => request(app).get(`${base}/${connectionId}/agy/status`);
  actor = otherUser;
  try {
    await request(app).get(`${base}/agy`).expect(200, []);
    await check().expect(403);
    await request(app).post(`${base}/${connectionId}/agy/credits-off`).send({}).expect(403);
  } finally { actor = userId; }
  const reassign = (targetId: string) => db.update(toolConnectionInstalls).set({ targetId }).where(eq(toolConnectionInstalls.connectionId, connectionId));
  await reassign(other);
  try { await check().expect(403); } finally { await reassign(agentId); }
  const local = await request(app).post(base).send({
    name: "Local", ownership: "shared", provider: "openai", method: "api_key", allAgents: true,
    routing: { kind: "local", protocol: "responses", baseUrl: "http://localhost:5555", auth: "none" },
  }).expect(201);
  await request(app).get(`${base}/${local.body.connectionId}/agy/status`).expect(403);
});

it("reads the CLI exit code, requires both explicit booleans and preserves other account preferences", async () => {
  const status = () => request(app).get(`${base}/${connectionId}/agy/status`);
  const turnOff = () => request(app).post(`${base}/${connectionId}/agy/credits-off`).send({});
  await writeFile(cli, JSON.stringify({ useG1Credits: false, other: 3 }));
  await writeFile(shared, JSON.stringify({ userSettings: { useAiCredits: true, theme: "dark" }, unrelated: true }));
  await status().expect(200, { signedIn: false, creditsOff: false });
  await turnOff().expect(200, { signedIn: false, creditsOff: true });
  expect(JSON.parse(await readFile(cli, "utf8"))).toEqual({ useG1Credits: false, other: 3 });
  expect(JSON.parse(await readFile(shared, "utf8"))).toEqual({ userSettings: { useAiCredits: false, theme: "dark" }, unrelated: true });
  await writeFile(cli, "{}");
  await status().expect(200, { signedIn: false, creditsOff: false });
  await writeFile(shared, "invalid");
  await turnOff().expect(422);
  expect(await readFile(shared, "utf8")).toBe("invalid");
  expect(await readFile(cli, "utf8")).toBe("{}");
  await writeFile(shared, "{}");
  await turnOff().expect(200, { signedIn: false, creditsOff: true });
  await writeFile(join(home, "signed-in"), "fixture only");
  await status().expect(200, { signedIn: true, creditsOff: true });
}, 30_000);
