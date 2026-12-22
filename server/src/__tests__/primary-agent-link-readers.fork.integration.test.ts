// test-budget:allow-standalone-db: exercise the real routes with real rows, sessions, keys and stored files.
import { createHash, randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, authUsers, companies, companyLogos, companyMemberships, heartbeatRuns, instanceUserRoles, issueComments, issues, projects,
  userCompanyPreferences,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { recoveryPostgresSupport } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

// Fork: the thread of a person's primary agent link is read by that person, signed in, and by their own agent in the company.
// These are the ways around the task page: a company export, an agent's sessions and state, a key or an assistant connection
// that acts as the person, a delegated inbox, a saved API answer and a cached task list.
const ORIGIN = "https://readers.example.test";
const sha256 = (value: string) => createHash("sha256").update(value).digest("hex");

describe.skipIf(!recoveryPostgresSupport.supported)("the ways around a private link thread", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const old = { PAPERCLIP_AGENT_JWT_SECRET: process.env.PAPERCLIP_AGENT_JWT_SECRET, PAPERCLIP_ISSUE_PRIVACY_MODE: process.env.PAPERCLIP_ISSUE_PRIVACY_MODE };
  // Ada has the link. Olu owns the company, Ben is a member of it, and Ivy is a member and an instance admin.
  const w = {} as { companyId: string; prefix: string; ada: string; ben: string; olu: string; ivy: string; adasAgent: string; olusAgent: string; olusRun: string;
    worker: string; project: string; thread: string; threadIdentifier: string; ordinary: string; threadRun: string; ordinaryRun: string; secret: string; plain: string };
  let number = 100;

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    server = await startRunnerApiTestServer({ humanSessions: true, authPublicBaseUrl: ORIGIN });
    const { db } = server;
    const f = await server.fixture({ conversation: true, disableWakeOnDemand: true });
    Object.assign(w, { companyId: f.companyId, olu: f.responsibleUserId!, olusAgent: f.agentId, olusRun: f.runId, ada: randomUUID(), ben: randomUUID(), ivy: randomUUID(),
      adasAgent: randomUUID(), worker: randomUUID(), project: randomUUID(), secret: `Quillfeather ${randomUUID()}`, plain: `Ordinary words ${randomUUID()}` });
    const { companyId } = w;
    w.prefix = (await db.select().from(companies).where(eq(companies.id, companyId)))[0]!.issuePrefix;
    await db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, w.olu)));
    for (const [id, name] of [[w.ada, "Ada"], [w.ben, "Ben"], [w.ivy, "Ivy"]] as const) {
      await db.insert(authUsers).values({ id, name, email: `${id}@example.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, membershipRole: "operator", status: "active" });
    }
    await db.insert(instanceUserRoles).values({ userId: w.ivy, role: "instance_admin" });
    for (const [id, name, createdByUserId] of [[w.adasAgent, "Ada's agent", w.ada], [w.worker, "Worker", w.olu]] as const) {
      await db.insert(agents).values({ companyId, id, name, createdByUserId, adapterType: "paperclip_runner", adapterConfig: { provider: "codex" },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, status: "idle" });
    }
    await db.insert(userCompanyPreferences).values([
      { companyId, userId: w.olu, primaryAgentId: w.olusAgent, primaryAgentInitialized: true },
      { companyId, userId: w.ada, primaryAgentId: w.adasAgent, primaryAgentInitialized: true },
    ]);
    await db.insert(projects).values({ id: w.project, companyId, name: "Shared plans", status: "in_progress" });
    w.thread = await task({ title: "Messages with your other agent", originKind: "primary_agent_link", originId: randomUUID(), projectId: w.project });
    w.threadIdentifier = `${w.prefix}-${number}`;
    w.ordinary = await task({ title: "Ada's ordinary private task", projectId: w.project });
    await db.insert(issueComments).values([
      { companyId, issueId: w.thread, body: w.secret, authorType: "agent" }, { companyId, issueId: w.ordinary, body: w.plain, authorType: "agent" },
    ]);
    w.threadRun = await run(w.thread, "failed", { error: w.secret });
    w.ordinaryRun = await run(w.ordinary, "succeeded");
  }, 90_000);
  afterAll(async () => {
    await server?.close();
    for (const [key, value] of Object.entries(old)) if (value === undefined) delete process.env[key]; else process.env[key] = value;
  });

  /** A private task of Ada's with her agent on it, unless the values say otherwise. */
  async function task(values: Partial<typeof issues.$inferInsert> & { title: string }) {
    const id = randomUUID();
    number += 1;
    await server.db.insert(issues).values({ id, companyId: w.companyId, issueNumber: number, identifier: `${w.prefix}-${number}`, status: "in_progress",
      visibility: "private", privacyRootIssueId: id, responsibleUserId: w.ada, assigneeAgentId: w.adasAgent, ...values });
    return id;
  }
  async function run(issueId: string, status: string, values: Partial<typeof heartbeatRuns.$inferInsert> = {}) {
    const id = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id, companyId: w.companyId, agentId: w.adasAgent, status, responsibleUserId: w.ada, issueId,
      invocationSource: "assignment", contextSnapshot: { issueId }, ...(status === "running" ? {} : { finishedAt: new Date() }), ...values });
    return id;
  }
  type Reader = Record<string, string>;
  const signedIn = async (userId: string): Promise<Reader> => ({ cookie: await server.humanSession(userId), origin: server.apiUrl });
  const asAgent = (agentId: string, runId: string, userId: string): Reader =>
    ({ authorization: `Bearer ${createLocalAgentJwt(agentId, w.companyId, "paperclip_runner", runId, userId)!}`, "x-paperclip-run-id": runId });
  async function call(reader: Reader, path: string, body?: unknown, method = body === undefined ? "GET" : "POST") {
    const response = await fetch(`${server.apiUrl}${path}`, { method, headers: { ...reader, ...(body === undefined ? {} : { "content-type": "application/json" }) },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    const text = await response.text();
    let json: any = null;
    try { json = JSON.parse(text); } catch { /* not JSON */ }
    return { status: response.status, text, json };
  }
  const attach = async (issueId: string, text: string) => {
    const form = new FormData();
    form.append("issueLevel", "true");
    form.append("file", new Blob([text], { type: "text/plain" }), "memo.txt");
    const response = await fetch(`${server.apiUrl}/api/companies/${w.companyId}/issues/${issueId}/attachments`, { method: "POST", headers: await signedIn(w.ada), body: form });
    expect(response.status, await response.clone().text()).toBe(201);
    return (await response.json() as { assetId: string }).assetId;
  };
  /** Nothing of the thread in an answer: not its text, not its id. */
  const holds = (text: string) => text.includes(w.secret) || text.includes(w.thread);

  it("a company export leaves the thread out: of everything, of its project, by its name, and its attached file wherever it is named", async () => {
    const memo = `${w.secret} memo`, open = `Open memo ${randomUUID()}`;
    const threadFile = await attach(w.thread, memo), openFile = await attach(w.ordinary, open);
    // An ordinary task that names both files: only the one of the ordinary task may travel with it.
    await server.db.update(issues).set({ description: [threadFile, openFile].map((id) => `[memo](/api/assets/${id}/content)`).join("\n") }).where(eq(issues.id, w.ordinary));
    await server.db.insert(companyLogos).values({ companyId: w.companyId, assetId: threadFile });
    // An export needs no right beyond membership today: Ben, an ordinary member, asks for it, and so does the owner.
    const ben = await signedIn(w.ben), include = { company: true, issues: true, projects: true };
    for (const [name, selection, ordinaryThere] of [
      ["everything", {}, true], ["its project", { projectIssues: [w.project] }, true],
      ["its id", { issues: [w.thread] }, null], ["its identifier", { issues: [w.threadIdentifier, w.ordinary] }, true],
    ] as const) {
      for (const [path, exporter] of [["exports", ben], ["exports/preview", ben], ["exports", await signedIn(w.olu)]] as const) {
        const answer = await call(exporter, `/api/companies/${w.companyId}/${path}`, { include, ...selection });
        const { warnings, ...exported } = answer.json as { warnings: string[]; files?: unknown; [key: string]: unknown };
        const text = JSON.stringify(exported);
        expect.soft({ name, path, status: answer.status, thread: holds(text) || text.includes("Messages with your other agent"), file: text.includes(sha256(memo)) })
          .toEqual({ name, path, status: 200, thread: false, file: false });
        if (ordinaryThere) expect.soft({ name, path, ordinary: text.includes("Ada's ordinary private task") }).toEqual({ name, path, ordinary: true });
        expect.soft({ name, path, logo: Object.keys(exported.files ?? {}).some((file) => file.startsWith("images/company-logo")) }).toEqual({ name, path, logo: false });
        if (ordinaryThere && path === "exports") expect.soft({ name, openFile: text.includes(sha256(open)) }).toEqual({ name, openFile: true });
        // A selector that names the thread is answered as for a task that is not there.
        for (const warning of warnings.filter((line) => line.includes(w.thread) || line.includes(w.threadIdentifier))) {
          expect.soft(warning).toMatch(/^Issue selector ".*" was not found and was skipped\.$/);
        }
      }
    }
    // He gets nothing of the thread itself and of its file either.
    for (const path of [`/api/issues/${w.thread}`, `/api/issues/${w.thread}/comments`, `/api/assets/${threadFile}/content`]) {
      const answer = await call(ben, path);
      expect.soft({ path, refused: [403, 404].includes(answer.status), thread: holds(answer.text) }).toEqual({ path, refused: true, thread: false });
    }
  }, 60_000);
});
