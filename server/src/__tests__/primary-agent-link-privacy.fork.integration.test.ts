// test-budget:allow-standalone-db: exercise the authenticated agent and board routes with real rows and real keys.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, authUsers, companyMemberships, heartbeatRuns, issueComments, issues, userCompanyPreferences } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { recoveryPostgresSupport } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

// Fork: the primary agent of a company's owner reads every task there, private ones too. The thread between one person's
// primary agents is the exception the product owner decided: only that person and their own agent in the company read it.
describe.skipIf(!recoveryPostgresSupport.supported)("who reads the thread of a person's primary agent link", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const old = { secret: process.env.PAPERCLIP_AGENT_JWT_SECRET, privacy: process.env.PAPERCLIP_ISSUE_PRIVACY_MODE };
  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    server = await startRunnerApiTestServer({ humanSessions: true });
  }, 90_000);
  afterAll(async () => {
    await server?.close();
    for (const [key, value] of [["PAPERCLIP_AGENT_JWT_SECRET", old.secret], ["PAPERCLIP_ISSUE_PRIVACY_MODE", old.privacy]] as const) {
      if (value === undefined) delete process.env[key]; else process.env[key] = value;
    }
  });

  it("the person's own agent does, another owner's primary agent does not, in any route, list, search or feed", async () => {
    const { db } = server;
    const f = await server.fixture({ conversation: true, disableWakeOnDemand: true });
    const { companyId, agentId: ownersAgent, runId } = f, owner = f.responsibleUserId!;
    await db.update(companyMemberships).set({ membershipRole: "owner" }).where(and(eq(companyMemberships.companyId, companyId),
      eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, owner)));
    const ada = randomUUID(), adasAgent = randomUUID(), adasRun = randomUUID(), thread = randomUUID(), ordinary = randomUUID(), link = randomUUID();
    await db.insert(authUsers).values({ id: ada, name: "Ada", email: `${ada}@example.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: ada, membershipRole: "member", status: "active" });
    await db.insert(agents).values({ companyId, id: adasAgent, name: "Ada's agent", createdByUserId: ada, adapterType: "paperclip_runner",
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, status: "running" });
    await db.insert(userCompanyPreferences).values([
      { companyId, userId: owner, primaryAgentId: ownersAgent, primaryAgentInitialized: true },
      { companyId, userId: ada, primaryAgentId: adasAgent, primaryAgentInitialized: true },
    ]);
    const task = { companyId, status: "in_progress", visibility: "private", responsibleUserId: ada, assigneeAgentId: adasAgent };
    await db.insert(issues).values([
      { ...task, id: thread, title: "Messages with your other agent", privacyRootIssueId: thread, originKind: "primary_agent_link", originId: link },
      { ...task, id: ordinary, title: "Ada's ordinary private task", privacyRootIssueId: ordinary },
    ]);
    await db.insert(heartbeatRuns).values({ id: adasRun, companyId, agentId: adasAgent, status: "running", responsibleUserId: ada,
      invocationSource: "assignment", contextSnapshot: { issueId: thread } });
    await db.update(issues).set({ executionRunId: adasRun, checkoutRunId: adasRun }).where(eq(issues.id, thread));
    await db.insert(activityLog).values([
      { companyId, actorType: "user", actorId: ada, action: "primary_agent_link.made", entityType: "primary_agent_link", entityId: link },
      { companyId, actorType: "user", actorId: ada, action: "company.updated", entityType: "company", entityId: companyId },
    ]);

    const get = async (agent: string, run: string, user: string, path: string) => {
      const token = createLocalAgentJwt(agent, companyId, "paperclip_runner", run, user)!;
      const response = await fetch(`${server.apiUrl}/api${path}`, { headers: { authorization: `Bearer ${token}`, "x-paperclip-run-id": run } });
      return { status: response.status, body: await response.json().catch(() => null) };
    };
    const asOwnersAgent = (path: string) => get(ownersAgent, runId, owner, path);
    const secret = `Between my agents ${randomUUID()}`, plain = `Ordinary words ${randomUUID()}`;
    await db.insert(issueComments).values([
      { companyId, issueId: thread, body: secret, authorType: "agent" }, { companyId, issueId: ordinary, body: plain, authorType: "agent" },
    ]);
    const ordinaryRun = randomUUID();
    await db.insert(heartbeatRuns).values({ id: ordinaryRun, companyId, agentId: adasAgent, status: "succeeded", responsibleUserId: ada,
      invocationSource: "assignment", contextSnapshot: { issueId: ordinary } });
    const both = async (path: (id: { issue: string; run: string }) => string) => [
      await asOwnersAgent(path({ issue: ordinary, run: ordinaryRun })), await asOwnersAgent(path({ issue: thread, run: adasRun }))] as const;
    // The same question about Ada's ordinary private task and about her link thread: the owner's agent reads the first, as before, and not the second.
    for (const path of [
      ({ issue }) => `/issues/${issue}`, ({ issue }) => `/issues/${issue}/comments`, ({ issue }) => `/issues/${issue}/runs`, ({ issue }) => `/issues/${issue}/activity`,
      ({ run }) => `/heartbeat-runs/${run}`, ({ run }) => `/heartbeat-runs/${run}/events`, ({ run }) => `/heartbeat-runs/${run}/issues`,
    ] as Array<(id: { issue: string; run: string }) => string>) {
      const [control, linked] = await both(path);
      const name = path({ issue: "TASK", run: "RUN" });
      expect.soft({ name, control: control.status }).toEqual({ name, control: 200 });
      // The tasks of a run answer an empty list when the run may not be read (an existing contract).
      const refused = [403, 404].includes(linked.status) || (Array.isArray(linked.body) && linked.body.length === 0);
      expect.soft({ name, refused, status: linked.status }).toMatchObject({ name, refused: true });
    }
    // Ada's own agent, for Ada, reads her thread.
    const own = await get(adasAgent, adasRun, ada, `/issues/${thread}/comments`);
    expect(own.status).toBe(200);
    expect(JSON.stringify(own.body)).toContain(secret);
    // Lists, search and feeds: Ada's ordinary task is there, the thread is not.
    for (const [path, there, absent] of [
      [`/companies/${companyId}/issues?limit=200`, ordinary, thread], [`/companies/${companyId}/issues?q=${encodeURIComponent("Ordinary words")}`, ordinary, thread],
      [`/companies/${companyId}/issues?q=${encodeURIComponent("Between my agents")}`, "[", thread], // A run that may not be read stays in this list as a row without its task or content.
      [`/companies/${companyId}/heartbeat-runs?limit=200`, ordinary, thread],
      [`/companies/${companyId}/activity?limit=200`, "company.updated", "primary_agent_link"],
    ] as const) {
      const answer = await asOwnersAgent(path), text = JSON.stringify(answer.body);
      expect.soft({ path, status: answer.status, has: text.includes(there), leaks: text.includes(absent) || text.includes(secret) }).toEqual({ path, status: 200, has: true, leaks: false });
    }
    // An owner's agent still reads the thread of its own person, in a run on that thread.
    await db.insert(issues).values({ ...task, id: link, responsibleUserId: owner, assigneeAgentId: ownersAgent, title: "The owner's own thread", privacyRootIssueId: link, originKind: "primary_agent_link", originId: randomUUID() });
    const onItsThread = randomUUID();
    await db.insert(heartbeatRuns).values({ id: onItsThread, companyId, agentId: ownersAgent, status: "running", responsibleUserId: owner,
      invocationSource: "assignment", contextSnapshot: { taskId: link } });
    expect([(await get(ownersAgent, onItsThread, owner, `/issues/${link}`)).status, (await asOwnersAgent(`/issues/${link}`)).status]).toEqual([200, 404]);
  }, 60_000);
});
