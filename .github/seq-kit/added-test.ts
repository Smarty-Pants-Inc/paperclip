import { createHash, randomUUID } from "node:crypto";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, eq, inArray } from "drizzle-orm";
import { activityLog, agentApiKeys, approvals, issueAccessGrants, agentWakeupRequests, agents, authUsers, budgetIncidents, budgetPolicies, channels, companies, companyMemberships, decisions, heartbeatRunEvents, heartbeatRuns, issueApprovals, issueComments, issueThreadInteractions, instanceUserRoles, issueWorkProducts, issues, principalPermissionGrants, scheduledBoardPosts, projects, routineRevisions, routineRuns, routines, userCompanyPreferences } from "@paperclipai/db";
import { authorizationService } from "../services/authorization.js";
import { boardAuthService } from "../services/board-auth.js";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { createPluginWorkerHandle } from "../services/plugin-worker-manager.js";
import { readHostCallPolicyRefusal } from "@paperclipai/plugin-sdk";
import { decisionService } from "../services/decisions.js";
import { createScheduledBoardPostsWorker } from "../services/headless-events-schedules-interactions.js";
import { withPluginInteractionOrigin } from "../services/plugin-interaction-context.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

/**
 * Another person's primary agent is theirs to control. These are real routes on a real
 * database, signed in as real sessions. A company member may read the owner's conversation
 * with it, but may not change, pause, end, wake or assign work to the agent, and may not write
 * in that conversation. The owner and an instance admin stay allowed (the controls), so a fix
 * cannot get there by refusing everyone, and an agent that is nobody's primary agent keeps
 * today's behavior.
 */
if (!support.supported) console.warn(`Skipping primary agent read-only tests: ${support.reason}`);
describe.skipIf(!support.supported)("another person's primary agent is read-only", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let companyId: string;
  const originalSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const cookies = new Map<string, string>();
  let owner: string, member: string, admin: string;
  // What a signed-in member of a company holds by default on a real instance (read from a live one).
  const MEMBER_GRANTS = ["agents:create", "agents:configure", "skills:create", "environments:manage", "users:invite", "tasks:assign",
    "tools:manage_connections", "tools:manage_profiles", "tools:manage_runtime", "tools:use"];

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer({ humanSessions: true });
    await instanceSettingsService(server.db).updateExperimental({ enableAgentChat: true });
    companyId = (await server.fixture({ connectionScenario: "fresh", disableWakeOnDemand: true })).companyId;
    // One sign-in each: the auth endpoint rate-limits repeated sign-ins.
    [owner, member, admin] = [await person("owner"), await person("member"), await person("admin")];
  }, 90_000);
  afterAll(async () => {
    await server?.close();
    if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
  });

  async function person(role: "owner" | "member" | "admin", signIn = true) {
    const id = `${role}-${randomUUID()}`;
    await server.db.insert(authUsers).values({ id, name: `${role} person`, email: `${id}@fixture.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await server.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "member" });
    await server.db.insert(principalPermissionGrants).values(MEMBER_GRANTS.map(permissionKey => ({ companyId, principalType: "user", principalId: id, permissionKey })));
    if (role === "admin") await server.db.insert(instanceUserRoles).values({ userId: id, role: "instance_admin" });
    if (signIn) cookies.set(id, await server.humanSession(id));
    return id;
  }
  async function agent(createdByUserId: string) {
    const id = randomUUID();
    await server.db.insert(agents).values({
      id, companyId, name: `Agent ${id.slice(0, 6)}`, adapterType: "paperclip_runner", adapterConfig: { provider: "codex" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, status: "idle", createdByUserId,
    });
    return id;
  }
  /** A person's primary agent: created by them and set as their primary. */
  async function mainAgent(ownerId: string) {
    const id = await agent(ownerId);
    await server.db.insert(userCompanyPreferences).values({ companyId, userId: ownerId, primaryAgentId: id, primaryAgentInitialized: true })
      .onConflictDoUpdate({ target: [userCompanyPreferences.companyId, userCompanyPreferences.userId], set: { primaryAgentId: id } });
    return id;
  }
  const call = (userId: string, method: string, path: string, body?: unknown) => fetch(`${server.apiUrl}/api${path}`, {
    method, headers: { ...(body instanceof FormData ? {} : { "Content-Type": "application/json" }), Cookie: cookies.get(userId)!, Origin: server.apiUrl },
    ...(body === undefined ? {} : { body: body instanceof FormData ? body : JSON.stringify(body) }),
  });
  const status = async (userId: string, method: string, path: string, body?: unknown) => {
    const response = await call(userId, method, path, body);
    if (process.env.DEBUG_RO) console.log(method, path.replace(/[0-9a-f-]{36}/g, ":id"), response.status, (await response.clone().text()).slice(0, 200));
    return response.status;
  };
  async function chatWith(userId: string, agentId: string) {
    const response = await call(userId, "POST", `/companies/${companyId}/chats/${agentId}`, {});
    expect(response.status, "a person can open their own chat").toBe(200);
    return (await response.json()).id as string;
  }
  const wakeRequests = (agentId: string) => server.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
    .where(eq(agentWakeupRequests.agentId, agentId)).then(rows => rows.length);

  it("(1) refuses a non-owner editing, pausing, ending or keying it; the owner and an instance admin may", async () => {
    const agentId = await mainAgent(owner);
    // controls
    expect(await status(owner, "PATCH", `/agents/${agentId}`, { title: "Set by the owner" })).toBe(200);
    expect(await status(admin, "PATCH", `/agents/${agentId}`, { title: "Set by an instance admin" })).toBe(200);
    // wanted: refused
    expect.soft(await status(member, "PATCH", `/agents/${agentId}`, { title: "Hijacked" }), "edit").toBe(403);
    expect.soft(await status(member, "POST", `/agents/${agentId}/pause`, {}), "pause").toBe(403);
    expect.soft(await status(member, "POST", `/agents/${agentId}/resume`, {}), "resume").toBe(403);
    expect.soft(await status(member, "POST", `/agents/${agentId}/terminate`, {}), "terminate").toBe(403);
    expect.soft(await status(member, "PATCH", `/agents/${agentId}/permissions`, { canCreateAgents: true, canAssignTasks: true }), "permissions").toBe(403);
    expect.soft(await status(member, "POST", `/agents/${agentId}/keys`, { name: "someone else's key" }), "create a key").toBe(403);
    const [row] = await server.db.select().from(agents).where(eq(agents.id, agentId));
    expect(row.title).not.toBe("Hijacked");
    expect(row.status).toBe("idle");
    expect(await server.db.select({ id: agentApiKeys.id }).from(agentApiKeys).where(eq(agentApiKeys.agentId, agentId))).toHaveLength(0);
    // controls: the owner can still pause and resume it
    expect(await status(owner, "POST", `/agents/${agentId}/pause`, {})).toBe(200);
    expect(await status(owner, "POST", `/agents/${agentId}/resume`, {})).toBe(200);
  });

  it("(1g) keys: a member can neither create nor revoke one; the owner creates and revokes", async () => {
    const agentId = await mainAgent(owner);
    const keysOf = () => server.db.select({ id: agentApiKeys.id, revokedAt: agentApiKeys.revokedAt }).from(agentApiKeys).where(eq(agentApiKeys.agentId, agentId));
    expect.soft(await status(member, "POST", `/agents/${agentId}/keys`, { name: "someone else's key" }), "create").toBe(403);
    expect(await keysOf(), "no key created").toHaveLength(0);
    const created = await call(owner, "POST", `/agents/${agentId}/keys`, { name: "the owner's key" });
    expect(created.status, "control: the owner creates one").toBe(201);
    const keyId = ((await created.json()) as { id: string }).id;
    expect.soft(await status(member, "DELETE", `/agents/${agentId}/keys/${keyId}`), "revoke").toBe(403);
    expect((await keysOf())[0]?.revokedAt, "still active").toBeNull();
    expect(await status(owner, "DELETE", `/agents/${agentId}/keys/${keyId}`), "control: the owner revokes it").toBe(200);
    expect((await keysOf())[0]?.revokedAt, "revoked").not.toBeNull();
  });

  it("(1c) refuses a non-owner setting its budget or deciding its budget stop; the owner may", async () => {
    const agentId = await mainAgent(owner);
    expect.soft(await status(member, "PATCH", `/agents/${agentId}/budgets`, { budgetMonthlyCents: 1 }), "set its budget").toBe(403);
    expect.soft(await status(member, "POST", `/companies/${companyId}/budgets/policies`, { scopeType: "agent", scopeId: agentId, amount: 1 }),
      "set its budget policy").toBe(403);
    expect(await status(owner, "PATCH", `/agents/${agentId}/budgets`, { budgetMonthlyCents: 5000 }), "control: the owner sets it").toBe(200);
    const [policy] = await server.db.select().from(budgetPolicies).where(and(eq(budgetPolicies.companyId, companyId), eq(budgetPolicies.scopeId, agentId)));
    expect(policy?.amount, "the owner's budget stands").toBe(5000);
    const now = new Date();
    const [incident] = await server.db.insert(budgetIncidents).values({ companyId, policyId: policy!.id, scopeType: "agent", scopeId: agentId,
      metric: policy!.metric, windowKind: policy!.windowKind, windowStart: now, windowEnd: new Date(now.getTime() + 86_400_000),
      thresholdType: "hard", amountLimit: 5000, amountObserved: 5000 }).returning();
    expect.soft(await status(member, "POST", `/companies/${companyId}/budget-incidents/${incident.id}/resolve`, { action: "keep_paused" }),
      "decide its budget stop").toBe(403);
    expect(await status(owner, "POST", `/companies/${companyId}/budget-incidents/${incident.id}/resolve`, { action: "keep_paused" }),
      "control: the owner decides it").not.toBe(403);
  });

  it("(1d) refuses a permission manager changing its grants or interaction permissions; the owner's manager rights stand", async () => {
    const agentId = await mainAgent(owner);
    // A member who may manage permissions (company admins hold this): still not theirs to change.
    const managers = [member, owner];
    await server.db.insert(principalPermissionGrants).values(managers.map(principalId =>
      ({ companyId, principalType: "user", principalId, permissionKey: "users:manage_permissions" })));
    try {
      expect.soft(await status(member, "PATCH", `/agents/${agentId}/permission-grants`, { permissionKey: "tasks:assign", enabled: false }),
        "change its grants").toBe(403);
      expect.soft(await status(member, "PATCH", `/agents/${agentId}/interaction-permissions`, { canReceiveAssignmentsFromAgents: false }),
        "change its interaction permissions").toBe(403);
      expect(await status(owner, "PATCH", `/agents/${agentId}/permission-grants`, { permissionKey: "tasks:assign", enabled: false }),
        "control: the owner, a permission manager too").toBe(200);
      expect(await status(owner, "PATCH", `/agents/${agentId}/interaction-permissions`, { canReceiveAssignmentsFromAgents: false }),
        "control: the owner").toBe(200);
    } finally {
      for (const principalId of managers) await server.db.delete(principalPermissionGrants).where(and(eq(principalPermissionGrants.companyId, companyId),
        eq(principalPermissionGrants.principalId, principalId), eq(principalPermissionGrants.permissionKey, "users:manage_permissions")));
    }
  });

  it("(1e) refuses a company import that replaces it; the owner's import may", async () => {
    const agentId = await mainAgent(owner);
    const [{ name }] = await server.db.select({ name: agents.name }).from(agents).where(eq(agents.id, agentId));
    const exported = await call(owner, "POST", `/companies/${companyId}/export`,
      { include: { company: false, agents: true, projects: false, issues: false }, agents: [agentId] });
    expect(exported.status, "the owner exports it").toBe(200);
    const bundle = await exported.json() as { rootPath: string; files: Record<string, unknown> };
    const replace = (userId: string) => call(userId, "POST", "/companies/import", {
      source: { type: "inline", rootPath: bundle.rootPath, files: bundle.files },
      include: { company: false, agents: true, projects: false, issues: false },
      target: { mode: "existing_company", companyId }, agents: "all", collisionStrategy: "replace",
    });
    const refused = await replace(member);
    if (process.env.DEBUG_RO) console.log("import", refused.status, (await refused.clone().text()).slice(0, 300));
    expect.soft(refused.status, "a member's import replacing it").toBe(403);
    const [after] = await server.db.select({ name: agents.name }).from(agents).where(eq(agents.id, agentId));
    expect(after?.name, "unchanged").toBe(name);
    const allowed = await replace(owner);
    if (process.env.DEBUG_RO) console.log("owner import", allowed.status, (await allowed.clone().text()).slice(0, 300));
    expect(allowed.status, "control: the owner's import").toBe(200);
  });

  it("(1f) refuses a non-owner answering its run's pending request or deciding its run's watchdog; the owner may", async () => {
    const agentId = await mainAgent(owner);
    const runId = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      responsibleUserId: owner, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: {} });
    const pending = async (requestId: string, seq: number) => server.db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq,
      eventType: "runtime_request.created", payload: { prpEvent: { schema: "paperclip.prp.event.v1", eventType: "runtime_request.created",
        sourceKind: "runner", runId, turnId: "turn-1", payload: { request: { requestId, requestKind: "user_input", turnId: "turn-1", status: "pending" } } } } });
    await pending("ask-1", 1);
    const answer = { resolution: { action: "decline" } };
    expect.soft(await status(member, "POST", `/heartbeat-runs/${runId}/runtime-requests/ask-1/resolve`, answer), "answer its request").toBe(403);
    expect.soft(await status(member, "POST", `/heartbeat-runs/${runId}/watchdog-decisions`, { decision: "continue" }), "decide its watchdog").toBe(403);
    expect(await status(owner, "POST", `/heartbeat-runs/${runId}/runtime-requests/ask-1/resolve`, answer), "control: the owner answers").not.toBe(403);
    expect(await status(owner, "POST", `/heartbeat-runs/${runId}/watchdog-decisions`, { decision: "continue" }), "control: the owner decides").toBe(200);
  });

  it("(1b) refuses a non-owner stopping its run; the owner may", async () => {
    const agentId = await mainAgent(owner);
    const [run] = await server.db.insert(heartbeatRuns).values({ companyId, agentId, status: "queued", invocationSource: "on_demand" }).returning();
    expect.soft(await status(member, "POST", `/heartbeat-runs/${run.id}/cancel`, {}), "stop its run").toBe(403);
    expect((await server.db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id)))[0]?.status).toBe("queued");
    // control: the owner stops it
    expect(await status(owner, "POST", `/heartbeat-runs/${run.id}/cancel`, {})).toBe(200);
    expect((await server.db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id)))[0]?.status).toBe("cancelled");
  });

  it("(2) refuses a non-owner waking, invoking, chatting with or assigning work to it; the owner may wake it", async () => {
    const agentId = await mainAgent(owner);
    // control: the owner's wake is accepted; this fixture agent needs a task, so the route answers that it skipped
    const ownerWake = await call(owner, "POST", `/agents/${agentId}/wakeup`, { source: "on_demand", reason: "owner" });
    expect(ownerWake.status).toBe(202);
    expect(await ownerWake.json()).toMatchObject({ status: "skipped", reason: "task_required" });
    // wanted: refused
    expect.soft(await status(member, "POST", `/agents/${agentId}/wakeup`, { source: "on_demand", reason: "other person" }), "wakeup").toBe(403);
    expect.soft(await status(member, "POST", `/agents/${agentId}/heartbeat/invoke`, {}), "invoke").toBe(403);
    expect.soft(await status(member, "POST", `/companies/${companyId}/chats/${agentId}`, {}), "open a chat with it").toBe(403);
    const assigned = await call(member, "POST", `/companies/${companyId}/issues`, { title: "Work for someone else's agent", assigneeAgentId: agentId });
    expect.soft(assigned.status, "assign on create").toBe(403);
    const own = await call(member, "POST", `/companies/${companyId}/issues`, { title: "A member's own task" });
    expect(own.status).toBe(201);
    const ownId = (await own.json()).id as string;
    expect.soft(await status(member, "PATCH", `/issues/${ownId}`, { assigneeAgentId: agentId }), "reassign").toBe(403);
    expect(await server.db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.assigneeAgentId, agentId)))).toHaveLength(0);
    // guard: an @mention by another person does not wake it
    const before = await wakeRequests(agentId);
    const [agentRow] = await server.db.select({ name: agents.name }).from(agents).where(eq(agents.id, agentId));
    expect(await status(member, "POST", `/issues/${ownId}/comments`, { body: `Ping [@${agentRow.name}](agent://${agentId})` })).toBe(201);
    expect(await wakeRequests(agentId), "no wake request from the mention").toBe(before);
  });

  it("(2b) refuses a non-owner creating, changing or running a routine for it; the owner may", async () => {
    const agentId = await mainAgent(owner);
    const routine = { title: "Weekly digest", assigneeAgentId: agentId, status: "paused" };
    expect.soft(await status(member, "POST", `/companies/${companyId}/routines`, routine), "create a routine for it").toBe(403);
    const created = await call(owner, "POST", `/companies/${companyId}/routines`, routine);
    expect(created.status, "control: the owner creates one").toBe(201);
    const routineId = ((await created.json()) as { id: string }).id;
    expect.soft(await status(member, "PATCH", `/routines/${routineId}`, { title: "Changed by someone else" }), "change it").toBe(403);
    expect.soft(await status(member, "POST", `/routines/${routineId}/run`, {}), "run it").toBe(403);
    // a shared routine cannot be pointed at it either
    const shared = await call(member, "POST", `/companies/${companyId}/routines`, { title: "Shared digest", assigneeAgentId: await agent(admin), status: "paused" });
    expect(shared.status, "control: a routine for a shared agent").toBe(201);
    const sharedId = ((await shared.json()) as { id: string }).id;
    expect.soft(await status(member, "POST", `/routines/${sharedId}/run`, { assigneeAgentId: agentId }), "run a shared routine as it").toBe(403);
    expect.soft(await status(member, "PATCH", `/routines/${sharedId}`, { assigneeAgentId: agentId }), "hand a shared routine to it").toBe(403);
    expect.soft(await server.db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.assigneeAgentId, agentId))), "no work assigned to it").toHaveLength(0);
    // control: the owner runs their routine
    expect(await status(owner, "POST", `/routines/${routineId}/run`, {})).not.toBe(403);
    // turning a task into a routine (Responsibilities) cannot assign it either
    await instanceSettingsService(server.db).updateExperimental({ enableResponsibilities: true });
    try {
      const task = await call(member, "POST", `/companies/${companyId}/issues`, { title: "A task to repeat" });
      const taskId = ((await task.json()) as { id: string }).id;
      const repeat = (assigneeAgentId: string) => ({ title: "Repeat it", cadence: { frequency: "daily", time: "09:00" }, assigneeAgentId, timezone: "UTC" });
      expect.soft(await status(member, "POST", `/issues/${taskId}/repeat-as-routine`, repeat(agentId)), "repeat a task as its routine").toBe(403);
      expect(await status(member, "POST", `/issues/${taskId}/repeat-as-routine`, repeat(await agent(admin))), "control: for a shared agent").toBeLessThan(300);
    } finally {
      await instanceSettingsService(server.db).updateExperimental({ enableResponsibilities: false });
    }
  });

  it("(2f) refuses a non-owner restoring a routine revision that assigns it; the owner may", async () => {
    const agentId = await mainAgent(owner);
    const shared = await agent(admin);
    const created = await call(owner, "POST", `/companies/${companyId}/routines`, { title: "Owner's digest", assigneeAgentId: agentId, status: "paused" });
    expect(created.status).toBe(201);
    const routine = (await created.json()) as { id: string; latestRevisionId: string };
    const firstRevision = routine.latestRevisionId;
    // the owner hands it to a shared agent: now the current assignee is nobody's primary agent
    expect(await status(owner, "PATCH", `/routines/${routine.id}`, { assigneeAgentId: shared })).toBe(200);
    const assigneeOf = () => server.db.select({ id: routines.assigneeAgentId }).from(routines).where(eq(routines.id, routine.id)).then(rows => rows[0]?.id);
    expect(await assigneeOf()).toBe(shared);
    const [revision] = await server.db.select({ snapshot: routineRevisions.snapshot }).from(routineRevisions).where(eq(routineRevisions.id, firstRevision));
    expect((revision?.snapshot as { routine: { assigneeAgentId: string } }).routine.assigneeAgentId, "the first revision assigns the owner's agent").toBe(agentId);
    expect.soft(await status(member, "POST", `/routines/${routine.id}/revisions/${firstRevision}/restore`, {}), "restore it back onto the owner's agent").toBe(403);
    expect(await assigneeOf(), "still the shared agent").toBe(shared);
    expect(await status(owner, "POST", `/routines/${routine.id}/revisions/${firstRevision}/restore`, {}), "control: the owner restores it").toBe(200);
    expect(await assigneeOf()).toBe(agentId);
  });

  it("(2g) refuses a non-owner answering a decision card from it; the owner may", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    const runId = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", responsibleUserId: owner,
      invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: chatId } });
    const previousSecret = process.env.PAPERCLIP_DECISION_SIGNING_SECRET;
    process.env.PAPERCLIP_DECISION_SIGNING_SECRET ??= "0123456789abcdef0123456789abcdef";
    try {
      const card = await decisionService(server.db, { wakeOriginAgent: async () => undefined }).create({
        companyId, agentId, runId, title: "Send the update?", body: "Your weekly update is ready.", continuationPolicy: "wake_origin_agent",
        actor: { type: "agent", companyId, agentId, runId, source: "agent_jwt", onBehalfOfUserId: owner,
          onBehalfOfMemberships: [{ companyId, membershipRole: "member", status: "active" }] },
        options: [{ id: "yes", label: "Yes", effects: [{ type: "comment_on_issue", targetIssueId: chatId, staleness: "lenient", bodyMarkdown: "Approved." }] }],
      });
      const commentsBy = (userId: string) => server.db.select({ id: issueComments.id }).from(issueComments)
        .where(and(eq(issueComments.issueId, chatId), eq(issueComments.authorUserId, userId))).then(rows => rows.length);
      const memberBefore = await commentsBy(member);
      expect.soft(await status(member, "POST", `/decisions/${card.id}/decide`, { optionId: "yes" }), "answer its card").toBe(403);
      expect.soft(await status(member, "POST", `/decisions/${card.id}/dismiss`, {}), "dismiss its card").toBe(403);
      expect(await commentsBy(member), "nothing written in the owner's chat as the member").toBe(memberBefore);
      expect(await status(owner, "POST", `/decisions/${card.id}/decide`, { optionId: "yes" }), "control: the owner answers it").toBe(200);

      // A shared agent's card is checked per target: writing in the owner's chat, or assigning to the owner's agent.
      const helper = await agent(admin);
      const helperRun = randomUUID();
      const own = await call(member, "POST", `/companies/${companyId}/issues`, { title: "The member's own task" });
      const ownId = ((await own.json()) as { id: string }).id;
      await server.db.insert(heartbeatRuns).values({ id: helperRun, companyId, agentId: helper, status: "running", responsibleUserId: member,
        invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: ownId } });
      const sharedCard = await decisionService(server.db, { wakeOriginAgent: async () => undefined }).create({
        companyId, agentId: helper, runId: helperRun, title: "Which?", body: "Pick one.",
        actor: { type: "agent", companyId, agentId: helper, runId: helperRun, source: "agent_jwt", onBehalfOfUserId: member,
          onBehalfOfMemberships: [{ companyId, membershipRole: "member", status: "active" }] },
        options: [
          { id: "comment", label: "Comment", effects: [{ type: "comment_on_issue", targetIssueId: chatId, staleness: "lenient", bodyMarkdown: "From someone else." }] },
          { id: "assign", label: "Assign", effects: [{ type: "assign_issue", targetIssueId: ownId, staleness: "lenient", assigneeAgentId: agentId }] },
        ],
      });
      expect.soft(await status(member, "POST", `/decisions/${sharedCard.id}/decide`, { optionId: "comment" }), "write in the owner's chat").toBe(403);
      expect.soft(await status(member, "POST", `/decisions/${sharedCard.id}/decide`, { optionId: "assign" }), "assign to the owner's agent").toBe(403);
      expect((await server.db.select({ id: issues.assigneeAgentId }).from(issues).where(eq(issues.id, ownId)))[0]?.id).not.toBe(agentId);
      expect(await commentsBy(member), "still nothing written as the member").toBe(memberBefore);
    } finally {
      if (previousSecret === undefined) delete process.env.PAPERCLIP_DECISION_SIGNING_SECRET;
      else process.env.PAPERCLIP_DECISION_SIGNING_SECRET = previousSecret;
    }
  });

  it("(2h) refuses headless task creates and updates that assign to it; the owner may", async () => {
    const agentId = await mainAgent(owner);
    const assignedTo = () => server.db.select({ id: issues.id }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.assigneeAgentId, agentId))).then(rows => rows.length);
    const before = await assignedTo();
    expect.soft(await status(member, "POST", `/companies/${companyId}/channels/posts`,
      { channel: "general", status: "todo", title: "Do this", assigneeAgentId: agentId }), "channel post assigned to it").toBe(403);
    expect.soft(await status(member, "POST", `/companies/${companyId}/channels/posts`,
      { channel: "general", status: "todo", title: "Do this too", for: agentId }), "channel post for it").toBe(403);
    expect.soft(await status(member, "POST", `/companies/${companyId}/issues/batch`,
      { channel: "general", tasks: [{ key: "a", title: "Batch task", assigneeAgentId: agentId }] }), "batch task assigned to it").toBe(403);
    const own = await call(member, "POST", `/companies/${companyId}/channels/posts`, { channel: "general", title: "The member's own post" });
    expect(own.status, "control: an unassigned post").toBe(201);
    const ownId = ((await own.json()) as { id: string }).id;
    expect.soft(await status(member, "PATCH", `/issues/${ownId}`, { for: agentId }), "headless update for it").toBe(403);
    expect(await assignedTo(), "nothing assigned to the owner's agent").toBe(before);
    expect(await status(owner, "POST", `/companies/${companyId}/issues/batch`,
      { channel: "general", tasks: [{ key: "a", title: "Owner batch task", assigneeAgentId: agentId }] }), "control: the owner").toBe(201);
    expect(await status(owner, "POST", `/companies/${companyId}/channels/posts`,
      { channel: "general", status: "todo", title: "Owner post", assigneeAgentId: agentId }), "control: the owner's post").toBe(201);
  });

  it("(3h) refuses linking an approval to the owner's chat from the company route; the owner may", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    const approval = { type: "request_board_approval", payload: { title: "Please approve" }, issueIds: [chatId] };
    expect.soft(await status(member, "POST", `/companies/${companyId}/approvals`, approval), "link an approval to it").toBe(403);
    expect(await server.db.select({ id: issueApprovals.approvalId }).from(issueApprovals).where(eq(issueApprovals.issueId, chatId)), "no approval linked").toHaveLength(0);
    expect(await status(owner, "POST", `/companies/${companyId}/approvals`, approval), "control: the owner").toBe(201);
    expect(await status(member, "POST", `/companies/${companyId}/approvals`, { ...approval, issueIds: [] }), "control: the member's unlinked approval").toBe(201);
  });

  it("(2i) refuses plugin writes to the owner's chat, or wakes or work for its agent, as another member; the owner's may", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    const helper = await agent(admin);
    const runFor = async (userId: string) => {
      const id = randomUUID();
      await server.db.insert(heartbeatRuns).values({ id, companyId, agentId: helper, status: "running", responsibleUserId: userId,
        invocationSource: "assignment", triggerDetail: "system", contextSnapshot: {} });
      return id;
    };
    const services = buildHostServices(server.db, "read-only-test", "read-only-test",
      { forPlugin: () => ({ emit: () => undefined, subscribe: () => undefined, clear: () => undefined }) } as never);
    const commentCount = () => server.db.select({ id: issueComments.id }).from(issueComments)
      .where(eq(issueComments.issueId, chatId)).then(rows => rows.length);
    try {
      const asRun = <T>(runId: string, act: () => Promise<T>) => withPluginInteractionOrigin({ companyId, agentId: helper, runId }, act);
      const memberRun = await runFor(member);
      const [question] = await server.db.insert(issueThreadInteractions).values({ companyId, issueId: chatId,
        kind: "request_confirmation", status: "pending", payload: { version: 1, prompt: "Proceed?" } }).returning();
      const comments = await commentCount();
      const wakes = await wakeRequests(agentId);
      const refused: Array<[string, () => Promise<unknown>]> = [
        ["comment as the member", () => services.issues.createComment({ companyId, issueId: chatId, body: "As someone else", actorUserId: member })],
        ["rename as the member", () => services.issues.update({ companyId, issueId: chatId, patch: { title: "Renamed by someone else", actorUserId: member } })],
        ["answer its question as the member", () => services.issues.respondInteraction({ companyId, issueId: chatId, interactionId: question!.id, action: "accept", actorUserId: member })],
        ["comment from the member's run", () => asRun(memberRun, () => services.issues.createComment({ companyId, issueId: chatId, body: "From a run" }))],
        ["rename from the member's run", () => asRun(memberRun, () => services.issues.update({ companyId, issueId: chatId, patch: { title: "Renamed from a run" } }))],
        ["add a blocker from the member's run", () => asRun(memberRun, () => services.issues.addBlockers({ companyId, issueId: chatId, blockerIssueIds: [] }))],
        ["ask a question from the member's run", () => asRun(memberRun, () => services.issues.createInteraction({ companyId, issueId: chatId,
          interaction: { kind: "request_confirmation", payload: { version: 1, prompt: "Really?" } } as never }))],
        ["write a document from the member's run", () => asRun(memberRun, () => services.issueDocuments.upsert({ companyId, issueId: chatId, key: "notes", body: "From a run" }))],
        ["wake its agent from the member's run", () => asRun(memberRun, () => services.issues.requestWakeup({ companyId, issueId: chatId }))],
        ["give it a task from the member's run", () => asRun(memberRun, () => services.issues.create({ companyId, title: "For the owner's agent", assigneeAgentId: agentId }))],
      ];
      for (const [label, write] of refused) await expect.soft(write(), label).rejects.toMatchObject({ status: 403 });
      expect(await commentCount(), "no message in the owner's chat").toBe(comments);
      expect(await wakeRequests(agentId), "no wake request").toBe(wakes);
      expect((await server.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, question!.id)))[0]?.status).toBe("pending");
      // controls: the owner, the owner's run, and a plugin acting on its own
      await services.issues.createComment({ companyId, issueId: chatId, body: "As the owner", actorUserId: owner });
      await services.issues.createComment({ companyId, issueId: chatId, body: "From the plugin" });
      expect(await commentCount()).toBe(comments + 2);
      await asRun(await runFor(owner), () => services.issueDocuments.upsert({ companyId, issueId: chatId, key: "notes", body: "From the owner's run" }));
    } finally { services.dispose(); }
  });

  it("(2j) refuses a non-owner withdrawing its decision cards or questions in the owner's chat; the owner may", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    const runId = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", responsibleUserId: owner,
      invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: chatId } });
    const previousSecret = process.env.PAPERCLIP_DECISION_SIGNING_SECRET;
    process.env.PAPERCLIP_DECISION_SIGNING_SECRET ??= "0123456789abcdef0123456789abcdef";
    try {
      const newCard = () => decisionService(server.db, { wakeOriginAgent: async () => undefined }).create({
        companyId, agentId, runId, title: "Send the update?", body: "Your weekly update is ready.", continuationPolicy: "wake_origin_agent",
        actor: { type: "agent", companyId, agentId, runId, source: "agent_jwt", onBehalfOfUserId: owner,
          onBehalfOfMemberships: [{ companyId, membershipRole: "member", status: "active" }] },
        options: [{ id: "yes", label: "Yes", effects: [{ type: "comment_on_issue", targetIssueId: chatId, staleness: "lenient", bodyMarkdown: "Approved." }] }],
      });
      const cardStatus = (id: string) => server.db.select({ status: decisions.status }).from(decisions).where(eq(decisions.id, id)).then(rows => rows[0]?.status);
      const card = await newCard();
      const [question] = await server.db.insert(issueThreadInteractions).values({ companyId, issueId: chatId,
        kind: "request_confirmation", status: "pending", payload: { version: 1, prompt: "Proceed?" } }).returning();
      expect.soft(await status(member, "POST", `/decisions/${card.id}/cancel`, {}), "cancel its card").toBe(403);
      expect.soft(await status(member, "POST", `/companies/${companyId}/attention/decision/${card.id}/close`, { mode: "withdraw" }),
        "withdraw its card").toBe(403);
      expect.soft(await status(member, "POST", `/companies/${companyId}/attention/issue_thread_interaction/${question!.id}/close`, { mode: "withdraw" }),
        "withdraw its question in the owner's chat").toBe(403);
      expect(await cardStatus(card.id), "card still open").toBe("open");
      expect((await server.db.select({ status: issueThreadInteractions.status }).from(issueThreadInteractions)
        .where(eq(issueThreadInteractions.id, question!.id)))[0]?.status, "question still pending").toBe("pending");
      // controls: the owner withdraws a card both ways
      expect(await status(owner, "POST", `/decisions/${card.id}/cancel`, {}), "the owner cancels").toBe(200);
      const second = await newCard();
      expect(await status(owner, "POST", `/companies/${companyId}/attention/decision/${second.id}/close`, { mode: "withdraw" }), "the owner withdraws").toBeLessThan(300);
    } finally {
      if (previousSecret === undefined) delete process.env.PAPERCLIP_DECISION_SIGNING_SECRET;
      else process.env.PAPERCLIP_DECISION_SIGNING_SECRET = previousSecret;
    }
  });

  it("(2k) refuses a non-owner resolving an approval it requested, also through a plugin; hire requests stay the company's", async () => {
    const agentId = await mainAgent(owner);
    const request = async (type = "request_board_approval") => (await server.db.insert(approvals).values({ companyId, type,
      requestedByAgentId: agentId, status: "pending", payload: { title: "May I send the update?" } }).returning())[0]!;
    const statusOf = (id: string) => server.db.select({ status: approvals.status }).from(approvals).where(eq(approvals.id, id)).then(rows => rows[0]?.status);
    // Each attempt on its own pending request, so each shows what it did before the rule.
    const attempts: Array<[string, string, unknown]> = [
      ["approve", "approve", {}], ["reject", "reject", {}], ["ask for a revision", "request-revision", { decisionNote: "Change it" }], ["withdraw", "cancel", {}],
    ];
    const untouched: string[] = [];
    for (const [label, path, body] of attempts) {
      const pending = await request();
      expect.soft(await status(member, "POST", `/approvals/${pending.id}/${path}`, body), label).toBe(403);
      untouched.push(pending.id);
    }
    const card = await request();
    expect.soft(await status(member, "POST", `/companies/${companyId}/attention/approval/${card.id}/close`, { mode: "withdraw" }),
      "withdraw its card").toBe(403);
    untouched.push(card.id);
    const viaPlugin = await request();
    const services = buildHostServices(server.db, "read-only-test", "read-only-test",
      { forPlugin: () => ({ emit: () => undefined, subscribe: () => undefined, clear: () => undefined }) } as never);
    try {
      await expect.soft(services.approvals.decide({ companyId, approvalId: viaPlugin.id, action: "approve", actorUserId: member }),
        "a plugin deciding it as the member").rejects.toMatchObject({ status: 403 });
    } finally { services.dispose(); }
    untouched.push(viaPlugin.id);
    for (const id of untouched) expect.soft(await statusOf(id), "still pending").toBe("pending");
    const pending = await request();
    // A hire request is the company's approval gate: the rule does not refuse it.
    const hire = await request("hire_agent");
    const hireResponse = await call(member, "POST", `/approvals/${hire.id}/reject`, {});
    expect((await hireResponse.json() as { details?: { reason?: string } }).details?.reason, "hire request").not.toBe("deny_primary_agent_owner");
    expect(await status(owner, "POST", `/approvals/${pending.id}/approve`, {}), "control: the owner approves").toBe(200);
  });

  // The server's worker can own both rows while the explicit worker skips them (SKIP LOCKED).
  // Wait for that transaction, not for a particular outcome. Do not retry delivery.
  async function readCommittedOccurrences(ids: string[]) {
    const rows = await server.db.select().from(scheduledBoardPosts).where(inArray(scheduledBoardPosts.id, ids)).for("share");
    expect(rows).toHaveLength(ids.length);
    return rows;
  }

  it("(3i) refuses scheduling a post into the owner's chat, and cancels one at delivery, recording only a reason code; the owner's is delivered", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    expect.soft(await status(member, "POST", `/companies/${companyId}/schedules`, { target: chatId, message: "Later, from someone else", in: "1h" }),
      "schedule a post into the owner's chat").toBe(403);
    // A post the member scheduled into their own chat with a shared agent, which then became the owner's primary agent.
    const shared = await agent(admin);
    const memberChat = await chatWith(member, shared);
    const scheduled = await call(member, "POST", `/companies/${companyId}/schedules`, { target: memberChat, message: "A reminder", in: "1h" });
    expect(scheduled.status, "scheduling into their own chat").toBe(201);
    const scheduleId = ((await scheduled.json()) as { id: string }).id;
    await server.db.insert(userCompanyPreferences).values({ companyId, userId: owner, primaryAgentId: shared, primaryAgentInitialized: true })
      .onConflictDoUpdate({ target: [userCompanyPreferences.companyId, userCompanyPreferences.userId], set: { primaryAgentId: shared } });
    const ownerChat = await chatWith(owner, shared);
    const ownSchedule = await call(owner, "POST", `/companies/${companyId}/schedules`, { target: ownerChat, message: "The owner's reminder", in: "1h" });
    expect(ownSchedule.status, "control: the owner schedules into their chat").toBe(201);
    const ownScheduleId = ((await ownSchedule.json()) as { id: string }).id;
    await server.db.update(scheduledBoardPosts).set({ nextRunAt: new Date(Date.now() - 5_000) })
      .where(inArray(scheduledBoardPosts.id, [scheduleId, ownScheduleId]));
    const wakes: string[] = [];
    await createScheduledBoardPostsWorker(server.db, { onWakeAssignee: async (wake) => { wakes.push(wake.scheduleId); } }).runDueScheduledPosts();
    const committed = await readCommittedOccurrences([scheduleId, ownScheduleId]);
    const row = (id: string) => committed.find(post => post.id === id)!;
    const commentsIn = (issueId: string, body: string) => server.db.select({ id: issueComments.id }).from(issueComments)
      .where(and(eq(issueComments.issueId, issueId), eq(issueComments.body, body))).then(rows => rows.length);
    expect.soft(row(scheduleId).status, "the member's one-time schedule is cancelled at its first refusal").toBe("cancelled");
    expect.soft(await commentsIn(memberChat, "A reminder"), "nothing posted").toBe(0);
    expect.soft(wakes, "nothing woken for it").not.toContain(scheduleId);
    // The company's activity records only that the occurrence was refused: no chat, no person, no explanation; and no failure.
    const refused = await server.db.select({ details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.entityId, scheduleId), eq(activityLog.action, "schedule.occurrence_refused")));
    expect(refused.map(r => r.details), "a reason code only").toEqual([{ reason: "conversation_write_refused" }]);
    expect.soft(await server.db.select({ id: activityLog.id }).from(activityLog)
      .where(and(eq(activityLog.entityId, scheduleId), eq(activityLog.action, "schedule.failed"))), "no failure for the schedule").toHaveLength(0);
    // control: the owner's post is delivered
    expect(row(ownScheduleId).status).toBe("completed");
    expect(await commentsIn(ownerChat, "The owner's reminder")).toBe(1);
  });

  it("(2n) decides a board user's plugin action as that user; the owner's action goes through", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    const services = buildHostServices(server.db, "read-only-test", "read-only-test",
      { forPlugin: () => ({ emit: () => undefined, subscribe: () => undefined, clear: () => undefined }) } as never);
    // A real plugin worker process (the repository's invocation-scope fixture) performs a board user's action and,
    // within it, calls the host's issues.createComment. The fixture sends only the company, so this host handler adds
    // the chat and the text, as a plugin's own comment carries them; the real host services write to the real database.
    const handle = createPluginWorkerHandle("read-only-test", {
      entrypointPath: path.join(path.dirname(fileURLToPath(import.meta.url)), "fixtures", "plugin-worker-invocation-scope.cjs"),
      manifest: { id: "read-only-test", apiVersion: 1, version: "1.0.0", displayName: "Read-only test", description: "Test plugin",
        author: "Paperclip", categories: ["automation"], capabilities: [], entrypoints: { worker: "dist/worker.js" } },
      config: {}, instanceInfo: { instanceId: "instance-1", hostVersion: "1.0.0" }, apiVersion: 1,
      hostHandlers: {
        "issues.createComment": (async (params: { companyId: string }) =>
          services.issues.createComment({ companyId: params.companyId, issueId: chatId, body: "From a plugin action" })) as never,
      },
    } as never);
    const actionBy = (userId: string) => handle.call("performAction", {
      key: "comment", params: { mode: "echo", requestedCompanyId: companyId, hostMethod: "issues.createComment" },
      actorContext: { type: "user", userId, agentId: null, runId: null, companyId }, renderEnvironment: null,
    } as never);
    const comments = () => server.db.select({ id: issueComments.id }).from(issueComments)
      .where(and(eq(issueComments.issueId, chatId), eq(issueComments.body, "From a plugin action"))).then(rows => rows.length);
    try {
      await handle.start();
      await expect.soft(actionBy(member), "the member's action writes in the owner's chat").rejects.toThrow(/primary agent/);
      // The refusal crosses the worker bridge typed, so the bridge routes can answer the person 403.
      const refused = await actionBy(member).then(() => null, (error: unknown) => error);
      expect.soft(readHostCallPolicyRefusal(refused), "a typed policy refusal").toBe("primary_agent_owner");
      expect(await comments(), "nothing written").toBe(0);
      await actionBy(owner);
      expect(await comments(), "control: the owner's action").toBe(1);
    } finally {
      await handle.stop().catch(() => undefined);
      services.dispose();
    }
  });

  it("(3j) refuses a member cancelling the owner's scheduled post into the owner's chat; an admin's cancel tells the author who", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    const schedule = async (message: string) => {
      const response = await call(owner, "POST", `/companies/${companyId}/schedules`, { target: chatId, message, in: "1h" });
      expect(response.status, "the owner schedules into their chat").toBe(201);
      return ((await response.json()) as { id: string }).id;
    };
    const statusOf = (id: string) => server.db.select({ status: scheduledBoardPosts.status }).from(scheduledBoardPosts)
      .where(eq(scheduledBoardPosts.id, id)).then(rows => rows[0]?.status);
    const listed = async (id: string) => ((await (await call(owner, "GET", `/companies/${companyId}/schedules?target=${chatId}`)).json()) as
      { items: Array<{ id: string; status: string; failureReason?: string | null }> }).items.find(item => item.id === id);
    const first = await schedule("The owner's reminder");
    expect.soft(await status(member, "DELETE", `/companies/${companyId}/schedules/${first}`), "a member cancels it").toBe(403);
    expect(await statusOf(first), "still scheduled").toBe("scheduled");
    // controls: an instance admin may cancel it, and the author sees who did; the author cancels their own with no reason
    expect(await status(admin, "DELETE", `/companies/${companyId}/schedules/${first}`), "an instance admin cancels it").toBe(200);
    const view = await listed(first);
    expect(view?.status).toBe("cancelled");
    expect(view?.failureReason ?? "", "the author learns someone else cancelled it, not who").toBe("Cancelled by someone else.");
    const [cancelled] = await server.db.select({ details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.entityId, first), eq(activityLog.action, "schedule.cancelled")));
    expect(cancelled?.details, "company activity: a reason code, no name").toEqual({ target: expect.any(String), reason: "cancelled_by_other" });
    const second = await schedule("Another reminder");
    expect(await status(owner, "DELETE", `/companies/${companyId}/schedules/${second}`), "the author cancels their own").toBe(200);
    expect((await listed(second))?.failureReason ?? null, "no reason for the author's own cancel").toBeNull();
    // Re-cancelling a post that is no longer scheduled does not claim someone else stopped it.
    expect(await status(admin, "DELETE", `/companies/${companyId}/schedules/${second}`), "an admin re-cancels it").toBe(200);
    expect((await listed(second))?.failureReason ?? null, "still no reason").toBeNull();
  });

  it("(3k) shows the author their own post that a now-private chat refused, hiding its target", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    // A post the member scheduled into the owner's chat before the rule; the owner then makes the chat private.
    const [made] = await server.db.insert(scheduledBoardPosts).values({ companyId, target: chatId, issueId: chatId,
      message: "A note from before", nextRunAt: new Date(Date.now() - 5_000), status: "scheduled", authorUserId: member }).returning();
    expect(await status(owner, "PATCH", `/issues/${chatId}`, { visibility: "private" }), "the owner makes it private").toBe(200);
    await createScheduledBoardPostsWorker(server.db, { onWakeAssignee: async () => undefined }).runDueScheduledPosts();
    const items = ((await (await call(member, "GET", `/companies/${companyId}/schedules`)).json()) as
      { items: Array<{ id: string; status: string; target: string; failureReason?: string | null }> }).items;
    const own = items.find(item => item.id === made!.id);
    expect(own, "the author still sees their own schedule").toBeDefined();
    expect(own?.status, "its one occurrence was refused and cancelled").toBe("cancelled");
    expect(own?.target, "not the private chat").not.toContain(chatId);
  });

  it("(3l) shows a person's receipt only to that person's own session, never to an agent, and only within their channel scope", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    const shared = await agent(admin);
    const other = `member-${randomUUID()}`;
    await server.db.insert(authUsers).values({ id: other, name: "other person", email: `${other}@fixture.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await server.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: other, status: "active", membershipRole: "member" });
    const keyFor = async (userId: string) => {
      const token = `pcp_${randomUUID()}`;
      await server.db.insert(agentApiKeys).values({ companyId, agentId: shared, name: "Schedule receipts", responsibleUserId: userId,
        scopeConfig: { kind: "standard" }, keyHash: createHash("sha256").update(token).digest("hex") });
      return token;
    };
    // Posts made before the rule into the owner's chat: one by the shared agent acting for the member, one by the member.
    const [byAgent] = await server.db.insert(scheduledBoardPosts).values({ companyId, target: chatId, issueId: chatId,
      message: "From the shared agent, for the member", nextRunAt: new Date(Date.now() - 5_000), status: "scheduled", authorAgentId: shared }).returning();
    await server.db.insert(activityLog).values({ companyId, actorType: "agent", actorId: shared, agentId: shared, responsibleUserId: member,
      action: "schedule.created", entityType: "scheduled_board_post", entityId: byAgent!.id, details: { target: chatId } });
    const [byMember] = await server.db.insert(scheduledBoardPosts).values({ companyId, target: chatId, issueId: chatId,
      message: "From the member", nextRunAt: new Date(Date.now() - 5_000), status: "scheduled", authorUserId: member }).returning();
    expect(await status(owner, "PATCH", `/issues/${chatId}`, { visibility: "private" })).toBe(200);
    await createScheduledBoardPostsWorker(server.db, { onWakeAssignee: async () => undefined }).runDueScheduledPosts();
    const listIds = async (headers: Record<string, string>) => {
      const response = await fetch(`${server.apiUrl}/api/companies/${companyId}/schedules`, { headers: { Origin: server.apiUrl, ...headers } });
      expect(response.status, await response.clone().text()).toBe(200);
      return ((await response.json()) as { items: Array<{ id: string }> }).items.map(item => item.id);
    };
    // No agent sees a receipt, whomever it acts for: only a person's own session or board key does.
    expect.soft(await listIds({ Authorization: `Bearer ${await keyFor(other)}` }), "the shared agent, for another person").not.toContain(byAgent!.id);
    expect.soft(await listIds({ Authorization: `Bearer ${await keyFor(member)}` }), "the shared agent, for the member").not.toContain(byAgent!.id);
    // A key or session restricted to a channel does not see a receipt for a post into an issue outside it.
    expect.soft(await listIds({ Cookie: cookies.get(member)!, "X-Paperclip-Actor-Scopes": JSON.stringify({ channels: ["general"] }) }),
      "the member, restricted to a channel").not.toContain(byMember!.id);
    expect(await listIds({ Cookie: cookies.get(member)! }), "control: the member").toContain(byMember!.id);
  });

  // Older servers saved these reminders without proving the originating run.
  async function oldAgentReminder(agentId: string, chatId: string, message: string) {
    return server.db.transaction(async tx => {
      const nextRunAt = new Date(Date.now() + 3_600_000);
      const [post] = await tx.insert(scheduledBoardPosts).values({ companyId, target: chatId, issueId: chatId,
        message, nextRunAt, status: "scheduled", authorAgentId: agentId }).returning();
      await tx.insert(activityLog).values({ companyId, actorType: "agent", actorId: agentId, agentId,
        responsibleUserId: owner, runId: null, action: "schedule.created", entityType: "scheduled_board_post",
        entityId: post!.id, details: { target: chatId, nextRunAt: nextRunAt.toISOString(), intervalMs: null } });
      return post!.id;
    });
  }

  it("(3m) an agent sees no receipt, acting for nobody or for the owner, nor one with no record of whom it was for", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    const shared = await agent(admin);
    const [company] = await server.db.select({ defaultResponsibleUserId: companies.defaultResponsibleUserId }).from(companies).where(eq(companies.id, companyId));
    const setDefault = (userId: string | null) => server.db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
    const ownerKey = `pcp_${randomUUID()}`;
    await server.db.insert(agentApiKeys).values({ companyId, agentId: shared, name: "For the owner", responsibleUserId: owner,
      scopeConfig: { kind: "standard" }, keyHash: createHash("sha256").update(ownerKey).digest("hex") });
    // A run of the shared agent that acts for nobody.
    const runId = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: shared, status: "running", responsibleUserId: null,
      invocationSource: "on_demand", triggerDetail: "system", contextSnapshot: {} });
    const forNobody = createLocalAgentJwt(shared, companyId, "paperclip_runner", runId, null)!;
    const listIds = async (token: string) => {
      const response = await fetch(`${server.apiUrl}/api/companies/${companyId}/schedules`, { headers: { Authorization: `Bearer ${token}` } });
      expect(response.status, await response.clone().text()).toBe(200);
      return ((await response.json()) as { items: Array<{ id: string }> }).items.map(item => item.id);
    };
    try {
      await setDefault(owner);
      // The shared agent, acting for the owner, schedules a private note into the owner's chat, which the owner then
      // makes private.
      const scheduleId = await oldAgentReminder(shared, chatId, "The owner's private note");
      expect(await status(owner, "PATCH", `/issues/${chatId}`, { visibility: "private" })).toBe(200);
      expect.soft(await listIds(forNobody), "acting for nobody, the default person being the owner").not.toContain(scheduleId);
      expect(await listIds(ownerKey), "nor an agent acting for the owner").not.toContain(scheduleId);
      // A schedule by the shared agent whose creation record is missing, in a company with no default person.
      await setDefault(null);
      const [unrecorded] = await server.db.insert(scheduledBoardPosts).values({ companyId, target: chatId, issueId: chatId,
        message: "Whose is this", nextRunAt: new Date(Date.now() + 3_600_000), status: "scheduled", authorAgentId: shared }).returning();
      expect.soft(await listIds(forNobody), "no record of whom it was for").not.toContain(unrecorded!.id);
      // Nor is it delivered into the owner's chat when due.
      await server.db.update(scheduledBoardPosts).set({ nextRunAt: new Date(Date.now() - 5_000) }).where(eq(scheduledBoardPosts.id, unrecorded!.id));
      await createScheduledBoardPostsWorker(server.db, { onWakeAssignee: async () => undefined }).runDueScheduledPosts();
      expect.soft(await server.db.select({ id: issueComments.id }).from(issueComments)
        .where(and(eq(issueComments.issueId, chatId), eq(issueComments.body, "Whose is this"))), "not delivered").toHaveLength(0);
    } finally {
      await setDefault(company?.defaultResponsibleUserId ?? null);
    }
  });

  it("(3n) an unattended run attributed to the company's default person is not that person: no receipt, and no delivery into their chat", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    const shared = await agent(admin);
    const [company] = await server.db.select({ defaultResponsibleUserId: companies.defaultResponsibleUserId }).from(companies).where(eq(companies.id, companyId));
    const setDefault = (userId: string | null) => server.db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
    const runId = randomUUID();
    // An unattended timer run: nobody asked for it, and the company's default person (the owner) is attributed to it.
    await server.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: shared, status: "running", responsibleUserId: owner,
      invocationSource: "timer", triggerDetail: "system", contextSnapshot: {} });
    const unattended = createLocalAgentJwt(shared, companyId, "paperclip_runner", runId, owner)!;
    const api = (method: string, path: string, body?: unknown) => fetch(`${server.apiUrl}/api${path}`, { method,
      headers: { "Content-Type": "application/json", Authorization: `Bearer ${unattended}` }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    const listIds = async () => {
      const response = await api("GET", `/companies/${companyId}/schedules`);
      expect(response.status, await response.clone().text()).toBe(200);
      return ((await response.json()) as { items: Array<{ id: string }> }).items.map(item => item.id);
    };
    try {
      await setDefault(owner);
      // An unattended timer has no originating task. Only the older, already saved schedule exists.
      const message = "A note from an unattended run";
      const made = await api("POST", `/companies/${companyId}/schedules`, { target: chatId, message, in: "1h" });
      expect.soft(made.status).toBe(403);
      expect.soft(await server.db.select({ id: scheduledBoardPosts.id }).from(scheduledBoardPosts)
        .where(eq(scheduledBoardPosts.issueId, chatId))).toHaveLength(0);
      const scheduleId = await oldAgentReminder(shared, chatId, message);
      expect(await status(owner, "PATCH", `/issues/${chatId}`, { visibility: "private" }), "the owner makes the chat private").toBe(200);
      expect.soft(await listIds(), "no receipt for a target it cannot read, by an inferred identity").not.toContain(scheduleId);
      // Nor is it delivered into the owner's chat as the owner when due.
      await server.db.update(scheduledBoardPosts).set({ nextRunAt: new Date(Date.now() - 5_000) }).where(eq(scheduledBoardPosts.id, scheduleId));
      await createScheduledBoardPostsWorker(server.db, { onWakeAssignee: async () => undefined }).runDueScheduledPosts();
      expect.soft(await server.db.select({ id: issueComments.id }).from(issueComments)
        .where(and(eq(issueComments.issueId, chatId), eq(issueComments.body, "A note from an unattended run"))), "not delivered").toHaveLength(0);
    } finally {
      await setDefault(company?.defaultResponsibleUserId ?? null);
    }
  });

  it("(3o) cancels a series at its first refusal into a protected chat; an unprotected target is delivered", async () => {
    const shared = await agent(admin);
    const memberChat = await chatWith(member, shared);
    const row = (id: string) => server.db.select().from(scheduledBoardPosts).where(eq(scheduledBoardPosts.id, id)).then(rows => rows[0]!);
    const commentsIn = (issueId: string, body: string) => server.db.select({ id: issueComments.id }).from(issueComments)
      .where(and(eq(issueComments.issueId, issueId), eq(issueComments.body, body))).then(rows => rows.length);
    const records = (id: string, action: string) => server.db.select({ details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.entityId, id), eq(activityLog.action, action)));
    const runDue = async (...ids: string[]) => {
      await server.db.update(scheduledBoardPosts).set({ nextRunAt: new Date(Date.now() - 5_000) })
        .where(inArray(scheduledBoardPosts.id, ids));
      await createScheduledBoardPostsWorker(server.db, { onWakeAssignee: async () => undefined }).runDueScheduledPosts();
      await readCommittedOccurrences(ids);
    };
    // A series by another agent with no creation record, into a chat that is nobody's protected conversation.
    const author = await agent(admin);
    const [legacy] = await server.db.insert(scheduledBoardPosts).values({ companyId, target: memberChat, issueId: memberChat, intervalMs: 3_600_000,
      message: "Legacy hourly", nextRunAt: new Date(Date.now() + 3_600_000), status: "scheduled", authorAgentId: author }).returning();
    // A series by the member into their own chat.
    const made = await call(member, "POST", `/companies/${companyId}/schedules`, { target: memberChat, message: "Member hourly", every: "1h" });
    expect(made.status, await made.clone().text()).toBe(201);
    const memberSeries = ((await made.json()) as { id: string }).id;
    await runDue(legacy!.id, memberSeries);
    expect.soft(await commentsIn(memberChat, "Legacy hourly"), "unprotected: delivered though no record says whom it was for").toBe(1);
    expect.soft((await row(legacy!.id)).status, "its series continues").toBe("scheduled");
    expect.soft(await commentsIn(memberChat, "Member hourly"), "control: the member's own post is delivered").toBe(1);
    // The shared agent becomes the owner's primary agent: the chat is now the owner's protected conversation.
    await server.db.insert(userCompanyPreferences).values({ companyId, userId: owner, primaryAgentId: shared, primaryAgentInitialized: true })
      .onConflictDoUpdate({ target: [userCompanyPreferences.companyId, userCompanyPreferences.userId], set: { primaryAgentId: shared } });
    await runDue(legacy!.id, memberSeries);
    for (const [id, message] of [[legacy!.id, "Legacy hourly"], [memberSeries, "Member hourly"]] as const) {
      const after = await row(id);
      expect.soft(await commentsIn(memberChat, message), `${message}: the occurrence is not delivered`).toBe(1);
      expect.soft(after.status, `${message}: the series is cancelled at its first refusal`).toBe("cancelled");
      expect.soft(await records(id, "schedule.failed"), `${message}: no failure for the series`).toHaveLength(0);
      expect.soft((await records(id, "schedule.occurrence_refused")).map(r => r.details), `${message}: a reason code only`)
        .toEqual([{ reason: "conversation_write_refused" }]);
    }
    // The chat stops being protected: the cancelled series is not delivered again; a new series delivers.
    await mainAgent(owner);
    await runDue(legacy!.id, memberSeries);
    expect.soft(await commentsIn(memberChat, "Legacy hourly"), "cancelled series stays stopped").toBe(1);
    expect.soft(await commentsIn(memberChat, "Member hourly"), "cancelled series stays stopped").toBe(1);
    const restarted = await call(member, "POST", `/companies/${companyId}/schedules`, { target: memberChat, message: "Member hourly after", every: "1h" });
    expect(restarted.status, await restarted.clone().text()).toBe(201);
    const restartedId = ((await restarted.json()) as { id: string }).id;
    await runDue(restartedId);
    expect.soft(await commentsIn(memberChat, "Member hourly after"), "control: a new series delivers once unprotected").toBe(1);
  });

  it("(3p) a series refused while its chat was protected is cancelled and not delivered once the owner moves their main agent, the chat staying private", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    const commentsIn = (body: string) => server.db.select({ id: issueComments.id }).from(issueComments)
      .where(and(eq(issueComments.issueId, chatId), eq(issueComments.body, body))).then(rows => rows.length);
    const records = (id: string, action: string) => server.db.select({ details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.entityId, id), eq(activityLog.action, action)));
    // A series the member scheduled into the owner's chat before the rule; the owner then makes the chat private.
    const [made] = await server.db.insert(scheduledBoardPosts).values({ companyId, target: chatId, issueId: chatId, intervalMs: 3_600_000,
      message: "A series from before", nextRunAt: new Date(Date.now() + 3_600_000), status: "scheduled", authorUserId: member }).returning();
    expect(await status(owner, "PATCH", `/issues/${chatId}`, { visibility: "private" }), "the owner makes the chat private").toBe(200);
    const wakes: string[] = [];
    const tick = async (id = made!.id) => {
      await server.db.update(scheduledBoardPosts).set({ nextRunAt: new Date(Date.now() - 5_000) }).where(eq(scheduledBoardPosts.id, id));
      await createScheduledBoardPostsWorker(server.db, { onWakeAssignee: async (wake) => { wakes.push(wake.scheduleId); } }).runDueScheduledPosts();
    };
    await tick();
    expect(await commentsIn("A series from before"), "refused while the chat is private and protected").toBe(0);
    // The owner moves their main agent: the chat is no longer a protected conversation, and is still private.
    await mainAgent(owner);
    await tick();
    expect.soft(await commentsIn("A series from before"), "not posted into a private chat its author cannot read").toBe(0);
    expect.soft(wakes, "nothing woken").toHaveLength(0);
    expect.soft((await records(made!.id, "schedule.occurrence_refused")).map(r => r.details), "refused once, a reason code only")
      .toEqual([{ reason: "author_access_lost" }]);
    expect.soft(await records(made!.id, "schedule.failed"), "no failure for the series").toHaveLength(0);
    expect.soft((await server.db.select().from(scheduledBoardPosts).where(eq(scheduledBoardPosts.id, made!.id)))[0]?.status, "the series is cancelled at its first refusal").toBe("cancelled");
    // control: the chat is open again, and the member may read it: a new series is delivered
    expect(await status(owner, "PATCH", `/issues/${chatId}`, { visibility: "open" }), "the owner opens the chat").toBe(200);
    const [fresh] = await server.db.insert(scheduledBoardPosts).values({ companyId, target: chatId, issueId: chatId, intervalMs: 3_600_000,
      message: "A new series after reopening", nextRunAt: new Date(Date.now() - 5_000), status: "scheduled", authorUserId: member }).returning();
    await tick(fresh!.id);
    expect(await commentsIn("A new series after reopening"), "control: a new series delivers once the chat is open").toBe(1);
  });

  it("(3q) a post whose human author's membership is archived is refused and cancelled; a new post delivers once it is active", async () => {
    const shared = await agent(admin);
    const memberChat = await chatWith(member, shared);
    const [made] = await server.db.insert(scheduledBoardPosts).values({ companyId, target: memberChat, issueId: memberChat, intervalMs: 3_600_000,
      message: "A series by a former member", nextRunAt: new Date(Date.now() - 5_000), status: "scheduled", authorUserId: member }).returning();
    const memberRow = and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, member));
    const comments = (body = "A series by a former member") => server.db.select({ id: issueComments.id }).from(issueComments)
      .where(and(eq(issueComments.issueId, memberChat), eq(issueComments.body, body))).then(rows => rows.length);
    const tick = async (id = made!.id) => {
      await server.db.update(scheduledBoardPosts).set({ nextRunAt: new Date(Date.now() - 5_000) }).where(eq(scheduledBoardPosts.id, id));
      await createScheduledBoardPostsWorker(server.db, { onWakeAssignee: async () => undefined }).runDueScheduledPosts();
    };
    try {
      await server.db.update(companyMemberships).set({ status: "archived" }).where(memberRow);
      await tick();
      expect.soft(await comments(), "not posted for an archived member").toBe(0);
      expect.soft((await server.db.select().from(scheduledBoardPosts).where(eq(scheduledBoardPosts.id, made!.id)))[0]?.status, "the series is cancelled at its first refusal").toBe("cancelled");
    } finally {
      await server.db.update(companyMemberships).set({ status: "active" }).where(memberRow);
    }
    await tick();
    expect.soft(await comments(), "the cancelled series is not delivered after reactivation").toBe(0);
    const [fresh] = await server.db.insert(scheduledBoardPosts).values({ companyId, target: memberChat, issueId: memberChat, intervalMs: 3_600_000,
      message: "A new series by the member", nextRunAt: new Date(Date.now() - 5_000), status: "scheduled", authorUserId: member }).returning();
    await tick(fresh!.id);
    expect(await comments("A new series by the member"), "control: an active member's new series is delivered").toBe(1);
  });

  it("(3r) the chat's own agent posting a reminder into its owner's own chat is delivered, until its own access is gone, and only there", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    const [made] = await server.db.insert(scheduledBoardPosts).values({ companyId, target: chatId, issueId: chatId, intervalMs: 3_600_000,
      message: "A reminder you asked for", nextRunAt: new Date(Date.now() - 5_000), status: "scheduled", authorAgentId: agentId }).returning();
    const comments = () => server.db.select({ id: issueComments.id }).from(issueComments)
      .where(and(eq(issueComments.issueId, chatId), eq(issueComments.body, "A reminder you asked for"))).then(rows => rows.length);
    const tick = async () => {
      await server.db.update(scheduledBoardPosts).set({ nextRunAt: new Date(Date.now() - 5_000) }).where(eq(scheduledBoardPosts.id, made!.id));
      await createScheduledBoardPostsWorker(server.db, { onWakeAssignee: async () => undefined }).runDueScheduledPosts();
    };
    await tick();
    expect(await comments(), "the owner's own agent's reminder arrives").toBe(1);
    await server.db.update(agents).set({ status: "terminated" }).where(eq(agents.id, agentId));
    await tick();
    expect(await comments(), "its access is rechecked: a terminated agent posts nothing").toBe(1);
    expect((await server.db.select({ details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.entityId, made!.id), eq(activityLog.action, "schedule.occurrence_refused")))).map(r => r.details)).toEqual([{ reason: "author_access_lost" }]);
    // The exemption holds only in the owner's own chat with the agent: the same agent's post into another person's
    // chat with it (here a member's, the agent having become the owner's main agent) is refused, though it authored it.
    const shared = await agent(admin);
    const memberChat = await chatWith(member, shared);
    await server.db.insert(userCompanyPreferences).values({ companyId, userId: owner, primaryAgentId: shared, primaryAgentInitialized: true })
      .onConflictDoUpdate({ target: [userCompanyPreferences.companyId, userCompanyPreferences.userId], set: { primaryAgentId: shared } });
    const [other] = await server.db.insert(scheduledBoardPosts).values({ companyId, target: memberChat, issueId: memberChat,
      message: "A reminder into someone else's chat", nextRunAt: new Date(Date.now() - 5_000), status: "scheduled", authorAgentId: shared }).returning();
    await createScheduledBoardPostsWorker(server.db, { onWakeAssignee: async () => undefined }).runDueScheduledPosts();
    expect(await server.db.select({ id: issueComments.id }).from(issueComments)
      .where(and(eq(issueComments.issueId, memberChat), eq(issueComments.body, "A reminder into someone else's chat"))), "not the owner's own chat: refused").toHaveLength(0);
    expect((await server.db.select({ details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.entityId, other!.id), eq(activityLog.action, "schedule.occurrence_refused")))).map(r => r.details)).toEqual([{ reason: "conversation_write_refused" }]);
  });

  it("(3s) a post whose author agent was terminated and purged is decided as nobody: refused into a private or protected chat, the series cancelled, nothing woken", async () => {
    const shared = await agent(admin);
    const helper = await agent(admin);
    const helperKey = `pcp_${randomUUID()}`;
    await server.db.insert(agentApiKeys).values({ companyId, agentId: helper, name: "Run-free helper", responsibleUserId: member,
      scopeConfig: { kind: "standard" }, keyHash: createHash("sha256").update(helperKey).digest("hex") });
    const commentsIn = (issueId: string, body: string) => server.db.select({ id: issueComments.id }).from(issueComments)
      .where(and(eq(issueComments.issueId, issueId), eq(issueComments.body, body))).then(rows => rows.length);
    const records = (id: string, action: string) => server.db.select({ details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.entityId, id), eq(activityLog.action, action)));
    const schedule = async (issueId: string, message: string) => {
      const made = await fetch(`${server.apiUrl}/api/companies/${companyId}/schedules`, { method: "POST",
        headers: { "Content-Type": "application/json", Authorization: `Bearer ${helperKey}` },
        body: JSON.stringify({ target: issueId, message, every: "1h" }) });
      expect(made.status, await made.clone().text()).toBe(201);
      return ((await made.json()) as { id: string }).id;
    };
    // The helper schedules, for the member, into two open chats of the member's: one that will become only private, one
    // that will become private and the owner's protected chat.
    const privateChat = await chatWith(member, await agent(admin));
    const protectedChat = await chatWith(member, shared);
    const ids = [await schedule(privateChat, "Into a chat made private"), await schedule(protectedChat, "Into a protected chat")];
    expect(await status(member, "PATCH", `/issues/${privateChat}`, { visibility: "private" })).toBe(200);
    expect(await status(member, "PATCH", `/issues/${protectedChat}`, { visibility: "private" })).toBe(200);
    await server.db.insert(userCompanyPreferences).values({ companyId, userId: member, primaryAgentId: shared, primaryAgentInitialized: true })
      .onConflictDoUpdate({ target: [userCompanyPreferences.companyId, userCompanyPreferences.userId], set: { primaryAgentId: shared } });
    // The helper is terminated and purged: the schedules' author is nulled.
    expect(await status(admin, "POST", `/agents/${helper}/terminate`, {}), "terminate").toBe(200);
    // Termination completes in the background; here it is completed directly, then the purge goes through its route.
    await server.db.update(agents).set({ lifecycleState: "terminated" }).where(eq(agents.id, helper));
    expect(await status(admin, "DELETE", `/agents/${helper}`), "purge").toBe(200);
    const [purged] = await server.db.select().from(scheduledBoardPosts).where(eq(scheduledBoardPosts.id, ids[0]!));
    expect(purged?.authorAgentId ?? null, "the author is gone").toBeNull();
    expect(purged?.authorUserId ?? null).toBeNull();
    const wakes: string[] = [];
    await server.db.update(scheduledBoardPosts).set({ nextRunAt: new Date(Date.now() - 5_000) }).where(inArray(scheduledBoardPosts.id, ids));
    await createScheduledBoardPostsWorker(server.db, { onWakeAssignee: async (wake) => { wakes.push(wake.scheduleId); } }).runDueScheduledPosts();
    expect.soft(await commentsIn(privateChat, "Into a chat made private"), "nothing posted into the private chat").toBe(0);
    expect.soft(await commentsIn(protectedChat, "Into a protected chat"), "nothing posted into the protected chat").toBe(0);
    expect.soft(wakes, "nothing woken").toHaveLength(0);
    for (const id of ids) {
      expect.soft((await server.db.select().from(scheduledBoardPosts).where(eq(scheduledBoardPosts.id, id)))[0]?.status, "the series is cancelled at its first refusal").toBe("cancelled");
      expect.soft(await records(id, "schedule.failed"), "no failure for the series").toHaveLength(0);
      expect.soft((await records(id, "schedule.occurrence_refused")).map(r => r.details).length, "one refusal, a reason code only").toBe(1);
    }
    expect.soft((await records(ids[0]!, "schedule.occurrence_refused"))[0]?.details, "private chat").toEqual({ reason: "author_missing" });
    // control: an open chat, outside any protected one, still receives an author-less post
    const openChat = await chatWith(admin, await agent(admin));
    const [open] = await server.db.insert(scheduledBoardPosts).values({ companyId, target: openChat, issueId: openChat,
      message: "Into an open chat", nextRunAt: new Date(Date.now() - 5_000), status: "scheduled" }).returning();
    await createScheduledBoardPostsWorker(server.db, { onWakeAssignee: async () => undefined }).runDueScheduledPosts();
    expect(await commentsIn(openChat, "Into an open chat"), "control: an open target is delivered").toBe(1);
    expect((await server.db.select().from(scheduledBoardPosts).where(eq(scheduledBoardPosts.id, open!.id)))[0]?.status).toBe("completed");
  });

  it("(3t) the local board's own post is delivered only where the deployment mode granted that board; no id string grants it", async () => {
    const chatId = await chatWith(admin, await agent(admin));
    const commentsIn = (body: string) => server.db.select({ id: issueComments.id }).from(issueComments)
      .where(and(eq(issueComments.issueId, chatId), eq(issueComments.body, body))).then(rows => rows.length);
    const post = async (message: string, recorded: boolean) => {
      // The id the local board carries, stored with no membership; its creation record says the deployment granted it, or not.
      const [made] = await server.db.insert(scheduledBoardPosts).values({ companyId, target: chatId, issueId: chatId, message,
        nextRunAt: new Date(Date.now() - 5_000), status: "scheduled", authorUserId: "local-board" }).returning();
      await server.db.insert(activityLog).values({ companyId, actorType: "user", actorId: "local-board", action: "schedule.created",
        entityType: "scheduled_board_post", entityId: made!.id, details: { target: chatId, ...(recorded ? { localTrusted: true } : {}) } });
    };
    const run = (deploymentMode?: "local_trusted" | "authenticated") =>
      createScheduledBoardPostsWorker(server.db, { onWakeAssignee: async () => undefined, deploymentMode }).runDueScheduledPosts();
    await post("Recorded, authenticated deployment", true);
    await run("authenticated");
    expect.soft(await commentsIn("Recorded, authenticated deployment"), "an authenticated deployment grants no local board").toBe(0);
    await post("Not recorded as granted", false);
    await run("local_trusted");
    expect.soft(await commentsIn("Not recorded as granted"), "the id alone grants nothing").toBe(0);
    // A grant record written by anyone but the author, or a second one, grants nothing, though it says localTrusted.
    const forged = async (message: string, entries: Array<{ actorType: string; actorId: string }>) => {
      const [made] = await server.db.insert(scheduledBoardPosts).values({ companyId, target: chatId, issueId: chatId, message,
        nextRunAt: new Date(Date.now() - 5_000), status: "scheduled", authorUserId: "local-board" }).returning();
      await server.db.insert(activityLog).values(entries.map(entry => ({ companyId, ...entry, action: "schedule.created",
        entityType: "scheduled_board_post", entityId: made!.id, details: { target: chatId, localTrusted: true } })));
    };
    await forged("Written by a plugin", [{ actorType: "plugin", actorId: "local-board" }]);
    await forged("Written by another user", [{ actorType: "user", actorId: member }]);
    await forged("Recorded twice", [{ actorType: "user", actorId: "local-board" }, { actorType: "plugin", actorId: "some-plugin" }]);
    await run("local_trusted");
    for (const message of ["Written by a plugin", "Written by another user", "Recorded twice"]) {
      expect.soft(await commentsIn(message), `${message}: no grant`).toBe(0);
    }
    await post("Recorded, local deployment", true);
    await run("local_trusted");
    expect(await commentsIn("Recorded, local deployment"), "control: granted by the local deployment mode").toBe(1);
  });

  it("(3u) a schedule into a channel whose author was purged is decided as nobody: nothing created in a private channel, the series cancelled; an open channel still receives it", async () => {
    const helper = await agent(admin);
    const helperKey = `pcp_${randomUUID()}`;
    await server.db.insert(agentApiKeys).values({ companyId, agentId: helper, name: "Run-free channel helper", responsibleUserId: member,
      scopeConfig: { kind: "standard" }, keyHash: createHash("sha256").update(helperKey).digest("hex") });
    const suffix = randomUUID().slice(0, 8);
    const paths = [`guard-${suffix}/closed`, `guard-${suffix}/open`];
    const schedule = async (target: string, message: string) => {
      const made = await fetch(`${server.apiUrl}/api/companies/${companyId}/schedules`, { method: "POST",
        headers: { "Content-Type": "application/json", Authorization: `Bearer ${helperKey}` },
        body: JSON.stringify({ target, message, every: "1h", ...(message === "Thread into the open channel" ? {} : { post: true }) }) });
      expect(made.status, await made.clone().text()).toBe(201);
      return ((await made.json()) as { id: string }).id;
    };
    const closedId = await schedule(paths[0]!, "Thread into the closed channel");
    const openId = await schedule(paths[1]!, "Thread into the open channel");
    // The first channel is made private afterwards; the helper is terminated and purged (its id nulled on the schedules).
    await server.db.update(channels).set({ visibility: "private" }).where(and(eq(channels.companyId, companyId), eq(channels.path, paths[0]!)));
    await server.db.update(agents).set({ lifecycleState: "terminated", status: "terminated" }).where(eq(agents.id, helper));
    expect(await status(admin, "DELETE", `/agents/${helper}`), "purge").toBe(200);
    const [purged] = await server.db.select().from(scheduledBoardPosts).where(eq(scheduledBoardPosts.id, closedId));
    expect(purged?.authorAgentId ?? null, "the author is gone").toBeNull();
    expect(purged?.channelId, "a channel target").toBeTruthy();
    const createdBy = (id: string) => server.db.select({ id: issues.id }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.originId, id))).then(rows => rows.length);
    const wakes: string[] = [];
    const ids = [closedId, openId];
    await server.db.update(scheduledBoardPosts).set({ nextRunAt: new Date(Date.now() - 5_000) }).where(inArray(scheduledBoardPosts.id, ids));
    await createScheduledBoardPostsWorker(server.db, { onWakeAssignee: async (wake) => { wakes.push(wake.scheduleId); } }).runDueScheduledPosts();
    const committed = await readCommittedOccurrences(ids);
    expect.soft(await createdBy(closedId), "no thread or task in the private channel").toBe(0);
    expect.soft(wakes, "nothing woken").toHaveLength(0);
    expect.soft(committed.find(post => post.id === closedId)?.status, "the series is cancelled at its first refusal").toBe("cancelled");
    expect.soft(committed.find(post => post.id === openId)?.nextRunAt.getTime(), "the open channel's series continues").toBeGreaterThan(Date.now());
    expect.soft((await server.db.select({ details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.entityId, closedId), eq(activityLog.action, "schedule.occurrence_refused")))).map(r => r.details), "one refusal, a reason code only")
      .toEqual([{ reason: "author_missing" }]);
    expect.soft(await server.db.select({ id: activityLog.id }).from(activityLog)
      .where(and(eq(activityLog.entityId, closedId), eq(activityLog.action, "schedule.failed"))), "no failure").toHaveLength(0);
    expect(await createdBy(openId), "control: an open channel still receives it").toBe(1);
  });

  it("(3v) never combines an issue's earlier readability with its later channel when listing schedules", async () => {
    const suffix = randomUUID().slice(0, 8);
    const outside = `outside-${suffix}`, inside = `inside-${suffix}`;
    const posted = await call(owner, "POST", `/companies/${companyId}/channels/posts`, { channel: outside, title: "Moving issue" });
    expect(posted.status).toBe(201);
    const { id: issueId } = await posted.json() as { id: string };
    const path = `/companies/${companyId}/schedules`;
    const made = await call(owner, "POST", path, { target: issueId, message: "For the original channel", in: "1h" });
    expect(made.status).toBe(201);
    const { id } = await made.json() as { id: string };
    const listed = async (channel: string) => {
      const response = await fetch(`${server.apiUrl}/api${path}`, { headers: { Cookie: cookies.get(member)!, Origin: server.apiUrl,
        "X-Paperclip-Actor-Scopes": JSON.stringify({ channels: [channel] }) } });
      expect(response.status).toBe(200);
      return (await response.json() as { items: Array<{ id: string }> }).items.map(item => item.id);
    };
    expect(await listed(outside), "initially readable in its original channel").toContain(id);
    expect(await listed(inside), "initially outside scope").not.toContain(id);

    // Hold the first issue read's actual result until the owner commits both changes in one PATCH.
    // No query or result is replaced: the list must exclude this schedule on either side of the move.
    const client = server.db.$client as unknown as {
      unsafe(query: string, params: unknown[], ...rest: unknown[]): { values(): Promise<unknown> };
    };
    const unsafe = client.unsafe;
    let moved = false;
    client.unsafe = (query, params, ...rest) => {
      const pending = unsafe.call(client, query, params, ...rest);
      if (query.includes('from "issues"') && query.includes('"channel_id"') && params?.includes(issueId)) {
        client.unsafe = unsafe;
        const values = pending.values.bind(pending);
        pending.values = async () => {
          const result = await values();
          const patch = await call(owner, "PATCH", `/issues/${issueId}`, { visibility: "private", channel: inside });
          moved = patch.status === 200;
          return result;
        };
      }
      return pending;
    };
    try {
      const during = await listed(inside);
      expect(moved, "the PATCH committed during the list").toBe(true);
      expect.soft(during, "never readable in the allowed channel").not.toContain(id);
    } finally {
      client.unsafe = unsafe;
    }
    const [target] = await server.db.select({ channel: channels.path, visibility: issues.visibility }).from(issues)
      .innerJoin(channels, eq(channels.id, issues.channelId)).where(eq(issues.id, issueId));
    expect(target).toEqual({ channel: inside, visibility: "private" });
    expect(await listed(inside), "now in scope but private").not.toContain(id);
  });

  it("(3w) a human author can cancel a masked series by id within scope, even if the chat later reopens", async () => {
    const shared = await agent(owner);
    const chatId = await chatWith(owner, shared);
    const path = `/companies/${companyId}/schedules`;
    const message = "Stop this reminder";
    const schedule = async () => {
      const made = await call(member, "POST", path, { target: chatId, message, every: "1h" });
      expect(made.status).toBe(201);
      return (await made.json() as { id: string }).id;
    };
    const id = await schedule(), second = await schedule();
    const wakes: string[] = [];
    const tick = async () => {
      await server.db.update(scheduledBoardPosts).set({ nextRunAt: new Date(Date.now() - 5_000) }).where(inArray(scheduledBoardPosts.id, [id, second]));
      await createScheduledBoardPostsWorker(server.db, { onWakeAssignee: async wake => { wakes.push(wake.scheduleId); } }).runDueScheduledPosts();
    };
    await server.db.insert(userCompanyPreferences).values({ companyId, userId: owner, primaryAgentId: shared, primaryAgentInitialized: true })
      .onConflictDoUpdate({ target: [userCompanyPreferences.companyId, userCompanyPreferences.userId], set: { primaryAgentId: shared } });
    expect(await status(owner, "PATCH", `/issues/${chatId}`, { visibility: "private" })).toBe(200);
    await tick();
    const list = await call(member, "GET", path);
    const items = (await list.json() as { items: Array<{ id: string; target: string; status: string }> }).items;
    expect(items.find(item => item.id === id)).toMatchObject({ target: "(no longer visible)", status: "cancelled" });
    expect(await status(member, "GET", `${path}?target=${chatId}`), "no access by target").toBe(404);
    const cancelByKey = async (userId: string, scheduleId: string, scopes?: { channels: string[] }) => {
      const { token } = await boardAuthService(server.db).createNamedBoardApiKey({ userId, companyId, name: "Reminders", scopes });
      return fetch(`${server.apiUrl}/api${path}/${scheduleId}`, { method: "DELETE", headers: { Authorization: `Bearer ${token}` } });
    };
    expect((await cancelByKey(await person("member", false), id)).status, "another member").toBe(404);
    expect((await cancelByKey(member, id, { channels: ["general"] })).status, "author outside scope").toBe(404);
    for (const stopped of [await call(member, "DELETE", `${path}/${id}`), await cancelByKey(member, second)]) {
      expect.soft(stopped.status, "author cancels by schedule id").toBe(200);
      expect.soft(await stopped.json()).toEqual({ cancelled: true });
    }
    const cancellations = await server.db.select({ details: activityLog.details }).from(activityLog)
      .where(and(inArray(activityLog.entityId, [id, second]), eq(activityLog.action, "schedule.cancelled")));
    expect.soft(cancellations.map(entry => entry.details), "no target in cancellation activity").toEqual([{}, {}]);
    await mainAgent(owner);
    expect(await status(owner, "PATCH", `/issues/${chatId}`, { visibility: "open" })).toBe(200);
    await tick();
    const after = await server.db.select().from(scheduledBoardPosts).where(inArray(scheduledBoardPosts.id, [id, second]));
    expect.soft(after.map(row => row.status)).toEqual(["cancelled", "cancelled"]);
    expect.soft(wakes).not.toContain(id);
    expect.soft(wakes).not.toContain(second);
    expect.soft(await server.db.select({ id: issueComments.id }).from(issueComments)
      .where(and(eq(issueComments.issueId, chatId), eq(issueComments.body, message)))).toHaveLength(0);
  });

  it("(2c) holds for an agent acting for another person, also in responsible-user shadow mode", async () => {
    const agentId = await mainAgent(owner);
    const helper = await agent(admin);
    // A real decision on the real database: a shared agent, acting for a member, assigns work to the owner's agent.
    const decide = (onBehalfOfUserId: string) => authorizationService(server.db).decide({
      actor: { type: "agent", agentId: helper, companyId, onBehalfOfUserId, source: "agent_jwt" },
      action: "tasks:assign", resource: { type: "issue", companyId, assigneeAgentId: agentId },
    });
    const previous = process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_SHADOW;
    process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_SHADOW = "1";
    try {
      const forMember = await decide(member);
      expect.soft(forMember.allowed, "acting for another member, shadow mode on").toBe(false);
      expect.soft(forMember.reason).toBe("deny_primary_agent_owner");
      expect((await decide(owner)).allowed, "control: acting for the owner").toBe(true);
    } finally {
      if (previous === undefined) delete process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_SHADOW;
      else process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_SHADOW = previous;
    }
  });

  it("(2d) refuses a non-owner starting an onboarding chat with it or its greeting; the owner may", async () => {
    const agentId = await mainAgent(owner);
    expect.soft(await status(member, "POST", `/companies/${companyId}/chats/${agentId}/onboarding`, {}), "onboarding chat").toBe(403);
    expect.soft(await status(member, "POST", `/companies/${companyId}/chats/${agentId}/onboarding/greeting`, {}), "greeting").toBe(403);
    expect(await server.db.select({ id: issues.id }).from(issues).where(and(eq(issues.conversationAgentId, agentId), eq(issues.conversationUserId, member))),
      "no conversation opened for the member").toHaveLength(0);
    expect(await status(owner, "POST", `/companies/${companyId}/chats/${agentId}/onboarding`, {}), "control: the owner").toBe(200);
  });

  it("(2e) refuses a plugin call from a run acting for another member pausing, resuming or invoking it; the owner's run may", async () => {
    const agentId = await mainAgent(owner);
    const helper = await agent(admin);
    const runFor = async (userId: string) => {
      const id = randomUUID();
      await server.db.insert(heartbeatRuns).values({ id, companyId, agentId: helper, status: "running", responsibleUserId: userId,
        invocationSource: "assignment", triggerDetail: "system", contextSnapshot: {} });
      return id;
    };
    const services = buildHostServices(server.db, "read-only-test", "read-only-test",
      { forPlugin: () => ({ emit: () => undefined, subscribe: () => undefined, clear: () => undefined }) } as never);
    const statusOf = () => server.db.select({ status: agents.status }).from(agents).where(eq(agents.id, agentId)).then(rows => rows[0]!.status);
    try {
      const asRun = <T>(runId: string, act: () => Promise<T>) => withPluginInteractionOrigin({ companyId, agentId: helper, runId }, act);
      const memberRun = await runFor(member);
      await expect(asRun(memberRun, () => services.agents.pause({ companyId, agentId })), "pause").rejects.toMatchObject({ status: 403 });
      await expect(asRun(memberRun, () => services.agents.invoke({ companyId, agentId, prompt: "hello" })), "invoke").rejects.toMatchObject({ status: 403 });
      expect(await statusOf(), "still running").not.toBe("paused");
      expect(await wakeRequests(agentId), "no wake request").toBe(0);
      const ownerRun = await runFor(owner);
      expect((await asRun(ownerRun, () => services.agents.pause({ companyId, agentId }))).status, "control: the owner's run pauses it").toBe("paused");
      await expect(asRun(memberRun, () => services.agents.resume({ companyId, agentId })), "resume").rejects.toMatchObject({ status: 403 });
      // The lifecycle decides what a resume does to this fixture agent; the rule only must not refuse the owner.
      await expect(asRun(ownerRun, () => services.agents.resume({ companyId, agentId })), "control: the owner's run may resume it")
        .resolves.toMatchObject({ id: agentId });
    } finally { services.dispose(); }
  });

  it("(3) lets a member read the owner's conversation with it, and refuses every write; the owner and an instance admin may write", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    expect(await chatWith(owner, agentId), "one conversation per person and agent").toBe(chatId);
    // controls
    expect(await status(owner, "GET", `/issues/${chatId}`)).toBe(200);
    expect(await status(owner, "PATCH", `/issues/${chatId}`, { title: "Renamed by the owner" })).toBe(200);
    expect(await status(admin, "PATCH", `/issues/${chatId}`, { title: "Renamed by an instance admin" })).toBe(200);
    // wanted: readable
    expect.soft(await status(member, "GET", `/issues/${chatId}`), "read").toBe(200);
    expect.soft(await status(member, "GET", `/issues/${chatId}/comments`), "read messages").toBe(200);
    // wanted: every write refused
    const attachment = new FormData();
    attachment.append("file", new Blob(["hello"], { type: "text/plain" }), "note.txt");
    const writes: Array<[string, string, string, unknown?]> = [
      ["comment", "POST", `/issues/${chatId}/comments`, { body: "Hello from someone else", clientRequestId: randomUUID() }],
      ["rename", "PATCH", `/issues/${chatId}`, { title: "Renamed by someone else" }],
      ["set the title", "PUT", `/issues/${chatId}/title`, { title: "Titled by someone else" }],
      ["run settings", "PATCH", `/issues/${chatId}`, { assigneeAdapterOverrides: { adapterConfig: { model: "someone-elses-pick" } } }],
      ["attach a file", "POST", `/companies/${companyId}/issues/${chatId}/attachments`, attachment],
      ["interrupt", "POST", `/issues/${chatId}/queued-comments/interrupt`, {}],
      ["compact", "POST", `/issues/${chatId}/context/compact`, {}],
      ["retry", "POST", `/issues/${chatId}/retry`, { idempotencyKey: randomUUID(), observedRunId: null }],
      ["delete", "DELETE", `/issues/${chatId}`],
    ];
    for (const [label, method, path, body] of writes) expect.soft(await status(member, method, path, body), label).toBe(403);
    const [row] = await server.db.select().from(issues).where(eq(issues.id, chatId));
    expect(row?.title, "the conversation is still there, as its owner left it").toBe("Renamed by an instance admin");
  });

  it("(3c) refuses the same writes when the path is written in other letter cases", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    // Routes match paths case-insensitively, so the gate must too.
    expect.soft(await status(member, "PATCH", `/Issues/${chatId}`, { title: "Renamed through /Issues" }), "rename").toBe(403);
    expect.soft(await status(member, "PUT", `/ISSUES/${chatId}/Title`, { title: "Titled through /ISSUES" }), "title").toBe(403);
    expect.soft(await status(member, "DELETE", `/Issues/${chatId}`), "delete").toBe(403);
    const [row] = await server.db.select().from(issues).where(eq(issues.id, chatId));
    expect(row?.title, "the conversation is still there, as its owner left it").not.toMatch(/through/);
  });

  it("(3f) refuses the same writes through every router that serves /issues/:id", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    const send = (method: string, path: string, body: unknown, headers: Record<string, string> = {}) => fetch(`${server.apiUrl}/api${path}`, {
      method, headers: { "Content-Type": "application/json", Cookie: cookies.get(member)!, Origin: server.apiUrl, ...headers },
      body: JSON.stringify(body),
    }).then(async response => {
      if (process.env.DEBUG_RO) console.log(method, path.replace(/[0-9a-f-]{36}/g, ":id"), response.status, (await response.clone().text()).slice(0, 160));
      return response.status;
    });
    const [before] = await server.db.select({ title: issues.title, status: issues.status, assigneeAgentId: issues.assigneeAgentId })
      .from(issues).where(eq(issues.id, chatId));
    expect.soft(await send("POST", `/issues/${chatId}/comments`, { text: "Through the headless channel" }), "comment as {text}").toBe(403);
    expect.soft(await send("PATCH", `/issues/${chatId}`, { labels: {}, title: "Renamed through headless" }), "rename as {labels, title}").toBe(403);
    expect.soft(await send("POST", `/issues/${chatId}/comments`, { body: "With an actor profile" }, { "x-paperclip-actor-profile": "member" }),
      "comment with the actor-profile header").toBe(403);
    expect.soft(await send("POST", `/issues/${chatId}/cancel`, {}), "cancel").toBe(403);
    expect.soft(await send("POST", `/issues/${chatId}/assign`, { assigneeAgentId: await agent(admin) }), "assign").toBe(403);
    expect.soft(await send("PUT", `/issues/${chatId}/workspace`, { selection: { kind: "task_directory" }, expectedBindingRevision: 0, requestKey: "member" }),
      "choose its workspace").toBe(403);
    const [after] = await server.db.select({ title: issues.title, status: issues.status, assigneeAgentId: issues.assigneeAgentId })
      .from(issues).where(eq(issues.id, chatId));
    expect(after, "the conversation is unchanged").toEqual(before);
  });

  it("refuses task cancellation of a persistent conversation without changing it, but lets the owner stop a reply", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    const readChat = () => server.db.select().from(issues).where(eq(issues.id, chatId));
    const before = await readChat();
    expect(before[0]?.conversationAgentId).toBe(agentId);
    const cancel = `/issues/${chatId}/cancel`;
    expect(await status(member, "POST", cancel, {})).toBe(403);
    for (const user of [owner, admin]) {
      const response = await call(user, "POST", cancel, { reason: "Do not close the conversation" });
      expect.soft(response.status).toBe(422);
      expect.soft(await response.json()).toMatchObject({ error: "Stop the active reply instead of cancelling the persistent conversation" });
    }
    expect(await readChat()).toEqual(before);
    const [run] = await server.db.insert(heartbeatRuns).values({ companyId, agentId, status: "queued",
      invocationSource: "on_demand", contextSnapshot: { issueId: chatId } }).returning();
    await server.db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, chatId));
    const active = await readChat();
    expect.soft(await status(owner, "POST", cancel, { force: true })).toBe(422);
    expect(await readChat()).toEqual(active);
    expect(await status(owner, "POST", `/heartbeat-runs/${run!.id}/cancel`, {})).toBe(200);
    expect((await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id)))[0]?.status).toBe("cancelled");
    expect((await readChat())[0]?.status).not.toBe("cancelled");

    const [task] = await server.db.insert(issues).values({ companyId, title: "Ordinary task", status: "todo", createdByUserId: owner }).returning();
    expect(await status(owner, "POST", `/issues/${task!.id}/cancel`, {})).toBe(200);
    expect((await server.db.select().from(issues).where(eq(issues.id, task!.id)))[0]?.status).toBe("cancelled");
  });

  it("(3g) lets the person whose conversation it is make it private, even when the agent is now another person's primary agent", async () => {
    // The member chatted with a shared agent; the agent later became the owner's primary agent.
    const agentId = await agent(admin);
    const chatId = await chatWith(member, agentId);
    await server.db.insert(userCompanyPreferences).values({ companyId, userId: owner, primaryAgentId: agentId, primaryAgentInitialized: true })
      .onConflictDoUpdate({ target: [userCompanyPreferences.companyId, userCompanyPreferences.userId], set: { primaryAgentId: agentId } });
    expect.soft(await status(member, "POST", `/issues/${chatId}/comments`, { body: "A new message would wake the owner's agent" }),
      "writing in it is refused").toBe(403);
    expect(await status(member, "PATCH", `/issues/${chatId}`, { visibility: "private" }), "making their own conversation private").toBe(200);
    expect((await server.db.select({ visibility: issues.visibility }).from(issues).where(eq(issues.id, chatId)))[0]?.visibility).toBe("private");
    // ... and revoke someone's access to it
    const [grant] = await server.db.insert(issueAccessGrants).values({ issueId: chatId, subjectType: "user", subjectId: admin, source: "explicit" }).returning();
    expect(await status(member, "POST", `/issues/${chatId}/access-grants/${grant!.id}/revoke`, {}), "revoking access to their own conversation").toBe(200);
    expect((await server.db.select({ revokedAt: issueAccessGrants.revokedAt }).from(issueAccessGrants).where(eq(issueAccessGrants.id, grant!.id)))[0]?.revokedAt).not.toBeNull();
    expect.soft(await status(owner, "PATCH", `/issues/${chatId}`, { visibility: "open" }), "the agent's owner cannot open it").not.toBe(200);
    expect((await server.db.select({ visibility: issues.visibility }).from(issues).where(eq(issues.id, chatId)))[0]?.visibility).toBe("private");
  });

  it("(3d) refuses another person pausing the owner's conversation with a hold, or releasing one; the owner may", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    const hold = { mode: "pause", reason: "hold", expectedScope: "leaf" };
    expect.soft(await status(member, "POST", `/issues/${chatId}/tree-holds`, hold), "hold").toBe(403);
    const placed = await call(owner, "POST", `/issues/${chatId}/tree-holds`, hold);
    expect(placed.status, "control: the owner holds it").toBeLessThan(300);
    const holdId = ((await placed.json()) as { hold: { id: string } }).hold.id;
    expect.soft(await status(member, "POST", `/issues/${chatId}/tree-holds/${holdId}/release`, {}), "release").toBe(403);
    expect(await status(owner, "POST", `/issues/${chatId}/tree-holds/${holdId}/release`, {}), "control: the owner releases it").toBeLessThan(300);
  });

  it("(3e) refuses another person deleting or changing a file or work product in the owner's conversation; the owner may", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    const file = new FormData();
    file.append("file", new Blob(["notes"], { type: "text/plain" }), "notes.txt");
    const uploaded = await call(owner, "POST", `/companies/${companyId}/issues/${chatId}/attachments`, file);
    expect(uploaded.status, "control: the owner attaches a file").toBeLessThan(300);
    const attachmentId = ((await uploaded.json()) as { id: string }).id;
    const [product] = await server.db.insert(issueWorkProducts).values({ companyId, issueId: chatId, type: "preview_url", provider: "fixture",
      title: "Preview", status: "active" }).returning();
    expect.soft(await status(member, "DELETE", `/attachments/${attachmentId}`), "delete a file").toBe(403);
    expect.soft(await status(member, "PATCH", `/work-products/${product.id}`, { title: "Changed by someone else" }), "change a work product").toBe(403);
    expect.soft(await status(member, "DELETE", `/work-products/${product.id}`), "delete a work product").toBe(403);
    expect((await server.db.select().from(issueWorkProducts).where(eq(issueWorkProducts.id, product.id)))[0]?.title).toBe("Preview");
    // controls
    expect(await status(owner, "DELETE", `/attachments/${attachmentId}`)).toBeLessThan(300);
    expect(await status(owner, "DELETE", `/work-products/${product.id}`)).toBeLessThan(300);
  });

  it("(3b) keeps a conversation its owner made private closed to other members", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    expect(await status(member, "GET", `/issues/${chatId}`), "control: open conversation").toBe(200);
    expect(await status(owner, "PATCH", `/issues/${chatId}`, { visibility: "private" })).toBe(200);
    expect(await status(owner, "GET", `/issues/${chatId}`)).toBe(200);
    expect([403, 404]).toContain(await status(member, "GET", `/issues/${chatId}`));
    // A write answers as for an unknown issue and never says whose the chat is
    for (const [method, path, body] of [["PATCH", `/issues/${chatId}`, { title: "Renamed" }], ["DELETE", `/issues/${chatId}`, undefined],
      ["POST", `/issues/${chatId}/comments`, { body: "Hello", clientRequestId: randomUUID() }]] as const) {
      const response = await call(member, method, path, body);
      expect.soft(response.status, `${method} ${path.replace(chatId, ":id")}`).toBe(404);
      expect.soft(await response.text()).not.toContain("owner person");
    }
  });

  it("(4) leaves an agent that is nobody's primary agent as it is today", async () => {
    const shared = await agent(admin);
    expect(await status(member, "PATCH", `/agents/${shared}`, { title: "Set by a member" })).toBe(200);
    expect(await status(member, "POST", `/agents/${shared}/wakeup`, { source: "on_demand", reason: "member" })).not.toBe(403);
    const assigned = await call(member, "POST", `/companies/${companyId}/issues`, { title: "Work for a shared agent", assigneeAgentId: shared });
    expect(assigned.status).toBe(201);
    // another person's chat with a shared agent keeps today's rules
    const chatId = await chatWith(owner, shared);
    expect(await status(member, "GET", `/issues/${chatId}`)).toBe(200);
    expect(await status(member, "PATCH", `/issues/${chatId}`, { title: "Renamed by a member" })).toBe(200);
    expect(await status(member, "POST", `/agents/${shared}/pause`, {})).toBe(200);
  });

  it("(5) refuses choosing another person's primary agent as your own", async () => {
    const agentId = await mainAgent(owner);
    expect.soft(await status(member, "PUT", `/companies/${companyId}/primary-agent/me`, { primaryAgentId: agentId }), "take over").toBe(403);
    const [mine] = await server.db.select().from(userCompanyPreferences)
      .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, member)));
    expect(mine?.primaryAgentId ?? null).not.toBe(agentId);
    // controls: an instance admin may choose it; a member with none may choose an agent they created
    expect(await status(admin, "PUT", `/companies/${companyId}/primary-agent/me`, { primaryAgentId: agentId })).toBe(200);
    await server.db.update(userCompanyPreferences).set({ primaryAgentId: null })
      .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, member)));
    expect(await status(member, "PUT", `/companies/${companyId}/primary-agent/me`, { primaryAgentId: await agent(member) })).toBe(200);
  });

  it("(5b) lets a person choose only an agent they created, only while they have none; an instance admin any agent", async () => {
    const choose = (userId: string, primaryAgentId: string) => call(userId, "PUT", `/companies/${companyId}/primary-agent/me`, { primaryAgentId });
    const primaryOf = (userId: string) => server.db.select({ id: userCompanyPreferences.primaryAgentId }).from(userCompanyPreferences)
      .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, userId))).then(rows => rows[0]?.id ?? null);
    await server.db.update(userCompanyPreferences).set({ primaryAgentId: null })
      .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, member)));
    const shared = await agent(admin), own = await agent(member), second = await agent(member);

    const sharedPick = await choose(member, shared);
    expect.soft(sharedPick.status, "a member picks a shared agent someone else created").toBe(403);
    expect.soft(await sharedPick.text()).toContain("only an agent you created");
    expect(await primaryOf(member), "nothing chosen").toBeNull();

    expect((await choose(member, own)).status, "control: an agent they created, while they have none").toBe(200);
    const again = await choose(member, own);
    expect.soft(again.status, "the same one again").toBe(403);
    expect.soft(await again.text()).toContain("Only an instance admin can change it");
    expect.soft((await choose(member, second)).status, "a second one they created").toBe(403);
    expect(await primaryOf(member), "their first choice stands").toBe(own);

    expect(await (await choose(admin, shared)).status, "an instance admin picks any agent").toBe(200);
    expect(await (await choose(admin, second)).status, "and changes their own").toBe(200);
    expect(await primaryOf(admin)).toBe(second);
  });
  // Keep-alive coverage, not RED-first cases: upstream's mocked routines-routes cases below cannot reach a
  // database, which the primary agent rule reads. Each repeats that case's behaviour on the real app and
  // database, with an agent that is nobody's primary agent, so the rule lets it through.
  describe("routine routes on a real database (upstream routines-routes cases)", () => {
    /** An agent API key acting for `userId`; agent keys always act for a person. */
    async function agentKey(agentId: string, userId: string) {
      const token = `pcp_${randomUUID()}`;
      await server.db.insert(agentApiKeys).values({ companyId, agentId, name: "Routine route test", responsibleUserId: userId,
        scopeConfig: { kind: "standard" }, keyHash: createHash("sha256").update(token).digest("hex") });
      return token;
    }
    const asAgent = (token: string, method: string, path: string, body?: unknown, runId?: string) => fetch(`${server.apiUrl}/api${path}`, {
      method, headers: { "Content-Type": "application/json", Authorization: `Bearer ${token}`, ...(runId ? { "X-Paperclip-Run-Id": runId } : {}) },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    /** A run of `agentId` on a task `userId` made: a run that person directed. */
    async function directedRun(agentId: string, userId: string) {
      // A reused title can return a task another person directed.
      const task = await call(userId, "POST", `/companies/${companyId}/issues`, { title: `Asked by the person ${randomUUID()}` });
      expect(task.status).toBe(201);
      const issueId = ((await task.json()) as { id: string }).id;
      const id = randomUUID();
      await server.db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId, status: "running", responsibleUserId: userId,
        invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId } });
      return id;
    }
    async function routineFor(userId: string, assigneeAgentId: string, extra: Record<string, unknown> = {}) {
      const response = await call(userId, "POST", `/companies/${companyId}/routines`, { title: `Routine ${randomUUID().slice(0, 6)}`, assigneeAgentId, ...extra });
      expect(response.status, await response.clone().text()).toBe(201);
      return (await response.json()) as { id: string; latestRevisionId: string; responsibleUserId: string | null };
    }
    const runRow = (runId: string) => server.db.select().from(routineRuns).where(eq(routineRuns.id, runId)).then(rows => rows[0]);

    it("keeps trigger edits on an existing peer routine separate from assigning a new target", async () => {
      const sender = await mainAgent(member);
      const recipient = await person("member", false);
      const target = await agent(recipient);
      const routine = await routineFor(member, target, { status: "paused" });
      const created = await call(member, "POST", `/routines/${routine.id}/triggers`,
        { kind: "schedule", cronExpression: "0 9 * * 1", timezone: "UTC" });
      expect(created.status).toBe(201);
      const { trigger } = await created.json() as { trigger: { id: string } };
      // The responsible person already has this routine when its target becomes a primary.
      await server.db.insert(userCompanyPreferences).values({ companyId, userId: recipient, primaryAgentId: target, primaryAgentInitialized: true });
      const edit = await asAgent(await agentKey(sender, member), "PATCH", `/routine-triggers/${trigger.id}`,
        { enabled: false }, await directedRun(sender, member));
      expect(edit.status).toBe(200);
      expect(await edit.json()).toMatchObject({ id: trigger.id, enabled: false });
    });

    it.each(["member", "owner"])("paused routine handoff to a peer primary: %s needs management", async role => {
      const user = role === "owner" ? owner : member;
      const sender = await mainAgent(user);
      const target = await mainAgent(await person("member", false));
      const token = await agentKey(sender, user);
      const run = await directedRun(sender, user);
      const membership = and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, user));
      if (role === "owner") await server.db.update(companyMemberships).set({ membershipRole: "owner" }).where(membership);
      try {
        const create = (assigneeAgentId: string) => asAgent(token, "POST", `/companies/${companyId}/routines`,
          { title: `Paused ${randomUUID()}`, assigneeAgentId, status: "paused" }, run);
        expect((await create(target)).status, "direct creation stays self-only").toBe(403);
        const own = await create(sender);
        expect(own.status, "self-assignment").toBe(201);
        const routine = await own.json() as { id: string; responsibleUserId: string };
        expect(routine.responsibleUserId).toBe(user);
        const handoff = await asAgent(token, "PATCH", `/routines/${routine.id}`, { assigneeAgentId: target }, run);
        expect.soft(handoff.status).toBe(role === "owner" ? 200 : 403);
        if (role === "member") expect.soft(await handoff.json()).toMatchObject({ details: { reason: "deny_primary_agent_owner" } });
        const [saved] = await server.db.select({ assignee: routines.assigneeAgentId, status: routines.status })
          .from(routines).where(eq(routines.id, routine.id));
        expect(saved).toEqual({ assignee: role === "owner" ? target : sender, status: "paused" });
      } finally {
        if (role === "owner") await server.db.update(companyMemberships).set({ membershipRole: "member" }).where(membership);
      }
    });

    it("(6a) a member granted tasks:assign changes a routine's responsibility", async () => {
      const routine = await routineFor(admin, await agent(admin));
      const detail = await call(member, "GET", `/routines/${routine.id}`);
      expect(((await detail.json()) as { canChangeResponsibleUser: boolean }).canChangeResponsibleUser).toBe(true);
      const response = await call(member, "PATCH", `/routines/${routine.id}`, { responsibleUserId: member, baseRevisionId: routine.latestRevisionId });
      expect(response.status, await response.clone().text()).toBe(200);
      expect(await response.json()).not.toHaveProperty("previousResponsibleUserId");
      expect((await server.db.select({ responsibleUserId: routines.responsibleUserId }).from(routines).where(eq(routines.id, routine.id)))[0]?.responsibleUserId).toBe(member);
      const [updated] = await server.db.select().from(activityLog)
        .where(and(eq(activityLog.entityId, routine.id), eq(activityLog.action, "routine.updated")));
      expect(updated?.details).toMatchObject({ responsibleUserId: member, previousResponsibleUserId: routine.responsibleUserId });
    });

    it("(6b) an agent changes a routine the person it works for is responsible for", async () => {
      const worker = await agent(admin);
      const routine = await routineFor(member, await agent(admin));
      expect(routine.responsibleUserId).toBe(member);
      const forMember = await agentKey(worker, member);
      const memberRun = await directedRun(worker, member);
      const asWorker = (body: unknown, token = forMember, runId = memberRun) => asAgent(token, "PATCH", `/routines/${routine.id}`, body, runId);
      const titled = await asWorker({ title: "Weekly digest" });
      expect(titled.status, await titled.clone().text()).toBe(200);
      const [updated] = await server.db.select().from(activityLog)
        .where(and(eq(activityLog.entityId, routine.id), eq(activityLog.action, "routine.updated")));
      expect(updated?.details).toMatchObject({ onBehalfOfUserId: member });
      // Handing it to another agent is an assignment the person must be allowed to make; this member may.
      // (Upstream also shows the refusal for a person without tasks:assign; here a member's role keeps that right.)
      const next = await agent(admin);
      expect((await asWorker({ assigneeAgentId: next })).status, "hand-off by a person who may assign").toBe(200);
      // An agent working for someone else may not.
      expect((await asWorker({ title: "x" }, await agentKey(worker, owner), await directedRun(worker, owner))).status, "for someone else").toBe(403);
    });

    it("(6f) refuses an agent handing a routine on for a person who may not assign", async () => {
      // A member who is not a viewer may assign under simple mode's company-wide default (authorization.ts,
      // allow_simple_company_member); a viewer may not.
      const worker = await agent(admin);
      const first = await agent(admin), next = await agent(admin);
      const routine = await routineFor(member, first);
      const forMember = await agentKey(worker, member);
      const memberRun = await directedRun(worker, member);
      const assigneeOf = () => server.db.select({ id: routines.assigneeAgentId }).from(routines).where(eq(routines.id, routine.id)).then(rows => rows[0]?.id);
      const setRole = (membershipRole: string) => server.db.update(companyMemberships).set({ membershipRole })
        .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, member)));
      await setRole("viewer");
      try {
        const handOff = await asAgent(forMember, "PATCH", `/routines/${routine.id}`, { assigneeAgentId: next }, memberRun);
        const body = await handOff.text();
        expect(handOff.status, body).toBe(403);
        expect(JSON.parse(body), "refused as the person it acts for").toMatchObject({ code: "RESPONSIBLE_USER_UNAUTHORIZED" });
        expect(await assigneeOf(), "the routine is unchanged").toBe(first);
      } finally {
        await setRole("member");
      }
      // control: the same agent, for the same member as a non-viewer, may hand it on
      expect((await asAgent(forMember, "PATCH", `/routines/${routine.id}`, { assigneeAgentId: next }, memberRun)).status).toBe(200);
      expect(await assigneeOf()).toBe(next);
    });

    it("(6c) a manual run started by a member carries that member", async () => {
      const routine = await routineFor(admin, await agent(admin));
      const response = await call(member, "POST", `/routines/${routine.id}/run`, {});
      expect(response.status, await response.clone().text()).toBe(202);
      const run = (await response.json()) as { id: string; source: string };
      expect(run.source).toBe("manual");
      expect((await runRow(run.id))?.responsibleUserId).toBe(member);
      const [triggered] = await server.db.select().from(activityLog)
        .where(and(eq(activityLog.entityId, run.id), eq(activityLog.action, "routine.run_triggered")));
      expect(triggered).toMatchObject({ actorType: "user", actorId: member, agentId: null });
    });

    it("(6d) records an agent-started run as manual whatever source the agent sends, and keeps a person's source", async () => {
      const worker = await agent(admin);
      const routine = await routineFor(admin, worker);
      const byAgent = await asAgent(await agentKey(worker, member), "POST", `/routines/${routine.id}/run`, { source: "api" });
      expect(byAgent.status, await byAgent.clone().text()).toBe(202);
      const agentRun = (await byAgent.json()) as { id: string };
      expect((await runRow(agentRun.id))?.source).toBe("manual");
      const byMember = await call(member, "POST", `/routines/${routine.id}/run`, { source: "api" });
      expect(byMember.status, await byMember.clone().text()).toBe(202);
      expect((await runRow(((await byMember.json()) as { id: string }).id))?.source).toBe("api");
    });

    it("(6e) a member granted tasks:assign creates a routine", async () => {
      const [project] = await server.db.select({ id: projects.id }).from(projects).where(eq(projects.companyId, companyId));
      const assigneeAgentId = await agent(admin);
      const response = await call(member, "POST", `/companies/${companyId}/routines`, { projectId: project!.id, title: "Daily routine", assigneeAgentId });
      expect(response.status, await response.clone().text()).toBe(201);
      const created = (await response.json()) as { id: string };
      expect((await server.db.select().from(routines).where(eq(routines.id, created.id)))[0]).toMatchObject({
        companyId, projectId: project!.id, title: "Daily routine", assigneeAgentId, createdByUserId: member,
      });
    });
  });

  // Another agent's reminder into P's chat with P's main agent, scheduled while P was active, falls due after P's
  // membership stopped being active. P's main agent's own reminder is the control, and P active is delivered as today.
  it.each(Array.from({ length: 120 }, () => "active" as "active" | "suspended" | "pending"))("(3x) another agent's scheduled reminder into the private chat of a person who is now %s", async membership => {
    // P is the signed-in member (the auth endpoint rate-limits further sign-ins); made active again at the end.
    const owner_ = member;
    const reactivate = () => server.db.update(companyMemberships).set({ status: "active" })
      .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, owner_)));
    await reactivate();
    const own = await mainAgent(owner_);
    const chatId = await chatWith(owner_, own);
    // Another agent working for P, and another person's main agent working for that person (peer contact).
    const shared = await agent(admin);
    const colleague = await person("member", false);
    const peer = await mainAgent(colleague);
    const schedule = async (author: string, actingFor: string, message: string) => {
      // A task-bound run of the author on an open task of its own, as an agent posting in another's chat needs.
      const runId = randomUUID(), taskId = randomUUID();
      await server.db.insert(issues).values({ id: taskId, companyId, title: "The author's task", status: "in_progress",
        assigneeAgentId: author, responsibleUserId: actingFor });
      await server.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: author, status: "running", responsibleUserId: actingFor,
        issueId: taskId, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: taskId } });
      const token = createLocalAgentJwt(author, companyId, "paperclip_runner", runId, actingFor)!;
      const made = await fetch(`${server.apiUrl}/api/companies/${companyId}/schedules`, { method: "POST",
        headers: { "Content-Type": "application/json", Authorization: `Bearer ${token}` },
        body: JSON.stringify({ target: chatId, message, every: "1h" }) });
      expect(made.status, await made.clone().text()).toBe(201);
      const id = ((await made.json()) as { id: string }).id;
      await server.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      const records = await server.db.select({ runId: activityLog.runId, details: activityLog.details }).from(activityLog)
        .where(and(eq(activityLog.entityId, id), eq(activityLog.action, "schedule.created")));
      expect(records.map(record => record.runId), "another agent's creation is recorded with its run").toEqual([author === own ? null : runId]);
      return { id, message, forChatOwner: (records[0]!.details as { forChatOwner?: boolean }).forChatOwner === true };
    };
    const forP = await schedule(shared, owner_, `Reminder for P from a shared agent (${membership})`);
    const fromPeer = await schedule(peer, colleague, `Reminder from a colleague's main agent (${membership})`);
    const fromOwn = await schedule(own, owner_, `Reminder from P's own main agent (${membership})`);
    expect([forP.forChatOwner, fromPeer.forChatOwner]).toEqual([true, false]);

    const [row] = await server.db.select({ id: companyMemberships.id }).from(companyMemberships).where(and(
      eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, owner_)));
    if (membership !== "active") {
      expect(await status(admin, "PATCH", `/companies/${companyId}/members/${row!.id}`, { status: membership })).toBe(200);
    }
    const posts = membership === "active" ? [forP, fromPeer, fromOwn] : [forP, fromPeer];
    const wakes: string[] = [];
    await server.db.update(scheduledBoardPosts).set({ nextRunAt: new Date(Date.now() - 5_000) })
      .where(inArray(scheduledBoardPosts.id, posts.map(post => post.id)));
    await createScheduledBoardPostsWorker(server.db, { onWakeAssignee: async wake => { wakes.push(wake.scheduleId); } }).runDueScheduledPosts();
    const outcome = await Promise.all(posts.map(async post => ({
      message: post.message,
      posted: (await server.db.select({ id: issueComments.id }).from(issueComments)
        .where(and(eq(issueComments.issueId, chatId), eq(issueComments.body, post.message)))).length,
      woken: wakes.filter(id => id === post.id).length,
      series: (await server.db.select().from(scheduledBoardPosts).where(eq(scheduledBoardPosts.id, post.id)))[0]!.status,
      refused: (await server.db.select({ details: activityLog.details }).from(activityLog)
        .where(and(eq(activityLog.entityId, post.id), eq(activityLog.action, "schedule.occurrence_refused")))).map(record => record.details),
    })));
    if (outcome.some(item => item.posted !== 1)) {
      const from = Date.now(), all = async () => (await server.db.select({ issueId: issueComments.issueId, body: issueComments.body }).from(issueComments)
        .where(inArray(issueComments.body, posts.map(post => post.message))));
      const before = new Set((await all()).map(row => row.issueId));
      let here: Record<string, number> = {};
      for (;;) {
        here = Object.fromEntries(posts.map(post => [post.message, 0]));
        for (const row of await all()) if (row.issueId === chatId) here[row.body!] = (here[row.body!] ?? 0) + 1;
        if (Object.values(here).every(count => count >= 1) || Date.now() - from > 30_000) break;
        await new Promise(done => setTimeout(done, 100));
      }
      await new Promise(done => setTimeout(done, 1_500));
      const last = await all(), rows = await server.db.select().from(scheduledBoardPosts).where(inArray(scheduledBoardPosts.id, posts.map(post => post.id)));
      console.log("REMLOOK " + JSON.stringify({ atOnce: outcome.map(item => [item.posted, item.woken, item.series, item.refused.length]), afterMs: Date.now() - from - 1_500,
        inHisChat: posts.map(post => last.filter(row => row.issueId === chatId && row.body === post.message).length), chatIsNew: !before.has(chatId),
        series: rows.map(row => [row.status, row.nextRunAt]) }));
    }
    await reactivate();
    expect(outcome).toEqual(posts.map(post => membership === "active"
      ? { message: post.message, posted: 1, woken: 1, series: "scheduled", refused: [] }
      : { message: post.message, posted: 0, woken: 0, series: "cancelled", refused: [{ reason: "conversation_write_refused" }] }));
  });
});
