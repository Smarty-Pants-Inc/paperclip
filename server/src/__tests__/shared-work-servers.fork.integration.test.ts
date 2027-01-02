import { execFileSync } from "node:child_process";
import { generateKeyPairSync, randomBytes, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, budgetEvaluationWork, budgetIncidents, budgetPolicies, chatActions, chatConversations, chatDeliveries,
  chatEndpointResources, chatEndpoints, chatExternalPrincipals, chatGitHubConfigurations, chatMessageLinks, companies,
  companyMemberships, companySecretBindings, costEvents, createDb, heartbeatRuns, issueComments, issues, toolApplications,
  toolCatalogEntries, toolConnectionInstalls, toolConnections, toolProfileBindings, toolProfileEntries, toolProfiles,
} from "@paperclipai/db";
import { DELIVERY_QUEUES as q } from "../services/delivery-work-notifications.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { GITHUB_BOT, startGitHub } from "./helpers/github-comments.fork.js";
import { freePort, signUp, startServerProcess, type ServerProcess } from "./helpers/private-work-switch.js";

// Fork: several real server processes on one database, of which one does the shared background checks
// (PAPERCLIP_SERVER_SHARED_WORK). A message goes out to a chat, a budget runs out, and an agent's turn has ended.

const QUEUES = [q.chatGitHubPublications, q.chatGitHubTerminalResponses, q.chatGitHubAcknowledgements, q.chatGitHubReviewChecks,
  q.chatNativeProgress, q.chatRunMilestones, q.chatInboundWakeNotices, q.chatFailedRetryNotices, q.chatTerminalConfirmations,
  q.chatBoardMessages, q.chatSessionStops, q.budgetEnforcement, q.strandedAgentStatus, q.attentionRetention, q.skillSourceSync];
const THREAD = "github:synthetic/repository:1";

describe("several server processes of which one does the shared checks", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let github: Awaited<ReturnType<typeof startGitHub>>;
  let root: string;
  const servers: { process: ServerProcess; bootId: string; statements: () => Promise<string[]> }[] = [];
  const companyId = randomUUID(), connectionId = randomUUID(), applicationId = randomUUID(), endpointId = randomUUID();
  const reviewer = randomUUID(), conversationId = randomUUID(), issueId = randomUUID(), principalId = randomUUID();

  async function start() {
    const home = join(root, `server-${servers.length}`), file = join(root, `statements-${servers.length}`);
    await mkdir(home);
    await writeFile(join(home, "master.key"), await readFile(join(root, "master.key")), { mode: 0o600 });
    await writeFile(file, "");
    const before = new Set((await db.execute<{ id: string }>(sql`select boot_id as id from controller_instances`)).map(row => row.id));
    const process = await startServerProcess(database.connectionString, home, await freePort(), undefined, {
      PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: new URL(database.connectionString).host,
      PAPERCLIP_SERVER_SHARED_WORK: "1", HEARTBEAT_SCHEDULER_INTERVAL_MS: "3600000",
      NODE_USE_ENV_PROXY: "1", HTTPS_PROXY: github.url, NO_PROXY: "127.0.0.1,localhost", NODE_EXTRA_CA_CERTS: github.authority,
      PAPERCLIP_CLOUD_BOOTSTRAP_DIAGNOSTICS: "1", QUEUE_STATEMENTS_FILE: file,
      NODE_OPTIONS: `--import=${new URL("./fixtures/queue-statements.fork.mjs", import.meta.url).href}`,
    });
    const [boot] = (await db.execute<{ id: string }>(sql`select boot_id as id from controller_instances order by epoch`))
      .filter(row => !before.has(row.id));
    servers.push({ process, bootId: boot!.id, statements: async () => (await readFile(file, "utf8")).split("\n").slice(0, -1) });
  }
  const carries = (server: ServerProcess, yes: boolean) =>
    server.readLog(0, line => line.includes(yes ? "carries the shared work" : "leaves the shared work to others"), 60_000);

  async function agent(name: string, values: Partial<typeof agents.$inferInsert> = {}) {
    const id = randomUUID();
    await db.insert(agents).values({ id, companyId, name, adapterType: "process", ...values });
    return id;
  }
  const notify = (topic: string, hint?: string) => db.execute(sql`select pg_notify('paperclip_work_v1', ${
    JSON.stringify({ version: 1, origin: "shared-work-test", topic, ...(hint ? { hints: [hint] } : {}) })})`);

  /** One of each, as another server would have saved it: what a run says to a chat, a charge over budget, an ended turn. */
  async function change(number: number) {
    const spender = await agent(`Spender ${number}`), idle = await agent(`Idle ${number}`, { status: "running",
      updatedAt: new Date(Date.now() - 600_000), lastHeartbeatAt: new Date(Date.now() - 600_000) });
    const publication = randomUUID(), deliveryId = randomUUID(), commentId = randomUUID(), runId = randomUUID(), later = randomUUID();
    const now = new Date(), said = { body: `Message ${number}`, idempotencyKey: `message-${number}` };
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorUserId: "sponsor-user", body: "Please look" });
    await db.insert(chatDeliveries).values({ id: deliveryId, companyId, endpointId, conversationId, principalId, eventKind: "message",
      providerEventId: deliveryId, deduplicationKey: deliveryId, state: "processed", normalizedEvent: {} });
    await db.insert(chatMessageLinks).values({ companyId, endpointId, conversationId, deliveryId, commentId,
      providerMessageId: commentId, direction: "inbound" });
    await db.insert(heartbeatRuns).values([
      { id: runId, companyId, agentId: reviewer, status: "succeeded", finishedAt: now, contextSnapshot: { issueId, wakeCommentId: commentId } },
      // It waits for a later try, so no server starts it. The budget's Stop has to call it off.
      { id: later, companyId, agentId: spender, status: "scheduled_retry", scheduledRetryAt: new Date(Date.now() + 86_400_000) },
      { companyId, agentId: idle, status: "succeeded", finishedAt: new Date(Date.now() - 600_000) },
    ]);
    await db.insert(budgetPolicies).values({ companyId, scopeType: "agent", scopeId: spender, windowKind: "lifetime", amount: 100 });
    await db.insert(costEvents).values({ companyId, agentId: spender, provider: "made-up", model: "made-up", billingType: "metered_api",
      biller: "made-up", costCents: 150, occurredAt: now });
    await db.insert(budgetEvaluationWork).values({ companyId, agentId: spender });
    await db.insert(chatActions).values({ id: publication, companyId, endpointId, conversationId, principalId, deliveryId,
      kind: "github_review_publication", providerActionId: `publication:${said.idempotencyKey}`, status: "received",
      payload: { version: 1, operation: "comment", toolName: "comment", parameters: said, ...said, runtimeGeneration: 0,
        session: { companyId, agentId: reviewer, issueId, runId } } });
    return { spender, idle, publication, later, async announce() {
      await notify(q.chatGitHubPublications);
      await notify(q.budgetEnforcement, companyId);
      await notify(q.strandedAgentStatus, JSON.stringify({ companyId, agentId: idle }));
    } };
  }
  type Change = Awaited<ReturnType<typeof change>>;
  const count = async (action: string, entityId: string) =>
    (await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.action, action), eq(activityLog.entityId, entityId)))).length;
  async function handled(of: Change) {
    const [message] = await db.select({ status: chatActions.status }).from(chatActions).where(eq(chatActions.id, of.publication));
    const [policy] = await db.select().from(budgetPolicies).where(eq(budgetPolicies.scopeId, of.spender));
    const [retry] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, of.later));
    const [idle] = await db.select({ status: agents.status }).from(agents).where(eq(agents.id, of.idle));
    const incidents = await db.select().from(budgetIncidents).where(and(eq(budgetIncidents.scopeId, of.spender), eq(budgetIncidents.thresholdType, "hard")));
    return { message: message!.status, retry: retry!.status, idle: idle!.status, incidents: incidents.length,
      stops: [policy!.enforcementVersion, policy!.enforcementDeliveredVersion], settled: await count("agent.status_reconciled", of.idle) };
  }
  const once = { message: "processed", retry: "cancelled", idle: "idle", incidents: 1, stops: [1, 1], settled: 1 };
  /** Which of the servers claimed or wrote each of the three. */
  async function by() {
    const found: Record<string, number[]> = {};
    for (const row of await db.execute<{ what: string; server: string }>(sql`select distinct what, server from test_writers`))
      (found[row.what] ??= []).push(servers.findIndex(server => row.server.includes(server.bootId)));
    for (const writers of Object.values(found)) writers.sort();
    return found;
  }

  beforeAll(async () => {
    root = await mkdtemp(join(tmpdir(), "shared-work-servers-"));
    await writeFile(join(root, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("shared-work-servers-");
    db = createDb(database.connectionString);
    github = await startGitHub(root);
    await db.insert(companies).values({ id: companyId, name: "Made-up company", issuePrefix: "MUC" });
    await db.insert(agents).values({ id: reviewer, companyId, name: "Reviewer", adapterType: "process" });
    await db.insert(toolApplications).values({ id: applicationId, companyId, name: "GitHub", type: "chat" });
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "GitHub", uid: connectionId,
      transport: "chat_sdk", connectionPurpose: "channel", enabled: true, status: "active" });
    await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider: "github", publicId: endpointId,
      assignedAgentId: reviewer, status: "active", allowUnlinkedPeople: true, botUsername: GITHUB_BOT, botExternalId: "111" });
    await db.insert(chatGitHubConfigurations).values({ endpointId, companyId, updatedByUserId: "sponsor-user", configuration: {
      toolsEnabled: true, memberAccess: "all_linked", people: [{ githubUserId: "42", kind: "guest", sponsorUserId: "sponsor-user" }],
      defaults: {}, repositories: {} } as never });
    await db.insert(companyMemberships).values({ companyId, principalId: "sponsor-user", principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(chatExternalPrincipals).values({ id: principalId, companyId, provider: "github", providerAccountId: "1",
      externalId: "42", displayName: "octocat" });
    const resourceId = randomUUID();
    await db.insert(chatEndpointResources).values({ id: resourceId, companyId, endpointId, type: "repository",
      providerResourceId: "synthetic/repository", label: "synthetic/repository", enabled: true, availability: "available",
      metadata: { providerRepositoryId: "42" } });
    await db.insert(issues).values({ id: issueId, companyId, title: THREAD, status: "in_review", assigneeAgentId: reviewer });
    await db.insert(chatConversations).values({ id: conversationId, companyId, endpointId, resourceId, issueId,
      externalConversationId: THREAD, externalThreadId: THREAD, externalLabel: THREAD });
    for (const name of ["comment", "update_comment"]) await db.insert(toolCatalogEntries).values({ companyId, applicationId, connectionId,
      entryKind: "tool", name: `github_bot:${name}`, toolName: name, title: name, description: name, inputSchema: { type: "object" },
      riskLevel: "write", isWrite: true, versionHash: name, schemaHash: name, status: "active", reviewedByUserId: "sponsor-user", reviewedAt: new Date() });
    await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "agent", targetId: reviewer, createdByUserId: "sponsor-user" });
    const [profile] = await db.insert(toolProfiles).values({ companyId, profileKey: `github-bot:${endpointId}`, name: "GitHub bot",
      defaultAction: "deny", status: "active" }).returning();
    await db.insert(toolProfileEntries).values({ companyId, profileId: profile!.id, selectorType: "connection", connectionId, effect: "include" });
    await db.insert(toolProfileBindings).values({ companyId, profileId: profile!.id, targetType: "agent", targetId: reviewer, createdByUserId: "sponsor-user" });
    await db.execute(sql`create table test_writers (what text not null, server text not null)`);
    await db.execute(sql`create function test_note_writer() returns trigger language plpgsql as $$ begin
      insert into test_writers values (tg_argv[0], current_setting('application_name')); return new; end $$`);
    await db.execute(sql`create trigger test_chat after insert or update of token on chat_endpoint_leases for each row
      when (new.lease_key like 'github-publication:%') execute function test_note_writer('chat')`);
    await db.execute(sql`create trigger test_budget after insert on budget_incidents for each row execute function test_note_writer('budget')`);
    await db.execute(sql`create trigger test_agent after update of status on agents for each row
      when (old.status = 'running' and new.status = 'idle') execute function test_note_writer('agent')`);

    for (let i = 0; i < 2; i++) await start();
    await carries(servers[0]!.process, true);
    for (const server of servers.slice(1)) await carries(server.process, false);
    // The App's credentials, saved through a server so that it encrypts them.
    const person = await signUp(servers[0]!.process, "owner");
    await db.insert(companyMemberships).values({ companyId, principalId: person.id, principalType: "user", status: "active", membershipRole: "owner" });
    const privateKey = String(generateKeyPairSync("rsa", { modulusLength: 2048 }).privateKey.export({ type: "pkcs1", format: "pem" }));
    const refs = [];
    for (const [key, value] of [["appId", "111"], ["privateKey", privateKey], ["installationId", "7"]]) {
      const saved = await servers[0]!.process.api(person.cookie, "POST", `/companies/${companyId}/secrets`, { name: `github ${key}`, value });
      expect(saved.status, JSON.stringify(saved.body)).toBe(201);
      refs.push({ secretId: saved.body.id as string, configPath: `credentials.${key}`, versionSelector: "latest" as const });
      await db.insert(companySecretBindings).values({ companyId, secretId: saved.body.id, targetType: "tool_connection",
        targetId: connectionId, configPath: `credentials.${key}`, versionSelector: "latest" });
    }
    await db.update(toolConnections).set({ credentialSecretRefs: refs }).where(eq(toolConnections.id, connectionId));
  }, 600_000);

  afterAll(async () => {
    for (const server of servers) await server.process.stop();
    await github?.close();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
    if (root) { execFileSync("chmod", ["-R", "u+w", root]); await rm(root, { recursive: true, force: true }); }
  }, 180_000);

  it("handles each once on the carrying server, and the resting one asks nothing", async () => {
    // What the starts left behind is through once nobody has asked for a while.
    await expect.poll(async () => {
      const before = await Promise.all(servers.map(async server => (await server.statements()).filter(queue => queue).length));
      await new Promise(resolve => setTimeout(resolve, 8_000));
      const after = await Promise.all(servers.map(async server => (await server.statements()).filter(queue => queue).length));
      return after.map((n, i) => n - before[i]!).every(n => n < 40);
    }, { timeout: 120_000 }).toBe(true);
    const marks = await Promise.all(servers.map(async server => (await server.statements()).length));
    const made = await change(1);
    await made.announce();
    await expect.poll(() => handled(made), { timeout: 90_000, interval: 500 }).toEqual(once);
    expect(github.writes.map(write => write.body.split("\n")[0])).toEqual(["Message 1"]);
    expect(await by()).toEqual({ chat: [0], budget: [0], agent: [0] });
    await new Promise(resolve => setTimeout(resolve, 5_000));
    const asked = await Promise.all(servers.map(async (server, i) => {
      const counts = new Map<string, number>();
      for (const queue of (await server.statements()).slice(marks[i])) counts.set(queue, (counts.get(queue) ?? 0) + 1);
      return counts;
    }));
    process.stdout.write(`asked ${JSON.stringify(asked.map(counts => Object.fromEntries(counts)))}\n`);
    expect(asked.slice(1).map(counts => QUEUES.filter(queue => counts.has(queue)))).toEqual(servers.slice(1).map(() => []));
    expect(await handled(made)).toEqual(once);
  }, 300_000);

  it("is carried on by the next server, once, when the carrying one is ended in the middle", async () => {
    await db.execute(sql`truncate test_writers`);
    const made = await change(2), comment = github.holdNextWrite();
    // The budget and the agent wait behind a row that somebody else holds, the message behind GitHub's answer.
    let release!: () => void;
    const held = db.transaction(async tx => {
      await tx.select().from(budgetPolicies).where(eq(budgetPolicies.scopeId, made.spender)).for("update");
      await tx.select().from(agents).where(eq(agents.id, made.idle)).for("update");
      await made.announce();
      await new Promise<void>(resolve => { release = resolve; });
    });
    await comment.reached;
    await expect.poll(async () => Number((await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity
      where wait_event_type = 'Lock' and query ilike '%budget_policies%'`))[0]!.n), { timeout: 30_000 }).toBeGreaterThan(0);
    expect(await by()).toEqual({ chat: [0] });
    await servers[0]!.process.kill();
    comment.release();
    release();
    await held;
    await expect.poll(() => handled(made), { timeout: 240_000, interval: 1_000 }).toEqual(once);
    expect(github.writes.map(write => write.body.split("\n")[0])).toEqual(["Message 1", "Message 2"]);
    expect(await by()).toEqual({ chat: [0, 1], budget: [1], agent: [1] });
    expect(github.unexpected).toEqual([]);
  }, 400_000);
});
