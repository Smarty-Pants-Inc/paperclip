// Fork-only test worker, started by startAgyOperatorRun (agy-operator-run.fork.ts) in its own process so that its
// instance settings stay its own. It runs the real stack: the board's agent routes over HTTP, the heartbeat and the
// native Runner (paperclip-runnerd, its PRP socket and the ACPX sidecar), on the caller's database. The operator
// assigns this machine's account, home and the stand-in agy to one agent; one wake of that agent on an assigned
// task starts the stand-in. It prints one line with the base URL and the run, then serves until its stdin closes.
import { randomBytes, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import express from "express";
import { and, eq } from "drizzle-orm";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, toolApplications, toolConnections, connectionGrants, toolCatalogEntries, environments } from "@paperclipai/db";
import { ANTIGRAVITY_API_KEY_DEFAULT_MODEL, createAiConnectionSchema } from "@paperclipai/shared";
import { LOCAL_OPERATOR_HEADER, localOperatorBrowserToken } from "@paperclipai/shared/local-operator-credential";
import { actorMiddleware } from "../../middleware/auth.js";
import { createLocalOperatorCredential } from "../../middleware/local-operator-credential.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { setupRunnerPrpWebSocketServer } from "../../realtime/runner-prp-ws.js";
import { agentRoutes } from "../../routes/agents.js";
import { aiConnectionService } from "../../services/ai-connections.js";
import { resolvePaperclipInstanceRoot } from "../../home-paths.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { companySkillService } from "../../services/company-skills.js";
import { toolAccessService } from "../../services/tool-access.js";
import { environmentService } from "../../services/environments.js";
import { issueService } from "../../services/issues.js";
import { registerAssignedMcpGateway } from "../../services/native-runtime/assigned-mcp-tools.js";
import { createToolGatewayService } from "../../services/tool-gateway.js";

export interface AgyOperatorRunWorkerInput {
  root: string;
  osUser: string;
  home: string;
  agyPath: string;
  /** The caller's database. */
  connectionString: string;
  /** Hex key of the local operator credential; the caller sends the board page's header derived from it. */
  operatorKey: string;
  /** The agent's AGENTS.md; without it the agent has no instruction files. */
  instructions?: string;
  /** Further messages on the task, each sent when the run before it has finished. */
  comments?: string[];
  change?: "skill" | "connection" | "instructions" | "both" | "refresh" | "person" | "account" | "model" | "environment" | "none";
}

const TERMINAL = new Set(["succeeded", "failed", "cancelled", "timed_out"]);

async function main() {
  const input = JSON.parse(process.env.PAPERCLIP_AGY_OPERATOR_RUN ?? "") as AgyOperatorRunWorkerInput;
  // The local board user, as a local install has it.
  const companyId = randomUUID(), agentId = randomUUID(), userId = "local-board";
  const workspace = join(input.root, "workspace");
  await mkdir(workspace, { recursive: true });
  Object.assign(process.env, {
    PAPERCLIP_HOME: join(input.root, "paperclip-home"),
    PAPERCLIP_INSTANCE_ID: `agy-operator-run-${companyId.slice(0, 8)}`,
    PAPERCLIP_AGENT_JWT_SECRET: randomBytes(32).toString("hex"),
    PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"),
    PAPERCLIP_RUNNER_STATE_DIR: join(input.root, "runner-state"),
    // The operator's assignment: this company and agent may use this OS account, its home and its agy.
    PAPERCLIP_AGY_SIGN_INS: JSON.stringify([{ companyId, agentId, agyOsUser: input.osUser, agyHome: input.home,
      agyEnvironmentId: null, agyPath: input.agyPath }]),
  });
  await mkdir(process.env.PAPERCLIP_HOME!, { recursive: true, mode: 0o700 });
  await mkdir(process.env.PAPERCLIP_RUNNER_STATE_DIR!, { recursive: true, mode: 0o700 });
  // The instance's Runner runtime root, which server startup creates (the ACPX runtime directory goes under it).
  await mkdir(join(resolvePaperclipInstanceRoot(), "runtime", "paperclip-runner"), { recursive: true, mode: 0o700 });
  const db = createDb(input.connectionString);
  await db.insert(authUsers).values({ id: userId, name: "Local user", email: "local-board@example.test",
    emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
  await db.insert(companies).values({ id: companyId, name: "Agy operator run", issuePrefix: "AGY",
    defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
    membershipRole: "owner", status: "active" });
  const skills = companySkillService(db);
  const skill = input.change ? await skills.createLocalSkill(companyId, { name: "Orchard", markdown: "# Orchard\nSKILL-v1\n" }) : null;
  await db.insert(agents).values({ id: agentId, companyId, name: "Agy operator agent", role: "engineer", status: "active",
    adapterType: "paperclip_runner",
    adapterConfig: { provider: "acpx", acpxAgent: "antigravity", model: ANTIGRAVITY_API_KEY_DEFAULT_MODEL, cwd: workspace,
      ...(skill ? { paperclipSkillSync: { desiredSkills: [skill.key] } } : {}), lifecycleMode: input.change === "both" ? "warm" : "per_turn" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
  // The board's own save path for an assigned agy account, installed on its one agent.
  const saved = await aiConnectionService(db).save(companyId, userId, createAiConnectionSchema.parse({
    provider: "google", method: "subscription", name: "Operator agy", ownership: "shared", agentIds: [agentId],
    agyOsUser: input.osUser, agyEnvironmentId: null, agyPath: input.agyPath, agyAccountEmail: "operator@example.test",
  }), "") as { connectionId: string; grantId: string };
  // The agent runs on that account, as hiring it with the account selected leaves it.
  await db.update(agents).set({ runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 },
    aiConnection: { provider: "google", method: "subscription", mode: "shared", connectionId: saved.connectionId, grantId: saved.grantId } } })
    .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));

  // The app's tool gateway, wired as app.ts wires it.
  registerAssignedMcpGateway(db, createToolGatewayService(db));
  const app = express();
  app.locals.paperclipDb = db;
  app.use(express.json());
  // A local install's board: the operator's credential header (from the caller's key, not an instance key file)
  // and the local process check admit the caller.
  app.use(actorMiddleware(db, { deploymentMode: "local_trusted",
    localOperatorCredential: createLocalOperatorCredential({ mode: "required", key: Buffer.from(input.operatorKey, "hex") }) }));
  app.use("/api", agentRoutes(db, { deploymentMode: "local_trusted" }));
  app.use(errorHandler);
  const server = createServer(app);
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  process.env.PAPERCLIP_API_URL = baseUrl;
  setupRunnerPrpWebSocketServer(server);

  let baseRevisionId: string | null = null;
  async function writeEntry(content: string) {
    // As the board page saves a new entry file.
    const written = await fetch(`${baseUrl}/api/agents/${agentId}/instructions-bundle/file`, { method: "PUT",
      headers: { "content-type": "application/json", [LOCAL_OPERATOR_HEADER]: localOperatorBrowserToken(Buffer.from(input.operatorKey, "hex")) },
      body: JSON.stringify({ path: "AGENTS.md", content, baseRevisionId }) });
    if (!written.ok) throw new Error(`The agent's instructions were not saved: ${written.status} ${await written.text()}`);
    baseRevisionId = (await written.json()).revision.id;
  }
  if (input.instructions) await writeEntry(input.instructions);
  const connect = async () => {
    const [app] = await db.insert(toolApplications).values({ companyId, applicationKey: "orchard-app", name: "Orchard app",
      type: "mcp_http", status: "active" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: app!.id,
      name: "Orchard notes", uid: "test/orchard", transport: "mcp_remote", status: "active", enabled: true,
      healthStatus: "ok", credentialPolicy: "shared", config: { url: "https://192.0.2.14/mcp" } }).returning();
    const connectionId = connection!.id;
    await db.insert(connectionGrants).values({ companyId, connectionId, kind: "organization", credentialSecretRefs: [], status: "active", isDefault: true });
    const [entry] = await db.insert(toolCatalogEntries).values({ companyId, connectionId, applicationId: app!.id,
      entryKind: "tool", name: "fruit", toolName: "fruit", title: "Fruit", riskLevel: "read", isReadOnly: true,
      status: "active", versionHash: randomUUID(), schemaHash: randomUUID() }).returning();
    const access = toolAccessService(db);
    const guide = (text: string) => access.updateConnection(connectionId, { agentInstructions: { enabled: true, text } });
    await guide("NOTE-v1");
    await access.finishGalleryAppConnection(companyId, connectionId, { enabledCatalogEntryIds: [entry!.id],
      askFirstCatalogEntryIds: [], access: { agentIds: [agentId] } });
    return guide;
  };
  const guide = input.change ? await connect() : null;
  const heartbeat = heartbeatService(db, { runtimeEnv: {} });
  // A native run works on a task: one assigned to this agent.
  const task = await issueService(db).create(companyId, { title: input.change ? "Choose a flower" : "Say done", description: "Reply with one word: Done.",
    status: "todo", assigneeAgentId: agentId });
  const woken = await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
    requestedByActorType: "user", requestedByActorId: userId, allowRunCoalescing: false,
    payload: { issueId: task.id, mutation: "assignment" },
    contextSnapshot: { issueId: task.id, taskId: task.id, source: "issue.create", wakeReason: "issue_assigned" } });
  if (!woken) {
    const requests = await db.select().from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId)));
    throw new Error(`The wake did not create a run: ${JSON.stringify(requests.map(row => ({ status: row.status, reason: row.reason, error: row.error })))}`);
  }
  let interrupted = false;
  const finished = async (id: string) => {
    const deadline = Date.now() + 150_000;
    for (;;) {
      const [run] = await db.select().from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, id)));
      if (run && TERMINAL.has(run.status)) {
        const session = (run.resultJson?.configFreshness as { session?: { resetReasons?: string[] } })?.session;
        return { runId: run.id, status: run.status, errorCode: run.errorCode ?? null,
          refresh: run.contextSnapshot?.refreshTools === true, reasons: session?.resetReasons, before: run.sessionIdBefore, after: run.sessionIdAfter };
      }
      if (!interrupted && input.change === "refresh" && existsSync(join(input.home, ".gemini/requests"))) {
        interrupted = true;
        await guide!("NOTE-v2");
        // Release the stand-in to call the assigned tool with its now stale guidance.
        // Only the real tool authority may enqueue the refresh and end this turn.
        await writeFile(join(input.home, ".gemini/edited"), "ready");
      }
      if (Date.now() > deadline) throw new Error(`The run did not finish: ${run?.status}`);
      await new Promise(resolve => setTimeout(resolve, 250));
      await heartbeat.resumeQueuedRuns();
    }
  };
  const runs = [await finished(woken.id)];
  if (input.change === "refresh") {
    await heartbeat.drainActiveRunExecutions();
    const deadline = Date.now() + 30_000;
    for (;;) {
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
      const followUp = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId))).find(row => row.id !== woken.id);
      if (followUp) {
        if (followUp.contextSnapshot?.refreshTools !== true) throw new Error("Not a tools refresh");
        runs.push(await finished(followUp.id));
        break;
      }
      if (Date.now() > deadline) {
        const wakes = await db.select({ status: agentWakeupRequests.status, reason: agentWakeupRequests.reason })
          .from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId));
        throw new Error(`No refresh run: ${runs[0]!.status} ${runs[0]!.errorCode} ${JSON.stringify(wakes)}`);
      }
      await heartbeat.resumeQueuedRuns();
      await new Promise(resolve => setTimeout(resolve, 250));
    }
  } else for (const body of input.comments ?? []) {
    await heartbeat.drainActiveRunExecutions();
    if (input.change === "skill" || input.change === "both") await skills.updateFile(companyId, skill!.id, "SKILL.md", "# Orchard\nSKILL-v2\n");
    if (input.change === "connection" || input.change === "both") await guide!("NOTE-v2");
    if (input.change === "instructions") await writeEntry("ENTRY-v2");
    let author = userId;
    if (input.change === "person") {
      author = "other-user";
      await db.insert(authUsers).values({ id: author, name: "Other user", email: "other@example.test",
        emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: author,
        membershipRole: "owner", status: "active" });
      await db.update(issues).set({ responsibleUserId: author }).where(eq(issues.id, task.id));
    }
    if (input.change === "account") {
      // Saving another label on a live operator assignment returns the same grant.
      await db.update(connectionGrants).set({ status: "revoked" }).where(eq(connectionGrants.id, saved.grantId));
      const other = await aiConnectionService(db).save(companyId, userId, createAiConnectionSchema.parse({
        provider: "google", method: "subscription", name: "Second agy", ownership: "shared", agentIds: [agentId],
        agyOsUser: input.osUser, agyEnvironmentId: null, agyPath: input.agyPath, agyAccountEmail: "other@example.test",
      }), "") as { connectionId: string; grantId: string };
      if (other.grantId === saved.grantId) throw new Error("Expected a distinct account grant");
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      await db.update(agents).set({ runtimeConfig: { ...agent!.runtimeConfig,
        aiConnection: { provider: "google", method: "subscription", mode: "shared", connectionId: other.connectionId,
          grantId: other.grantId } } }).where(eq(agents.id, agentId));
    }
    if (input.change === "model") {
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      await db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig, model: "gemini-3.8-flash-low" } }).where(eq(agents.id, agentId));
    }
    if (input.change === "environment") {
      const local = await environmentService(db).ensureLocalEnvironment();
      await db.update(environments).set({ config: { ...local.config, image: "different-image" } }).where(eq(environments.id, local.id));
    }
    // A person's comment on the task, as the board's route sends it: it opens a finished task again.
    const [{ status }] = await db.select({ status: issues.status }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, task.id))) as [{ status: string }];
    const reopenedFrom = ["done", "blocked"].includes(status) ? status : null;
    if (reopenedFrom) await issueService(db).update(task.id, { status: "todo" });
    const reason = reopenedFrom ? "issue_reopened_via_comment" : "issue_commented";
    const comment = await issueService(db).addComment(task.id, body, { userId: author }, { authorType: "user" });
    const next = await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason,
      requestedByActorType: "user", requestedByActorId: author, payload: { issueId: task.id, commentId: comment.id, reopenedFrom, mutation: "comment" },
      contextSnapshot: { issueId: task.id, taskId: task.id, commentId: comment.id, wakeCommentId: comment.id,
        source: reopenedFrom ? "issue.comment.reopen" : "issue.comment", wakeReason: reason, reopenedFrom } });
    if (!next) throw new Error(`The comment did not create a run: ${JSON.stringify({ status, runs })}`);
    runs.push(await finished(next.id));
  }
  process.stdout.write(`\nAGY_OPERATOR_RUN ${JSON.stringify({ baseUrl, companyId, agentId, ...runs[0], runs })}\n`);
  process.stdin.resume();
  await new Promise(resolve => process.stdin.once("end", resolve));
  await heartbeat.drainActiveRunExecutions?.();
  server.closeAllConnections();
  await new Promise<void>(resolve => server.close(() => resolve()));
  await db.$client.end({ timeout: 0 });
}

main().then(() => process.exit(0), (error: unknown) => {
  process.stderr.write(`agy operator run worker failed: ${error instanceof Error ? error.stack ?? error.message : String(error)}\n`);
  process.exit(1);
});
