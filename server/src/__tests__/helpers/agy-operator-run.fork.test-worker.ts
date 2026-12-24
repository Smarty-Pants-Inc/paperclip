// Fork-only test worker, started by startAgyOperatorRun (agy-operator-run.fork.ts) in its own process so that its
// instance settings stay its own. It runs the real stack: the board's agent routes over HTTP, the heartbeat and the
// native Runner (paperclip-runnerd, its PRP socket and the ACPX sidecar), on the caller's database. The operator
// assigns this machine's account, home and the stand-in agy to one agent; one wake of that agent on an assigned
// task starts the stand-in. It prints one line with the base URL and the run, then serves until its stdin closes.
import { randomBytes, randomUUID } from "node:crypto";
import { mkdir } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import express from "express";
import { and, eq } from "drizzle-orm";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns } from "@paperclipai/db";
import { ANTIGRAVITY_API_KEY_DEFAULT_MODEL, createAiConnectionSchema } from "@paperclipai/shared";
import { actorMiddleware } from "../../middleware/auth.js";
import { createLocalOperatorCredential } from "../../middleware/local-operator-credential.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { setupRunnerPrpWebSocketServer } from "../../realtime/runner-prp-ws.js";
import { agentRoutes } from "../../routes/agents.js";
import { aiConnectionService } from "../../services/ai-connections.js";
import { resolvePaperclipInstanceRoot } from "../../home-paths.js";
import { heartbeatService } from "../../services/heartbeat.js";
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
  await db.insert(agents).values({ id: agentId, companyId, name: "Agy operator agent", role: "engineer", status: "active",
    adapterType: "paperclip_runner",
    adapterConfig: { provider: "acpx", acpxAgent: "antigravity", model: ANTIGRAVITY_API_KEY_DEFAULT_MODEL, cwd: workspace,
      lifecycleMode: "per_turn" },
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

  const heartbeat = heartbeatService(db, { runtimeEnv: {} });
  // A native run works on a task: one assigned to this agent.
  const task = await issueService(db).create(companyId, { title: "Say done", description: "Reply with one word: Done.",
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
  const deadline = Date.now() + 150_000;
  let run = woken;
  while (!TERMINAL.has(run.status)) {
    if (Date.now() > deadline) throw new Error(`The run did not finish: ${run.status}`);
    await new Promise(resolve => setTimeout(resolve, 250));
    await heartbeat.resumeQueuedRuns();
    [run] = await db.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, woken.id)));
  }
  process.stdout.write(`\nAGY_OPERATOR_RUN ${JSON.stringify({ baseUrl, companyId, agentId, runId: run.id, status: run.status, errorCode: run.errorCode ?? null })}\n`);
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
