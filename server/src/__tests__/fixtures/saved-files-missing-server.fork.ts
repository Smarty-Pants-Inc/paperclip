// Fork: a server of its own process for the page's test: the real task routes on a real database, for a signed-in person. Each task that is
// asked for has a start that ended for want of its saved files, recorded as the server records it.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues, startEmbeddedPostgresTestDatabase, type Db } from "@paperclipai/db";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import { errorHandler } from "../../middleware/index.js";
import { activityRoutes } from "../../routes/activity.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueTreeControlRoutes } from "../../routes/issue-tree-control.js";
import { issueRoutes } from "../../routes/issues.js";
import { buildStrandedRecoveryEscalationNotice } from "../../services/recovery/stranded-notice.js";
import { offerRetryWithout, REMOTE_WORKSPACE_SAVE_MISSING, savedFilesMissing } from "../../services/remote-workspace-missing-save-reason.fork.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";

const postgres = await startEmbeddedPostgresTestDatabase("saved-files-missing-"), files = await mkdtemp(join(tmpdir(), "saved-files-missing-"));
const db = createDb(postgres.connectionString) as unknown as Db;
const companyId = randomUUID(), userId = "person";
await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: "EX" });
await db.insert(authUsers).values({ id: userId, name: "Riley", email: "riley@example.test", emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
let number = 0;

async function task({ manyAtOnce, lookedAgain, chat }: { manyAtOnce: boolean; lookedAgain: boolean; chat: boolean }) {
  // An agent of its own: a person has one chat with each.
  const agentId = randomUUID(), id = randomUUID(), runId = randomUUID(), at = new Date(Date.now() - 60_000);
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "paperclip_runner", adapterConfig: {},
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, permissions: {} });
  await db.insert(issues).values({ id, companyId, title: "Sum the ledger", status: "blocked", priority: "medium", assigneeAgentId: agentId, createdByUserId: userId,
    responsibleUserId: userId, issueNumber: ++number, identifier: `EX-${number}`, ...(chat ? { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" as const } : {}) });
  const error = offerRetryWithout(`remote_workspace_restore_failed: step=snapshot_download; ${REMOTE_WORKSPACE_SAVE_MISSING}`, randomUUID(), manyAtOnce, lookedAgain);
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId: id, scopeKind: "issue", invocationSource: "automation", status: "failed",
    errorCode: "remote_workspace_restore_failed", error, resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
    contextSnapshot: { issueId: id, taskId: id, ...(chat ? { conversationSessionGeneration: 0 } : {}) }, createdAt: at, startedAt: at, finishedAt: new Date() });
  const notice = buildStrandedRecoveryEscalationNotice({ recoveryActionId: randomUUID(), recoveryOwner: null, retryOffered: true,
    sourceRun: { id: runId, agentId, status: "failed", errorCode: "remote_workspace_restore_failed", savedFilesMissing: savedFilesMissing(error) } });
  await db.insert(issueComments).values({ companyId, issueId: id, authorType: "system", body: notice.body, presentation: notice.presentation, metadata: notice.metadata });
  return { id, runId, identifier: `EX-${number}`, companyId, agentId, userId };
}

const app = express();
app.use(express.json());
app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false }; next(); });
app.post("/test/task", (req, res, next) => { task(req.body).then(made => res.json(made), next); });
/** What each Retry of the task asked for, as the server keeps it. */
app.get("/test/retries/:id", (req, res, next) => { db.select({ intent: sql<Record<string, unknown>>`${agentWakeupRequests.payload}->'taskRetry'` }).from(agentWakeupRequests)
  .where(and(eq(agentWakeupRequests.reason, "task_retry"), sql`${agentWakeupRequests.payload}->>'issueId' = ${req.params.id}`)).orderBy(asc(agentWakeupRequests.requestedAt))
  .then(rows => res.json(rows.map(({ intent }) => ({ sourceRunId: intent.sourceRunId, actorSource: intent.actorSource, withoutSavedFiles: intent.withoutSavedFiles ?? false }))), next); });
app.use("/api", agentRoutes(db), issueTreeControlRoutes(db), issueRoutes(db, createStorageService(createLocalDiskStorageProvider(files)), {}), activityRoutes(db));
app.use(errorHandler);
const server = app.listen(0, "127.0.0.1", () => process.send!({ port: (server.address() as AddressInfo).port }));
process.once("message", async () => {
  server.closeAllConnections(); server.close();
  await (db as unknown as { $client: { end(options: { timeout: number }): Promise<void> } }).$client.end({ timeout: 1 }).catch(() => undefined);
  await postgres.cleanup(); await rm(files, { recursive: true, force: true });
  process.exit(0);
});
