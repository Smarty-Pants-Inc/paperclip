import { randomUUID } from "node:crypto";
import { mkdtempSync, readdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, asc, eq, isNull } from "drizzle-orm";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, documents, heartbeatRuns, issueComments, issueDocuments, issues,
} from "@paperclipai/db";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { issueService } from "../../services/issues.js";
import type { heartbeatService } from "../../services/heartbeat.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { startEmbeddedPostgresTestDatabase } from "./embedded-postgres.js";
import { shareWork } from "./shared-work.fork.js";

export type Db = ReturnType<typeof createDb>;
type Run = typeof heartbeatRuns.$inferInsert;

/** Where the server's own storage puts the files of a test file. They go with its database. */
const files = mkdtempSync(join(tmpdir(), "task-writes-files-"));

/** One database for a test file. */
export async function taskWritesDatabase(name: string) {
  const temporary = await startEmbeddedPostgresTestDatabase(name);
  const db = createDb(temporary.connectionString);
  return { db, url: temporary.connectionString, close: async () => { await db.$client.end({ timeout: 5 }); await temporary.cleanup(); rmSync(files, { recursive: true, force: true }); } };
}

/** From now on this server starts what has a place. One that shares its work with others needs its background work for that. Returns what ends it. */
export async function openQueue(database: Awaited<ReturnType<typeof taskWritesDatabase>>, heartbeat: ReturnType<typeof heartbeatService>) {
  return process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true" ? shareWork(database.db, database.url, heartbeat) : async () => {};
}

/**
 * One agent ("the worker") with two tasks in progress. Task Y has a native run at work. On task X nothing runs.
 * A second agent ("the colleague") and a person belong to the same company. The runs are rows: no model works on them.
 */
export async function twoTasks(db: Db) {
  const companyId = randomUUID(), worker = randomUUID(), colleague = randomUUID(), person = `person-${randomUUID()}`;
  const x = randomUUID(), y = randomUUID(), prefix = `W${companyId.replaceAll("-", "").slice(0, 7).toUpperCase()}`;
  await db.insert(authUsers).values({ id: person, name: "Person", email: `${person}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
  await db.insert(companies).values({ id: companyId, name: "Two tasks", issuePrefix: prefix, defaultResponsibleUserId: person, requireBoardApprovalForNewAgents: false });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "admin" });
  await db.insert(agents).values([[worker, "Worker"], [colleague, "Colleague"]].map(([id, name]) => ({
    id: id!, companyId, name: name!, role: "engineer", status: "idle", adapterType: "process",
    adapterConfig: { command: process.execPath, args: ["-e", ""], cwd: process.cwd() },
    runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0, maxConcurrentRuns: 4 } }, permissions: {},
  })));
  await db.insert(issues).values([[x, "Task X", 1], [y, "Task Y", 2]].map(([id, title, issueNumber]) => ({
    id: id as string, companyId, title: title as string, issueNumber: issueNumber as number, identifier: `${prefix}-${issueNumber}`,
    status: "in_progress", priority: "medium", assigneeAgentId: worker, responsibleUserId: person,
  })));

  /** A run of `agentId`, on a task or (`issueId: null`) on none, as a timer or an inbox starts it. */
  const run = async (issueId: string | null, values: Partial<Run> = {}) => {
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId, agentId: worker, issueId, status: "running", invocationSource: "assignment", startedAt: new Date(),
      responsibleUserId: person, contextSnapshot: issueId ? { issueId, taskId: issueId, taskKey: issueId } : {}, ...values });
    return id;
  };
  const enter = (issueId: string, values: { checkoutRunId: string | null; executionRunId: string | null }) =>
    db.update(issues).set({ ...values, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
  const yRun = await run(y, { runtimeMode: "native", nativeIssueId: y });
  await enter(y, { checkoutRunId: yRun, executionRunId: yRun });

  const folder = mkdtempSync(join(files, "task-writes-")), storage = createStorageService(createLocalDiskStorageProvider(folder));
  /** The files that the server's storage holds. */
  const stored = () => readdirSync(folder, { recursive: true, withFileTypes: true }).filter(entry => entry.isFile()).map(entry => entry.name);
  const app = (actor: Express.Request["actor"], through = db) => {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => { req.actor = actor; next(); });
    server.use("/api", issueRoutes(through, storage));
    server.use(errorHandler);
    return server;
  };
  /** The requests an agent's run sends, and those of the person. */
  const as = (runId: string, agentId = worker, through = db) => app({ type: "agent", source: "agent_jwt", companyId, agentId, runId } as Express.Request["actor"], through);
  const asPerson = (userId = person, through = db) => app({ type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
    memberships: [{ companyId, membershipRole: "admin", status: "active" }] } as Express.Request["actor"], through);
  const writeDocument = (server: express.Express, body: string, options: { issueId?: string; key?: string; baseRevisionId?: string } = {}) =>
    request(server).put(`/api/issues/${options.issueId ?? x}/documents/${options.key ?? "notes"}`)
      .send({ title: "Notes", format: "markdown", body, ...(options.baseRevisionId ? { baseRevisionId: options.baseRevisionId } : {}) });
  /** The worker's run adds a file to X. */
  const addFile = (runId: string, issueCommentId?: string, through = db) => {
    const upload = request(as(runId, worker, through)).post(`/api/companies/${companyId}/issues/${x}/attachments`).attach("file", Buffer.from("April: 12\n"), { filename: "april.txt", contentType: "text/plain" });
    return issueCommentId ? upload.field("issueCommentId", issueCommentId) : upload;
  };

  /** X's own run begins, as the queue lets it: only where nobody stands in X. Says whether it did. */
  const begin = async (runId: string, issueId = x) => (await db.update(issues).set({ executionRunId: runId, executionLockedAt: new Date() })
    .where(and(eq(issues.id, issueId), isNull(issues.executionRunId), isNull(issues.checkoutRunId))).returning({ id: issues.id })).length === 1;

  const task = async (id = x) => (await db.select().from(issues).where(eq(issues.id, id)))[0]!;
  /** Which runs the server has entered in a task. */
  const entered = async (id = x) => { const row = await task(id); return { checkoutRunId: row.checkoutRunId, executionRunId: row.executionRunId }; };
  const documentsOf = (id = x) => db.select({ key: issueDocuments.key, body: documents.latestBody }).from(issueDocuments)
    .innerJoin(documents, eq(documents.id, issueDocuments.documentId)).where(eq(issueDocuments.issueId, id));
  const comment = async (body: string, createdByRunId: string | null = null) => (await db.insert(issueComments)
    .values({ companyId, issueId: x, authorType: "agent", authorAgentId: worker, createdByRunId, body }).returning())[0]!;
  const runsOf = (issueId: string) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId)));
  /** Every wake of a task that is saved, oldest first. */
  const wakesOf = async (issueId = x) => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId))
    .orderBy(asc(agentWakeupRequests.requestedAt))).filter(wake => wake.payload?.issueId === issueId);
  return { stored, addFile, companyId, worker, colleague, person, x, y, yRun, run, enter, begin, wakesOf, as, asPerson, writeDocument, task, entered, documentsOf, comment, runsOf };
}

/** The same database, with a step right after the server has let a run write into a task and before the write is saved. */
export function afterPermission(db: Db, step: () => Promise<unknown>) {
  let allowed = false;
  return new Proxy(db, { get(target, key) {
    if (key !== "transaction") return Reflect.get(target, key);
    return async (...args: Parameters<Db["transaction"]>) => {
      const outcome: unknown = await target.transaction(...args);
      if (!allowed && Object.hasOwn(Object(outcome), "checkoutRunId")) { allowed = true; await step(); }
      return outcome;
    };
  } }) as Db;
}

/**
 * The server's check of who may write into a task without holding it (or another question to its task service), with something done just before its n-th transaction or just after it.
 * Says how it ended and how many transactions it began.
 */
export async function checkedWith(db: Db, issueId: string, agentId: string, runId: string,
  hook?: { nth: number; when: "before" | "after"; change(): Promise<unknown> },
  ask = (service: ReturnType<typeof issueService>): Promise<unknown> => service.assertCheckoutOwner(issueId, agentId, runId, { leaveFree: true })) {
  let begun = 0, changed = false;
  const change = async () => { changed = true; await hook!.change(); };
  const watched = new Proxy(db, { get(target, key) {
    if (key !== "transaction") return Reflect.get(target, key);
    return async (...args: Parameters<Db["transaction"]>) => {
      const mine = ++begun === hook?.nth;
      if (mine && hook!.when === "before") await change();
      const result = await target.transaction(...args);
      if (mine && hook!.when === "after") await change();
      return result;
    };
  } }) as Db;
  const outcome = await ask(issueService(watched)).then(() => "let through" as const, (error: unknown) => error);
  return { outcome, begun, changed };
}
