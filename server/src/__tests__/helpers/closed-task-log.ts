import { randomUUID } from "node:crypto";
import { once } from "node:events";
import type { AddressInfo } from "node:net";
import { eq } from "drizzle-orm";
import express from "express";
import { expect, vi } from "vitest";
import { activityLog, agents, approvals, authUsers, executionWorkspaces, heartbeatRuns, issueApprovals, issueComments, issueDocuments, issues } from "@paperclipai/db";
import { errorHandler } from "../../middleware/index.js";
import { activityRoutes } from "../../routes/activity.js";
import { agentRoutes } from "../../routes/agents.js";
import { accessService } from "../../services/access.js";
import { agentService } from "../../services/agents.js";
import { initializeRunIdentity } from "../../services/run-identity.js";
import { startRunnerApiTestServer } from "./runner-api-server.js";

export type Reader = { name: string; headers: Record<string, string> };
export const MARK = randomUUID().slice(0, 8);
/** Every text is `<whose>-<place>-<mark>`, so an answer can be searched for all of them. */
export const word = (whose: string, place: string) => `${whose}-${place}-${MARK}`;
export const wordsIn = (text: string, whose: string) => [...new Set([...text.matchAll(new RegExp(`${whose}-([a-z]+)-${MARK}`, "g"))].map(([, place]) => place!))].sort();

/**
 * The assembled server with its production sign-in and key checks, PostgreSQL and a log of what an agent did on two tasks. `owner` is
 * the person whom both are for. `operator`, `viewer` and `agent` may open only the one that stays open. All of it is made up.
 */
export async function startClosedTaskLog() {
  vi.stubEnv("PAPERCLIP_PUBLIC_URL", "http://localhost:3100");
  vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
  vi.stubEnv("PAPERCLIP_AUTH_RATE_LIMIT_ENABLED", "false");
  const server = await startRunnerApiTestServer({ humanSessions: true });
  const { db } = server, access = accessService(db);
  const f = await server.fixture({ connectionScenario: "fresh", disableWakeOnDemand: true });
  const task = { closed: "", open: "" }, number = { closed: `CLO-${1 + Math.floor(Math.random() * 9e5)}`, open: `OPE-${1 + Math.floor(Math.random() * 9e5)}` };
  const request = async (reader: Reader, method: string, path: string, body?: unknown) => {
    const response = await fetch(`${server.apiUrl}/api${path}`, { method, headers: { ...reader.headers, "Content-Type": "application/json" }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    return { status: response.status, text: await response.text() };
  };
  const done = async (answer: Promise<{ status: number; text: string }>) => { const { status, text } = await answer; expect(status, text.slice(0, 300)).toBeLessThan(300); return JSON.parse(text) as { id: string }; };
  const log = (entityType: string, entityId: string, details: Record<string, unknown>, action = `${entityType}.fixture`) => db.insert(activityLog)
    .values({ companyId: f.companyId, actorType: "agent", actorId: worker, agentId: worker, action, entityType, entityId, details });
  const person = async (name: string, role: "operator" | "viewer", id = `${name}-${randomUUID()}`) => {
    await db.insert(authUsers).values({ id, name, email: `${id}@fixture.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await access.ensureMembership(f.companyId, "user", id, role, "active");
    await access.ensureRoleDefaultGrants(f.companyId, id, role, f.responsibleUserId!);
    return { id, name, headers: { cookie: await server.humanSession(id), origin: server.apiUrl } };
  };
  const agentReader = async (name: string, id: string, actsFor: string): Promise<Reader> =>
    ({ name, headers: { Authorization: `Bearer ${(await agentService(db).createApiKey(id, "integration", { kind: "standard" }, { responsibleUserId: actsFor })).token}` } });
  const newAgent = async (name: string) => {
    const id = randomUUID();
    await db.insert(agents).values({ id, companyId: f.companyId, name, adapterType: "paperclip_runner", status: "active", adapterConfig: { provider: "codex", cwd: f.workspace }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } });
    await access.ensureMembership(f.companyId, "agent", id, "member", "active");
    return id;
  };
  const owner = await person("the person whom both tasks are for", "operator", f.responsibleUserId!);
  const operator = await person("operator", "operator"), viewer = await person("viewer", "viewer");
  const worker = await newAgent("Worker");
  const agent = await agentReader("agent", await newAgent("Outside agent"), operator.id);
  const key = await agentReader("worker", worker, f.responsibleUserId!), runs: Record<string, Reader> = {};
  for (const which of ["closed", "open"] as const) {
    [{ id: task[which] }] = await db.insert(issues).values({ companyId: f.companyId, projectId: f.projectId, title: word(which, "title"), identifier: number[which], issueNumber: Number(number[which].slice(4)),
      status: "in_progress", assigneeAgentId: worker, responsibleUserId: f.responsibleUserId }).returning({ id: issues.id }) as [{ id: string }];
    // The worker's run on this task: what an agent writes comes from one.
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: worker, status: "running", responsibleUserId: f.responsibleUserId, runtimeMode: "native", nativeIssueId: task[which], issueId: task[which],
      scopeKind: "issue", invocationSource: "assignment", triggerDetail: "system", startedAt: new Date(), contextSnapshot: { issueId: task[which] } } as never).returning({ id: heartbeatRuns.id });
    await initializeRunIdentity(db, { companyId: f.companyId, runId: run!.id, issueId: task[which], responsibleUserId: f.responsibleUserId!, cause: "instruction" });
    await db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, task[which]));
    const working = runs[which] = { name: "worker", headers: { ...key.headers, "X-Paperclip-Run-Id": run!.id } };
    // What the product writes today: a comment, a document and a change of the task.
    await done(request(working, "POST", `/issues/${task[which]}/comments`, { body: `Answer ${word(which, "answer")}` }));
    await done(request(working, "PUT", `/issues/${task[which]}/documents/${word(which, "document")}`, { title: "Notes", format: "markdown", body: "Notes", baseRevisionId: null }));
    await done(request(working, "PATCH", `/issues/${task[which]}`, { description: `Now ${word(which, "description")}` }));
    // Entries of the two kinds that point to a comment and to a document.
    const [said] = await db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.issueId, task[which]));
    const [wrote] = await db.select({ id: issueDocuments.id }).from(issueDocuments).where(eq(issueDocuments.issueId, task[which]));
    await log("issue_comment", said!.id, { bodySnippet: word(which, "answer") });
    await log("issue_document", wrote!.id, { key: word(which, "document"), title: word(which, "heading") });
    // Entries of other kinds: one names the task, two only hang on it, and a skill has a name of its own.
    const [approval] = await db.insert(approvals).values({ companyId: f.companyId, type: "request_board_approval", status: "rejected", payload: {} }).returning({ id: approvals.id });
    await db.insert(issueApprovals).values({ companyId: f.companyId, issueId: task[which], approvalId: approval!.id });
    await log("approval", approval!.id, { type: "request_board_approval", reason: word(which, "note") });
    const [workspace] = await db.insert(executionWorkspaces).values({ companyId: f.companyId, projectId: f.projectId, sourceIssueId: task[which], mode: "isolated", strategyType: "git_worktree", name: "Workspace" } as never).returning({ id: executionWorkspaces.id });
    await log("execution_workspace", workspace!.id, { changedKeys: ["cleanupReason", "status"], cleanupWarnings: [`Kept ${word(which, "folder")}`] });
    await log("company_skill_test_run", randomUUID(), { issueId: task[which], status: "succeeded", outputDocumentKey: word(which, "output") });
    await log("company_skill", randomUUID(), { sourceIssueId: task[which], name: `skill-${which}-${MARK}` });
  }
  // An old entry of the open task names a third one, which everybody could open and which was deleted since.
  let gone = { id: "", identifier: `GON-${1 + Math.floor(Math.random() * 9e5)}` };
  [gone] = await db.insert(issues).values({ companyId: f.companyId, projectId: f.projectId, title: word("gone", "title"), identifier: gone.identifier, issueNumber: Number(gone.identifier.slice(4)), status: "done", responsibleUserId: f.responsibleUserId })
    .returning({ id: issues.id, identifier: issues.identifier }) as [typeof gone];
  await log("issue", task.open, { identifier: number.open, removedReferencedIssues: [{ ...gone, title: word("gone", "title") }] });
  await db.delete(issues).where(eq(issues.id, gone.id));
  // The open task waits for the closed one and names it: once as the product writes it today, once as an old entry has it.
  await done(request(owner, "PATCH", `/issues/${task.open}`, { blockedByIssueIds: [task.closed] }));
  const { id: naming } = await done(request(runs.open!, "POST", `/issues/${task.open}/comments`, { body: `Waits for ${number.closed}.` }));
  await log("issue", task.open, { identifier: number.open, currentReferencedIssues: (["closed", "open"] as const).map(which => ({ id: task[which], identifier: number[which], title: word(which, "title") })) });
  // Every entry above was written while everybody could open both. Now one closes, and one more comes after it.
  await done(request(owner, "PATCH", `/issues/${task.closed}`, { visibility: "private" }));
  await done(request(runs.closed!, "POST", `/issues/${task.closed}/comments`, { body: `Later ${word("closed", "later")}` }));
  /** `naming`: the comment on the open task that names the closed one. */
  return { db, log, f, task, number, gone, owner, operator, viewer, agent, worker, naming, request, done, close: async () => { await server.close(); vi.unstubAllEnvs(); } };
}
export type ClosedTaskLog = Awaited<ReturnType<typeof startClosedTaskLog>>;

/**
 * A server administrator who may open only the open task as a person: `operator`. Signed in (`session`) he reads as the administrator, through his
 * connected assistant (`mcp_oauth`) as that person. An assistant has no sign-in over HTTP here, so these routes get the actor that the server gives them.
 */
export async function asAdministrator(w: ClosedTaskLog, read: (get: (as: "session" | "mcp_oauth", path: string) => Promise<{ status: number; text: string }>) => Promise<void>) {
  let source = "session";
  const app = express();
  app.use((req, _res, next) => { req.actor = { type: "board", userId: w.operator.id, isInstanceAdmin: true, source, companyIds: [w.f.companyId], memberships: [{ companyId: w.f.companyId, membershipRole: "operator", status: "active" }] } as never; next(); });
  app.use("/api", activityRoutes(w.db), agentRoutes(w.db));
  app.use(errorHandler);
  const http = app.listen(0, "127.0.0.1");
  await once(http, "listening");
  try {
    await read(async (as, path) => { source = as; const answer = await fetch(`http://127.0.0.1:${(http.address() as AddressInfo).port}/api${path}`); return { status: answer.status, text: await answer.text() }; });
  } finally { http.close(); }
}
