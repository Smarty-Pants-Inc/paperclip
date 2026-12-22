// test-budget:allow-standalone-db: the restart fixture owns the Runner, the controller and the session database.
import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, documents, heartbeatRuns, issueComments, issueDocuments, issues, issueThreadInteractions, projects } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { errorHandler } from "../../middleware/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { agentInstructionsService } from "../agent-instructions.js";
import { heartbeatService } from "../heartbeat.js";

const MODEL = "example/model";

// Real heartbeat, runnerd, PRP and settle. The provider command is the process boundary: a proxy that gives the fake app
// server's answers the shape of the Pi driver's, names each new conversation, and writes down every start and turn.
describeEmbeddedPostgres("a Pi task that enters and leaves Plan mode", () => {
  const fixture = nativeRestartFixture();

  for (const lifecycleMode of ["per_turn", "warm"]) for (const back of ["the person changes the mode", "the person approves the plan"]) realProcessIt(`goes on in the same conversation, each time with Pi started anew (${lifecycleMode}, ${back})`, async () => {
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID();
    const root = join(runtimeRoot, issueId), proxy = join(root, "pi-proxy"), report = join(root, "reply.json"), log = join(root, "log");
    await mkdir(root);
    await writeFile(log, "");
    await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { appendFileSync, readFileSync } = require('node:fs');
const { createInterface } = require('node:readline');
const KNOWN = 'codex-thread-1', log = ${JSON.stringify(log)};
const say = (...entry) => appendFileSync(log, JSON.stringify(entry)+'\\n');
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(join(root, "provider.json"))},
  '--terminal-result-file', ${JSON.stringify(report)}, '--durable-turn-ids'], { stdio: ['pipe', 'pipe', 'inherit'] });
const requests = new Map();
let thread = KNOWN;
createInterface({input:child.stdout}).on('line', line => {
  const frame = JSON.parse(line.replaceAll(JSON.stringify(KNOWN), JSON.stringify(thread))), request = requests.get(frame.id);
  requests.delete(frame.id);
  if (frame.result && request) {
    if (request.method === 'initialize') frame.result = { user: { sessionId: 'pi' }, serverInfo: { name: 'pi', version: 'fixture' } };
    if (request.method === 'thread/start' || request.method === 'thread/resume') {
      const id = frame.result.thread.id;
      frame.result = { thread: { id, sessionId: id, cwd: request.params.cwd }, model: request.params.model };
    }
    if (request.method === 'turn/start') frame.result = { turn: { id: frame.result.turn.id, status: 'inProgress' } };
  }
  process.stdout.write(JSON.stringify(frame)+'\\n');
});
createInterface({input:process.stdin}).on('line', line => {
  const {id, method, params} = JSON.parse(line);
  if (id !== undefined) requests.set(id, {method, params});
  if (method === 'thread/start') { thread = 'conversation-' + readFileSync(log, 'utf8').split('"new"').length; say('new', thread, process.pid); }
  if (method === 'thread/resume') say('resumed', thread = params.threadId, process.pid);
  if (method === 'turn/start') say('turn', params.threadId, process.pid, JSON.stringify(params.input));
  child.stdin.write(line.replaceAll(JSON.stringify(thread), JSON.stringify(KNOWN))+'\\n');
});
process.stdin.on('end', () => child.stdin.end());
child.on('exit', code => process.exit(code ?? 0));
`, { mode: 0o700 });
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: MODEL, lifecycleMode }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    const { adapterConfig } = await agentInstructionsService(db).materializeManagedBundle(agent!, { "AGENTS.md": "Work carefully." });
    await db.update(agents).set({ adapterConfig }).where(eq(agents.id, agentId));
    // A project may set the same name. The agent's own directory is the server's word.
    const projectId = randomUUID();
    await db.insert(projects).values({ id: projectId, companyId, name: "Reports", status: "in_progress",
      env: { AGENT_HOME: { type: "plain", value: "/elsewhere" } } } as typeof projects.$inferInsert);
    await db.insert(issues).values({ id: issueId, companyId, projectId, title: "Look at April", status: "in_progress", priority: "medium",
      workMode: "standard", assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });

    const homes: (string | undefined)[] = [];
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: (execution, context) => {
      const { runId } = execution.binding, contract = execution.completionContract.contract;
      const planning = "executionMode" in execution && execution.executionMode === "plan";
      const backend = (async () => {
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: planning ? "needs_review" : "done", summary: "Done.",
          completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
            criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
          evidence: [], verification: [], attentionRequests: [],
          artifacts: planning ? [{ kind: "native_provider_plan", ref: "<proposed_plan>\n1. Read it.\n</proposed_plan>" }] : [] }));
        homes.push(context?.runnerEnvironment?.().AGENT_HOME);
        return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
          const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: proxy, piRpcModel: MODEL,
            runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer, codexArgs: [],
            stateDirectory: join(root, execution.session.normalizedSessionId!), lifecyclePolicy: execution.session.lifecyclePolicy,
            resumeProviderSession: recovery?.persistedSession, providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
            prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: execution.binding.executionWorkspaceId!, runId,
              normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
            controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }) });
          transports.push(bundle);
          return bundle.transport;
        } });
      })();
      return { descriptor: async () => (await backend).descriptor(), openSession: async input => (await backend).openSession(input),
        recoverSession: async (session, options) => (await backend).recoverSession!(session, options) };
    } });
    const drain = async () => {
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      if (lifecycleMode !== "warm") for (const bundle of transports.splice(0)) await bundle.transport.close().catch(() => undefined);
    };
    /** A person's next message, after they set the task to `workMode`. */
    const say = async (workMode: "standard" | "planning", body: string) => {
      await db.update(issues).set({ workMode, status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner, body }).returning();
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user",
        requestedByActorId: owner, payload: { issueId, commentId: comment!.id },
        contextSnapshot: { issueId, taskId: issueId, commentId: comment!.id, wakeCommentId: comment!.id, wakeReason: "issue_commented" } });
      await drain();
    };
    /** The person's click on "Approve plan", through the web page's own route. */
    const approve = async () => {
      const [card] = await db.select().from(issueThreadInteractions).where(and(eq(issueThreadInteractions.issueId, issueId), eq(issueThreadInteractions.status, "pending")));
      expect(card).toMatchObject({ kind: "request_confirmation", payload: { target: { key: "plan" } } });
      // The route's own server must not start the work: it has no scripted Pi. The agent's one place is taken meanwhile.
      const place = randomUUID();
      await db.insert(heartbeatRuns).values({ id: place, companyId, agentId, status: "running", invocationSource: "on_demand", startedAt: new Date() });
      const app = express();
      app.use(express.json(), (req, _res, next) => {
        (req as unknown as { actor: unknown }).actor = { type: "board", userId: owner, companyIds: [companyId], source: "session", isInstanceAdmin: true };
        next();
      });
      app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(root, "storage")))), errorHandler);
      await request(app).post(`/api/issues/${issueId}/interactions/${card!.id}/accept`).send({}).expect(200);
      await expect.poll(async () => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "queued")))).length).toBe(1);
      await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, place));
      await drain();
    };
    try {
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
      await drain();
      await say("planning", "Make a plan for May first.");
      if (back === "the person approves the plan") await approve(); else await say("standard", "Now do it.");
    } finally { for (const bundle of transports) await bundle.transport.close().catch(() => undefined); }

    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(asc(heartbeatRuns.createdAt));
    expect(runs.map(run => [run.status, run.error])).toEqual([["succeeded", null], ["succeeded", null], ["succeeded", null]]);
    const lines = (await readFile(log, "utf8")).trim().split("\n").map(line => JSON.parse(line) as [string, string, number, string?]);
    expect(lines.map(([what, thread]) => [what, thread])).toEqual([["new", "conversation-1"], ["turn", "conversation-1"],
      ["resumed", "conversation-1"], ["turn", "conversation-1"], ["resumed", "conversation-1"], ["turn", "conversation-1"]]);
    expect(homes.map(home => home?.includes(`/agents/${agentId}/`))).toEqual([true, true, true]);
    // In the conversation that made the plan, the approval is news: the turn has to say it, and which revision it is.
    const [plan] = await db.select({ revisionId: documents.latestRevisionId }).from(documents)
      .innerJoin(issueDocuments, eq(issueDocuments.documentId, documents.id)).where(and(eq(issueDocuments.issueId, issueId), eq(issueDocuments.key, "plan")));
    if (back === "the person approves the plan") for (const text of ["Implement the accepted plan on this issue.", `Approved plan: revision 1 ${plan!.revisionId}`]) expect(lines.at(-1)![3]).toContain(text);
    // Pi reads its tools at its start, so the process of one mode never serves the other.
    expect(new Set(lines.map(([, , pid]) => pid)).size).toBe(3);
  }, 200_000);
});
