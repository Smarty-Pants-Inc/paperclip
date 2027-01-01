// test-budget:allow-standalone-db: the restart fixture owns the Runner, the controller and the session database.
import { randomUUID } from "node:crypto";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq, inArray } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, vi } from "vitest";
import { heartbeatRunEvents, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, documentRevisions, documents, heartbeatRuns, issueComments, issueDocuments, issues, issueThreadInteractions, projects, provisionProcessWorkClaims } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { errorHandler } from "../../middleware/index.js";
import { registerBoardQueuedCommentSteering } from "../../modules/wake-queue/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { agentInstructionsService } from "../agent-instructions.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests } from "../controller-instance-lease.js";
import { registerCrossProcessWorkTopic, startCrossProcessWork } from "../cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { requestTaskRetry } from "../task-retry.js";
import { heartbeatService } from "../heartbeat.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { createRunStartHandover, registerRunStartHandover } from "../run-start-handover.js";
import { registerNativeCommandTopics } from "./native-command-delivery.js";
import { getNativeSessionSteeringState } from "./native-session-executor.js";

const MODEL = "example/model";

// Real heartbeat, runnerd, PRP and settle. The provider command is the process boundary: a proxy that gives the fake app
// server's answers the shape of the Pi driver's, names each new conversation, and writes down every start and turn.
describeEmbeddedPostgres("a Pi task that enters and leaves Plan mode", () => {
  const fixture = nativeRestartFixture();
  afterEach(() => { vi.unstubAllEnvs(); });

  const EARLY = "the person approves the plan and presses Steer while the turn that made it still runs";
  const READ = "the planner reads and replies to the approval";
  const REPLACE = "the person approves a second revision before work starts";
  const crashes = ["automatic recovery", "run-detail Retry", "Move Forward"];
  const cases = ["false", "true"].flatMap(crossProcess => ["per_turn", "warm"].flatMap(lifecycleMode =>
    ["the person changes the mode", "the person approves the plan", EARLY].map(back => ({ crossProcess, lifecycleMode, back }))));
  for (const back of [READ, REPLACE, ...crashes]) cases.push({ back, lifecycleMode: "per_turn", crossProcess: "false" });
  for (const { crossProcess, lifecycleMode, back } of cases) realProcessIt(`goes on in the same conversation, each time with Pi started anew (${lifecycleMode}, ${back}, cross-process work ${crossProcess})`, async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcess);
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID();
    const root = join(runtimeRoot, issueId), proxy = join(root, "pi-proxy"), report = join(root, "reply.json"), log = join(root, "log"), hold = join(root, "hold");
    const crash = crashes.includes(back), early = back === EARLY || back === READ || back === REPLACE;
    const fail = join(root, "crash-once");
    let approvedId: string | undefined;
    await mkdir(root);
    await writeFile(log, "");
    await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { appendFileSync, existsSync, readFileSync } = require('node:fs');
const { createInterface } = require('node:readline');
const KNOWN = 'codex-thread-1', log = ${JSON.stringify(log)}, hold = ${JSON.stringify(hold)};
const say = (...entry) => appendFileSync(log, JSON.stringify(entry)+'\\n');
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(join(root, "provider.json"))},
  '--terminal-result-file', ${JSON.stringify(report)}, '--durable-turn-ids'], { stdio: ['pipe', 'pipe', 'inherit'] });
const requests = new Map();
let thread = KNOWN, held;
// While the file "hold" is there, a turn that has begun goes on working.
const send = frame => {
  if (held && frame.method) return void held.push(frame);
  process.stdout.write(JSON.stringify(frame)+'\\n');
  if (frame.method !== 'turn/started' || !existsSync(hold)) return;
  held = [];
  const wait = setInterval(() => {
    if (existsSync(hold)) return;
    clearInterval(wait);
    const frames = held;
    held = undefined;
    frames.forEach(send);
  }, 20);
};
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
  send(frame);
});
createInterface({input:process.stdin}).on('line', line => {
  const {id, method, params} = JSON.parse(line);
  if (id !== undefined) requests.set(id, {method, params});
  if (method === 'thread/start') { thread = 'conversation-' + readFileSync(log, 'utf8').split('"new"').length; say('new', thread, process.pid); }
  if (method === 'thread/resume') say('resumed', thread = params.threadId, process.pid);
  if (method === 'thread/resume' && existsSync(${JSON.stringify(fail)})) {
    require('node:fs').unlinkSync(${JSON.stringify(fail)});
    child.stdin.end();
    process.exit(1);
  }
  if (method === 'turn/start') say('turn', params.threadId, process.pid, JSON.stringify(params.input));
  if (method === 'turn/steer') say('steered', thread, process.pid, JSON.stringify(params.input));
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
          // The agent that shows its plan during the turn does not end the turn with a second one.
          artifacts: planning && !early ? [{ kind: "native_provider_plan", ref: "<proposed_plan>\n1. Read it.\n</proposed_plan>" }] : [] }));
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
    // What index.ts registers for a server that shares its database with others.
    const ends: (() => unknown)[] = [];
    if (crossProcess === "true") {
      const work = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: true, canRun: () => true, onError: () => undefined }), run = () => true;
      await provisionProcessWorkClaims(db);
      registerControllerInstanceDb(db);
      ends.push(resetControllerInstanceLeaseForTests, () => work.stop(), registerNativeCommandTopics(db), ...[DELIVERY_QUEUES.queuedRunDispatch, DELIVERY_QUEUES.nativeWorkspaceFinalization, DELIVERY_QUEUES.nativeResultCommit]
        .map(topic => registerCrossProcessWorkTopic(db, topic, { roles: ["controller"] })), await startCrossProcessWork(db, temporary.connectionString, run));
      await registerControllerInstanceLeaseWork(db, work, { onLost: () => undefined }).ready;
      const starts = createRunStartHandover({ db, coordinator: work, crossProcessWork: true, canDispatch: run });
      registerRunStartHandover(starts);
      ends.push(() => registerRunStartHandover(null), () => starts.stop());
      await starts.ready;
      await starts.begin();
      await expect.poll(() => starts.isReady(), { timeout: 30_000 }).toBe(true);
      await Promise.all([heartbeat.registerRunDispatchWork(work, run), heartbeat.registerDeferredReceiptWork(work, run), heartbeat.registerNativeWorkspaceFinalizationWork(work, run),
        heartbeat.registerNativeResultCommitWork(work, run), heartbeat.registerNativeEnvironmentSettlementWork(work, run), heartbeat.registerNativeRunProjectionWork(work, run),
        heartbeat.registerNativeStatusReassessmentWork(work, run), heartbeat.registerNativePendingEffectWork(work, run), registerBoardQueuedCommentSteering(db, work)].map(pass => pass.ready));
    }
    const drain = async () => {
      await heartbeat.resumeQueuedRuns();
      await expect.poll(async () => [...await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, agentId), inArray(heartbeatRuns.status, ["queued", "running"]))),
        ...await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")))], { timeout: 60_000 }).toEqual([]);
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
    // Change the document head *after* approval. Only accepting the new card should advance the instruction.
    const saveDraft = async (revisionId: string) => {
      const [first] = await db.select().from(documentRevisions).where(eq(documentRevisions.id, revisionId));
      const documentId = first!.documentId, id = randomUUID(), body = "2. Review the later draft.";
      await db.insert(documentRevisions).values({ companyId, id, documentId, title: "Plan", format: "markdown", revisionNumber: 2, body });
      await db.update(documents).set({ latestBody: body, latestRevisionId: id, latestRevisionNumber: 2 }).where(eq(documents.id, documentId));
      return id;
    };
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = req.get("test-run")
        ? { type: "agent", agentId, companyId, runId: req.get("test-run") }
        : { type: "board", userId: owner, companyIds: [companyId], source: "session", isInstanceAdmin: true };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(root, "storage")))), errorHandler);
    /** The agent shows its plan and goes on working. The person approves it while the planner is still active. */
    const approveEarly = async () => {
      await writeFile(hold, "");
      const planning = say("planning", "Make a plan for May first.");
      try {
        const run = async () => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "running"))))[0];
        await expect.poll(async () => { const live = await run(); return live && (await getNativeSessionSteeringState(live.id)).disposition; }, { timeout: 60_000 }).toBe("available");
        const { id: runId } = (await run())!;
        const documentId = randomUUID(), revisionId = randomUUID(), plan = { companyId, title: "Plan", format: "markdown" };
        await db.insert(documents).values({ ...plan, id: documentId, latestBody: "1. Read it.", latestRevisionId: revisionId, latestRevisionNumber: 1 });
        await db.insert(issueDocuments).values({ companyId, issueId, documentId, key: "plan" });
        await db.insert(documentRevisions).values({ ...plan, id: revisionId, documentId, revisionNumber: 1, body: "1. Read it." });
        const card = await issueThreadInteractionService(db).create({ id: issueId, companyId }, { kind: "request_confirmation",
          continuationPolicy: "wake_assignee", sourceRunId: runId, payload: { version: 1, prompt: "Approve this plan?",
            target: { type: "issue_document", issueId, documentId, key: "plan", revisionId, revisionNumber: 1 } } }, { agentId });
        await request(app).post(`/api/issues/${issueId}/interactions/${card.id}/accept`).send({}).expect(200);
        await expect.poll(async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, agentId),
          eq(agentWakeupRequests.status, "deferred_issue_execution")))).length).toBe(1);
        if (back === READ) {
          approvedId = revisionId;
          await saveDraft(revisionId);
          await request(app).get(`/api/issues/${issueId}/interactions`).set("test-run", runId).expect(200);
          await expect.poll(async () => (await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId),
            eq(heartbeatRunEvents.eventType, "interaction.response_read")))).map(event => event.payload?.interactionId)).toEqual([card.id]);
          await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId,
            createdByRunId: runId, body: "I have read the approval." });
        } else if (back === REPLACE) {
          approvedId = await saveDraft(revisionId);
          const next = await issueThreadInteractionService(db).create({ id: issueId, companyId }, { kind: "request_confirmation",
            continuationPolicy: "wake_assignee", sourceRunId: runId, payload: { version: 1, prompt: "Approve the revision?",
              target: { type: "issue_document", issueId, documentId, key: "plan", revisionId: approvedId, revisionNumber: 2 } } }, { agentId });
          await request(app).post(`/api/issues/${issueId}/interactions/${next.id}/accept`).send({}).expect(200);
        } else {
          const queue = (await request(app).get(`/api/issues/${issueId}/queued-comments`).expect(200)).body;
          expect(queue).toMatchObject({ targetRunId: runId, entries: [{ comment: { id: card.id } }] });
          expect.soft(queue).toMatchObject({ steeringDisposition: "unsupported", entries: [{ source: { requiresFreshSession: true } }] });
          const pressed = await request(app).post(`/api/issues/${issueId}/queued-comments/${card.id}/steer`).send({ queueId: queue.queueId, revision: queue.revision, targetRunId: runId });
          expect.soft({ status: pressed.status, code: pressed.body.details?.code }).toEqual({ status: 409, code: "queued_response_requires_fresh_session" });
        }
      } finally { await rm(hold); }
      await planning;
      await drain();
    };
    /** The person's click on "Approve plan", through the web page's own route. */
    const approve = async () => {
      const [card] = await db.select().from(issueThreadInteractions).where(and(eq(issueThreadInteractions.issueId, issueId), eq(issueThreadInteractions.status, "pending")));
      expect(card).toMatchObject({ kind: "request_confirmation", payload: { target: { key: "plan" } } });
      // The route's own server must not start the work: it has no scripted Pi. The agent's one place is taken meanwhile.
      const place = randomUUID();
      await db.insert(heartbeatRuns).values({ id: place, companyId, agentId, status: "running", invocationSource: "on_demand", startedAt: new Date() });
      await request(app).post(`/api/issues/${issueId}/interactions/${card!.id}/accept`).send({}).expect(200);
      await expect.poll(async () => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "queued")))).length).toBe(1);
      if (crash) {
        approvedId = (card!.payload as { target: { revisionId: string } }).target.revisionId;
        await saveDraft(approvedId);
        await writeFile(fail, "");
      }
      await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, place));
      await drain();
    };
    try {
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
      await drain();
      if (early) await approveEarly(); else {
        await say("planning", "Make a plan for May first.");
        if (back === "the person changes the mode") await say("standard", "Now do it."); else await approve();
        if (crash) {
          const [failed] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "failed")));
          expect(failed?.errorCode).toBe("native_provider_process_crashed");
          await settleUnrecoverableExecutions(db, new Date());
          if (back === "run-detail Retry") {
            await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run",
              failedRunId: failed!.id, requestedByActorType: "user", requestedByActorId: owner,
              payload: { issueId, taskId: issueId }, contextSnapshot: { actorId: owner, responsibleUserId: owner,
                triggeredBy: "board", forceFreshSession: false } });
          } else if (back === "Move Forward") {
            const retry = await requestTaskRetry({ db, companyId, issueId, actorId: owner, actorSource: "local_implicit",
              observedRunId: failed!.id, retryAction: "move_forward", idempotencyKey: randomUUID() });
            expect(retry.accepted).toBe(true);
            await heartbeat.resumeTaskRetry(companyId, retry.requestId!);
          }
          // Also run the automatic delivery pass after a click: it must not send the approval again.
          await deliverReconciledExecutions(db, heartbeat.wakeup);
          await drain();
        }
      }
    } finally {
      for (const bundle of transports) await bundle.transport.close().catch(() => undefined);
      for (const end of ends.reverse()) await end();
    }

    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(asc(heartbeatRuns.createdAt));
    if (crash) expect(runs[3]).toMatchObject({ retryOfRunId: runs[2]!.id, contextSnapshot: {
      wakeReason: back === "Move Forward" ? "task_retry" : back === "run-detail Retry" ? "retry_failed_run" : "issue_recovery_action_restored",
    } });
    expect(runs.map(run => [run.status, run.errorCode])).toEqual([["succeeded", null], ["succeeded", null],
      ...(crash ? [["failed", "native_provider_process_crashed"]] : []),
      ...(back === REPLACE ? [["cancelled", "plan_approval_superseded"]] : []), ["succeeded", null]]);
    const lines = (await readFile(log, "utf8")).trim().split("\n").map(line => JSON.parse(line) as [string, string, number, string?]);
    expect(lines.map(([what, thread]) => [what, thread])).toEqual([["new", "conversation-1"], ["turn", "conversation-1"],
      ["resumed", "conversation-1"], ["turn", "conversation-1"], ...(crash ? [["resumed", "conversation-1"]] : []),
      ["resumed", "conversation-1"], ["turn", "conversation-1"]]);
    expect(homes.map(home => home?.includes(`/agents/${agentId}/`))).toEqual(Array(crash ? 4 : 3).fill(true));
    // In the conversation that made the plan, the approval is news: the turn has to say it, and which revision it is.
    const [plan] = await db.select({ revisionId: documents.latestRevisionId }).from(documents)
      .innerJoin(issueDocuments, eq(issueDocuments.documentId, documents.id)).where(and(eq(issueDocuments.issueId, issueId), eq(issueDocuments.key, "plan")));
    if (back !== "the person changes the mode") for (const text of ["Implement the accepted plan on this issue.", `Approved plan: revision ${back === REPLACE ? 2 : 1} ${approvedId ?? plan!.revisionId}`])
      expect(lines.at(-1)![3]?.includes(text), text).toBe(true);
    if (approvedId) {
      expect(runs.at(-1)?.contextSnapshot).toMatchObject({ planReviewInteraction: { acceptedTargetRevision: { revisionId: approvedId } } });
      expect(lines.at(-1)![3]?.includes("2. Review the later draft.")).toBe(back === REPLACE);
      if (back !== REPLACE) expect(lines.at(-1)![3]?.includes("1. Read it.")).toBe(true);
    }
    // Pi reads its tools at its start, so the process of one mode never serves the other.
    expect(new Set(lines.map(([, , pid]) => pid)).size).toBe(crash ? 4 : 3);
  }, 200_000);
});
