import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { chmod, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, chatActions, companies, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations }
  from "@paperclipai/db";
import { actorMiddleware } from "../../middleware/auth.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { issueRoutes } from "../../routes/issues.js";
import { setupRunnerPrpWebSocketServer, runnerPrpWebSocketInternals } from "../../realtime/runner-prp-ws.js";
import { heartbeatService } from "../heartbeat.js";
import { admitExplicitNativeContinuation } from "../explicit-native-continuation.js";
import { issueService } from "../issues.js";
import { resumeDeferredChatWake } from "../durable-chat-wakeup.js";
import { githubChatReviewService, type StopSupersededGitHubReviewRun } from "../chat-github-reviews.js";
import { createToolGatewayService } from "../tool-gateway.js";
import { registerAssignedMcpGateway } from "./assigned-mcp-tools.js";
import { defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import type { StorageService } from "../../storage/types.js";
import { type TestDb, boardActor, describeEmbeddedPostgres, FakeChatSdkRuntime } from "../../__tests__/chat-channels/providers.js";
import { createChatChannelHarness } from "../../__tests__/chat-channels/harness.js";
import { createGitHubHarness } from "../../__tests__/chat-channels/github-harness.js";
import { createGitHubReviewHarness } from "../../__tests__/chat-channels/github-review-harness.js";

const suite = existsSync(defaultCapabilityRunnerdBinary()) ? describeEmbeddedPostgres : describe.skip;

// A native GitHub review run is stopped because a newer head's review is
// queued, and the saved newer-head work then starts. The review run, its Stop and the replacement run use the assembled
// native Runner (paperclip-runnerd and the PRP socket) and the real heartbeat,
// wake queue and inbound chat path. The provider is scripted and GitHub is
// faked at fetch. The review's tool call is made through the review service
// the tool gateway calls, wired as app.ts wires it (the hop from the Runner
// through the gateway's MCP transport is not driven here).
suite("GitHub review stopped for a newer head through the native Runner", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);
  let heartbeat: ReturnType<typeof heartbeatService>;
  let server: Server;
  let root: string;
  const restore = new Map<string, string | undefined>();
  let restoreCodex: (() => void) | undefined;
  let command: string;
  let turns: string;
  // The same Stop app.ts wires for a superseded GitHub review (app.ts:1069-1072).
  const stopSuperseded: StopSupersededGitHubReviewRun = runId => heartbeat.cancelRun(runId,
    "A replacement GitHub review is queued for the current head",
    { errorCode: "github_review_superseded", expectedStatus: "running", suppressImmediateRecovery: true });

  beforeAll(async () => {
    db = h.db;
    root = await mkdtemp(join(tmpdir(), "github-review-native-stop-"));
    for (const key of ["PAPERCLIP_AGENT_JWT_SECRET", "PAPERCLIP_API_URL", "PAPERCLIP_HOME", "PAPERCLIP_INSTANCE_ID", "PAPERCLIP_RUNNER_STATE_DIR"])
      restore.set(key, process.env[key]);
    process.env.PAPERCLIP_AGENT_JWT_SECRET = "github-review-native-stop-secret";
    process.env.PAPERCLIP_HOME = join(root, "paperclip-home");
    process.env.PAPERCLIP_INSTANCE_ID = "github-review-native-stop";
    process.env.PAPERCLIP_RUNNER_STATE_DIR = join(root, "runner-state");
    await mkdir(process.env.PAPERCLIP_HOME, { recursive: true });
    heartbeat = heartbeatService(db, { runtimeEnv: {} });
    // The app's tool gateway, wired as app.ts wires it (stopSupersededGitHubReviewRun).
    registerAssignedMcpGateway(db, createToolGatewayService(db, { stopSupersededGitHubReviewRun: stopSuperseded }));
    const app = express(); app.use(express.json());
    app.use(actorMiddleware(db, { deploymentMode: "authenticated" }));
    const storage = { provider: "local_disk", putFile: async () => { throw new Error("unused"); }, getObject: async () => { throw new Error("unused"); },
      headObject: async () => ({ exists: false }), deleteObject: async () => {} } satisfies StorageService;
    app.use("/api", issueRoutes(db, storage)); app.use(errorHandler);
    server = createServer(app);
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    process.env.PAPERCLIP_API_URL = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    setupRunnerPrpWebSocketServer(server);
    // The provider keeps each turn open until the Runner interrupts it, and
    // records every turn it starts.
    const provider = join(root, "scripted-codex.mjs"), bin = join(root, "bin");
    turns = join(root, "turns.jsonl");
    await mkdir(bin, { recursive: true });
    await writeFile(provider, `
import { createInterface } from 'node:readline';
import { randomUUID } from 'node:crypto';
import { appendFileSync } from 'node:fs';
const send=value=>process.stdout.write(JSON.stringify(value)+'\\n');
let thread='review-thread-'+randomUUID(), turn=null;
for await (const line of createInterface({input:process.stdin})) {
  const m=JSON.parse(line), p=m.params??{};
  if(m.id===undefined||!m.method) continue;
  if(m.method==='initialize') send({id:m.id,result:{user:{sessionId:'review-provider'}}});
  else if(['thread/start','thread/resume','thread/read'].includes(m.method)) {
    if(m.method!=='thread/start'&&typeof p.threadId==='string') thread=p.threadId;
    send({id:m.id,result:{model:'gpt-5.6-sol',thread:{id:thread,sessionId:thread,status:{type:turn?'active':'idle'},turns:turn?[{id:turn,status:'inProgress'}]:[]}}});
  } else if(m.method==='thread/turns/list') send({id:m.id,result:{data:turn?[{id:turn,status:'inProgress',items:[],itemsView:'notLoaded'}]:[],nextCursor:null}});
  else if(m.method==='turn/start') {
    turn='review-turn-'+randomUUID();
    appendFileSync(${JSON.stringify(turns)},JSON.stringify({event:'started',turn,pid:process.pid})+'\\n');
    send({id:m.id,result:{turn:{id:turn,status:'inProgress'}}});
    send({method:'turn/started',params:{threadId:thread,turn:{id:turn,status:'inProgress'}}});
  } else if(m.method==='turn/steer') {
    // The provider never acknowledges steering: the server's steering times out
    // with an uncertain outcome, and that message stays pending.
    appendFileSync(${JSON.stringify(turns)},JSON.stringify({event:'steer_unanswered',turn})+'\\n');
  } else if(m.method==='turn/interrupt') {
    const id=p.turnId??turn; turn=null;
    appendFileSync(${JSON.stringify(turns)},JSON.stringify({event:'interrupted',turn:id,pid:process.pid})+'\\n');
    send({id:m.id,result:{}});
    send({method:'turn/completed',params:{threadId:thread,turn:{id,status:'interrupted'}}});
  } else send({id:m.id,result:{}});
}
`, { mode: 0o600 });
    const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
    command = join(bin, "codex");
    await writeFile(command, `#!/bin/sh\nexec ${quote(process.execPath)} ${quote(provider)}\n`, { mode: 0o700 });
    await chmod(command, 0o700);
    const resolver = await vi.importActual<{ resolveCodexCommand: () => string }>("../../../../packages/paperclip-runner/src/drivers/codex/codex-command.js");
    const spy = vi.spyOn(resolver, "resolveCodexCommand").mockReturnValue(command); restoreCodex = () => spy.mockRestore();
  }, 60_000);

  // The chat harness closes the database in its own afterAll, so each case
  // stops its native runs before that.
  afterEach(async () => {
    const live = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.status, "running"));
    for (const run of live) await heartbeat.cancelRun(run.id).catch(() => undefined);
    await heartbeat.drainActiveRunExecutions();
  }, 120_000);

  afterAll(async () => {
    restoreCodex?.();
    if (server) { runnerPrpWebSocketInternals.resetForTests(); server.closeAllConnections();
      await new Promise<void>(resolve => server.close(() => resolve())); }
    async function writable(directory: string) {
      await chmod(directory, 0o700).catch(() => undefined);
      for (const entry of await readdir(directory, { withFileTypes: true }).catch(() => [])) {
        const file = join(directory, entry.name);
        if (entry.isDirectory()) await writable(file);
      }
    }
    if (root) { await writable(root); await rm(root, { recursive: true, force: true }); }
    for (const [key, value] of restore) { if (value === undefined) delete process.env[key]; else process.env[key] = value; }
  }, 120_000);

  const readTurns = async () => (await readFile(turns, "utf8").catch(() => "")).split("\n").filter(Boolean)
    .map(line => JSON.parse(line) as { event: string; turn: string });
  async function waitFor<T>(read: () => Promise<T>, done: (value: T) => boolean, label: string, bound = 40_000): Promise<T> {
    const deadline = Date.now() + bound;
    for (;;) {
      const value = await read();
      if (done(value)) return value;
      if (Date.now() > deadline) throw new Error(`${label}: ${JSON.stringify(value)}`);
      await new Promise(resolve => setTimeout(resolve, 50));
    }
  }

  /** Asks the run dispatcher (whose loop production runs) once a second and makes each review run that starts read
   * the pull request, as its next GitHub tool call would. A run for an older head is stopped as superseded; the
   * run that reads the newest head is returned. Which saved push starts first is not fixed. */
  async function followReviewsToNewestHead(f: { runs: () => Promise<Array<typeof heartbeatRuns.$inferSelect>>;
    startedTurns: () => Promise<number>; before: number; session: { companyId: string; agentId: string; issueId: string; runId: string };
    providerFetch: Parameters<typeof githubChatReviewService>[1] }, reviewed: Set<string>, bound = 150_000) {
    const review = githubChatReviewService(db, f.providerFetch, stopSuperseded);
    const started: Array<typeof heartbeatRuns.$inferSelect> = [];
    const deadline = Date.now() + bound;
    for (;;) {
      if (Date.now() > deadline) throw new Error(`newest head's review did not start: ${JSON.stringify(await f.runs())}`);
      await new Promise(resolve => setTimeout(resolve, 1_000));
      await heartbeat.resumeQueuedRuns();
      const run = (await f.runs()).find(row => row.status === "running" && !reviewed.has(row.id));
      if (!run || await f.startedTurns() < f.before + reviewed.size + 1) continue;
      reviewed.add(run.id);
      started.push(run);
      const read = await review.execute({ ...f.session, runId: run.id }, "read_pull_request", { section: "metadata" })
        .then(result => ({ result }), error => ({ error }));
      if ("error" in read) {
        expect(read.error).toMatchObject({ details: { reasonCode: "github_review_superseded" } });
        continue;
      }
      expect(read.result).toMatchObject({ pull: { head: { sha: "f".repeat(40) } } });
      return { newest: (await f.runs()).find(row => row.id === run.id)!, started };
    }
  }

  /** After the review is stopped: the newest push's saved request has run and read the newest head, every stopped
   * review is settled, the task is not blocked, and no saved wake was skipped. */
  async function expectNewestPushReviewed(f: Awaited<ReturnType<typeof runningReviewWithNewerHead>>, reviewed: Set<string>) {
    const { newest, started } = await followReviewsToNewestHead(f, reviewed);
    expect(newest).toMatchObject({ runtimeMode: "native", nativeIssueId: f.issueId, wakeupRequestId: f.wake.id });
    expect((await f.runs()).filter(run => run.wakeupRequestId === f.wake.id)).toHaveLength(1);
    const stopped = [...reviewed].filter(id => id !== newest.id);
    await waitFor(() => db.select({ leaseOwner: nativeRunFinalizations.leaseOwner }).from(nativeRunFinalizations)
      .where(inArray(nativeRunFinalizations.runId, stopped)), rows => rows.every(row => row.leaseOwner === null),
      "a stopped review's finalization stayed owned");
    expect((await f.task()).status).toBe("in_progress");
    expect((await db.select({ status: issueRecoveryActions.status }).from(issueRecoveryActions)
      .where(eq(issueRecoveryActions.sourceIssueId, f.issueId)))
      .every(row => row.status !== "active" && row.status !== "escalated")).toBe(true);
    expect((await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.agentId, f.assignedAgentId), eq(agentWakeupRequests.status, "skipped"))))).toEqual([]);
    return { newest, started };
  }

  /** An automatic review whose native run is running, and a newer head's wake deferred behind it. */
  async function runningReviewWithNewerHead() {
    const f = await rev.reviewBotFixture();
    const workspace = join(root, `workspace-${randomUUID()}`), home = join(root, `codex-home-${randomUUID()}`);
    await Promise.all([workspace, home].map(path => mkdir(path, { recursive: true })));
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, f.companyId));
    await db.update(agents).set({ adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.6-sol", cwd: workspace, lifecycleMode: "per_turn", codexPermissionMode: "never",
        timeoutSec: 120, env: { CODEX_HOME: home, OPENAI_API_KEY: "", CODEX_API_KEY: "" } },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } })
      .where(eq(agents.id, f.assignedAgentId));
    f.wakeup.mockImplementation((agentId, options) => heartbeat.wakeup(agentId, { ...options, allowRunCoalescing: false }));
    const pull = { number: 418, title: "Review", body: "", state: "open", draft: false,
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha: "e".repeat(40) }, user: { id: 42, login: "octocat", type: "User" }, labels: [] };
    f.setSupplementalProviderFetch(async input => String(input).endsWith("/pulls/418") ? Response.json(pull) : undefined);
    const webhook = (action: string, sender = { id: 42, login: "octocat" }) => f.service.handleWebhook(f.endpoint.publicId, "github",
      gh.signedGitHubWebhookRequest({ event: "pull_request", delivery: randomUUID(), webhookSecret: f.webhookSecret, payload: { action,
        installation: { id: 2468 }, sender, pull_request: { ...pull },
        repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } } } }));
    const startedTurns = async () => (await readTurns()).filter(turn => turn.event === "started").length;
    const before = await startedTurns();
    expect((await webhook("opened")).status).toBe(202);
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.assignedAgentId));
    await waitFor(runs, rows => rows.length === 1 && rows[0]!.status === "running", "review run did not start");
    await waitFor(startedTurns, count => count === before + 1, "provider did not start the review turn");
    const [run] = await runs();
    expect(run).toMatchObject({ runtimeMode: "native", status: "running" });
    const issueId = run!.nativeIssueId!;
    const deferred = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, f.assignedAgentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution")));
    const admitted = async (id: string) => (await db.select({ status: chatActions.status, result: chatActions.result })
      .from(chatActions).where(eq(chatActions.id, id)))[0];
    // A first push is steered into the running review, but the provider never
    // acknowledges it, so that steering stays pending (uncertain outcome).
    pull.head = { sha: "1".repeat(40) };
    expect((await webhook("synchronize")).status).toBe(202);
    const [first] = await waitFor(deferred, rows => rows.length === 1, "first push's wake was not deferred");
    await waitFor(() => admitted(first!.id), row => row?.status === "processed", "first push's wake was not admitted", 40_000);
    // A second push then cannot be steered while that steering is pending.
    // Steering throws, and admission settles the second wake as already durable
    // and deferred, with no steering marker: the shape of the production wake.
    // This is a representative cause of a deferred, unsteered wake; the cause
    // in production is not yet named.
    pull.head = { sha: "f".repeat(40) };
    expect((await webhook("synchronize")).status).toBe(202);
    const [wake] = await waitFor(async () => (await deferred()).filter(row => row.id !== first!.id), rows => rows.length === 1,
      "second push's wake was not deferred");
    await waitFor(() => admitted(wake!.id), row => row?.status === "processed", "second push's wake was not admitted");
    expect(await admitted(wake!.id)).toMatchObject({ result: { code: "inbound_wakeup_already_durable",
      receiptStatus: "deferred_issue_execution", runId: null } });
    expect((await deferred()).find(row => row.id === wake!.id)?.payload).not.toHaveProperty("githubSteering");
    const session = { companyId: f.companyId, agentId: f.assignedAgentId, issueId, runId: run!.id };
    const incidents = () => db.select({ cause: issueRecoveryActions.cause }).from(issueRecoveryActions)
      .where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    return { ...f, run: run!, issueId, first: first!, wake: wake!, session, runs, incidents, task, startedTurns, before };
  }

  /** Fork: a release no longer blocks the task of a superseded review. These cases are about tasks that an earlier release
   * left Blocked, so put the task back in that state: Blocked by the stopped run, with that run's hold open. */
  async function blockedByEarlierRelease(f: Awaited<ReturnType<typeof runningReviewWithNewerHead>>, runId = f.run.id) {
    const blocked = await issueService(db).update(f.issueId, { status: "blocked" });
    const reopened = await db.update(issueRecoveryActions).set({ status: "active", outcome: null, resolvedAt: null, resolutionNote: null,
      evidence: { runId, originalFailureCode: "github_review_superseded",
        nativeFailureBlock: { runId, statusVersion: blocked!.statusVersion } } })
      .where(eq(issueRecoveryActions.fingerprint, `native-continuation:${runId}`)).returning({ id: issueRecoveryActions.id });
    expect(reopened).toHaveLength(1);
  }

  it("starts the newest push's review after a person moves a blocked review task back to todo", async () => {
    const f = await runningReviewWithNewerHead();
    // The task is left blocked with the pushes' saved wakes not admitted, as
    // the release left review tasks before saved replacements were admitted:
    // the inbound owner is down while the first review is stopped.
    await f.service.shutdown();
    const review = githubChatReviewService(db, f.providerFetch, stopSuperseded);
    await expect(review.execute(f.session, "read_pull_request", { section: "metadata" }))
      .rejects.toMatchObject({ details: { reasonCode: "github_review_superseded", newerReviewQueued: true } });
    await heartbeat.drainActiveRunExecutions();
    await blockedByEarlierRelease(f);
    expect((await f.task()).status).toBe("blocked");
    h.createService(new FakeChatSdkRuntime(), f.providerFetch, { wakeup: heartbeat.wakeup });
    // A person moves the task back to todo. The run that starts carries the
    // review's identity without a chat:github wake, finds the newer head and
    // is stopped as superseded; so is any older push's review. The newest
    // push's saved request then gets its own run, which reads the newest head.
    const board = express(); board.use(express.json());
    board.use((req, _res, next) => { req.actor = boardActor(f.companyId); next(); });
    board.use("/api", issueRoutes(db, h.createStorageService().storage, { chatRunRetries: f.service })); board.use(errorHandler);
    expect((await request(board).patch(`/api/issues/${f.issueId}`).send({ status: "todo" })).status).toBe(200);
    const { started } = await expectNewestPushReviewed(f, new Set([f.run.id]));
    const sources = started.map(run => run.contextSnapshot?.source);
    expect(sources[0]).toBe("issue.status_change");
  }, 240_000);

  it.each(["independent", "merged into the first push's saved wake"] as const)(
    "keeps a person's board comment out of the GitHub exception after a status-change run is superseded: %s", async mode => {
    const f = await runningReviewWithNewerHead();
    await f.service.shutdown();
    const review = githubChatReviewService(db, f.providerFetch, stopSuperseded);
    await expect(review.execute(f.session, "read_pull_request", { section: "metadata" }))
      .rejects.toMatchObject({ details: { reasonCode: "github_review_superseded", newerReviewQueued: true } });
    await heartbeat.drainActiveRunExecutions();
    await blockedByEarlierRelease(f);
    const owner = h.createService(new FakeChatSdkRuntime(), f.providerFetch, { wakeup: heartbeat.wakeup });
    const board = express(); board.use(express.json());
    board.use((req, _res, next) => { req.actor = boardActor(f.companyId); next(); });
    board.use("/api", issueRoutes(db, h.createStorageService().storage, { chatRunRetries: owner.service })); board.use(errorHandler);
    expect((await request(board).patch(`/api/issues/${f.issueId}`).send({ status: "todo" })).status).toBe(200);
    await expect.poll(async () => (await f.runs()).some(run => run.status === "running" &&
      run.contextSnapshot?.source === "issue.status_change"), { timeout: 30_000 }).toBe(true);
    // Keep the pushes' saved wakes waiting, so only the comment is considered.
    await owner.service.shutdown();
    await expect.poll(f.startedTurns, { timeout: 40_000 }).toBe(f.before + 2);
    const body = "Please review this as a separate board note.";
    let note: string;
    if (mode === "independent") {
      note = (await issueService(db).addComment(f.issueId, body, { userId: "owner-user" }, { authorType: "user" })).id;
      await heartbeat.wakeup(f.assignedAgentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: "owner-user", allowRunCoalescing: false,
        payload: { issueId: f.issueId, commentId: note, mutation: "comment" },
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: note, wakeCommentId: note,
          source: "issue.comment", wakeReason: "issue_commented" } });
    } else {
      const posted = await request(board).post(`/api/issues/${f.issueId}/comments`).send({ body });
      expect(posted.status).toBe(201);
      note = posted.body.id;
    }
    // A merged comment also leaves a coalesced pointer row naming the comment,
    // so select the saved receipt itself: the comment's own deferred wake, or
    // the first push's saved wake that the comment joined.
    const saved = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.assignedAgentId)))
      .find(wake => wake.payload?.commentId === note && (mode === "independent"
        ? wake.status === "deferred_issue_execution" : wake.id === f.first.id));
    await expect.poll(saved, { timeout: 15_000 }).toMatchObject({ status: "deferred_issue_execution",
      payload: { _paperclipWakeContext: { source: "issue.comment" } } });
    const receipt = (await saved())!;
    // A merged comment joins a receipt that still names the GitHub conversation.
    if (mode === "independent") expect(receipt.payload?._paperclipWakeContext).not.toHaveProperty("chatConversationId");
    else expect(receipt.id).toBe(f.first.id);
    // The status-change run finds the newer head and is stopped as superseded.
    const statusRun = (await f.runs()).find(run => run.status === "running" && run.contextSnapshot?.source === "issue.status_change")!;
    // Fork: once the stop is proven, a comment from before it starts by itself. This case is about admission behind a held
    // run, so its receipt is out of the queue while the run stops, and returns with the hold.
    const receiptStatus = (status: string) => db.update(agentWakeupRequests).set({ status }).where(eq(agentWakeupRequests.id, receipt.id));
    await receiptStatus("cancelled");
    await expect(review.execute({ ...f.session, runId: statusRun.id }, "read_pull_request", { section: "metadata" }))
      .rejects.toMatchObject({ details: { reasonCode: "github_review_superseded", newerReviewQueued: true } });
    await heartbeat.drainActiveRunExecutions();
    await blockedByEarlierRelease(f, statusRun.id);
    await receiptStatus("deferred_issue_execution");
    // Without a saved GitHub receipt, the comment keeps a person's rule: only its own saved request can bring it on.
    const refusals: string[] = [];
    const admit = (queued: boolean) => db.transaction(async tx => {
      await tx.select().from(issues).where(eq(issues.id, f.issueId)).for("update");
      return admitExplicitNativeContinuation({ db: tx as unknown as TestDb, companyId: f.companyId, issueId: f.issueId,
        agentId: f.assignedAgentId, actorType: "user", actorId: "owner-user", reason: "issue_commented", commentId: note,
        successorRunId: randomUUID(), ...(queued ? { queuedCommentRequestId: receipt.id } : {}), dryRun: true,
        onBlocked: reason => refusals.push(reason) });
    });
    expect(await admit(false)).toBeNull();
    expect(refusals).toContain("message_predates_stop");
    // Fork: the system stopped the run for a newer push, and nobody stopped this comment. A comment that joined a push's request has none of its own.
    expect(await admit(true)).toEqual(mode === "independent" ? { previousRunId: statusRun.id, commentId: note } : null);
    // Behind a person's own Stop it waits.
    await db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{cancellation,initiator,type}', '"user"')` })
      .where(eq(heartbeatRuns.id, statusRun.id));
    expect(await admit(true)).toBeNull();
    expect((await db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.id, receipt.id)))[0]).toEqual({ status: "deferred_issue_execution", runId: null });
  }, 240_000);

  it("starts the newest push's review after the superseded Stop, skipping no saved wake", async () => {
    const f = await runningReviewWithNewerHead();
    // The review's next GitHub tool call finds the newer head and stops this run.
    const review = githubChatReviewService(db, f.providerFetch, stopSuperseded);
    await expect(review.execute(f.session, "read_pull_request", { section: "metadata" }))
      .rejects.toMatchObject({ details: { reasonCode: "github_review_superseded", newerReviewQueued: true } });
    expect((await f.runs()).find(run => run.id === f.run.id)).toMatchObject({ status: "cancelled", errorCode: "github_review_superseded" });
    // The stopped run's finalization is settled, not left owned.
    expect((await db.select({ leaseOwner: nativeRunFinalizations.leaseOwner }).from(nativeRunFinalizations)
      .where(eq(nativeRunFinalizations.runId, f.run.id)))).toEqual([{ leaseOwner: null }]);
    // Saved input from the same GitHub conversation is admitted once the old
    // run's cleanup finishes, although it arrived before the system's Stop.
    // Either saved push may start first; a run for the older push is stopped
    // as superseded in turn, and the newest push's run reads the newest head.
    await expectNewestPushReviewed(f, new Set([f.run.id]));
  }, 200_000);

  it.each(["the newest push", "the older push"] as const)(
    "starts the newest push's review when %s's saved request is admitted first", async first => {
    const f = await runningReviewWithNewerHead();
    // The inbound owner is down while the review is stopped, so neither saved
    // request is admitted then. Admitting one first fixes the order.
    await f.service.shutdown();
    await expect(githubChatReviewService(db, f.providerFetch, stopSuperseded).execute(f.session, "read_pull_request",
      { section: "metadata" })).rejects.toMatchObject({ details: { reasonCode: "github_review_superseded", newerReviewQueued: true } });
    await heartbeat.drainActiveRunExecutions();
    h.createService(new FakeChatSdkRuntime(), f.providerFetch, { wakeup: heartbeat.wakeup });
    const [admitted, other] = first === "the newest push" ? [f.wake.id, f.first.id] : [f.first.id, f.wake.id];
    await resumeDeferredChatWake(db, { companyId: f.companyId, agentId: f.assignedAgentId, issueId: f.issueId,
      requestId: admitted, recoverySweep: true });
    expect((await f.runs()).find(run => run.id !== f.run.id)?.wakeupRequestId).toBe(admitted);
    expect((await db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.id, other)))[0]).toEqual({ status: "deferred_issue_execution", runId: null });
    const { started } = await expectNewestPushReviewed(f, new Set([f.run.id]));
    expect(started[0]!.wakeupRequestId).toBe(admitted);
  }, 240_000);

  it.each([
    ["a person's Stop", "cancelled"],
    ["the superseded code from a person", "github_review_superseded"],
  ] as const)("keeps today's handling of %s", async (_name, errorCode) => {
    const f = await runningReviewWithNewerHead();
    await heartbeat.cancelRun(f.run.id, "Stopped from the board", { errorCode, expectedStatus: "running",
      resultJson: { cancelledByActorType: "user", cancelledByUserId: "owner-user" } });
    await waitFor(async () => (await f.runs()).find(run => run.id === f.run.id)?.status, status => status === "cancelled",
      "the person's Stop did not settle");
    // A person's native Stop is an acknowledged Stop: no reconciliation
    // incident and no status change, as before, and the second push's wake
    // stays saved.
    expect(await f.incidents()).toEqual([]);
    expect((await f.task()).status).toBe("in_progress");
    expect((await db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.id, f.wake.id)))[0]).toEqual({ status: "deferred_issue_execution", runId: null });
  }, 180_000);
});
