import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { chmod, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, inArray } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, chatActions, companies, heartbeatRuns, issueRecoveryActions, issues }
  from "@paperclipai/db";
import { actorMiddleware } from "../../middleware/auth.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { issueRoutes } from "../../routes/issues.js";
import { setupRunnerPrpWebSocketServer, runnerPrpWebSocketInternals } from "../../realtime/runner-prp-ws.js";
import { heartbeatService } from "../heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { hasNativeLocalProcessStop } from "../native-local-process-stop.js";
import { queuedCommentIdsFromWakePayload } from "../issue-queued-comment-queue.js";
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

// The system stops a GitHub review because a newer head's review is saved. The stopped review is not an incident:
// nobody has to act on it, so its task never reads Blocked and never waits for the board. While the old Runner is
// still ending, the system holds the task; the proof of its end clears that hold.
// The review run, its Stop, the release and the replacement run use the assembled native Runner (paperclip-runnerd
// and the PRP socket), the real heartbeat, wake queue and inbound chat path, and PostgreSQL. The provider is scripted
// and GitHub is faked at fetch.
suite("task of a GitHub review stopped for a newer head (native Runner)", () => {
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
    root = await mkdtemp(join(tmpdir(), "github-review-no-hold-"));
    for (const key of ["PAPERCLIP_AGENT_JWT_SECRET", "PAPERCLIP_API_URL", "PAPERCLIP_HOME", "PAPERCLIP_INSTANCE_ID", "PAPERCLIP_RUNNER_STATE_DIR"])
      restore.set(key, process.env[key]);
    process.env.PAPERCLIP_AGENT_JWT_SECRET = "github-review-no-hold-secret";
    process.env.PAPERCLIP_HOME = join(root, "paperclip-home");
    process.env.PAPERCLIP_INSTANCE_ID = "github-review-no-hold";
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
    // A successor these cases admit stays queued, and stopping it can promote
    // the next saved request; stop each before run starts are opened again.
    for (let pass = 0; pass < 5; pass++) {
      const live = await db.select().from(heartbeatRuns).where(inArray(heartbeatRuns.status, ["queued", "running"]));
      if (!live.length) break;
      for (const run of live) await heartbeat.cancelRun(run.id).catch(() => undefined);
      await heartbeat.drainActiveRunExecutions();
    }
    resetProcessRunAdmissionForTests();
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

  /** An automatic review whose native run is running, and a newer head's wake deferred behind it. */
  async function runningReviewWithNewerHead(comment?: "only" | "before the pushes" | "after the pushes") {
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
    /** A person writes on the task's page while the review runs. Returns the comment, saved behind the running review. */
    const writeComment = async () => {
      const board = express(); board.use(express.json());
      board.use((req, _res, next) => { req.actor = boardActor(f.companyId); next(); });
      board.use("/api", issueRoutes(db, h.createStorageService().storage, { chatRunRetries: f.service })); board.use(errorHandler);
      const posted = await request(board).post(`/api/issues/${issueId}/comments`).send({ body: "Please also check the migration." });
      expect(posted.status).toBe(201);
      const id = posted.body.id as string;
      await waitFor(deferred, rows => rows.some(row => queuedCommentIdsFromWakePayload(row.payload).includes(id)), "the comment was not saved");
      return id;
    };
    const session = { companyId: f.companyId, agentId: f.assignedAgentId, issueId, runId: run!.id };
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    let commentId = comment && comment !== "after the pushes" ? await writeComment() : null;
    if (comment === "only") return { ...f, run: run!, issueId, first: null, wake: null, session, runs, task, startedTurns, before, commentId };
    // A first push is steered into the running review, but the provider never
    // acknowledges it, so that steering stays pending (uncertain outcome).
    pull.head = { sha: "1".repeat(40) };
    expect((await webhook("synchronize")).status).toBe(202);
    const chats = async () => (await deferred()).filter(row => row.idempotencyKey?.startsWith("chat-inbound:"));
    const [first] = await waitFor(chats, rows => rows.length === 1, "first push's wake was not deferred");
    await waitFor(() => admitted(first!.id), row => row?.status === "processed", "first push's wake was not admitted", 40_000);
    // A second push then cannot be steered while that steering is pending.
    // Steering throws, and admission settles the second wake as already durable
    // and deferred, with no steering marker: the shape of the production wake.
    // This is a representative cause of a deferred, unsteered wake; the cause
    // in production is not yet named.
    pull.head = { sha: "f".repeat(40) };
    expect((await webhook("synchronize")).status).toBe(202);
    const [wake] = await waitFor(async () => (await chats()).filter(row => row.id !== first!.id), rows => rows.length === 1,
      "second push's wake was not deferred");
    await waitFor(() => admitted(wake!.id), row => row?.status === "processed", "second push's wake was not admitted");
    expect(await admitted(wake!.id)).toMatchObject({ result: { code: "inbound_wakeup_already_durable",
      receiptStatus: "deferred_issue_execution", runId: null } });
    expect((await deferred()).find(row => row.id === wake!.id)?.payload).not.toHaveProperty("githubSteering");
    commentId ??= comment ? await writeComment() : null;
    return { ...f, run: run!, issueId, first: first!, wake: wake!, session, runs, task, startedTurns, before, commentId };
  }

  const holds = (issueId: string) => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
  const open = async (issueId: string) => (await holds(issueId)).filter(row => ["active", "escalated"].includes(row.status)
    || (row.evidence.automaticRecovery as { replay?: string } | undefined)?.replay === "blocked");
  /** Every time the task was set to Blocked, also one that has since been undone. */
  const blockedChanges = async (issueId: string) => (await db.select().from(activityLog).where(and(
    eq(activityLog.entityId, issueId), eq(activityLog.action, "issue.updated")))).filter(row => row.details?.status === "blocked");

  /** The review's next GitHub tool call finds the newer head and stops this run. */
  async function stopForNewerHead(f: Awaited<ReturnType<typeof runningReviewWithNewerHead>>) {
    await expect(githubChatReviewService(db, f.providerFetch, stopSuperseded).execute(f.session, "read_pull_request", { section: "metadata" }))
      .rejects.toMatchObject({ details: { reasonCode: "github_review_superseded", newerReviewQueued: true } });
    expect((await f.runs()).find(run => run.id === f.run.id)).toMatchObject({ status: "cancelled", errorCode: "github_review_superseded" });
  }

  it("is held by the system only until the old Runner has stopped, is never Blocked, and the newer review starts", async () => {
    const f = await runningReviewWithNewerHead();
    await stopForNewerHead(f);
    // The Stop is acknowledged, but the old Runner has not ended yet: no second writer starts beside it.
    expect(await hasNativeLocalProcessStop(db, f.companyId, f.run.id)).toBe(false);
    expect(await f.runs()).toHaveLength(1);
    expect((await open(f.issueId)).map(row => [row.ownerType, row.evidence.runId])).toEqual([["system", f.run.id]]);
    expect((await f.task()).status).toBe("in_progress");
    // What is admitted stays queued (no successor provider turn), so it can be read.
    closeProcessRunAdmission();
    const [successor] = await waitFor(async () => (await f.runs()).filter(run => run.id !== f.run.id), rows => rows.length > 0,
      "the newer review did not start when the old Runner stopped", 60_000);
    expect(successor!.wakeupRequestId).toBe(f.wake!.id);
    expect(await hasNativeLocalProcessStop(db, f.companyId, f.run.id)).toBe(true);
    expect(await open(f.issueId)).toEqual([]);
    expect((await holds(f.issueId)).filter(row => row.ownerType !== "system")).toEqual([]);
    expect(await blockedChanges(f.issueId)).toEqual([]);
  }, 200_000);

  it("keeps a block that a person sets while the old Runner is still ending, and starts the newer review when it is lifted", async () => {
    const f = await runningReviewWithNewerHead();
    const board = express(); board.use(express.json());
    board.use((req, _res, next) => { req.actor = boardActor(f.companyId); next(); });
    board.use("/api", issueRoutes(db, h.createStorageService().storage, { chatRunRetries: f.service })); board.use(errorHandler);
    const setStatus = async (body: Record<string, unknown>) => {
      const set = await request(board).patch(`/api/issues/${f.issueId}`).send(body);
      expect([set.status, set.body.status], set.text).toEqual([200, body.status]);
    };
    await stopForNewerHead(f);
    await setStatus({ status: "blocked", unblockDescriptor: { owner: "board", action: "Decide whether this review is still wanted." } });
    expect(await hasNativeLocalProcessStop(db, f.companyId, f.run.id)).toBe(false);
    const asSet = (await f.task()).statusVersion;
    // What is admitted stays queued (no successor provider turn), so it can be read.
    closeProcessRunAdmission();
    await waitFor(() => hasNativeLocalProcessStop(db, f.companyId, f.run.id), stopped => stopped, "the old Runner did not stop", 60_000);
    await heartbeat.drainActiveRunExecutions();
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    expect(await f.task()).toMatchObject({ status: "blocked", statusVersion: asSet });
    expect(await f.runs()).toHaveLength(1);
    expect(await open(f.issueId)).toEqual([]);
    await setStatus({ status: "todo" });
    for (let turn = 0; turn < 4; turn++) {
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
      const live = (await f.runs()).filter(run => run.status === "queued");
      expect(live).toHaveLength(1);
      if (live[0]!.wakeupRequestId === f.wake!.id) break;
      await heartbeat.cancelRun(live[0]!.id);
    }
    expect((await f.runs()).filter(run => run.wakeupRequestId === f.wake!.id)).toHaveLength(1);
  }, 200_000);

  it("is released when the old Runner has stopped, also while the newer review cannot be admitted yet", async () => {
    const f = await runningReviewWithNewerHead();
    // The inbound owner is down, so nothing admits the saved newer review now.
    await f.service.shutdown();
    await stopForNewerHead(f);
    await heartbeat.drainActiveRunExecutions();
    expect(await hasNativeLocalProcessStop(db, f.companyId, f.run.id)).toBe(true);
    expect(await f.runs()).toHaveLength(1);
    expect((await f.task()).status).toBe("in_progress");
    expect(await open(f.issueId)).toEqual([]);
    expect(await blockedChanges(f.issueId)).toEqual([]);
    // The saved newer review is untouched, and starts once its owner is back.
    expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wake!.id)))[0])
      .toMatchObject({ status: "deferred_issue_execution", runId: null });
    closeProcessRunAdmission();
    h.createService(new FakeChatSdkRuntime(), f.providerFetch, { wakeup: heartbeat.wakeup });
    await resumeDeferredChatWake(db, { companyId: f.companyId, agentId: f.assignedAgentId, issueId: f.issueId,
      requestId: f.wake!.id, recoverySweep: true });
    const [successor] = await waitFor(async () => (await f.runs()).filter(run => run.id !== f.run.id), rows => rows.length > 0,
      "the newer review did not start after its owner returned");
    expect(successor!.wakeupRequestId).toBe(f.wake!.id);
    expect((await f.task()).status).not.toBe("blocked");
  }, 200_000);

  it.each(["only", "before the pushes", "after the pushes"] as const)(
    "delivers a person's comment from before the stop exactly once, in a run that starts by itself (saved: %s)", async when => {
    const f = await runningReviewWithNewerHead(when);
    // Without a newer request the review's own check does not stop it, so the case stops it as that check does.
    if (when === "only") await stopSuperseded(f.run.id); else await stopForNewerHead(f);
    closeProcessRunAdmission();
    await heartbeat.drainActiveRunExecutions();
    expect(await hasNativeLocalProcessStop(db, f.companyId, f.run.id)).toBe(true);
    const carrying = async () => (await f.runs()).filter(run => run.id !== f.run.id
      && (run.contextSnapshot?.wakeCommentIds as string[] | undefined)?.includes(f.commentId!));
    // Each admitted run ends before it starts, until nothing is left. Nobody writes or presses anything.
    const order: Array<string | null> = [];
    for (let turn = 0; turn < 5; turn++) {
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
      const live = (await f.runs()).filter(run => run.status === "queued");
      if (!live.length) break;
      expect(live).toHaveLength(1);
      order.push(live[0]!.wakeupRequestId);
      await heartbeat.cancelRun(live[0]!.id);
    }
    expect(await carrying()).toHaveLength(1);
    if (f.wake) expect(order[0]).toBe(f.wake.id);
    expect((await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, f.assignedAgentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"))))).toEqual([]);
  }, 200_000);
});
