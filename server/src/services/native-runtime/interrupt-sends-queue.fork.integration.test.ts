import { randomUUID } from "node:crypto";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { connect, createServer, type AddressInfo, type Socket } from "node:net";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, expect, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  nativeRunFinalizations, nativeRunResults, runIdentityContexts } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt,
  waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { createMaintenanceS3Boundary } from "../../__tests__/helpers/maintenance/s3-boundary.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput, type NativeSession } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { createS3StorageProvider } from "../../storage/s3-provider.js";
import { heartbeatService } from "../heartbeat.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { overdueInterrupt } from "../pause-turn-before-cancel.js";
import { personStopOutcome } from "../person-stop-result.js";
import { createToolGatewayService } from "../tool-gateway.js";
import { registerAssignedMcpGateway } from "./assigned-mcp-tools.js";
import { activeNativeExecutionRunIds } from "./native-active-runs.js";
import { deliverOwnedPersonStops, effectivePersonStopPresses } from "./native-person-stop-delivery.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { personStoppedRun } from "./native-status-retry-supersession.js";
import { createObjectRunLogStore } from "../object-run-log-store.js";

// Fork suite. A person interrupts a run to send the messages queued behind it. The turn ends as at the person's Stop: all the text the agent had written
// stays in sight, marked as cut off, the run keeps its Pi session, and the queue goes out once.
// Real: Postgres, heartbeat, native executor, Runner daemon and its protocol, control-plane journal, object run log,
// the board's routes. Made up: the model with Pi's command (helpers/made-up-pi.fork.mjs, which sends the installed Pi
// driver's frames and writes Pi's session file as Pi does) and the object store's far end, both on loopback.
//
// The text can be held back from outside the product: the answers to the run's own database connection wait on a loopback
// proxy, as on a slow database. The run saves the end of a command and waits for that answer, so the message that
// follows it stays in the driver's queue. The person and the system use another connection, which is not held.
//
// It needs the debug Runner binaries, else it is skipped: scripts/run-vitest-stable-fork-native-suites.json puts it in the lane that builds them.
const PIECE_BYTES = 40;
const piece = (name: string) => `made-up-${name}-`.padEnd(PIECE_BYTES - 1, "x") + " ";
const FIRST = piece("first");
const BURST = Array.from({ length: 9 }, (_, index) => piece(`burst-${index + 1}`));
const LATE = [piece("late-1"), piece("late-2")];
const OTHER = piece("other-turn");
const NEXT_MESSAGE = "One more thing.";
const bytes = (pieces: string[]) => pieces.reduce((sum, value) => sum + Buffer.byteLength(value), 0);
/** The pieces a store holds, whole. */
const held = (text: string, pieces: string[]) => pieces.filter(value => text.includes(value.trimEnd()));

/** Postgres over loopback for one client. While held, its statements go through and their answers wait. */
async function databaseWithHeldAnswers(connectionString: string) {
  const target = new URL(connectionString), upstreams = new Set<Socket>();
  let holding = false;
  const server = createServer(client => {
    const upstream = connect(Number(target.port), target.hostname);
    upstreams.add(upstream);
    if (holding) upstream.pause();
    client.on("data", chunk => upstream.write(chunk));
    upstream.on("data", chunk => client.write(chunk));
    client.on("close", () => { upstreams.delete(upstream); upstream.destroy(); });
    upstream.on("close", () => client.destroy());
    client.on("error", () => upstream.destroy());
    upstream.on("error", () => client.destroy());
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const url = new URL(connectionString);
  url.hostname = "127.0.0.1";
  url.port = String((server.address() as AddressInfo).port);
  return { url: url.toString(),
    hold: () => { holding = true; for (const upstream of upstreams) upstream.pause(); },
    release: () => { holding = false; for (const upstream of upstreams) upstream.resume(); },
    close: () => new Promise<void>(resolve => { for (const upstream of upstreams) upstream.destroy(); server.close(() => resolve()); }) };
}

const QUESTION_1 = "Made-up question one about kestrels.", QUESTION_2 = "Made-up question two about herons.";
describeEmbeddedPostgres("an interrupt that sends the queued messages ends the turn as Stop does (fork)", () => {
  const partIt = inParts(realProcessIt, 3);
  const fixture = nativeRestartFixture();
  const objects = createMaintenanceS3Boundary();
  const savedEnvironment = { ...process.env };
  let objectEndpoint = "";

  beforeAll(async () => {
    await new Promise<void>(resolve => objects.server.listen(0, "127.0.0.1", resolve));
    objectEndpoint = `http://127.0.0.1:${(objects.server.address() as AddressInfo).port}`;
    Object.assign(process.env, { PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
      PAPERCLIP_STORAGE_S3_ENDPOINT: objectEndpoint, PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test",
      AWS_ACCESS_KEY_ID: "made-up", AWS_SECRET_ACCESS_KEY: "made-up" });
    delete process.env.AWS_SESSION_TOKEN;
  });
  afterAll(async () => {
    for (const name of ["PAPERCLIP_STORAGE_PROVIDER", "PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "PAPERCLIP_STORAGE_S3_ENDPOINT",
      "PAPERCLIP_STORAGE_S3_BUCKET", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"]) {
      if (savedEnvironment[name] === undefined) delete process.env[name];
      else process.env[name] = savedEnvironment[name];
    }
    objects.server.closeAllConnections();
    await new Promise<void>(resolve => objects.server.close(() => resolve()));
  });

  /** One run of one agent, up to the command it runs after its first piece of text, or (startsLate) with its turn at Pi and not started. With an
   * earlier turn, the task has a finished run before it, so Paperclip keeps the Pi session and this run resumes it. */
  async function startRun(options: { firstRun?: boolean; chat?: boolean; secondBy?: "owner" | "other"; routed?: boolean; plan?: Record<string, unknown> } = {}) {
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const slow = await databaseWithHeldAnswers(temporary.connectionString);
    const runDb = createDb(slow.url);
    registerAssignedMcpGateway(db, createToolGatewayService(db));
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID(), other = randomUUID();
    const root = join(runtimeRoot, issueId), pi = join(root, "pi"), command = join(root, "pi-command");
    await mkdir(pi, { recursive: true });
    await writeFile(join(pi, "plan.json"), JSON.stringify({ first: FIRST, burst: BURST, late: LATE, ...options.plan, other: OTHER, turn: options.firstRun ? 1 : 2 }));
    await writeFile(command, `#!${process.execPath}\nimport(${JSON.stringify(pathToFileURL(join(import.meta.dirname,
      "../../__tests__/helpers/made-up-pi.fork.mjs")).href)}).then(pi => pi.runMadeUpPi(${JSON.stringify(pi)}));\n`, { mode: 0o700 });
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(authUsers).values({ id: other, name: "Other", email: `${other}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: other, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: "per_turn" }, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Write a made-up answer", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner,
      ...(options.chat ? { conversationAgentId: agentId, conversationUserId: owner, conversationState: "active" } : {}) });

    const sessions = new Map<string, NativeSession>(), stateDirectories = new Map<string, string>();
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    async function driver(execution: NativeExecutionInput) {
      const { runId } = execution.binding;
      const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
      const contract = execution.completionContract.contract;
      await writeFile(join(pi, "result.json"), JSON.stringify({ reportedWorkDisposition: "done",
        summary: "Made-up answer written.", completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
          criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
        const stateDirectory = join(root, execution.session.normalizedSessionId!);
        stateDirectories.set(runId, stateDirectory);
        const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: command, piRpcModel: "example/model",
          codexCommand: fakeCodexAppServer, runnerBinary: defaultCapabilityRunnerdBinary(), codexArgs: [], stateDirectory,
          lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
          providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
          prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: execution.binding.executionWorkspaceId!, runId,
            normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
          controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }) });
        transports.push(bundle);
        return bundle.transport;
      } });
    }
    const heartbeat = heartbeatService(runDb, { nativeSessionBackendFactory: execution => {
      const backend = driver(execution);
      return { descriptor: async () => (await backend).descriptor(),
        openSession: async input => {
          const session = await (await backend).openSession(input);
          sessions.set(execution.binding.runId, session);
          return session;
        },
        recoverSession: async (snapshot, options) => {
          const result = await (await backend).recoverSession!(snapshot, options);
          if (result.recovered && result.session) sessions.set(execution.binding.runId, result.session);
          return result;
        } };
    } });

    // What the controller of a deployment with several servers does for the runs it owns (index.ts): deliver their Stops.
    let delivering = false;
    const controller = options.routed ? setInterval(() => { if (delivering || !crossProcessWorkEnabled()) return; delivering = true;
      void (async () => { await deliverOwnedPersonStops(db, [...activeNativeExecutionRunIds], (await currentNativeControllerIdentity()).bootId,
        new AbortController().signal, heartbeat); })().finally(() => { delivering = false; }); }, 100) : undefined;
    /** The board's own routes, as the person who asks. */
    const as = (actor: { userId: string; companyId?: string; admin?: boolean }) => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        const company = actor.companyId ?? companyId;
        req.actor = { type: "board", source: "session", userId: actor.userId, companyIds: [company], isInstanceAdmin: actor.admin === true,
          memberships: [{ companyId: company, membershipRole: "owner", status: "active" }] } as never;
        next();
      });
      app.use("/api", issueRoutes(db, {} as never));
      app.use("/api", agentRoutes(db));
      app.use(errorHandler);
      return request(app);
    };

    const write = async (body: string, author = owner) => {
      const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: author, body }).returning();
      return heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user",
        requestedByActorId: author, payload: { issueId, commentId: message!.id, mutation: "comment" }, contextSnapshot: { issueId, taskId: issueId,
          commentId: message!.id, wakeCommentId: message!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    };
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
      .orderBy(asc(heartbeatRuns.createdAt));
    if (!options.firstRun) {
      await write(QUESTION_1);
      await heartbeat.drainActiveRunExecutions();
      expect((await runs()).map(run => run.status)).toEqual(["succeeded"]);
      await db.update(issues).set({ status: "in_progress", completedAt: null }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    }
    const started = write(QUESTION_2, options.secondBy === "other" ? other : owner);
    void started.catch(() => undefined);
    const events = (runId: string) => db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId))).orderBy(asc(heartbeatRunEvents.seq));
    const step = (name: string) => writeFile(join(pi, name), "");
    const reached = (name: string) => waitForCondition(`the made-up Pi to reach ${name}`, () => existsSync(join(pi, name)), 60_000);
    await reached(options.plan?.startsLate ? "turn-asked" : "command-started");
    const runId = (await runs()).at(-1)!.id;
    if (!options.plan?.startsLate) await waitForCondition("the first piece and the command saved", async () => {
      const saved = await events(runId);
      return JSON.stringify(saved.map(event => event.payload)).includes(FIRST) && saved.some(event => event.eventType === "tool.execution.started");
    }, 30_000);

    /** What the Runner reported, in its own order, from the control plane's journal of it. */
    const journal = (): { sourceSeq: number; eventType: string; payload: Record<string, unknown> }[] => {
      const state = JSON.parse(readFileSync(join(stateDirectories.get(runId)!, "control-plane", "control-plane-state.json"), "utf8")) as {
        committedEvents: { sourceSeq: number; eventType: string; envelope: { payload: { payload?: Record<string, unknown> } } }[] };
      return state.committedEvents.map(event => ({ sourceSeq: event.sourceSeq, eventType: event.eventType, payload: event.envelope.payload.payload ?? {} }));
    };
    const session = () => sessions.get(runId)!;
    /** The command ends, and its follow-up message arrives in full while the run waits for the database. */
    async function holdTheBurst() {
      slow.hold();
      await step("command-ends");
      await reached("burst-sent");
      const reported = () => journal().flatMap(event => event.eventType === "item.delta" ? [String(event.payload.text)] : []).join("");
      await waitForCondition("every piece of the burst in the control plane's journal", () => held(reported(), BURST).length === BURST.length, 30_000);
      let mapped = -1, unchanged = 0;
      await waitForCondition("the driver to have queued it", async () => {
        const cursor = Number((await session().snapshot()).cursor);
        unchanged = cursor === mapped ? unchanged + 1 : 0;
        mapped = cursor;
        return unchanged >= 5;
      }, 30_000);
      const saved = JSON.stringify((await events(runId)).map(event => event.payload));
      expect({ first: held(saved, [FIRST]).length, burst: held(saved, BURST).length }, "saved before the cancel").toEqual({ first: 1, burst: 0 });
    }
    const settled = async (id = runId) => {
      // The planned answer, if it was not cut off, now ends.
      await step("answer-ends");
      await waitForCondition("the run to end", async () => {
        const run = (await runs()).find(candidate => candidate.id === id);
        return run !== undefined && !["running", "queued"].includes(run.status);
      }, 60_000);
      await started;
      await heartbeat.drainActiveRunExecutions();
      return (await runs()).find(candidate => candidate.id === id)!;
    };

    /** The Pi sessions opened for this task, the cancelled run's first. */
    const opened = async () => (await readFile(join(pi, "opened.jsonl"), "utf8")).trimEnd().split("\n")
      .map(line => JSON.parse(line) as { method: string; sessionFile: string });
    /** What a person or a replay is given, and the three stores behind it. */
    async function stores(id = runId) {
      const run = (await runs()).find(candidate => candidate.id === id)!;
      const text = (event: { eventType?: string; payload?: { text?: unknown; kind?: unknown } } | undefined) =>
        event?.eventType === "item.delta" && typeof event.payload?.text === "string" ? event.payload.text : "";
      const database = (await events(id)).map(row => text((row.payload as { prpEvent?: never } | null)?.prpEvent)).join("");
      // Cold: a new store with no writer, over a new client.
      const cold = createObjectRunLogStore({ provider: createS3StorageProvider({ endpoint: objectEndpoint, bucket: "maintenance-test",
        region: "us-east-1", forcePathStyle: true }), keyPrefix: "run-logs", assertWriterAuthority: async () => undefined });
      expect(run.logStore).toBe("s3_segments");
      const raw = (await cold.read({ store: "s3_segments", logRef: run.logRef! }, { limitBytes: 4 * 1024 * 1024 })).content;
      const runLog = raw.trimEnd().split("\n").map(line => {
        try { return text((JSON.parse((JSON.parse(line) as { chunk: string }).chunk) as { event?: never }).event); } catch { return ""; }
      }).join("");
      const file = (await readFile((await opened())[0]!.sessionFile, "utf8")).trimEnd().split("\n")
        .map(line => JSON.parse(line) as { type: string; message?: { role: string; stopReason?: string; content: { type: string; text?: string }[] } });
      const assistant = file.flatMap(entry => entry.message?.role === "assistant" ? [entry.message] : []);
      const piFile = assistant.map(message => message.content.map(part => part.text ?? "").join("")).join("");
      const person = as({ userId: owner });
      const publicEvents = await person.get(`/api/heartbeat-runs/${id}/events`).query({ afterSeq: 0, limit: 1000 });
      const publicLog = await person.get(`/api/heartbeat-runs/${id}/log`).query({ limitBytes: 4 * 1024 * 1024 });
      expect([publicEvents.status, publicLog.status]).toEqual([200, 200]);
      const shown = JSON.stringify(publicEvents.body) + JSON.stringify(publicLog.body);
      return { database, runLog, raw, piFile, stopReasons: assistant.map(message => message.stopReason), shown };
    }
    /** What Pi wrote in its n-th turn, from its own session file. */
    const readTurn = async (turn: number) => (await readFile((await opened())[0]!.sessionFile, "utf8")).split('"role":"user"')[turn]!.split("\n")
      .flatMap(line => { try { const { message } = JSON.parse(line) as { message?: { role: string; content: { text?: string }[] } };
        return message?.role === "assistant" ? message.content.map(part => part.text ?? "") : []; } catch { return []; } }).join("");
    /** What Paperclip gave Pi at the start of each turn. */
    const prompts = async () => (await readFile(join(pi, "prompts.jsonl"), "utf8")).trimEnd().split("\n").map(line => JSON.parse(line) as string);
    const interrupts = async () => existsSync(join(pi, "interrupts")) ? (await readFile(join(pi, "interrupts"), "utf8")).trimEnd().split("\n") : [];
    /** The Runner daemon above the made-up Pi dies, and Pi with it. */
    async function killRunner() {
      let pid = Number(await readFile(join(pi, "runner-pid"), "utf8"));
      while (!readFileSync(`/proc/${pid}/cmdline`, "utf8").includes("paperclip-runnerd")) pid = Number(readFileSync(`/proc/${pid}/stat`, "utf8").split(") ")[1]!.split(" ")[1]);
      process.kill(pid, "SIGKILL");
    }
    async function finish() {
      clearInterval(controller);
      slow.release();
      for (const name of ["turn-starts", "command-ends", "answer-ends"]) await step(name);
      await started.catch(() => undefined);
      await heartbeat.drainActiveRunExecutions();
      for (const bundle of transports) await bundle.transport.close().catch(() => undefined);
      await runDb.$client.end({ timeout: 1 });
      await slow.close();
    }
    return { db, companyId, agentId, issueId, owner, other, runId, pi, runs, write, heartbeat, opened, as, step, reached, slow, journal, holdTheBurst, settled,
      events, stores, readTurn, prompts, interrupts, killRunner, finish };
  }
  type Task = Awaited<ReturnType<typeof startRun>>;
  const ALL = [FIRST, ...BURST, ...LATE];
  const STEERS = ["Use the made-up blue one.", "And the made-up round one."];

  /** The task at rest: `count` runs, all ended, and no other one within two seconds. The server's periodic pass runs meanwhile. */
  async function atRest(t: Task, count: number, timeoutMs = 60_000) {
    let since = 0, passed = Date.now();
    await waitForCondition(`${count} runs, all ended`, async () => {
      if (Date.now() - passed > 2_000) { passed = Date.now(); await t.heartbeat.resumeQueuedRuns(); }
      const runs = await t.runs();
      if (runs.length < count || runs.some(run => ["running", "queued", "scheduled_retry"].includes(run.status))) { since = 0; return false; }
      return Date.now() - (since ||= Date.now()) > 2_000;
    }, timeoutMs);
    const runs = await t.runs();
    expect(runs).toHaveLength(count);
    return runs;
  }
  async function post(t: Task, body: string, userId = t.owner) {
    const posted = await t.as({ userId }).post(`/api/issues/${t.issueId}/comments`).send({ body, clientRequestId: randomUUID() });
    expect(posted.status, JSON.stringify(posted.body)).toBe(201);
    return posted.body as { id: string };
  }
  /** The person writes while the agent works, and the message is steered into the turn. */
  async function steer(t: Task, body: string, userId = t.owner) {
    const { id } = await post(t, body, userId);
    await waitForCondition("the steer to be acknowledged", async () =>
      Boolean(((await t.runs()).find(run => run.id === t.runId)!.resultJson?.queuedSteeringAcknowledgements as Record<string, unknown> | undefined)?.[id]), 30_000);
    return id;
  }
  type Queue = { queueId: string; revision: string; targetRunId: string; entries: { comment: { id: string; updatedAt: string } }[] };
  /** Interrupt, by the route the page uses: in a chat it names the message, in a task the queue. */
  async function press(t: Task, options: { userId?: string; message?: string; first?: () => Promise<void> } = {}) {
    const person = t.as({ userId: options.userId ?? t.owner });
    let queue!: Queue;
    await waitForCondition("the message queued behind the run", async () => {
      queue = (await person.get(`/api/issues/${t.issueId}/queued-comments`)).body as Queue;
      return Boolean(queue.queueId) && queue.targetRunId === t.runId;
    }, 20_000);
    await options.first?.();
    const named = queue.entries.find(entry => entry.comment.id === options.message)?.comment;
    const answer = await person.post(`/api/issues/${t.issueId}/queued-comments/interrupt`).send({ queueId: queue.queueId, revision: queue.revision,
      ...(named ? { target: { commentId: named.id, revision: named.updatedAt, targetRunId: queue.targetRunId } } : { targetRunId: queue.targetRunId }) });
    expect(answer.status, JSON.stringify(answer.body)).toBe(200);
    return queue.queueId;
  }
  async function answerStreams(t: Task) { await t.step("command-ends"); await t.reached("burst-sent"); }
  /** The person queues a message behind the run and interrupts the run to send it. */
  async function interrupt(t: Task, userId = t.owner, chat = false) {
    const message = await post(t, NEXT_MESSAGE, userId);
    return press(t, { userId, ...(chat ? { message: message.id } : {}) });
  }
  const interrupted = (t: Task, runs: Awaited<ReturnType<Task["runs"]>>) => runs.find(run => run.id === t.runId)!;
  const promptsWith = async (t: Task, text: string) => (await t.prompts()).filter(prompt => prompt.includes(text)).length;
  /** Whether the task's last run went on in the session of the interrupted one. */
  async function sessionKept(t: Task) {
    const opened = await t.opened(), last = opened.at(-1)!;
    return last.method === "thread/resume" && last.sessionFile === opened.at(-2)!.sessionFile;
  }
  /** What the person's Stop shows, too: every byte until Pi cut the message, and the mark that says so. */
  async function expectAllShownAsCutOff(t: Task) {
    const found = await t.stores(), seen = held(found.shown, ALL);
    expect(ALL.filter(value => !seen.includes(value)),
      `${bytes(ALL) - bytes(seen)} of the ${bytes(ALL)} bytes the agent wrote are not shown to the person`).toEqual([]);
    for (const text of [found.database, found.runLog]) expect(text).toBe(ALL.join(""));
    // The page draws "Stopped after ..." from the run's mark, and the saved answer ends with the same word.
    expect(interrupted(t, await t.runs())).toMatchObject({ status: "succeeded", errorCode: null, resultJson: { personStop: { requestedAt: expect.any(String) } } });
    const answers = await t.db.select().from(issueComments).where(and(eq(issueComments.companyId, t.companyId), eq(issueComments.createdByRunId, t.runId)));
    expect(answers.map(answer => answer.body.trimEnd().endsWith("Stopped."))).toEqual([true]);
  }

  /** What the agent had written before its run was cancelled stays in sight; Pi's text from after the cancel is in no store of Paperclip's. */
  async function expectWrittenShown(t: Task) {
    const found = await t.stores();
    for (const text of [found.database, found.runLog]) expect(text).toBe([FIRST, ...BURST].join(""));
    expect(held(found.shown, ALL)).toEqual([FIRST, ...BURST]);
  }

  partIt.each([
    ["in a task, on a slow database", { slow: true }], ["in the task's first run", { firstRun: true, slow: true }], ["in a chat", { chat: true }],
    ["by another person", { by: "other" }], ["when another server's controller owns the run", { routed: true }],
    ["by another person than the one who wrote it", { by: "other", wrote: "owner" }], ["by the first person, on another's message", { wrote: "other", routed: true }],
  ] as [string, { slow?: boolean; firstRun?: boolean; chat?: boolean; by?: "other"; wrote?: "owner" | "other"; routed?: boolean }][])(
    "%s: all the text stays in sight, the message goes out once, and the conversation goes on", async (_name, how) => {
      const t = await startRun({ ...how, plan: { refuses: NEXT_MESSAGE } });
      try {
        const by = how.by ? t.other : t.owner, message = await post(t, NEXT_MESSAGE, how.wrote ? t[how.wrote] : by);
        if (how.slow) { await t.holdTheBurst(); void t.reached("interrupts").then(() => t.slow.release()); }
        else await answerStreams(t);
        if (how.routed) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
        await press(t, { userId: by, ...(how.chat ? { message: message.id } : {}) });
        vi.unstubAllEnvs();
        // The hand-over is work in progress on the page, never a stopped or failed task.
        const states = new Set<string>();
        await waitForCondition("the next run", async () => {
          const { interruption } = (await t.as({ userId: t.owner }).get(`/api/issues/${t.issueId}`)).body as { interruption: { state: string } | null };
          if ((await t.runs()).at(-1)!.id === t.runId) states.add(String(interruption?.state));
          return (await t.runs()).at(-1)!.id !== t.runId;
        }, 30_000);
        expect([...states]).toEqual(["working"]);
        const runs = await atRest(t, how.firstRun ? 2 : 3);
        expect(await t.interrupts()).toEqual(["person_stop"]);
        await expectAllShownAsCutOff(t);
        // The run says that a message interrupted it, and which queue. That is no Stop: it holds nothing back and waits for nobody.
        const { resultJson } = interrupted(t, runs);
        expect(resultJson).toMatchObject({ operatorInterrupted: true, interruptionSource: "issue_comment_interrupt", interruptedIssueId: t.issueId,
          interruptedByActorId: by, queuedCommentInterruptQueueId: expect.any(String) });
        expect(personStopOutcome(resultJson)).toBeNull();
        expect(effectivePersonStopPresses({ id: t.runId, resultJson })).toEqual([]);
        expect(await promptsWith(t, NEXT_MESSAGE)).toBe(1);
        // It runs with the access of whoever pressed, also when somebody else wrote the message.
        expect(runs.at(-1)).toMatchObject({ status: "succeeded", responsibleUserId: by });
        const acts = await t.db.select().from(runIdentityContexts).where(and(eq(runIdentityContexts.companyId, t.companyId), eq(runIdentityContexts.runId, runs.at(-1)!.id)));
        expect(acts.map(act => [act.responsibleUserId, act.cause])).toEqual([[by, "queued_comment_interrupt"], [by, "queued_comment_interrupt"]]);
        expect(await sessionKept(t)).toBe(true);
      } finally { vi.unstubAllEnvs(); await t.finish(); }
    }, 240_000);

  partIt("ten interrupts at normal speed lose no byte, and each message goes out once", async () => {
    const pace = Array.from({ length: 200 }, (_, index) => piece(`stream-${String(index + 1).padStart(3, "0")}`));
    const t = await startRun({ firstRun: true, plan: { everyTurn: true, paceMs: 100, burst: pace, refuses: NEXT_MESSAGE } });
    try {
      let runId = t.runId;
      for (let press = 1; press <= 10; press++) {
        // Each answer streams a little longer, so each press falls at another point of it.
        await waitForCondition("the stream under way", async () => (await t.stores(runId).catch(() => null))?.database.length! >= (5 + press) * PIECE_BYTES, 30_000);
        const message = await post(t, `${NEXT_MESSAGE} Number ${press}.`);
        await new Promise(resolve => setTimeout(resolve, press * 9));
        const person = t.as({ userId: t.owner });
        let queue!: Queue;
        await waitForCondition("the message queued", async () => {
          queue = (await person.get(`/api/issues/${t.issueId}/queued-comments`)).body as Queue; return queue.targetRunId === runId && Boolean(queue.queueId); }, 20_000);
        expect(queue.entries.map(entry => entry.comment.id)).toEqual([message.id]);
        expect((await person.post(`/api/issues/${t.issueId}/queued-comments/interrupt`)
          .send({ queueId: queue.queueId, revision: queue.revision, targetRunId: runId })).status).toBe(200);
        await waitForCondition("the next run", async () => (await t.runs()).at(-1)!.id !== runId, 30_000);
        const written = (await t.readTurn(press)), found = await t.stores(runId);
        console.info(`TEN ${JSON.stringify({ press: press, writtenByPi: written.length, database: found.database.length, runLog: found.runLog.length })}`);
        expect(found.database).toBe(written);
        expect(found.runLog).toBe(written);
        runId = (await t.runs()).at(-1)!.id;
      }
      await waitForCondition("the tenth message's turn", async () => await promptsWith(t, "Number 10.") > 0, 30_000);
      for (let press = 1; press <= 10; press++) expect(await promptsWith(t, `Number ${press}.`)).toBe(1);
      expect((await t.opened()).slice(1).every(open => open.method === "thread/resume")).toBe(true);
    } finally { await t.finish(); }
  }, 400_000);

  // A Stop at this moment holds for the turn. An Interrupt waits for it too, for a limited time.
  partIt.each([
    ["its start is not saved yet, another server's controller owns the run", { routed: true, saveWaits: true }],
    ["Pi starts it late, another server's controller owns the run", { routed: true }], ["Pi starts it late", {}],
  ] as [string, { routed?: boolean; saveWaits?: boolean }][])("an Interrupt while the turn is starting ends that turn as a Stop does, also when pressed twice: %s", async (_name, how) => {
    const t = await startRun({ routed: how.routed, plan: { refuses: NEXT_MESSAGE, startsLate: true, stopEndsAfterMs: 1_500 } });
    try {
      if (how.saveWaits) { t.slow.hold(); await t.step("turn-starts"); await t.reached("command-started"); }
      await t.step("command-ends");
      if (how.routed) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
      const pressed = interrupt(t);
      await new Promise(resolve => setTimeout(resolve, 750));
      const again = press(t);
      await new Promise(resolve => setTimeout(resolve, 750));
      expect((await t.events(t.runId)).filter(event => event.eventType.startsWith("turn.") && event.eventType !== "turn.submitted")).toEqual([]);
      if (how.saveWaits) t.slow.release(); else await t.step("turn-starts");
      await Promise.all([pressed, again]);
      vi.unstubAllEnvs();
      await atRest(t, 3);
      expect(await t.interrupts()).toEqual(["person_stop"]);
      await expectAllShownAsCutOff(t);
      expect(await promptsWith(t, NEXT_MESSAGE)).toBe(1);
      expect(await sessionKept(t)).toBe(true);
    } finally { vi.unstubAllEnvs(); await t.finish(); }
  }, 240_000);

  partIt.each([["", {}], [", also when another server's controller owns the run", { routed: true }]] as [string, { routed?: boolean }][])(
    "a turn that has not started 10 s after the Interrupt is cancelled, and the message goes out once%s", async (_name, how) => {
      const t = await startRun({ ...how, plan: { refuses: NEXT_MESSAGE, startsLate: true } });
      try {
        if (how.routed) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
        const at = Date.now(), pressed = interrupt(t);
        const cancelled = async () => Boolean(interrupted(t, await t.runs()).resultJson?.executionCancellation);
        await waitForCondition("the run's cancellation", cancelled, 20_000);
        const waited = Date.now() - at;
        await t.step("turn-starts");
        await t.step("command-ends");
        await pressed;
        vi.unstubAllEnvs();
        expect(waited).toBeGreaterThanOrEqual(10_000);
        const runs = await atRest(t, 3, 90_000);
        expect(await t.interrupts()).not.toContain("person_stop");
        expect(interrupted(t, runs)).toMatchObject({ status: "cancelled", errorCode: "operator_interrupted" });
        expect(await promptsWith(t, NEXT_MESSAGE)).toBe(1);
      } finally { vi.unstubAllEnvs(); await t.finish(); }
    }, 240_000);

  partIt.each([["in a task", {}], ["in a task, the first by another person", { first: "other" }], ["in a chat", { chat: true }]] as [string, { first?: "other"; chat?: boolean }][])(
    "%s: steers the agent had not used go out with the queued message, in the order they were written", async (_name, how) => {
      const t = await startRun({ chat: how.chat, plan: { refuses: NEXT_MESSAGE } });
      try {
        await answerStreams(t);
        const steered = [await steer(t, STEERS[0]!, how.first ? t.other : t.owner), await steer(t, STEERS[1]!)];
        await interrupt(t, t.owner, how.chat);
        const runs = await atRest(t, 3);
        expect((runs.at(-1)!.contextSnapshot as { wakeCommentIds: string[] }).wakeCommentIds.slice(0, 2)).toEqual(steered);
        const prompt = (await t.prompts()).at(-1)!, at = [...STEERS, NEXT_MESSAGE].map(text => prompt.indexOf(text));
        expect(at.every(position => position >= 0)).toBe(true);
        expect(at).toEqual([...at].sort((a, b) => a - b));
        // Nothing went back to the input box, and nobody's words became another person's.
        expect(interrupted(t, runs).resultJson?.personStop).toMatchObject({ sendsQueue: { queueId: expect.any(String) } });
        expect((interrupted(t, runs).resultJson?.personStop as { returned?: unknown }).returned ?? []).toEqual([]);
        const [first] = await t.db.select().from(issueComments).where(and(eq(issueComments.companyId, t.companyId), eq(issueComments.id, steered[0]!)));
        expect(first!.authorUserId).toBe(how.first ? t.other : t.owner);
      } finally { await t.finish(); }
    }, 240_000);

  partIt("a steer the agent had already taken in is not sent again", async () => {
    const t = await startRun({ plan: { refuses: NEXT_MESSAGE } });
    try {
      const used = await steer(t, STEERS[0]!);
      await answerStreams(t);
      const unused = await steer(t, STEERS[1]!);
      await interrupt(t);
      const runs = await atRest(t, 3), sent = (runs.at(-1)!.contextSnapshot as { wakeCommentIds: string[] }).wakeCommentIds;
      expect(sent).toHaveLength(2);
      expect(sent).toContain(unused);
      expect(sent).not.toContain(used);
    } finally { await t.finish(); }
  }, 240_000);

  partIt.each([["", {}], [", while the turn is still starting", { starting: true }],
    [", while the turn is still starting, another server's controller owns the run", { starting: true, routed: true }],
  ] as [string, { starting?: boolean; routed?: boolean }][])(
    "a Stop after the Interrupt takes the messages back: they return to the input box and no run starts%s", async (_name, { starting, routed }) => {
      const t = await startRun({ routed, plan: { refuses: NEXT_MESSAGE, stopEndsAfterMs: 3_000, startsLate: starting } });
      try {
        const steered: string[] = [];
        if (!starting) { await answerStreams(t); steered.push(await steer(t, STEERS[0]!)); }
        if (routed) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
        const message = await post(t, NEXT_MESSAGE), pressed = press(t);
        if (starting) await new Promise(resolve => setTimeout(resolve, 1_000)); else await pressed;
        expect((await t.as({ userId: t.owner }).post(`/api/heartbeat-runs/${t.runId}/cancel`).send({})).status).toBe(starting ? 202 : 200);
        for (const name of ["turn-starts", "command-ends"]) await t.step(name);
        await pressed;
        vi.unstubAllEnvs();
        const runs = await atRest(t, 2);
        // Pi is asked once. A second time would empty its list of the messages it hands back.
        expect(await t.interrupts()).toEqual(["person_stop"]);
        const result = interrupted(t, runs).resultJson!;
        expect((result.personStop as { returned: string[] }).returned).toEqual([...steered, message.id]);
        // The run is a stopped one again, for every reader.
        expect(personStopOutcome(result)).toBe("confirmed");
        expect(Object.keys({ ...result, ...result.personStop as object }).filter(key => /interruptionSource|operatorInterrupted|queuedCommentInterrupt|sendsQueue|replaces/.test(key))).toEqual([]);
      } finally { vi.unstubAllEnvs(); await t.finish(); }
    }, 240_000);

  partIt.each([
    ["the turn ends", {}, false], ["the turn ends, another server's controller owns the run", { routed: true }, false],
    ["the turn does not end", {}, true], ["the turn does not end, another server's controller owns the run", { routed: true }, true],
  ] as [string, { routed?: boolean }, boolean][])("an Interrupt after a Stop sends the message written since, once: %s", async (_name, how, hangs) => {
    const t = await startRun({ ...how, plan: { refuses: NEXT_MESSAGE, ...(hangs ? { endsOnCancel: true } : { stopEndsAfterMs: 4_000 }) } });
    try {
      await answerStreams(t);
      if (how.routed) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
      expect((await t.as({ userId: t.owner }).post(`/api/heartbeat-runs/${t.runId}/cancel`).send({})).status).toBe(200);
      await interrupt(t);
      vi.unstubAllEnvs();
      const runs = await atRest(t, 3, 90_000);
      expect(interrupted(t, runs)).toMatchObject({ status: "succeeded", errorCode: null });
      expect(interrupted(t, runs).resultJson).toMatchObject({ operatorInterrupted: true, interruptionSource: "issue_comment_interrupt", queuedCommentInterruptQueueId: expect.any(String) });
      // A turn that does not end is ended by its Runner. Pi has cut nothing off then, so there is no text of its own from after the press.
      await (hangs ? expectWrittenShown(t) : expectAllShownAsCutOff(t));
      expect(await t.interrupts()).toEqual(["person_stop"]);
      expect(await promptsWith(t, NEXT_MESSAGE)).toBe(1);
      expect(await sessionKept(t)).toBe(true);
    } finally { vi.unstubAllEnvs(); await t.finish(); }
  }, 240_000);

  // A Stop names no time to its Runner, and an older Runner ignores the time that an Interrupt names. In both the server's own 30 s are what is left.
  partIt("a turn that has not ended 30 s after a Stop is cancelled at the next Interrupt, and the message goes out once", async () => {
    const t = await startRun({ plan: { refuses: NEXT_MESSAGE, endsOnCancel: true } });
    try {
      await answerStreams(t);
      const overdue = (secondsAgo: number, targetRunId = t.runId) => overdueInterrupt(t.db, { companyId: t.companyId, issueId: t.issueId, runId: t.runId, queueId: "made-up-queue",
        interrupt: { targetRunId, actorId: t.owner, requestedAt: new Date(Date.now() - secondsAgo * 1_000).toISOString() } });
      expect((await t.as({ userId: t.owner }).post(`/api/heartbeat-runs/${t.runId}/cancel`).send({})).status).toBe(200);
      expect(await overdue(0)).toBeNull();
      // As if the Stop had been pressed 40 s ago. The 30 s never count from before the first thing that this server has heard from the run's Runner.
      await t.db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{personStop,requestedAt}', to_jsonb((now() - interval '40 seconds')::text))` })
        .where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.id, t.runId)));
      await waitForCondition("30 s since the run's first event", async () => Date.now() - (await t.events(t.runId))[0]!.createdAt.getTime() > 45_000, 60_000);
      expect(await overdue(40)).toMatchObject({ errorCode: "operator_interrupted", resultJson: { queuedCommentInterruptQueueId: "made-up-queue" } });
      // Not for an Interrupt of another run, and never for a run whose result is accepted.
      expect(await overdue(40, randomUUID())).toBeNull();
      const mine = and(eq(nativeRunFinalizations.companyId, t.companyId), eq(nativeRunFinalizations.runId, t.runId));
      const [earlier] = await t.db.select().from(nativeRunResults).where(and(eq(nativeRunResults.companyId, t.companyId), eq(nativeRunResults.issueId, t.issueId))).limit(1);
      const [run] = await t.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.id, t.runId)));
      const [result] = await t.db.insert(nativeRunResults).values({ ...earlier!, id: randomUUID(), runId: t.runId,
        completionContractId: run!.completionContractId! }).returning();
      await t.db.update(nativeRunFinalizations).set({ resultId: result!.id }).where(mine);
      expect(await overdue(40)).toBeNull();
      await t.db.update(nativeRunFinalizations).set({ resultId: null }).where(mine);
      await t.db.delete(nativeRunResults).where(and(eq(nativeRunResults.companyId, t.companyId), eq(nativeRunResults.id, result!.id)));
      await interrupt(t);
      const runs = await atRest(t, 3, 90_000);
      expect(interrupted(t, runs)).toMatchObject({ status: "cancelled", errorCode: "operator_interrupted" });
      await expectWrittenShown(t);
      expect(await promptsWith(t, NEXT_MESSAGE)).toBe(1);
      // The run had to be cancelled: the conversation starts over, as before.
      expect(await sessionKept(t)).toBe(false);
    } finally { await t.finish(); }
  }, 240_000);

  // After a change of settings a conversation goes on only for the person its newest run acted for, an interrupted run included.
  partIt.each([
    ["one person's turn, another's is broken off", { secondBy: "other" }, { stopEndsAfterMs: 1_500 }],
    ["one person's turn, another's is broken off, Pi refuses the Stop", { secondBy: "other" }, { refusesStop: true }],
    ["another person steered into the turn that is broken off", {}, { stopEndsAfterMs: 1_500 }],
    ["another person steered into the turn that is broken off, Pi refuses the Stop", {}, { refusesStop: true }],
  ] as [string, { secondBy?: "other" }, Record<string, unknown>][])(
    "%s, a setting changes, the first person writes: a new conversation", async (_name, how, plan) => {
      const t = await startRun({ ...how, plan: { refuses: NEXT_MESSAGE, ...plan } });
      try {
        if (!how.secondBy) await steer(t, STEERS[0]!, t.other);
        await answerStreams(t);
        const changed = t.reached("interrupts").then(() => t.db.update(agents).set({ adapterConfig:
          sql`${agents.adapterConfig} || '{"env":{"MADE_UP":{"type":"plain","value":"two"}}}'::jsonb` }).where(and(eq(agents.companyId, t.companyId), eq(agents.id, t.agentId))));
        await interrupt(t);
        await changed;
        const runs = await atRest(t, 3);
        // A steered run acts for whoever steered last.
        expect(runs.map(run => run.responsibleUserId)).toEqual([t.owner, t.other, t.owner]);
        const opened = await t.opened();
        expect(opened.map(open => open.method)).toEqual(["thread/start", "thread/resume", "thread/start"]);
        // The new session holds nothing of it. What the agent posted on the task stays there for everyone who can read the task.
        expect(opened.at(-1)!.sessionFile).not.toBe(opened.at(-2)!.sessionFile);
        expect(await promptsWith(t, NEXT_MESSAGE)).toBe(1);
      } finally { await t.finish(); }
    }, 240_000);

  partIt.each([["", {}], [", also when another server's controller owns the run", { routed: true }]] as [string, { routed?: boolean }][])(
    "Pi refuses the Stop: the run is cancelled and the message still goes out once%s", async (_name, how) => {
      const t = await startRun({ ...how, plan: { refuses: NEXT_MESSAGE, refusesStop: true } });
      try {
        await answerStreams(t);
        await post(t, NEXT_MESSAGE);
        if (how.routed) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
        await press(t);
        vi.unstubAllEnvs();
        const runs = await atRest(t, 3);
        expect(await t.interrupts()).toEqual(["person_stop", "Interrupted to send queued messages"]);
        expect(interrupted(t, runs)).toMatchObject({ status: "cancelled", errorCode: "operator_interrupted" });
        expect(await promptsWith(t, NEXT_MESSAGE)).toBe(1);
        // The run had to be cancelled: the conversation starts over, as before.
        expect(await sessionKept(t)).toBe(false);
      } finally { vi.unstubAllEnvs(); await t.finish(); }
    }, 240_000);

  partIt("a turn that takes 20 s to end keeps its text and its conversation, also when the person presses again", async () => {
    const t = await startRun({ plan: { refuses: NEXT_MESSAGE, stopEndsAfterMs: 20_000 } });
    try {
      await answerStreams(t);
      await interrupt(t);
      await new Promise(resolve => setTimeout(resolve, 1_000));
      await press(t);
      await atRest(t, 3, 90_000);
      expect(await t.interrupts()).toEqual(["person_stop"]);
      await expectAllShownAsCutOff(t);
      expect(await promptsWith(t, NEXT_MESSAGE)).toBe(1);
      expect(await sessionKept(t)).toBe(true);
    } finally { await t.finish(); }
  }, 300_000);

  partIt("a turn that does not end is ended by its Runner 26 s after the first press: the text and the conversation stay, and the message goes out once", async () => {
    const t = await startRun({ plan: { refuses: NEXT_MESSAGE, endsOnCancel: true } });
    try {
      await answerStreams(t);
      const at = Date.now();
      await interrupt(t);
      await new Promise(resolve => setTimeout(resolve, 5_000)); // test-budget:allow-sleep: the 26 s must count from the first press, so the second comes clearly later
      await press(t);
      const runs = await atRest(t, 3, 90_000);
      const ended = t.journal().find(event => event.eventType === "turn.completed"), saved = (await t.events(t.runId)).find(event => event.eventType === "turn.completed");
      expect(ended?.payload).toMatchObject({ status: "completed" });
      const took = Date.parse((saved!.payload as { prpEvent: { emittedAt: string } }).prpEvent.emittedAt) - at;
      expect(took).toBeGreaterThan(25_000);
      expect(took).toBeLessThan(30_000);
      expect(interrupted(t, runs)).toMatchObject({ status: "succeeded", errorCode: null });
      expect(await t.interrupts()).toEqual(["person_stop"]);
      await expectWrittenShown(t);
      expect(await promptsWith(t, NEXT_MESSAGE)).toBe(1);
      expect(await sessionKept(t)).toBe(true);
    } finally { await t.finish(); }
  }, 300_000);

  partIt("a turn that does not end: steers the agent had not used go out with the queued message", async () => {
    const t = await startRun({ plan: { refuses: NEXT_MESSAGE, endsOnCancel: true } });
    try {
      await answerStreams(t);
      const steered = await steer(t, STEERS[0]!);
      await interrupt(t);
      const runs = await atRest(t, 3, 90_000);
      expect((runs.at(-1)!.contextSnapshot as { wakeCommentIds: string[] }).wakeCommentIds[0]).toBe(steered);
      const prompt = (await t.prompts()).at(-1)!;
      expect(prompt.indexOf(STEERS[0]!)).toBeGreaterThanOrEqual(0);
      expect(prompt.indexOf(STEERS[0]!)).toBeLessThan(prompt.indexOf(NEXT_MESSAGE));
      expect(await sessionKept(t)).toBe(true);
    } finally { await t.finish(); }
  }, 240_000);

  partIt("a turn that does not end, then a Stop: the steer the agent had not used and the message both go back to the input box", async () => {
    const t = await startRun({ plan: { refuses: NEXT_MESSAGE, endsOnCancel: true } });
    try {
      await answerStreams(t);
      const steered = await steer(t, STEERS[0]!), message = await post(t, NEXT_MESSAGE);
      await press(t);
      expect((await t.as({ userId: t.owner }).post(`/api/heartbeat-runs/${t.runId}/cancel`).send({})).status).toBe(200);
      const result = interrupted(t, await atRest(t, 2, 60_000)).resultJson!;
      expect((result.personStop as { returned: string[] }).returned).toEqual([steered, message.id]);
      expect(await promptsWith(t, NEXT_MESSAGE)).toBe(0);
    } finally { await t.finish(); }
  }, 240_000);

  // The server takes a run up again 30 s after its Runner died, on the same turn. Nobody could carry out a cancel meanwhile, and the message would wait for good.
  partIt.each([
    ["before the press", -1_000, {}], ["at the press", 0, {}], ["right after the press", 300, {}], ["while the turn should end", 5_000, {}],
    ["at the press, another server's controller owns the run", 0, { routed: true }], ["while the turn should end, another server's controller owns the run", 5_000, { routed: true }],
  ] as [string, number, { routed?: boolean }][])("the Runner dies %s: no pass cancels the run, and the message goes out once", async (_name, delay, how) => {
    const t = await startRun({ ...how, plan: { refuses: NEXT_MESSAGE, endsOnCancel: true } });
    const watched: unknown[] = [];
    let watch: ReturnType<typeof setInterval> | undefined;
    try {
      await answerStreams(t);
      await post(t, NEXT_MESSAGE);
      if (how.routed) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
      const pressed = press(t, delay < 0 ? { first: async () => { await t.killRunner(); await new Promise(resolve => setTimeout(resolve, -delay)); } } : {});
      if (delay >= 0) { await new Promise(resolve => setTimeout(resolve, delay)); await t.killRunner(); }
      const queueId = await pressed;
      await waitForCondition("the turn to have ended with its Runner", async () => (await t.events(t.runId)).some(event => event.eventType === "turn.failed"), 30_000);
      // From here on every look at a press of long ago must leave the run alone. It is looked at far more often than a pass comes round.
      let looking = false;
      watch = setInterval(() => { if (looking) return; looking = true;
        void overdueInterrupt(t.db, { companyId: t.companyId, issueId: t.issueId, runId: t.runId, queueId, interrupt: { targetRunId: t.runId, actorId: t.owner,
          requestedAt: new Date(Date.now() - 120_000).toISOString() } }).then(found => { if (found) watched.push(found); }).finally(() => { looking = false; }); }, 20);
      const runs = await atRest(t, 3, 150_000);
      expect(watched).toEqual([]);
      // A Runner that had the interrupt before it died left it to the next one, which ends the turn as at a Stop. Without it the run fails.
      const ended = interrupted(t, runs).status === "succeeded";
      if (delay >= 1_000) expect(ended).toBe(true);
      if (delay < 0) expect(ended).toBe(false);
      if (ended) expect(await sessionKept(t)).toBe(true);
      // A retry can lose the race to the queue even if the failed run forgot the click.
      // Check the durable identity used for admission, not just the winning prompt.
      expect(interrupted(t, runs)).toMatchObject({
        status: ended ? "succeeded" : "failed",
        resultJson: {
          operatorInterrupted: true, interruptionSource: "issue_comment_interrupt", interruptedIssueId: t.issueId,
          interruptedByActorType: "user", interruptedByActorId: t.owner, queuedCommentInterruptQueueId: queueId,
        },
      });
      // The message is the next work. The retry that the server owes a failed run would send it a second time, so it is taken back.
      expect(await personStoppedRun(t.db, { companyId: t.companyId, id: t.runId })).toBe(true);
      expect(runs.map(run => run.contextSnapshot?.wakeReason)).toEqual(Array(3).fill("issue_commented"));
      expect(await promptsWith(t, NEXT_MESSAGE)).toBe(1);
      expect(held((await t.stores()).shown, [FIRST, ...BURST])).toEqual([FIRST, ...BURST]);
    } finally { clearInterval(watch); vi.unstubAllEnvs(); await t.finish(); }
  }, 300_000);

  // The person can change their mind while the fallen run waits to be taken up. No later pass may send what the Stop took back.
  partIt.each([["at the press", 0], ["before the press", 3_000]] as [string, number][])(
    "the Runner dies %s, then a Stop: the message goes back to the person, and no run starts for it", async (_name, before) => {
      const t = await startRun({ plan: { refuses: NEXT_MESSAGE, endsOnCancel: true } });
      try {
        await answerStreams(t);
        const message = await post(t, NEXT_MESSAGE);
        const fallen = () => waitForCondition("the fallen run", async () => interrupted(t, await t.runs()).status === "failed", 30_000);
        await press(t, { first: async () => { await t.killRunner(); if (before) await fallen(); } });
        await fallen();
        expect(interrupted(t, await t.runs()).resultJson).toMatchObject({ interruptionSource: "issue_comment_interrupt", queuedCommentInterruptQueueId: expect.any(String) });
        const stopped = await t.as({ userId: t.owner }).post(`/api/heartbeat-runs/${t.runId}/cancel`).send({});
        expect(stopped.status, JSON.stringify(stopped.body)).toBe(200);
        // Older than the 30 s after which every saved Interrupt is looked at again.
        await t.db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 60_000) }).where(and(eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.agentId, t.agentId)));
        const result = interrupted(t, await atRest(t, 2, 60_000)).resultJson!;
        expect(await promptsWith(t, NEXT_MESSAGE)).toBe(0);
        expect((result.personStop as { returned?: string[] }).returned).toEqual([message.id]);
        expect(result.interruptionSource).toBeUndefined();
      } finally { await t.finish(); }
    }, 300_000);

  // The other half: the run is being cancelled, because Pi refused the Stop, when its Runner dies. The cancel must still come to its end.
  partIt.each([["", {}], [", another server's controller owns the run", { routed: true }]] as [string, { routed?: boolean }][])(
    "the Runner dies while the run is cancelled after a refused Stop: the message still goes out once%s", async (_name, how) => {
      const t = await startRun({ ...how, plan: { refuses: NEXT_MESSAGE, refusesStop: true, slowCancel: true } });
      try {
        await answerStreams(t);
        await post(t, NEXT_MESSAGE);
        if (how.routed) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
        const cancelled = t.reached("cancel-asked").then(() => t.killRunner());
        await press(t);
        const runs = await atRest(t, 3, 120_000);
        await cancelled;
        expect(await t.interrupts()).toEqual(["person_stop", "Interrupted to send queued messages"]);
        expect(await promptsWith(t, NEXT_MESSAGE)).toBe(1);
        // The cancel and the Runner's death both end the run, and either can be first.
        expect(["cancelled/operator_interrupted", "failed/native_runner_process_exited"]).toContain(`${interrupted(t, runs).status}/${interrupted(t, runs).errorCode}`);
      } finally { vi.unstubAllEnvs(); await t.finish(); }
    }, 300_000);

  // The time is up, and the Runner is ending Pi, which takes its time, when the Runner dies itself.
  partIt.each([["", {}], [", another server's controller owns the run", { routed: true }]] as [string, { routed?: boolean }][])(
    "the Runner dies while it ends a turn that did not end: the message still goes out once%s", async (_name, how) => {
      const t = await startRun({ ...how, plan: { refuses: NEXT_MESSAGE, endsOnCancel: true, slowExit: true } });
      try {
        await answerStreams(t);
        await post(t, NEXT_MESSAGE);
        if (how.routed) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
        await press(t);
        await t.reached("exit-asked");
        expect(interrupted(t, await t.runs()).status).toBe("running");
        await t.killRunner();
        await atRest(t, 3, 150_000);
        expect(await t.interrupts()).toEqual(["person_stop"]);
        expect(await promptsWith(t, NEXT_MESSAGE)).toBe(1);
      } finally { vi.unstubAllEnvs(); await t.finish(); }
    }, 300_000);

  partIt("the Runner dies after a Stop: the message goes back to the person, and no run starts for it", async () => {
    const t = await startRun({ plan: { refuses: NEXT_MESSAGE, endsOnCancel: true } });
    try {
      await answerStreams(t);
      const message = await post(t, NEXT_MESSAGE);
      const stopped = await t.as({ userId: t.owner }).post(`/api/heartbeat-runs/${t.runId}/cancel`).send({});
      expect(stopped.status, JSON.stringify(stopped.body)).toBe(200);
      await t.killRunner();
      const runs = await atRest(t, 2, 150_000);
      await new Promise(resolve => setTimeout(resolve, 1_000));
      expect((interrupted(t, runs).resultJson?.personStop as { returned: string[] }).returned).toEqual([message.id]);
      expect(await promptsWith(t, NEXT_MESSAGE)).toBe(0);
    } finally { await t.finish(); }
  }, 300_000);

  partIt.each([["never answers", { silent: true }], ["is frozen", { frozen: true }], ["answers but never ends the turn, nor on a cancel", { endless: true }]])(
    "Pi %s: its Runner ends the turn, the text and the conversation stay, and the message goes out once", async (_name, plan) => {
      const t = await startRun({ plan: { refuses: NEXT_MESSAGE, ...plan } });
      try {
        await answerStreams(t);
        await interrupt(t);
        const runs = await atRest(t, 3, 90_000);
        expect(interrupted(t, runs)).toMatchObject({ status: "succeeded", errorCode: null });
        await expectWrittenShown(t);
        expect(await promptsWith(t, NEXT_MESSAGE)).toBe(1);
        expect(await sessionKept(t)).toBe(true);
      } finally { await t.finish(); }
    }, 300_000);

  /** The Stop button: the board's own route. */
  partIt("control: a person's Stop shows the same text and mark, and keeps the conversation for their next message", async () => {
    const t = await startRun();
    try {
      await t.holdTheBurst();
      const stopping = t.as({ userId: t.owner }).post(`/api/heartbeat-runs/${t.runId}/cancel`).send({}).then(response => response);
      await t.reached("interrupts");
      t.slow.release();
      expect((await stopping).status).toBe(200);
      await t.settled();
      await expectAllShownAsCutOff(t);
      await t.write(NEXT_MESSAGE);
      await atRest(t, 3);
      expect(await sessionKept(t)).toBe(true);
    } finally { await t.finish(); }
  }, 240_000);

  partIt("control: a system cancel shows nothing that still waited, and another company can read none of it", async () => {
    const t = await startRun();
    try {
      await t.holdTheBurst();
      const cancelling = heartbeatService(t.db).cancelRun(t.runId, "Made-up system cancel");
      await t.reached("interrupts");
      t.slow.release();
      expect(await cancelling).toMatchObject({ id: t.runId, status: "cancelled" });
      await t.settled();
      const found = await t.stores();
      for (const text of [found.database, found.runLog, found.raw, found.shown]) expect(held(text, ALL)).toEqual([FIRST]);
      for (const part of ["events", "log"]) {
        const answer = await t.as({ userId: "made-up-stranger", companyId: randomUUID() }).get(`/api/heartbeat-runs/${t.runId}/${part}`);
        expect([403, 404], part).toContain(answer.status);
        expect(held(JSON.stringify(answer.body), ALL)).toEqual([]);
      }
      await t.write(NEXT_MESSAGE);
      await atRest(t, 3);
      expect(held((await t.prompts()).at(-1)!, [...BURST, ...LATE])).toEqual([]);
      console.info(`OPENED ${JSON.stringify({ after: "a system cancel", opened: (await t.opened()).map(open => open.method) })}`);
    } finally { await t.finish(); }
  }, 240_000);

  partIt("control: a run that ends normally has all its text and no mark", async () => {
    const t = await startRun();
    try {
      await t.step("command-ends");
      const run = await t.settled(), found = await t.stores();
      expect(run).toMatchObject({ status: "succeeded" });
      expect(run.resultJson?.personStop).toBeUndefined();
      for (const text of [found.database, found.runLog]) expect(text).toBe([FIRST, ...BURST].join(""));
    } finally { await t.finish(); }
  }, 240_000);
});
