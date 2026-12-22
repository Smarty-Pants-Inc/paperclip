import { randomUUID } from "node:crypto";
import { mkdirSync, renameSync, rmdirSync } from "node:fs";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput, type NativeSession } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { heartbeatService } from "../heartbeat.js";

const provider = resolve(import.meta.dirname, "../../../../packages/paperclip-runner/test/fixtures/fake-late-accounting-codex-app-server.mjs");
const STOP_CLOSES = "the Runner refused the Stop; closing the session to end the run";
const quote = (part: string) => `'${part.replaceAll("'", "'\\''")}'`;

// Real heartbeat, runnerd, PRP and native finalization. The provider command is the process boundary: it sends usage
// reports after its first turn completed, so the Runner ends itself before it writes that turn's end down, and its
// replacement stands ready with the turn open and no provider.
describeEmbeddedPostgres("a native run whose replaced Runner left its turn open", () => {
  const fixture = nativeRestartFixture();

  /**
   * `turnQuietMs`: how long the controller waits before it ends the open turn by itself. `turn`: the turn that is left
   * open; the runs before it end normally. `liveProvider`: no Runner is lost; the provider holds that turn and does not
   * know the interrupt. `race`: so too, but the provider ends the turn just as it refuses the Stop, and the run does not save
   * before the Stop closes its session. `refuseTurnStop`: the Runner cannot save its provider state when it gets the stop of
   * the open turn, so it refuses that stop.
   */
  async function openTurn(turnQuietMs: number, options: { turn?: number; liveProvider?: boolean; race?: boolean; lifecycle?: "per_turn" | "warm"; refuseTurnStop?: boolean } = {}) {
    const turn = options.turn ?? 1;
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID();
    const root = join(runtimeRoot, issueId), proxy = join(root, "pi-proxy"), report = join(root, "result.json"), state = join(root, "provider.json");
    await mkdir(root);
    await writeFile(proxy, `#!/bin/sh\nexec ${[process.execPath, provider, state, options.race ? "race" : options.liveProvider ? "held" : "result", report, String(turn)].map(quote).join(" ")}\n`, { mode: 0o700 });
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `owner-${randomUUID().slice(0, 8)}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: options.lifecycle ?? "per_turn" }, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const diagnostics: string[] = [];
    const commands: string[] = [];
    const stopAnswers: { status: string; message: string }[] = [];
    async function driver(execution: NativeExecutionInput) {
      const { runId } = execution.binding;
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const contract = execution.completionContract.contract;
      await writeFile(report, JSON.stringify({ reportedWorkDisposition: "done", summary: "March checked.",
        completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
          criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
        const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: proxy, piRpcModel: "example/model",
          runnerBinary: defaultCapabilityRunnerdBinary(), codexArgs: [],
          runnerReconnectGraceMs: 10_000, replacedRunnerTurnQuietMs: turnQuietMs, onDiagnostic: message => { diagnostics.push(message); },
          stateDirectory: join(root, execution.session.normalizedSessionId!),
          lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
          providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
          prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: execution.binding.executionWorkspaceId!, runId,
            normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
          controlPlaneRegistration: authority => {
            const queue = authority.queueCommand.bind(authority);
            authority.queueCommand = (type, payload, commandId, immediately) => {
              commands.push(type);
              if (options.refuseTurnStop && commandId?.startsWith("command_open_turn_stop_")) {
                const saved = join(root, execution.session.normalizedSessionId!, "runner", "codex-provider-state.json");
                // A directory in the place of its state file: the Runner cannot replace that file.
                renameSync(saved, `${saved}.aside`);
                mkdirSync(saved);
                const settled = authority.onReadableStateChange(() => {
                  const stop = authority.getCommand(commandId);
                  if (!stop || stop.status === "pending") return;
                  settled();
                  stopAnswers.push({ status: stop.status, message: JSON.stringify(stop.result) });
                  rmdirSync(saved);
                  renameSync(`${saved}.aside`, saved);
                });
              }
              return queue(type, payload, commandId, immediately);
            };
            return registerRunnerPrpAuthority({ companyId, runId, authority });
          },
        });
        transports.push(bundle);
        return bundle.transport;
      } });
    }
    /** Once the Stop has cancelled the session, its run saves its state only when the run's log says that the Stop closes it. */
    function endingSlowly(session: NativeSession): NativeSession {
      let cancelled = false;
      return new Proxy(session, { get(target, key) {
        if (options.race && key === "cancel") return (...input: Parameters<NonNullable<NativeSession["cancel"]>>) => {
          cancelled = true;
          return target.cancel!(...input);
        };
        if (options.race && key === "snapshot") return async (...input: Parameters<NativeSession["snapshot"]>) => {
          if (cancelled) await waitForCondition("the Stop to close the session", async () =>
            (await heartbeat.readLog((await runs()).at(-1)!.id)).content.includes(STOP_CLOSES), 10_000);
          return target.snapshot(...input);
        };
        const value = Reflect.get(target, key, target);
        return typeof value === "function" ? value.bind(target) : value;
      } });
    }
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: execution => {
      const backend = driver(execution);
      return {
        descriptor: async () => (await backend).descriptor(),
        openSession: async input => endingSlowly(await (await backend).openSession(input)),
        recoverSession: async (session, recovery) => {
          const recovered = await (await backend).recoverSession!(session, recovery);
          return recovered.session ? { ...recovered, session: endingSlowly(recovered.session) } : recovered;
        },
      };
    } });
    const wake = () => heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
      contextSnapshot: { issueId, taskId: issueId } });
    /** A person's message on the task, with the wake the comment route gives the assignee. */
    async function message(body: string) {
      const [written] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner, body }).returning();
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, commentId: written!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, commentId: written!.id, wakeCommentId: written!.id, source: "issue.comment",
          wakeReason: "issue_commented" } });
    }
    // The board's own Stop route, as that signed-in person.
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: owner, companyIds: [companyId], isInstanceAdmin: false } as never;
      next();
    });
    app.use("/api", agentRoutes(db));
    app.use(errorHandler);
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
      .orderBy(asc(heartbeatRuns.createdAt));
    const coordinator = async (runId: string) => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0] ?? null;
    const ended = (run: typeof heartbeatRuns.$inferSelect) => !["queued", "running"].includes(run.status);
    await wake();
    await heartbeat.resumeQueuedRuns();
    for (let before = 1; before < turn; before += 1) {
      await waitForCondition("the run before to end", async () => ended((await runs()).at(-1)!), 40_000);
      await heartbeat.drainActiveRunExecutions();
      expect((await runs()).at(-1)).toMatchObject({ status: "succeeded" });
      await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
      await message("Check April too.");
      await heartbeat.resumeQueuedRuns();
    }
    const run = (await runs()).at(-1);
    const reached = (type: string) => waitForCondition(`the run's ${type}`, async () => (await db.select({ type: heartbeatRunEvents.eventType })
      .from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run!.id))).some(event => event.type === type), 30_000);
    if (options.race) {
      await reached("run.result.proposed");
      await waitForCondition("the provider to hold the turn's result", () => commands.filter(type => type === "semantic_tool.result").length === turn, 30_000);
    } else if (options.liveProvider) await reached("turn.accepted");
    else await waitForCondition("the replacement Runner to stand ready", () => diagnostics.includes("runner process restored its durable PRP session"), 30_000);
    return {
      db, heartbeat, issueId, runId: run!.id, runs, coordinator, commands, diagnostics, stopAnswers,
      provider: async () => JSON.parse(await readFile(state, "utf8")) as { processes: number; resumed: string[]; turns: Record<string, string> },
      /** The execution gave its ownership of the run back. */
      released: (runId: string) => waitForCondition("the execution to give its ownership back", async () => {
        const owner = await coordinator(runId);
        return owner !== null && owner.leaseOwner === null;
      }, 20_000),
      /** The ends of turns in the run's log. Each has a second row there, a projection without the event itself. */
      turnEnds: async () => (await db.select({ type: heartbeatRunEvents.eventType, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
        .where(eq(heartbeatRunEvents.runId, run!.id))).filter(event => event.payload?.prpEvent != null)
        .map(event => event.type).filter(type => ["turn.completed", "turn.failed", "turn.interrupted", "turn.cancelled"].includes(type)),
      /** Nothing on this server executes the run any more. */
      async executionEnds() {
        let ended = false;
        void heartbeat.drainActiveRunExecutions().then(() => { ended = true; });
        await waitForCondition("the stopped run's execution to end", () => ended, 20_000);
      },
      stop: () => request(app).post(`/api/heartbeat-runs/${run!.id}/cancel`).send({}).then(response => response),
      run: async () => (await runs()).find(row => row.id === run!.id)!,
      async nextMessage() {
        await message("Only April, please.");
        await heartbeat.resumeQueuedRuns();
        await waitForCondition("the next run to end", async () => {
          const next = (await runs()).at(-1)!;
          return next.id !== run!.id && ended(next);
        }, 40_000);
        await heartbeat.drainActiveRunExecutions();
        return (await runs()).at(-1)!;
      },
      async close() {
        for (const bundle of transports) {
          await bundle.transport.close().catch(() => undefined);
          const { runnerPid, providerPid } = bundle.evidence();
          for (const pid of [runnerPid, providerPid]) if (pid) { try { process.kill(pid, "SIGKILL"); } catch {} }
        }
      },
    };
  }

  realProcessIt("ends the run as succeeded and continues its conversation with the next message", async () => {
    const t = await openTurn(300);
    try {
      await t.released(t.runId);
      await waitForCondition("the run to end", async () => (await t.run()).status !== "running", 20_000);
      expect(await t.run()).toMatchObject({ status: "succeeded" });
      expect(await t.coordinator(t.runId)).toMatchObject({ phase: "committed" });
      expect(await t.provider()).toMatchObject({ processes: 1, turns: { "late-turn-1": "completed" } });
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      const next = await t.nextMessage();
      expect(next).toMatchObject({ status: "succeeded", nativeSessionId: (await t.run()).nativeSessionId });
      expect(await t.provider()).toMatchObject({ resumed: ["late-accounting-thread"], turns: { "late-turn-1": "completed", "late-turn-2": "completed" } });
    } finally { await t.close(); }
  }, 120_000);

  realProcessIt.each([
    ["a Stop the Runner refuses goes on to stop the turn", { refuseTurnStop: false }],
    ["a Stop whose turn the Runner refuses to stop as well ends the execution", { refuseTurnStop: true }],
    ["a Stop a live provider refuses ends the execution", { liveProvider: true }],
  ])("%s, and the next message continues the conversation", async (_name, options) => {
    // The person stops the run long before the controller would end the open turn by itself.
    const t = await openTurn(600_000, { turn: 2, ...options });
    try {
      expect((await t.stop()).status).toBe(200);
      expect(await t.run()).toMatchObject({ status: "cancelled" });
      await t.executionEnds();
      expect(await t.coordinator(t.runId)).toMatchObject({ leaseOwner: null, leaseExpiresAt: null });
      expect(t.commands).toContain("turn.interrupt");
      // The stopped turn's end reached this run's own events. Without one, the Stop closed the session instead.
      const closed = "refuseTurnStop" in options && options.refuseTurnStop || "liveProvider" in options;
      expect(await t.turnEnds()).toEqual(closed ? [] : ["turn.interrupted"]);
      const log = (await t.heartbeat.readLog(t.runId)).content;
      expect(log.split(STOP_CLOSES)).toHaveLength(closed ? 2 : 1);
      if ("refuseTurnStop" in options && options.refuseTurnStop) expect(t.stopAnswers).toEqual([
        { status: "failed", message: expect.stringContaining("failed to replace provider state atomically") }]);
      expect(log).not.toContain("could not be closed");
      const next = await t.nextMessage();
      expect(next).toMatchObject({ status: "succeeded", nativeSessionId: (await t.run()).nativeSessionId });
      expect(await t.provider()).toMatchObject({ resumed: ["late-accounting-thread", "late-accounting-thread"], turns: { "late-turn-3": "completed" } });
    } finally { await t.close(); }
  }, 120_000);

  realProcessIt.each(["per_turn", "warm"] as const)("a Stop that closes the session while its run is saving keeps the conversation, saved once (%s)", async lifecycle => {
    const t = await openTurn(600_000, { turn: 2, race: true, lifecycle });
    try {
      const saves = () => t.commands.filter(type => type === "runner.suspend").length;
      const before = saves();
      expect((await t.stop()).status).toBe(200);
      await t.executionEnds();
      // The turn had ended by itself, and the Stop still closed the session: the run's own end was not through yet.
      expect(await t.turnEnds()).toEqual(["turn.cancelled"]);
      expect((await t.heartbeat.readLog(t.runId)).content).toContain(STOP_CLOSES);
      expect(await t.run()).toMatchObject({ status: "cancelled" });
      expect(await t.coordinator(t.runId)).toMatchObject({ leaseOwner: null, leaseExpiresAt: null });
      // The run's own end joined that close.
      expect(saves() - before).toBe(1);
      const next = await t.nextMessage();
      expect(next).toMatchObject({ status: "succeeded", nativeSessionId: (await t.run()).nativeSessionId });
      expect(await t.provider()).toMatchObject({ resumed: ["late-accounting-thread", "late-accounting-thread"], turns: { "late-turn-3": "completed" } });
    } finally { await t.close(); }
  }, 120_000);
});
