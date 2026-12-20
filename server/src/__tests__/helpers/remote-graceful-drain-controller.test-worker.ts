import { appendFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { resolve } from "node:path";
import { closeRegisteredClients, createDb, heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import { and, eq, gt, sql } from "drizzle-orm";
import { registerLocalRuntimeApiServer } from "../../runtime-api.js";
import { closeHttpListenerForShutdown } from "../../shutdown.js";
import { setStartupRecoveryPhase } from "../../startup-recovery-state.js";
import { closeProcessRunAdmission } from "../../services/heartbeat/run-admission.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { claimNativeRestartRecoveries } from "../../services/native-runtime/native-restart-recovery.js";
import { executePaperclipNativeSession } from "../../services/native-runtime/native-session-executor.js";
import { createNativeSessionBackend } from "../../vendor/paperclip-runner/index.js";

type Execution = Parameters<typeof executePaperclipNativeSession>[0]["execution"];
type Transport = ReturnType<NonNullable<NonNullable<Parameters<typeof createNativeSessionBackend>[1]>["codexTransportFactory"]>>;

interface WorkerSpec {
  runId: string;
  runnerInstanceId: string;
  environmentId: string;
  leaseId: string;
  providerLeaseId: string;
  remoteCwd: string;
  root: string;
  callLogPath: string;
  transcriptPath: string;
  execution: Execution;
}

interface WorkerInput {
  connectionString: string;
  mode: "mid-turn" | "resume" | "control";
  label: string;
  beforeResumeMaxSeq?: number;
  spec: WorkerSpec;
}

class TestQueue<T> implements AsyncIterable<T> {
  values: T[] = [];
  waiters: Array<{ resolve: (value: IteratorResult<T>) => void }> = [];
  closed = false;
  push(value: T): void {
    const waiter = this.waiters.shift();
    if (waiter) waiter.resolve({ value, done: false });
    else this.values.push(value);
  }
  close(): void {
    this.closed = true;
    for (const waiter of this.waiters.splice(0)) waiter.resolve({ value: undefined, done: true });
  }
  [Symbol.asyncIterator](): AsyncIterator<T> {
    return {
      next: async () => {
        const value = this.values.shift();
        if (value !== undefined) return { value, done: false };
        if (this.closed) return { value: undefined, done: true };
        return new Promise(resolve => this.waiters.push({ resolve }));
      },
    };
  }
}

class InlineFakeTransport {
  readonly queue = new TestQueue<{ method: string; params: Record<string, unknown> }>();
  readonly notificationsSent: Array<{ method: string; params?: Record<string, unknown> }> = [];
  handler: (request: { id: string | number; method: string; params?: Record<string, unknown> }) => Promise<Record<string, unknown>> = async () => ({});
  readResponse: Record<string, unknown> | null = null;
  goalState: Record<string, unknown> | null = null;
  constructor(readonly threadId: string, readonly providerSessionId: string) {}
  async request(method: string, params: Record<string, unknown>): Promise<Record<string, unknown>> {
    if (method === "initialize") {
      return { userAgent: "codex-cli/0.132.0", codexHome: "/isolated/codex", platformFamily: "unix", platformOs: "linux" };
    }
    if (method === "collaborationMode/list") {
      return { data: [{ name: "Plan", mode: "plan", model: "gpt-test", reasoning_effort: "high" }] };
    }
    if (method === "thread/start" || method === "thread/resume") {
      return {
        thread: {
          id: this.threadId,
          sessionId: this.providerSessionId,
          modelProvider: "openai",
          cwd: "/workspace",
          turns: [],
          activePermissionProfile: { id: params.permissions ?? "paperclip-runner-workspace-only" },
        },
        model: "gpt-test",
        modelProvider: "openai",
        cwd: "/workspace",
        sandbox: { type: "workspaceWrite" },
        approvalPolicy: params.approvalPolicy,
        instructionSources: [],
      };
    }
    if (method === "turn/start") return { turn: { id: "turn-1", status: "inProgress", items: [] } };
    if (method === "thread/compact/start") return { turn: { id: "turn-compact", status: "inProgress", items: [] } };
    if (method === "thread/goal/get") return { goal: this.goalState };
    if (method === "thread/goal/set") {
      this.goalState = {
        threadId: this.threadId,
        objective: typeof params.objective === "string" ? params.objective : "Finish the turn",
        status: params.status ?? "active",
        tokenBudget: params.tokenBudget ?? null,
        tokensUsed: 0,
        timeUsedSeconds: 0,
        createdAt: 1,
        updatedAt: 2,
      };
      return { goal: this.goalState };
    }
    if (method === "thread/goal/clear") { this.goalState = null; return {}; }
    if (method === "thread/turns/list") {
      const snapshot = this.readResponse ?? { thread: { turns: [{ id: "turn-1", status: "inProgress", items: [] }] } };
      const turns = (snapshot.thread as Record<string, unknown>).turns;
      return { data: Array.isArray(turns) ? turns.map(turn => ({ ...(turn as object), items: [], itemsView: "notLoaded" })) : turns, nextCursor: null };
    }
    if (method === "thread/items/list") {
      const turns = ((this.readResponse?.thread as Record<string, unknown> | undefined)?.turns ?? []) as Array<Record<string, unknown>>;
      const turn = turns.find(value => value.id === params.turnId);
      return { data: ((turn?.items ?? []) as Array<Record<string, unknown>>).map(item => ({ turnId: params.turnId, item })), nextCursor: null };
    }
    if (method === "thread/read") {
      return structuredClone(this.readResponse ?? {
        thread: {
          id: this.threadId,
          sessionId: this.providerSessionId,
          cwd: "/workspace",
          turns: [{ id: "turn-1", status: "inProgress", items: [] }],
        },
      });
    }
    return {};
  }
  notify(method: string, params?: Record<string, unknown>): void {
    this.notificationsSent.push(params === undefined ? { method } : { method, params });
  }
  notifications(): AsyncIterable<{ method: string; params: Record<string, unknown> }> { return this.queue; }
  setServerRequestHandler(handler: InlineFakeTransport["handler"]): void { this.handler = handler; }
  async close(): Promise<void> { this.queue.close(); }
  push(method: string, params: Record<string, unknown>): void { this.queue.push({ method, params }); }
  invoke(request: { id: string | number; method: string; params?: Record<string, unknown> }): Promise<Record<string, unknown>> {
    return this.handler(request);
  }
  async detachControllerForRestart(): Promise<void> {}
}

process.send?.({ phase: "ready", pid: process.pid });

process.once("message", async (input: WorkerInput) => {
  const { connectionString, mode, label, spec } = input;
  const log = (entry: Record<string, unknown>) => {
    try {
      appendFileSync(spec.callLogPath, `${JSON.stringify({ label, workerPid: process.pid, ...entry })}\n`);
    } catch { /* diagnostics only */ }
  };
  const api = createServer((_request, response) => response.writeHead(404).end());
  registerLocalRuntimeApiServer(api);
  let db: ReturnType<typeof createDb> | undefined;
  let shuttingDown = false;
  let shutdown: Promise<void> | undefined;
  try {
    mkdirSync(spec.root, { recursive: true });
    await new Promise<void>(resolveListen => api.listen(0, "127.0.0.1", resolveListen));
    db = createDb(connectionString);

    const threadId = `thread-${spec.execution.session.normalizedSessionId}`;
    const providerSessionId = `provider-${spec.execution.session.normalizedSessionId}`;
    const transport = new InlineFakeTransport(threadId, providerSessionId);
    const originalRequest = transport.request.bind(transport);
    let finished = false;
    let finishTimer: ReturnType<typeof setTimeout> | undefined;
    let pollTimer: ReturnType<typeof setInterval> | undefined;

    const completionResult = () => {
      const contract = spec.execution.completionContract.contract as {
        revision: string;
        criteria: Array<{ id: string }>;
      };
      return {
        schema: "paperclip.run_result.v1" as const,
        reportedWorkDisposition: "done" as const,
        summary: "Finished the remote turn.",
        completionClaim: {
          contractRevision: contract.revision,
          objectiveSatisfied: true,
          criteria: contract.criteria.map(criterion => ({
            criterionId: criterion.id,
            status: "satisfied" as const,
            evidenceRefs: ["event:after-stop-history"],
          })),
          remainingWork: [],
        },
        evidence: [{ ref: "event:after-stop-history" }],
        verification: [{ commandOrCheck: "provider transcript includes the pre-stop and post-stop history", status: "passed" as const }],
        attentionRequests: [],
        artifacts: [],
      };
    };

    const finishTurn = async (turnId: string) => {
      if (finished) return;
      finished = true;
      if (finishTimer) clearTimeout(finishTimer);
      if (pollTimer) clearInterval(pollTimer);
      try {
        const transcript = existsSync(spec.transcriptPath)
          ? JSON.parse(readFileSync(spec.transcriptPath, "utf8")) as { messages: string[] }
          : { messages: [] };
        if (!transcript.messages.includes("after-stop-history")) transcript.messages.push("after-stop-history");
        writeFileSync(spec.transcriptPath, JSON.stringify(transcript));
        log({ kind: "provider-history", messages: transcript.messages });
      } catch (error) {
        log({ kind: "provider-history-error", error: String(error) });
      }
      transport.push("item/completed", {
        threadId,
        turnId,
        item: { id: "after-stop", type: "agentMessage", text: "after-stop-history" },
      });
      try {
        const response = await transport.invoke({
          id: "finish-call",
          method: "item/tool/call",
          params: {
            threadId,
            turnId,
            callId: "finish-call",
            tool: "paperclip_finish",
            arguments: completionResult(),
          },
        });
        log({ kind: "finish-result", success: (response as Record<string, unknown>).success });
      } catch (error) {
        log({ kind: "finish-error", error: String(error) });
      }
      transport.push("turn/completed", {
        threadId,
        turn: { id: turnId, status: "completed", items: [] },
      });
    };

    let resumedActiveTurn = false;
    transport.request = async (method, params) => {
      log({ kind: "provider-request-start", method, threadId: params.threadId, turnId: params.turnId });
      const response = await originalRequest(method, params);
      log({
        kind: "provider-call",
        method,
        threadId: params.threadId,
        turnId: params.turnId,
        cwd: typeof response.cwd === "string" ? response.cwd : undefined,
      });
      if (method === "thread/start" || method === "thread/resume") {
        (response.thread as Record<string, unknown>).cwd = spec.root;
        response.cwd = spec.root;
        if (method === "thread/start") {
          writeFileSync(spec.transcriptPath, JSON.stringify({
            threadId, providerSessionId, messages: ["before-stop-history"],
          }));
        } else {
          const saved = JSON.parse(readFileSync(spec.transcriptPath, "utf8")) as {
            threadId: string; providerSessionId: string; messages: string[];
          };
          if (saved.threadId !== threadId || saved.providerSessionId !== providerSessionId
            || !saved.messages.includes("before-stop-history")) {
            throw new Error("provider_history_missing_before_controller_stop");
          }
        }
      }
      if (method === "thread/resume" && mode === "resume") {
        resumedActiveTurn = true;
        readFileSync(spec.transcriptPath, "utf8");
        transport.readResponse = {
          thread: {
            id: threadId,
            sessionId: providerSessionId,
            cwd: spec.root,
            turns: [{
              id: "turn-1",
              status: "inProgress",
              items: [{ id: "before-stop", type: "agentMessage", text: "before-stop-history" }],
            }],
          },
        };
        finishTimer = setTimeout(() => void finishTurn("turn-1"), 600);
        pollTimer = setInterval(() => {
          if (!db || finished) return;
          void db.select({ seq: heartbeatRunEvents.seq }).from(heartbeatRunEvents)
            .where(and(
              sql`${heartbeatRunEvents.runId} = ${spec.runId}`,
              gt(heartbeatRunEvents.seq, input.beforeResumeMaxSeq ?? 0),
            ))
            .limit(1)
            .then(rows => {
              if (rows.length > 0 && resumedActiveTurn) {
                if (pollTimer) clearInterval(pollTimer);
                pollTimer = undefined;
                if (finishTimer) clearTimeout(finishTimer);
                finishTimer = setTimeout(() => void finishTurn("turn-1"), 150);
              }
            }, () => undefined);
        }, 50);
      }
      if (method === "turn/start") {
        const turnId = String((response.turn as Record<string, unknown> | undefined)?.id ?? "turn-1");
        queueMicrotask(() => {
          transport.push("turn/started", { threadId, turn: { id: turnId, status: "inProgress" } });
          transport.push("item/completed", {
            threadId,
            turnId,
            item: { id: "before-stop", type: "agentMessage", text: "before-stop-history" },
          });
          if (mode === "control" || (mode === "resume" && !resumedActiveTurn)) {
            finishTimer = setTimeout(() => void finishTurn(turnId), 400);
          }
        });
      }
      return response;
    };
    transport.readResponse = {
      thread: {
        id: threadId,
        sessionId: providerSessionId,
        cwd: spec.root,
        turns: [{
          id: "turn-1",
          status: mode === "resume" ? "inProgress" : "inProgress",
          items: [{ id: "before-stop", type: "agentMessage", text: "before-stop-history" }],
        }],
      },
    };
    Object.assign(transport, {
      detachControllerForRestart: async () => {
        log({ kind: "controller-detached-for-restart", method: "detach" });
      },
    });
    const originalClose = transport.close.bind(transport);
    transport.close = async () => {
      log({ kind: "transport-close" });
      return originalClose();
    };

    const backend = createNativeSessionBackend(spec.execution, {
      runnerInstanceId: spec.runnerInstanceId,
      codexTransportFactory: () => transport,
    });

    const gracefulShutdown = () => {
      if (shuttingDown) return shutdown;
      shuttingDown = true;
      shutdown = (async () => {
        const startedAt = Date.now();
        try {
          if (!db) throw new Error("database_not_open");
          setStartupRecoveryPhase("draining");
          await closeHttpListenerForShutdown({
            server: api,
            signal: "SIGTERM",
            timeoutMs: 2_000,
            closeRunAdmission: () => closeProcessRunAdmission(),
            log: { info: () => undefined, error: () => undefined },
          });
          const heartbeat = heartbeatService(db);
          const drained = await heartbeat.drainRunningRunsForShutdown("SIGTERM", new Date(), [spec.runId]);
          await heartbeat.drainActiveRunExecutions();
          log({ kind: "shutdown-drained", elapsedMs: Date.now() - startedAt, drained });
          process.send?.({ phase: "shutdown-complete", elapsedMs: Date.now() - startedAt, drained });
        } catch (error) {
          log({ kind: "shutdown-error", error: error instanceof Error ? error.stack : String(error) });
          process.send?.({ phase: "shutdown-error", error: error instanceof Error ? error.stack : String(error) });
        } finally {
          await closeRegisteredClients(connectionString, { scope: "database" }).catch(() => undefined);
          api.closeAllConnections?.();
          await new Promise<void>(resolveClose => api.close(() => resolveClose()));
          process.exit(0);
        }
      })();
      return shutdown;
    };
    process.on("SIGTERM", () => { void gracefulShutdown(); });

    const sendAndExit = async (message: Record<string, unknown>, exitCode = 0) => {
      await new Promise<void>(resolveSend => process.send?.(message, () => resolveSend()) ?? resolveSend());
      await closeRegisteredClients(connectionString, { scope: "database" }).catch(() => undefined);
      api.closeAllConnections?.();
      await new Promise<void>(resolveClose => api.close(() => resolveClose()));
      process.exit(exitCode);
    };

    const commonOptions = {
      db,
      execution: spec.execution,
      runnerInstanceId: spec.runnerInstanceId,
      useRunnerd: true,
      runnerIngressAuthorized: true,
      runnerRemoteBinaryPath: process.execPath,
      runnerRemoteCodexPath: process.execPath,
      runnerExecutionTarget: {
        kind: "remote" as const,
        transport: "sandbox" as const,
        remoteCwd: spec.remoteCwd,
        environmentId: spec.environmentId,
        leaseId: spec.leaseId,
        providerKey: "fixture",
        effectiveCapabilities: { runnerWebSocketIngress: true },
        sandboxLeaseAcquisition: { outcome: "resumed" as const, providerLeaseId: spec.providerLeaseId },
        runner: {
          execute: async (command: { args?: string[] }) => command.args?.[1] === "uname -s; uname -m"
            ? { exitCode: 0, timedOut: false,
              stdout: `${process.platform === "darwin" ? "Darwin" : "Linux"}\n${process.arch === "arm64" ? "arm64" : "x86_64"}\n`, stderr: "" }
            : command.args?.[2] === "paperclip-runner-port-holders"
              ? { exitCode: 0, timedOut: false, stdout: "END\t0\t0000000000000000000000000000000000000000000000000000000000000000\n", stderr: "" }
              : { exitCode: 1, timedOut: false, stdout: "", stderr: "" },
          syncIn: async () => undefined,
        },
      } as never,
      instructionWorkingCopy: {
        runId: spec.runId,
        root: spec.root,
        checkpointWarm: async () => true,
        collectStopped: async () => undefined,
        hasChanges: async () => false,
      },
      onLog: async (stream: string, text: string) => { log({ kind: "onLog", stream, text: text.slice(0, 800) }); },
      onEvent: async (event: { eventType?: string; message?: string; payload?: unknown }) => {
        log({ kind: "onEvent", eventType: event.eventType, message: event.message });
      },
      backend,
    };

    let resultPayload: Record<string, unknown> = {};
    if (mode === "resume") {
      const claims = await claimNativeRestartRecoveries({
        db,
        restartKind: "graceful",
        runIds: [spec.runId],
      });
      const claim = claims.find(entry => "runId" in entry && entry.runId === spec.runId) as Record<string, unknown> | undefined;
      if (!claim) throw new Error(`resume_claim_missing:${JSON.stringify(claims)}`);
      log({ kind: "resume-claim", claim });
      const claimStartedAt = Date.now();
      resultPayload = { claimKind: claim.kind, claim, claimDurationMs: Date.now() - claimStartedAt };
      process.send?.({ phase: "resume-claimed", claimKind: claim.kind });
      const result = await executePaperclipNativeSession({
        ...commonOptions,
        leaseOwner: typeof claim.leaseOwner === "string" ? claim.leaseOwner : undefined,
        restartRecovery: claim as never,
      });
      const summary = { exitCode: result.exitCode, sessionId: result.sessionId,
        sessionDisplayId: result.sessionDisplayId, terminal: result.resultJson?.nativeTerminal,
        resultJson: result.resultJson, ...resultPayload };
      log({ kind: "execute-result", result: summary });
      await sendAndExit({ phase: "result", ok: true, result: summary });
      return;
    }

    const [beforeRun] = await db.select({ status: heartbeatRuns.status, resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, spec.runId));
    log({ kind: "before-execute", runStatus: beforeRun?.status, resultJson: beforeRun?.resultJson });
    process.send?.({ phase: "started" });
    const executePromise = executePaperclipNativeSession(commonOptions);
    if (mode === "mid-turn") {
      void executePromise.then(result => {
        log({ kind: "execute-settled", result: { exitCode: result.exitCode, turnId: result.turnId } });
        process.send?.({ phase: "execute-settled", exitCode: result.exitCode });
      }, error => {
        log({ kind: "execute-error", error: error instanceof Error ? `${error.name}: ${error.message}` : String(error) });
        process.send?.({ phase: "execute-error", error: error instanceof Error ? `${error.name}: ${error.message}` : String(error) });
      });
      return;
    }

    const result = await executePromise;
    const summary = { exitCode: result.exitCode, sessionId: result.sessionId,
      sessionDisplayId: result.sessionDisplayId, terminal: result.resultJson?.nativeTerminal,
      resultJson: result.resultJson };
    log({ kind: "execute-result", result: summary });
    await sendAndExit({ phase: "result", ok: true, result: summary });
  } catch (error) {
    await closeRegisteredClients(connectionString, { scope: "database" }).catch(() => undefined);
    api.closeAllConnections?.();
    await new Promise<void>(resolveClose => api.close(() => resolveClose()));
    process.send?.({ phase: "error", error: error instanceof Error ? error.stack : String(error) }, () => process.exit(1));
  }
});
setInterval(() => undefined, 60_000);
