import { appendFileSync, mkdirSync } from "node:fs";
import { chmod, cp, mkdir, readFile, stat } from "node:fs/promises";
import { spawn } from "node:child_process";
import { createServer } from "node:http";
import https from "node:https";
import { dirname } from "node:path";
import { getCACertificates, setDefaultCACertificates } from "node:tls";
import { closeRegisteredClients, createDb } from "@paperclipai/db";
import { registerLocalRuntimeApiServer } from "../../runtime-api.js";
import { closeHttpListenerForShutdown } from "../../shutdown.js";
import { setStartupRecoveryPhase } from "../../startup-recovery-state.js";
import { closeProcessRunAdmission } from "../../services/heartbeat/run-admission.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { registerReattachPhaseWork, stopReattachWatch } from "../../services/heartbeat/reattach-phase.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { startCrossProcessWork } from "../../services/cross-process-work.js";
import { claimNativeRestartRecoveries } from "../../services/native-runtime/native-restart-recovery.js";
import { executePaperclipNativeSession } from "../../services/native-runtime/native-session-executor.js";
import { createRunnerTestTlsTunnel } from "./docker-command-runner.js";

type Execution = Parameters<typeof executePaperclipNativeSession>[0]["execution"];

interface WorkerSpec {
  runId: string;
  runnerInstanceId: string;
  environmentId: string;
  leaseId: string;
  providerLeaseId: string;
  remoteCwd: string;
  root: string;
  callLogPath: string;
  wrapperPath: string;
  providerStatePath: string;
  providerRequestLogPath: string;
  providerCallLogPath: string;
  plainProviderRequestLogPath: string;
  runnerPort: number;
  tlsKeyPath: string;
  tlsCertPath: string;
  execution: Execution;
}

interface WorkerInput {
  connectionString: string;
  mode: "mid-turn" | "resume" | "control";
  label: string;
  spec: WorkerSpec;
}

process.send?.({ phase: "ready", pid: process.pid });

process.once("message", async (input: WorkerInput) => {
  const { connectionString, mode, label, spec } = input;
  const log = (entry: Record<string, unknown>) => {
    const record = { label, workerPid: process.pid, ...entry };
    try {
      appendFileSync(spec.callLogPath, `${JSON.stringify(record)}\n`);
    } catch { /* diagnostics only */ }
    try { process.send?.({ phase: "log", entry: record }); } catch { /* diagnostics only */ }
  };
  const api = createServer((_request, response) => response.writeHead(404).end());
  registerLocalRuntimeApiServer(api);
  let db: ReturnType<typeof createDb> | undefined;
  let coordinator: ReturnType<typeof createDeliveryWorkCoordinator> | undefined;
  let stopCrossProcessWork: (() => Promise<void>) | undefined;
  let shuttingDown = false;
  let shutdown: Promise<void> | undefined;
  let cleanup: (() => Promise<void>) | undefined;
  try {
    mkdirSync(spec.root, { recursive: true });
    await new Promise<void>(resolveListen => api.listen(0, "127.0.0.1", resolveListen));
    db = createDb(connectionString);
    stopCrossProcessWork = await startCrossProcessWork(db, connectionString, () => mode === "resume");

    const cert = await readFile(spec.tlsCertPath, "utf8");
    const previousCerts = getCACertificates("default");
    const trusted = [...previousCerts, cert];
    setDefaultCACertificates(trusted);
    https.globalAgent = new https.Agent({ ca: trusted });
    const tunnel = await createRunnerTestTlsTunnel({
      key: spec.tlsKeyPath,
      cert: spec.tlsCertPath,
      port: spec.runnerPort,
    });

    type SandboxExecutionResult = {
      exitCode: number | null;
      signal: NodeJS.Signals | null;
      stdout: string;
      stderr: string;
      timedOut: boolean;
      startedAt: string;
      pid: number | null;
    };
    const sandboxRunner = {
      async execute(request: {
        command: string;
        args?: string[];
        cwd?: string;
        env?: Record<string, string>;
        stdin?: string;
        timeoutMs?: number;
      }): Promise<SandboxExecutionResult> {
        let args = [...(request.args ?? [])];
        if (args[2] === "paperclip-runner-launch") {
          args = args.map((value, index) => args[index - 1] === "--listen-port" ? String(spec.runnerPort) : value);
        }
        const startedAt = new Date().toISOString();
        const child = spawn(request.command, args, {
          cwd: request.cwd,
          env: { ...process.env, ...(request.env ?? {}) },
          stdio: ["pipe", "pipe", "pipe"],
        });
        let stdout = "";
        let stderr = "";
        let timedOut = false;
        child.stdout.setEncoding("utf8").on("data", chunk => { stdout += chunk; });
        child.stderr.setEncoding("utf8").on("data", chunk => { stderr += chunk; });
        child.stdin.on("error", () => undefined);
        child.stdin.end(request.stdin ?? "");
        const timer = setTimeout(() => {
          timedOut = true;
          child.kill("SIGKILL");
        }, request.timeoutMs ?? 60_000);
        try {
          return await new Promise<SandboxExecutionResult>((resolveExec, rejectExec) => {
            child.once("error", rejectExec);
            child.once("close", (exitCode, signal) => resolveExec({
              exitCode, signal, stdout, stderr, timedOut, startedAt, pid: child.pid ?? null,
            }));
          });
        } finally {
          clearTimeout(timer);
        }
      },
      async syncIn(operations: Array<{ operationId: string; files: Array<{
        sourcePath: string; targetPath: string; kind?: "file" | "directory"; mode?: number;
      }> }>) {
        return copyOperations(operations);
      },
      async syncOut(operations: Array<{ operationId: string; files: Array<{
        sourcePath: string; targetPath: string; kind?: "file" | "directory"; mode?: number;
      }> }>) {
        return copyOperations(operations);
      },
    };
    async function copyOperations(operations: Array<{ operationId: string; files: Array<{
      sourcePath: string; targetPath: string; kind?: "file" | "directory"; mode?: number;
    }> }>) {
      const results = [];
      for (const operation of operations) {
        let bytesTransferred = 0;
        for (const file of operation.files) {
          await mkdir(dirname(file.targetPath), { recursive: true });
          await cp(file.sourcePath, file.targetPath, {
            recursive: file.kind === "directory",
            verbatimSymlinks: true,
            force: true,
          });
          if (file.mode !== undefined) {
            const appliedMode = file.kind === "directory" ? (file.mode | 0o700) : file.mode;
            await chmod(file.targetPath, appliedMode).catch(() => undefined);
          }
          if (file.kind !== "directory") {
            bytesTransferred += await stat(file.targetPath).then(value => value.size, () => 0);
          }
        }
        results.push({ operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred });
      }
      return { operations: results };
    }

    const runnerExecutionTarget = {
      kind: "remote" as const,
      transport: "sandbox" as const,
      remoteCwd: spec.remoteCwd,
      environmentId: spec.environmentId,
      leaseId: spec.leaseId,
      providerKey: "sandbox-fixture",
      reusableLeaseConfigured: true,
      effectiveCapabilities: {
        runnerWebSocketIngress: true,
        reusableLeases: true,
        nativeSyncIn: true,
        nativeSyncOut: true,
        persistentProcessSessions: false,
        independentControlCommands: true,
        incrementalSessionOutput: false,
        concurrentSyncOperations: false,
        duplexCommandStream: false,
      },
      sandboxLeaseAcquisition: { outcome: "resumed" as const, providerLeaseId: spec.providerLeaseId },
      runner: sandboxRunner as never,
      async getRunnerIngressEndpoint({ path }: { path: string }) {
        const endpoint = {
          kind: "authenticated_websocket" as const,
          websocketUrl: `wss://127.0.0.1:${tunnel.port}${path}`,
          secretHeaders: [],
          generation: spec.providerLeaseId,
          refresh: async () => endpoint,
          close: async () => undefined,
        };
        return endpoint;
      },
    };

    const commonOptions = {
      db,
      execution: spec.execution,
      runnerInstanceId: spec.runnerInstanceId,
      useRunnerd: true,
      runnerIngressAuthorized: true,
      runnerRemoteCodexPath: spec.wrapperPath,
      runnerEnvironment: {
        PATH: process.env.PATH ?? "",
      },
      runnerExecutionTarget,
      onLog: async (stream: string, text: string) => { log({ kind: "onLog", stream, text: text.slice(0, 800) }); },
      onEvent: async (event: { eventType?: string; message?: string }) => {
        log({ kind: "onEvent", eventType: event.eventType, message: event.message });
      },
    };
    cleanup = async () => {
      await stopReattachWatch().catch(() => undefined);
      await coordinator?.stop().catch(() => undefined);
      await stopCrossProcessWork?.().catch(() => undefined);
      await tunnel.close().catch(() => undefined);
      https.globalAgent.destroy();
      setDefaultCACertificates(previousCerts);
    };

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
          await cleanup?.().catch(() => undefined);
          await closeRegisteredClients(connectionString, { scope: "database" }).catch(() => undefined);
          api.closeAllConnections?.();
          await new Promise<void>(resolveClose => api.close(() => resolveClose()));
          process.exit(0);
        }
      })();
      return shutdown;
    };
    process.on("SIGTERM", () => { void gracefulShutdown(); });

    const sendAndExit = async (message: Record<string, unknown>, exitCode = 0, skipCleanup = false) => {
      await new Promise<void>(resolveSend => process.send?.(message, () => resolveSend()) ?? resolveSend());
      if (!skipCleanup) {
        await cleanup?.().catch(() => undefined);
        await closeRegisteredClients(connectionString, { scope: "database" }).catch(() => undefined);
        api.closeAllConnections?.();
        await new Promise<void>(resolveClose => api.close(() => resolveClose()));
      }
      process.exit(exitCode);
    };

    coordinator = createDeliveryWorkCoordinator({
      owner: db,
      enabled: true,
      crossProcessQueues: true,
      canRun: () => true,
      onError: (error, queue) => {
        log({ kind: "delivery-error", queue, error: error instanceof Error ? error.stack : String(error) });
      },
    });
    if (mode === "resume") {
      let claimedRun = false;
      const claim = async (runIds: string[]) => {
        if (claimedRun || !runIds.includes(spec.runId)) return;
        let claimEntry: Record<string, unknown> | undefined;
        for (let attempt = 0; attempt < 60 && !claimEntry; attempt++) {
          const claims = await claimNativeRestartRecoveries({
            db: db!,
            restartKind: "graceful",
            runIds: [spec.runId],
          });
          const disposition = claims.find(entry => entry.runId === spec.runId) as Record<string, unknown> | undefined;
          if (!disposition || disposition.kind === "awaiting_evidence" || disposition.kind === "blocked") {
            await new Promise(resolveWait => setTimeout(resolveWait, 100));
            continue;
          }
          if (disposition.kind !== "reattach_remote_runner") {
            process.send?.({ phase: "error", error: `unexpected_claim_kind:${JSON.stringify(claims)}` });
            return;
          }
          claimEntry = disposition;
        }
        if (!claimEntry) {
          process.send?.({ phase: "error", error: "resume_claim_missing" });
          return;
        }
        claimedRun = true;
        log({ kind: "resume-claim", claim: claimEntry });
        process.send?.({ phase: "resume-claimed", claimKind: claimEntry.kind, claim: claimEntry });
        const result = await executePaperclipNativeSession({
          ...commonOptions,
          leaseOwner: typeof claimEntry.leaseOwner === "string" ? claimEntry.leaseOwner : undefined,
          restartRecovery: claimEntry as never,
        });
        const summary = {
          exitCode: result.exitCode,
          sessionId: result.sessionId,
          sessionDisplayId: result.sessionDisplayId,
          terminal: result.resultJson?.nativeTerminal,
          resultJson: result.resultJson,
          claimKind: claimEntry.kind,
        };
        log({ kind: "execute-result", result: summary });
        await sendAndExit({ phase: "result", ok: true, result: summary }, 0, true);
      };
      const reattach = registerReattachPhaseWork(coordinator, db, {
        recheckMs: 1_000,
        claim: runIds => claim(runIds),
      });
      if (!reattach) throw new Error("reattach_phase_disabled");
      await reattach.ready;
      process.send?.({ phase: "ready", watching: true });
      return;
    }

    process.send?.({ phase: "started" });
    const executePromise = executePaperclipNativeSession(commonOptions);
    if (mode === "mid-turn") {
      void executePromise.then(result => {
        log({ kind: "execute-settled", result: { exitCode: result.exitCode, sessionId: result.sessionId, sessionDisplayId: result.sessionDisplayId } });
        process.send?.({ phase: "execute-settled", exitCode: result.exitCode });
      }, error => {
        log({ kind: "execute-error", error: error instanceof Error ? `${error.name}: ${error.message}` : String(error) });
        process.send?.({ phase: "execute-error", error: error instanceof Error ? `${error.name}: ${error.message}` : String(error) });
      });
      return;
    }

    const result = await executePromise;
    const summary = {
      exitCode: result.exitCode,
      sessionId: result.sessionId,
      sessionDisplayId: result.sessionDisplayId,
      terminal: result.resultJson?.nativeTerminal,
      resultJson: result.resultJson,
    };
    log({ kind: "execute-result", result: summary });
    await sendAndExit({ phase: "result", ok: true, result: summary });
  } catch (error) {
    log({ kind: "worker-error", error: error instanceof Error ? error.stack : String(error) });
    await cleanup?.().catch(() => undefined);
    await closeRegisteredClients(connectionString, { scope: "database" }).catch(() => undefined);
    api.closeAllConnections?.();
    await new Promise<void>(resolveClose => api.close(() => resolveClose()));
    process.send?.({ phase: "error", error: error instanceof Error ? error.stack : String(error) }, () => process.exit(1));
  }
});
setInterval(() => undefined, 60_000);
