import { createDb } from "@paperclipai/db";
import { currentControllerProcess } from "../../services/controller-process-identity.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { createRunStartHandover, registerRunStartHandover } from "../../services/run-start-handover.js";

// Fork-only: one fresh controller process for the start-ramp integration test.
// Everything here is the real controller, delivery worker, wake queue, claim and
// PostgreSQL path. Executions are held open at the executor boundary only when a
// test asks for it; otherwise the process adapter's command finishes the run.
// The clock is the real clock: no Date or timer substitution.

type Envelope = { requestId?: string };
type StartCommand = Envelope & { type: "start"; databaseUrl: string; holdExecutions: boolean };
type WakeCommand = Envelope & { type: "wake"; agentId: string; options: Parameters<ReturnType<typeof heartbeatService>["wakeup"]>[1] };
type StopCommand = Envelope & { type: "stop" };
type Command = StartCommand | WakeCommand | StopCommand;

function errorCode(error: unknown): string {
  if (error && typeof error === "object") {
    const code = (error as { code?: unknown }).code;
    if (typeof code === "string" && code) return code;
    const name = (error as { name?: unknown }).name;
    if (typeof name === "string" && name) return name;
  }
  return "ControllerWorkerError";
}

function replyError(command: Command, error: unknown) {
  if (!process.connected) return;
  const errorCodeValue = errorCode(error);
  process.send!({ ok: false, errorCode: errorCodeValue, command: command.type, requestId: command.requestId });
}

async function start(command: StartCommand) {
  const db = createDb(command.databaseUrl, { maxConnections: 2 });
  const coordinator = createDeliveryWorkCoordinator({
    owner: db, canRun: () => true, onError: error => { throw error; },
  });
  const end = Promise.withResolvers<void>();
  // The hand-over lease lives in PostgreSQL's clock; give this short-lived test
  // process a lease long enough that the run cannot expire it during a test.
  const starts = createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => true,
    timing: { ttlMs: 3_600_000, renewMs: 3_600_000, maxMs: 3_600_000, recheckMs: 3_600_000,
      skipHintMinMs: 3_600_000, clearRetryMs: 3_600_000 } });
  registerRunStartHandover(starts);
  await starts.ready;
  await starts.begin();
  if (!starts.isReady()) {
    const error = new Error("controller not ready");
    (error as Error & { code?: string }).code = "controller_not_ready";
    throw error;
  }
  // Record just before the dispatcher boots so the test can map database
  // started_at times to the ramp's step windows without guessing.
  const epoch = Date.now();
  const heartbeat = heartbeatService(db, {
    beforeRunAttempt: command.holdExecutions ? () => end.promise : async () => {},
  });
  const work = heartbeat.registerRunDispatchWork(coordinator, () => true);
  await work.ready;
  const identity = await currentControllerProcess();
  let stopping = false;
  process.on("message", (cmd: Command) => {
    void (async () => {
      try {
        if (cmd.type === "stop") {
          if (stopping) return;
          stopping = true;
          await work.stop().catch(() => {});
          await starts.stop().catch(() => {});
          await coordinator.stop().catch(() => {});
          end.resolve();
          await Promise.race([
            heartbeat.drainActiveRunExecutions().catch(() => {}),
            new Promise(resolve => setTimeout(resolve, 1_500)),
          ]);
          await db.$client.end().catch(() => {});
          try { process.disconnect(); } catch { /* already disconnected */ }
          process.exit(0);
          return;
        }
        if (cmd.type === "wake") {
          const run = await heartbeat.wakeup(cmd.agentId, cmd.options);
          if (process.connected) {
            process.send!({ ok: true, requestId: cmd.requestId, runId: run?.id ?? null,
              wakeupRequestId: run?.wakeupRequestId ?? null, status: run?.status ?? null });
          }
          return;
        }
        if (process.connected) process.send!({ ok: false, errorCode: "UnknownCommand",
          command: (cmd as { type?: unknown }).type, requestId: cmd.requestId });
      } catch (error) {
        replyError(cmd, error);
      }
    })();
  });
  process.send!({ ok: true, requestId: command.requestId, ...identity, epoch });
}

process.once("message", (command: StartCommand) => {
  void start(command).catch(error => {
    if (!process.connected) return;
    const errorCodeValue = errorCode(error);
    process.send!({ ok: false, errorCode: errorCodeValue, command: "start", requestId: command.requestId },
      () => process.exit(1));
  });
});
