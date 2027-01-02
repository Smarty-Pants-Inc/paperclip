// A second controller process. Only the external provider's RPC replies are scripted.
import { once } from "node:events";
import { eq } from "drizzle-orm";
import { createDb, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { createNativeSessionBackend } from "../../vendor/paperclip-runner/index.js";
import { startCrossProcessWork } from "../../services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { registerNativeCommandTopics } from "../../services/native-runtime/native-command-delivery.js";
import { registerNativeCancellationDelivery } from "../../services/native-runtime/native-cancellation-delivery.js";
import { currentNativeControllerIdentity } from "../../services/native-runtime/native-restart-recovery.js";
import { executePaperclipNativeSession } from "../../services/native-runtime/native-session-executor.js";

const [url] = await once(process, "message");
const db = createDb(url);
const controller = await currentNativeControllerIdentity();
registerNativeCommandTopics(db);
await startCrossProcessWork(db, url);
const report = (event: string) => process.send!(event);
const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true,
  onError: e => report("error:" + String(e)) });

const attach = Promise.withResolvers<void>();
async function run(runId: string, takeover: boolean, hang: boolean, silent: boolean) {
  const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
  const execution = row!.runnerProfileJson!.nativeExecutionInput as NativeExecutionInputV1;
  const leaseOwner = controller.bootId;
  if (takeover) await db.update(nativeRunFinalizations).set({ controllerBootId: controller.bootId, controllerPid: process.pid,
    controllerGeneration: 2, leaseOwner, leaseExpiresAt: new Date(Date.now() + 60_000) }).where(eq(nativeRunFinalizations.runId, runId));
  const closed = Promise.withResolvers<void>(), interrupted = Promise.withResolvers<void>();
  const turn = { id: "turn-1", status: "inProgress", items: [] };
  const thread = { id: "thread", sessionId: "conversation", cwd: execution.workspace.cwd, turns: takeover ? [turn] : [] };
  const runnerInstanceId = row!.runnerInstanceId!;
  const backend = createNativeSessionBackend(execution, { runnerInstanceId, codexTransportFactory: () => ({
    async request(method, params) {
      if (method === "thread/resume") {
        report("attaching:" + runId);
        await attach.promise;
      }
      if (method === "thread/turns/list") return { data: thread.turns, nextCursor: null };
      if (method === "thread/turns/items/list") return { data: [], nextCursor: null };
      if (method.startsWith("thread/")) return { thread, model: execution.provider.model };
      if (method === "turn/start") return { turn };
      if (method === "turn/interrupt") {
        report(String(params.reason) + ":" + runId);
        if (hang) await closed.promise;
        else setImmediate(interrupted.resolve);
      }
      return {};
    },
    notify() {}, setServerRequestHandler() {},
    async *notifications() {
      if (await Promise.race([closed.promise.then(() => false), interrupted.promise.then(() => true)])) {
        // Pi answers a gentle Stop with a final reply, not a bare terminal.
        if (!silent) yield { method: "item/completed", params: { threadId: thread.id, turnId: turn.id,
          item: { id: "turn-1:stopped", type: "agentMessage", phase: "final_answer", text: "Stopped." } } };
        yield { method: "turn/completed", params: { threadId: thread.id, turn: { ...turn, status: "completed" } } };
        await closed.promise;
      }
    },
    async close() { closed.resolve(); },
  }) });
  const reply = await executePaperclipNativeSession({ db, execution, runnerInstanceId, backend, ...(takeover ? { leaseOwner,
    restartRecovery: { kind: "reattach_existing_runner" as const, runId, leaseOwner, controllerGeneration: 2,
      providerAttempt: 1, restartKind: "hot" as const, recoveryRequestId: null,
      process: { pid: process.pid, processGroupId: null, startedAt: controller.processStartedAt.toISOString() } } } : {}) });
  report("exitCode=" + reply.exitCode + ":" + runId);
}

process.on("message", async ({ runId, takeover, hang, silent, deliver, release }) => {
  if (release) attach.resolve();
  if (runId) void run(runId, takeover, hang, silent).catch(e => report("ended:" + String(e)));
  if (deliver) {
    await registerNativeCancellationDelivery(db, coordinator).ready;
    report("scanned");
  }
});
report("ready");
