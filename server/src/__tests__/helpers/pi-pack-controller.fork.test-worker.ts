import { createServer } from "node:http";
import { createDb } from "@paperclipai/db";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { registerLocalRuntimeApiServer } from "../../runtime-api.js";
import { executePaperclipNativeSession } from "../../services/native-runtime/native-session-executor.js";
import { DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { boxRunner } from "./pi-pack-box.fork.js";

/**
 * Fork (pi_rpc): a real controller process that ends at the moment it would start the box's Runner. By then it has rotated
 * the conversation to its run and saved the queued run.attach; nothing was sent, and no Runner starts.
 */
process.once("message", async (input: { connectionString: string; boxPid: number; websocketUrl: string; generation: string;
  target: Omit<AdapterSandboxExecutionTarget, "runner" | "getRunnerIngressEndpoint">;
  /** Provider fields this controller writes otherwise in the attachment it queues. */
  edit: Record<string, unknown>;
  options: Omit<Parameters<typeof executePaperclipNativeSession>[0], "db" | "runnerExecutionTarget"> }) => {
  const api = createServer((_request, response) => response.writeHead(404).end());
  registerLocalRuntimeApiServer(api);
  await new Promise<void>(resolve => api.listen(0, "127.0.0.1", resolve));
  const edited = (payload: Record<string, unknown>) => ({ ...payload, provider: { ...payload.provider as object, ...input.edit } });
  const { persistRunAttachTemplate, queueCommand } = DurablePrpControlPlane.prototype;
  if (Object.keys(input.edit).length) {
    DurablePrpControlPlane.prototype.persistRunAttachTemplate = function (template) { persistRunAttachTemplate.call(this, edited(template)); };
    DurablePrpControlPlane.prototype.queueCommand = function (type, payload, ...rest) {
      return queueCommand.call(this, type, type === "run.attach" ? edited(payload!) : payload, ...rest);
    };
  }
  const box = boxRunner({ pid: input.boxPid });
  await executePaperclipNativeSession({ ...input.options, db: createDb(input.connectionString), runnerExecutionTarget: { ...input.target,
    runner: { ...box, async execute(command) {
      if (command.args?.includes("paperclip-runner-launch")) process.kill(process.pid, "SIGKILL");
      return box.execute(command);
    } },
    async getRunnerIngressEndpoint({ path }) {
      const endpoint = { kind: "authenticated_websocket" as const, websocketUrl: `${input.websocketUrl}${path}`, secretHeaders: [],
        generation: input.generation, refresh: async () => endpoint, close: async () => {} };
      return endpoint;
    } },
  }).catch((error: unknown) => { process.exitCode = error instanceof Error ? 3 : 4; });
  // Its own errors can quote what it was given, so it says only that it ended before the launch, and how.
  process.exit();
});
