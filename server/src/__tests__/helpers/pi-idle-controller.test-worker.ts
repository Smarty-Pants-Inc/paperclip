// Fork: the first controller really exits between turns. The box lives in
// the parent process, as does its TLS router, and survives the controller.
import { randomUUID } from "node:crypto";
import { createToolGatewayService } from "../../services/tool-gateway.js";
import { registerAssignedMcpGateway } from "../../services/native-runtime/assigned-mcp-tools.js";
import { usesLiveApps } from "../../services/native-runtime/app-tool-contract.js";
import { createServer } from "node:http";
import { createDb } from "@paperclipai/db";
import { registerLocalRuntimeApiServer } from "../../runtime-api.js";
import { executePaperclipNativeSession } from "../../services/native-runtime/native-session-executor.js";
import { boxRunner } from "./pi-box-runner.js";

process.once("message", async (input: {
  connectionString: string; pid: number; commands?: string; url: string; generation: string;
  options: Parameters<typeof executePaperclipNativeSession>[0];
}) => {
  const api = createServer((_request, response) => response.writeHead(404).end());
  registerLocalRuntimeApiServer(api);
  const db = createDb(input.connectionString);
  if (usesLiveApps(input.options.execution))
    registerAssignedMcpGateway(db, createToolGatewayService(db, { toolActionSigningSecret: randomUUID() }));
  try {
    await new Promise<void>(resolve => api.listen(0, "127.0.0.1", resolve));
    const target = input.options.runnerExecutionTarget;
    if (target?.kind !== "remote" || target.transport !== "sandbox") throw new Error("expected a remote sandbox");
    const result = await executePaperclipNativeSession({ ...input.options, db,
      runnerExecutionTarget: { ...target, runner: boxRunner(input), async getRunnerIngressEndpoint({ path }) {
        const endpoint = { kind: "authenticated_websocket" as const, websocketUrl: `${input.url}${path}`, secretHeaders: [],
          generation: input.generation, refresh: async () => endpoint, close: async () => {} };
        return endpoint;
      } },
      onLog: async (_stream, line) => { process.send?.({ line }); },
    });
    process.send?.({ result });
  } catch (error) {
    process.send?.({ error: String(error) });
  }
});
