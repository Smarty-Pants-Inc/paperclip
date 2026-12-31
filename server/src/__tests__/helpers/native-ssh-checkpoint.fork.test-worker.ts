import { createServer } from "node:http";
import { closeRegisteredClients, createDb } from "@paperclipai/db";
import { setupRunnerPrpWebSocketServer } from "../../realtime/runner-prp-ws.js";
import { registerLocalRuntimeApiServer } from "../../runtime-api.js";
import { executePaperclipNativeSession } from "../../services/native-runtime/native-session-executor.js";
import { nativeSessionCleanupBlock } from "../../vendor/paperclip-runner/index.js";

// A controller per turn. Only the database, controller files and SSH workspace survive a restart.
process.once("message", async ({ connectionString, options }: {
  connectionString: string;
  options: Omit<Parameters<typeof executePaperclipNativeSession>[0], "db">;
}) => {
  const api = createServer();
  registerLocalRuntimeApiServer(api);
  await new Promise<void>(resolve => api.listen(0, "127.0.0.1", resolve));
  setupRunnerPrpWebSocketServer(api);
  const { companyId, issueId } = options.execution.binding;
  let result;
  try {
    const run = await executePaperclipNativeSession({ ...options, db: createDb(connectionString) });
    result = { exitCode: run.exitCode };
  } catch (error) {
    // Never print the launch options: they contain the fixture's SSH key.
    result = { error: error instanceof Error ? error.message : "execution failed" };
  } finally {
    api.closeAllConnections();
    api.close();
    await closeRegisteredClients(connectionString, { scope: "database" });
  }
  const cleanup = nativeSessionCleanupBlock({ companyId, issueId: issueId! });
  process.send!({ ...result, cleanup }, () => process.exit(0));
});
