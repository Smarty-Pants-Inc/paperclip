// Fork-only. The API server process for run-log-closed-whole.fork.integration.test.ts: the real routes over the real log store. It owns
// no run, and learns of another process's writes only from PostgreSQL and the object store.
import { startRunnerApiTestServer } from "../helpers/runner-api-server.js";

const server = await startRunnerApiTestServer({ humanSessions: true, databaseUrl: process.env.RUN_LOG_API_DATABASE_URL });
process.on("message", async (message: { signIn: string } | "close") => {
  if (message !== "close") { process.send!({ cookie: await server.humanSession(message.signIn) }); return; }
  await server.close();
  process.exit(0);
});
process.on("disconnect", () => process.exit(0));
process.send!({ apiUrl: server.apiUrl });
