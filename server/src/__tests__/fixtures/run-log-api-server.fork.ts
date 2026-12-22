// Fork-only. The API server process for run-log-background-flush.fork.integration.test.ts: the real routes and the real page socket,
// connected to the other server processes only through PostgreSQL. It owns no run.
import { createDb, provisionProcessWorkClaims } from "@paperclipai/db";
import { startRunnerApiTestServer } from "../helpers/runner-api-server.js";
import { registerCrossProcessLiveEvents } from "../../realtime/cross-process-live-events.js";
import { startCrossProcessWork } from "../../services/cross-process-work.js";
import { provisionInstanceScanLease } from "../../services/instance-scan-lease.js";
import { registerRunLogWatch } from "../../services/run-log-watch.fork.js";

// As at a server's start: these tables are outside the migration sequence.
const schema = createDb(process.env.RUN_LOG_API_DATABASE_URL!);
await provisionProcessWorkClaims(schema);
await provisionInstanceScanLease(schema);
await schema.$client.end();

let live: ReturnType<typeof registerCrossProcessLiveEvents> | undefined;
const server = await startRunnerApiTestServer({ humanSessions: true, liveEvents: true, databaseUrl: process.env.RUN_LOG_API_DATABASE_URL,
  subscribeLiveEvents: db => (company, event, resync) => (live ??= registerCrossProcessLiveEvents(db)).subscribe(company, event, resync) });
const stopWork = await startCrossProcessWork(server.db, server.databaseUrl, () => false);
live ??= registerCrossProcessLiveEvents(server.db);
await live.ready;
const watch = registerRunLogWatch(server.db);
process.on("message", async (message: { signIn: string } | "close") => {
  if (message !== "close") { process.send!({ cookie: await server.humanSession(message.signIn) }); return; }
  watch.stop();
  await live!.stop();
  await stopWork();
  await server.close();
  process.exit(0);
});
process.on("disconnect", () => process.exit(0));
process.send!({ apiUrl: server.apiUrl });
