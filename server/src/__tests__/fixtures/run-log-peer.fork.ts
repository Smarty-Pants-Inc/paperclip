// Fork-only. One more server process for run-log-background-flush.fork.integration.test.ts. It serves pages, as far as its peers can hear,
// and does nothing else. It answers once its first word went round, so every process that listened by then has it too.
import { createDb } from "@paperclipai/db";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { startCrossProcessWork } from "../../services/cross-process-work.js";
import { registerRunLogWatch, RUN_LOG_WATCH_TOPIC } from "../../services/run-log-watch.fork.js";

const databaseUrl = process.env.RUN_LOG_API_DATABASE_URL!;
const db = createDb(databaseUrl, { maxConnections: 2 });
await startCrossProcessWork(db, databaseUrl);
const heard = new Promise<void>(resolve => { subscribeDatabaseWork(db, RUN_LOG_WATCH_TOPIC, (event, items) => { if (event === "settled" && items?.size) resolve(); }); });
registerRunLogWatch(db);
await heard;
process.on("disconnect", () => process.exit(0));
process.send!({ ready: true });
