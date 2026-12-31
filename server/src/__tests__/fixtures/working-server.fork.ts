// Fork: one more server on a test's database, in a process of its own. It hears the others and starts what waits, as index.ts sets it up.
import { createDb } from "@paperclipai/db";
import { heartbeatService } from "../../services/heartbeat.js";
import { shareWork } from "../helpers/shared-work.fork.js";

const url = process.env.WORKING_SERVER_DATABASE_URL!;
const db = createDb(url, { maxConnections: 4 }), heartbeat = heartbeatService(db);
const leave = await shareWork(db, url, heartbeat);
process.on("message", () => void (async () => {
  await heartbeat.drainActiveRunExecutions();
  await leave();
  await db.$client.end();
  process.exit(0);
})());
process.send!("ready");
