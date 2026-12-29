// Another server on the same database, in a process of its own: a person closes one task there, over the real task route, and the
// server wakes the task that waited for it. It says when it's ready, and closes the task that it's then told.
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { agentWakeupRequests, createDb } from "@paperclipai/db";
import { errorHandler } from "../../middleware/error-handler.js";
import { issueRoutes } from "../../routes/issues.js";

async function main() {
  const db = createDb(process.env.PEER_DATABASE_URL!);
  await db.execute(sql`select 1`);
  process.stdout.write("READY\n");
  const told = await process.stdin[Symbol.asyncIterator]().next();
  if (told.done) process.exit(1); // The test has ended.
  const { companyId, userId, taskId, waitingTaskId } = JSON.parse(String(told.value)) as Record<string, string>;
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId, companyIds: [companyId!], isInstanceAdmin: true } as never; next(); });
  app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
  app.use(errorHandler);
  const closed = await request(app).patch(`/api/issues/${taskId}`).send({ status: "done" });
  if (closed.status !== 200) throw new Error(`The task was not closed: ${closed.status} ${JSON.stringify(closed.body)}`);
  // The wake goes out after the answer.
  for (const until = Date.now() + 20_000; ;) {
    const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId!),
      eq(agentWakeupRequests.reason, "issue_blockers_resolved"), sql`${agentWakeupRequests.payload}->>'issueId' = ${waitingTaskId}`));
    if (wake) break;
    if (Date.now() > until) throw new Error("The waiting task was not woken.");
    await new Promise(resolve => setTimeout(resolve, 20));
  }
  process.stdout.write("DONE\n", () => process.exit(0));
}
void main().catch(error => { console.error(error); process.exit(1); });
