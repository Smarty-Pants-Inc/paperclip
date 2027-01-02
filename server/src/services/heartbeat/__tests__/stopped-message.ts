import { randomUUID } from "node:crypto";
import { agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, type Db } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, expect } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "../../../__tests__/helpers/embedded-postgres.js";
import { heartbeatService } from "../../heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../run-admission.js";
import { createHeartbeatRunState } from "../run-state.js";

export function stoppedMessagePostgres(name: string) {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    closeProcessRunAdmission();
    database = await startEmbeddedPostgresTestDatabase(name);
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end();
    await database?.cleanup();
  });

  return async () => {
    const [company] = await db.insert(companies).values({ name, issuePrefix: randomUUID().slice(0, 6).toUpperCase() }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Worker", adapterType: "codex_local" }).returning();
    const heartbeat = heartbeatService(db);
    async function check(runId: string, row: "whole" | "shortened", starts: boolean) {
      const stopped = row === "whole"
        ? (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]
        : await createHeartbeatRunState(db).getRunExecutionWait(company.id, runId);
      await heartbeat.resumeRemoteStopComments(stopped!);
      const runs = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agent.id));
      expect(runs.map(run => run.status).sort()).toEqual(starts ? ["cancelled", "queued"] : ["cancelled"]);
    }
    return { db, company, agent, check };
  };
}
