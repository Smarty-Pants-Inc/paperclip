import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues, nativeRunnerCheckpoints, nativeRunResults } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { waitsBeforeNativeRetrySql } from "../services/pre-dispatch-execution-evidence.js";

/** Fork: whether a run ever reached its provider is read from its own company's rows only. */
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("what shows that a waiting run reached its provider", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("dispatch-evidence-own-company-");
    db = createDb(database.connectionString);
  });
  afterAll(async () => { await db?.$client.end({ timeout: 5 }); await database?.cleanup(); });

  async function company() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Own rows", issuePrefix: `D${companyId.replaceAll("-", "").slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Waiter", status: "idle", role: "engineer", adapterType: "process", adapterConfig: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Wait for the folder", status: "in_progress", assigneeAgentId: agentId });
    return { companyId, agentId, issueId };
  }
  type Company = Awaited<ReturnType<typeof company>>;

  const tables: Record<string, (owner: Company, runId: string) => Promise<unknown>> = {
    "a checkpoint": ({ companyId, issueId }, runId) => db.transaction(async tx => {
      // The database refuses such a row of another company by its keys; the read must not depend on that.
      await tx.execute(sql`set local session_replication_role = replica`);
      await tx.insert(nativeRunnerCheckpoints).values({ companyId, issueId, runId, part: "header", material: {} });
    }),
    "a result": ({ companyId, issueId }, runId) => db.transaction(async tx => {
      await tx.execute(sql`set local session_replication_role = replica`);
      await tx.insert(nativeRunResults).values({ companyId, issueId, runId, completionContractId: randomUUID(), serverFingerprint: "f", schemaStatus: "accepted", canonicalSha256: "0".repeat(64), resultJson: {} });
    }),
    "an event": ({ companyId, agentId }, runId) => db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 1, eventType: "turn.started" }),
  };

  it.each(Object.keys(tables))("reads %s of the run's own company, not one of another company with the same run id", async table => {
    const own = await company(), other = await company();
    const source = { id: randomUUID(), agentId: own.agentId };
    const waiting = async () => {
      const [run] = await db.insert(heartbeatRuns).values({ companyId: own.companyId, agentId: own.agentId, issueId: own.issueId, invocationSource: "assignment",
        runtimeMode: "native", status: "cancelled", errorCode: "workspace_busy", finishedAt: new Date(),
        resultJson: { executionRecovery: { kind: "workspace_wait", providerWorkStarted: false }, cancellation: { source: "control_plane", expected: true, initiator: { type: "system" } } },
      }).returning();
      return run!.id;
    };
    const stillWaits = async (runId: string) => (await db.select({ waits: sql<boolean>`${waitsBeforeNativeRetrySql(source, own.issueId, null)}` })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.waits;
    const [theirs, ours] = [await waiting(), await waiting()];
    expect(await stillWaits(theirs)).toBe(true);
    await tables[table]!(other, theirs);
    expect(await stillWaits(theirs)).toBe(true);
    await tables[table]!(own, ours);
    expect(await stillWaits(ours)).toBe(false);
  });
});
