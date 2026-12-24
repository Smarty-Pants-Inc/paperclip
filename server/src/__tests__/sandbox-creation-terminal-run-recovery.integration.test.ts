// test-budget:allow-standalone-db: one new server test file covers the creation recovery sweep retrying a finished run's operation against embedded Postgres.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  createDb,
  environments,
  heartbeatRuns,
  sandboxCreationOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { recoverSandboxCreations } from "../services/sandbox-creation-operations.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

suite("pending sandbox creation operations of finished runs", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let companyId: string;
  let agentId: string;
  let environmentId: string;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-sandbox-creation-terminal-run-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID();
    agentId = randomUUID();
    environmentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Creation recovery", issuePrefix: "CRR" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Sandbox agent", role: "engineer", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: environmentId, name: "Sandbox", driver: "sandbox",
      config: { provider: "creation-fixture", image: "fixture", reuseLease: false } });
  }, 90_000);

  afterAll(async () => { await temporary?.cleanup(); });

  it("closes or stops retrying a terminal run's pending operation after the first recovery failure", async () => {
    const runId = randomUUID();
    const operationId = randomUUID();
    const finishedAt = new Date(Date.now() - 60 * 60_000);
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, invocationSource: "assignment", status: "failed",
      errorCode: "setup_failed", startedAt: new Date(finishedAt.getTime() - 60_000), finishedAt,
    });
    await db.insert(sandboxCreationOperations).values({
      id: operationId, companyId, environmentId, originalEnvironmentId: environmentId,
      runId, provider: "plugin:creation-fixture:tasks", pluginId: randomUUID(), driverKey: "tasks",
      state: "pending", config: {},
      metadata: { driver: "plugin", purpose: "login", creationControllerLost: true },
      nextAttemptAt: new Date(Date.now() - 60_000),
    });

    let inspections = 0;
    const inspect = async () => {
      inspections += 1;
      return null;
    };

    // First sweep: recovery fails while the run is already terminal. On the
    // current code the catch stores a five-minute retry and keeps it pending.
    await recoverSandboxCreations(db, inspect);
    const [afterFirst] = await db.select().from(sandboxCreationOperations)
      .where(eq(sandboxCreationOperations.id, operationId));

    // Let the saved retry deadline pass and run the sweep again.
    await db.update(sandboxCreationOperations)
      .set({ nextAttemptAt: new Date(Date.now() - 60_000) })
      .where(eq(sandboxCreationOperations.id, operationId));
    await recoverSandboxCreations(db, inspect);
    const [afterSecond] = await db.select().from(sandboxCreationOperations)
      .where(eq(sandboxCreationOperations.id, operationId));

    expect(
      afterFirst!.state !== "pending" || inspections === 1,
      `finished run's operation stayed pending and was retried ` +
        `(firstState=${afterFirst!.state}, finalState=${afterSecond!.state}, inspections=${inspections}, ` +
        `nextAttemptAt=${afterSecond!.nextAttemptAt.toISOString()})`,
    ).toBe(true);
  }, 90_000);
});
