// test-budget:allow-standalone-db: black-box server tests cover the live-run retry control, attempt cap, and terminal-run cleanup transfer of creation recovery against embedded Postgres.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  createDb,
  environmentLeases,
  environments,
  heartbeatRuns,
  sandboxCreationOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { recoverSandboxCreations } from "../services/sandbox-creation-operations.js";
import {
  SANDBOX_CREATION_RECOVERY_ATTEMPT_CAP,
  SANDBOX_CREATION_RECOVERY_ATTEMPTS_METADATA_KEY,
} from "../services/environment-cleanup-state.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

suite("sandbox creation recovery controls", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let companyId: string;
  let agentId: string;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-sandbox-creation-recovery-controls-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID();
    agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Creation recovery controls", issuePrefix: "CRC" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Sandbox control agent", role: "engineer", adapterType: "paperclip_runner" });
  }, 90_000);

  afterAll(async () => { await temporary?.cleanup(); });

  async function seedOperation(runStatus: string, metadata: Record<string, unknown>) {
    const environmentId = randomUUID();
    const runId = randomUUID();
    const operationId = randomUUID();
    await db.insert(environments).values({
      id: environmentId, name: `Sandbox ${environmentId}`, driver: "sandbox",
      config: { provider: "creation-fixture", image: "fixture", reuseLease: false },
    });
    const finishedAt = ["succeeded", "interrupted", "failed", "cancelled", "timed_out"].includes(runStatus)
      ? new Date(Date.now() - 60 * 60_000) : null;
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, invocationSource: "assignment", status: runStatus,
      startedAt: new Date(Date.now() - 2 * 60_000), ...(finishedAt ? { finishedAt } : {}),
    });
    await db.insert(sandboxCreationOperations).values({
      id: operationId, companyId, environmentId, originalEnvironmentId: environmentId,
      runId, provider: "plugin:creation-fixture:tasks", pluginId: randomUUID(), driverKey: "tasks",
      state: "pending", config: {}, metadata, nextAttemptAt: new Date(Date.now() - 60_000),
    });
    return { environmentId, runId, operationId };
  }

  async function operationById(id: string) {
    const [row] = await db.select().from(sandboxCreationOperations).where(eq(sandboxCreationOperations.id, id));
    return row;
  }

  it("keeps retrying a pending operation whose run is still running", async () => {
    const seeded = await seedOperation("running", {
      driver: "plugin", purpose: "login", creationControllerLost: true,
    });
    let inspections = 0;
    const inspect = async () => {
      inspections += 1;
      return null;
    };

    await recoverSandboxCreations(db, inspect);
    const afterFirst = await operationById(seeded.operationId);
    expect(afterFirst!.state).toBe("pending");
    expect(afterFirst!.nextAttemptAt.getTime()).toBeGreaterThan(Date.now());
    expect(afterFirst!.metadata[SANDBOX_CREATION_RECOVERY_ATTEMPTS_METADATA_KEY]).toBe(1);

    await db.update(sandboxCreationOperations)
      .set({ nextAttemptAt: new Date(Date.now() - 60_000) })
      .where(eq(sandboxCreationOperations.id, seeded.operationId));
    await recoverSandboxCreations(db, inspect);
    const afterSecond = await operationById(seeded.operationId);
    expect(inspections).toBe(2);
    expect(afterSecond!.state).toBe("pending");
    expect(afterSecond!.metadata[SANDBOX_CREATION_RECOVERY_ATTEMPTS_METADATA_KEY]).toBe(2);
  }, 90_000);

  it("closes a pending operation once its recovery attempts reach the cap", async () => {
    const seeded = await seedOperation("running", {
      driver: "plugin", purpose: "login", creationControllerLost: true,
    });
    let inspections = 0;
    const inspect = async () => {
      inspections += 1;
      return null;
    };

    for (let attempt = 1; attempt <= SANDBOX_CREATION_RECOVERY_ATTEMPT_CAP; attempt++) {
      await recoverSandboxCreations(db, inspect);
      const row = await operationById(seeded.operationId);
      if (attempt < SANDBOX_CREATION_RECOVERY_ATTEMPT_CAP) {
        expect(row!.state).toBe("pending");
        expect(row!.metadata[SANDBOX_CREATION_RECOVERY_ATTEMPTS_METADATA_KEY]).toBe(attempt);
        await db.update(sandboxCreationOperations)
          .set({ nextAttemptAt: new Date(Date.now() - 60_000) })
          .where(eq(sandboxCreationOperations.id, seeded.operationId));
      } else {
        expect(row!.state).toBe("needs_reconciliation");
        expect(row!.metadata.creationReconciliationReason).toBe("recovery_attempts_exhausted");
        expect(row!.metadata[SANDBOX_CREATION_RECOVERY_ATTEMPTS_METADATA_KEY]).toBe(SANDBOX_CREATION_RECOVERY_ATTEMPT_CAP);
      }
    }

    await db.update(sandboxCreationOperations)
      .set({ nextAttemptAt: new Date(Date.now() - 60_000) })
      .where(eq(sandboxCreationOperations.id, seeded.operationId));
    await recoverSandboxCreations(db, inspect);
    expect(inspections).toBe(SANDBOX_CREATION_RECOVERY_ATTEMPT_CAP);
    expect((await operationById(seeded.operationId))!.state).toBe("needs_reconciliation");
  }, 90_000);

  it("moves a terminal run's operation with a provider lease to cleanup_pending", async () => {
    const seeded = await seedOperation("failed", {
      driver: "plugin", purpose: "login", creationControllerLost: true,
      creationProviderLeaseId: "provider-lease-terminal-1",
      creationProviderMetadata: { region: "test" },
    });
    let inspections = 0;
    const inspect = async () => {
      inspections += 1;
      return null;
    };

    await recoverSandboxCreations(db, inspect);
    const operation = await operationById(seeded.operationId);
    expect(inspections).toBe(1);
    expect(operation!.state).toBe("cleanup_pending");
    expect(operation!.leaseId).toBeTruthy();
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, operation!.leaseId!));
    expect(lease?.status).toBe("pending_cleanup");
    expect(lease?.providerLeaseId).toBe("provider-lease-terminal-1");

    await db.update(sandboxCreationOperations)
      .set({ nextAttemptAt: new Date(Date.now() - 60_000) })
      .where(eq(sandboxCreationOperations.id, seeded.operationId));
    await recoverSandboxCreations(db, inspect);
    expect(inspections).toBe(1);
    expect((await operationById(seeded.operationId))!.state).toBe("cleanup_pending");
  }, 90_000);
});
