import { randomUUID } from "node:crypto";
import { createInterface } from "node:readline";
import { PassThrough } from "node:stream";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { companies, createDb, environments, sandboxCreationOperations, type Db } from "@paperclipai/db";
import {
  createRequest, definePlugin, isJsonRpcResponse, JsonRpcCallError, parseMessage,
  PluginEnvironmentAcquisitionError, serializeMessage, startWorkerRpcHost,
} from "@paperclipai/plugin-sdk";
import { emergencyStopCompany, getCompanyStopStatus } from "../services/company-emergency-stop.js";
import { createOwnedSandbox, recordSandboxCreationResource } from "../services/sandbox-creation-operations.js";
import { startRecoveryPostgres } from "./helpers/recovery-postgres.js";

describe("Emergency STOP after a refused sandbox", () => {
  let database: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: Db;
  const environmentId = randomUUID(), pluginId = randomUUID();
  const actor = { actorType: "user" as const, actorId: randomUUID() };

  beforeAll(async () => {
    database = await startRecoveryPostgres("refused-sandbox-");
    db = createDb(database.connectionString);
    await db.insert(environments).values({ id: environmentId, name: "Example sandbox", driver: "sandbox" });
  }, 90_000);
  afterAll(async () => { await database?.cleanup(); });

  // Same refusal text and diagnostic in every case. Only the provider knows
  // whether another request under this creation can still produce a box.
  async function refuse(companyId: string, answer: "confirmed" | "unknown" | "foreign" | "incomplete" | "conflicting") {
    const message = "Host refused [blocked_host]";
    const acquisition = createOwnedSandbox(db, {
      companyId, environmentId, pluginId, provider: "example", driverKey: "example",
      config: {}, metadata: { driver: "sandbox", sandboxProviderPlugin: true },
    }, async ({ id, runId }) => {
      if (answer === "conflicting") {
        await recordSandboxCreationResource(db, { id, companyId, environmentId, providerLeaseId: "other-box" });
      }
      const stdin = new PassThrough(), stdout = new PassThrough();
      const lines = createInterface({ input: stdout });
      const worker = startWorkerRpcHost({ stdin, stdout, plugin: definePlugin({
        async setup() {},
        async onEnvironmentAcquireLease(params) {
          throw new PluginEnvironmentAcquisitionError(message,
            { phase: "create", elapsedMs: 1200, budgetMs: 90000 }, undefined,
            answer === "unknown" ? undefined : {
              outcome: "all_stopped", companyId: params.companyId, environmentId: params.environmentId, runId: params.runId,
              attemptId: answer === "foreign" ? randomUUID() : params.creationOperationId!,
              providerLeaseId: answer === "incomplete" ? "" : "box-example",
            });
        },
      }) });
      try {
        stdin.write(serializeMessage(createRequest("environmentAcquireLease", {
          companyId, environmentId, runId, creationOperationId: id, driverKey: "example", config: {},
        })));
        for await (const line of lines) {
          const response = parseMessage(line);
          if (isJsonRpcResponse(response) && "error" in response && response.error) throw new JsonRpcCallError(response.error);
        }
        throw new Error("Missing acquisition refusal");
      } finally {
        worker.stop();
        lines.close();
        stdin.destroy();
        stdout.destroy();
      }
    });
    await expect(acquisition).rejects.toThrow(message);
  }

  function states(companyId: string) {
    return db.select({ state: sandboxCreationOperations.state }).from(sandboxCreationOperations)
      .where(eq(sandboxCreationOperations.companyId, companyId)).orderBy(sandboxCreationOperations.createdAt);
  }

  it("verifies STOP immediately when the provider confirmed the entire creation stopped", async () => {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "All off", issuePrefix: "OFF" });
    await refuse(companyId, "confirmed");
    await emergencyStopCompany(db, companyId, { actor });
    expect.soft(await getCompanyStopStatus(db, companyId)).toMatchObject({ verifiedStopped: true, olderPendingCreationCount: 0 });
    expect(await states(companyId)).toEqual([{ state: "resolved" }]);
  });

  it.each(["unknown", "foreign", "incomplete", "conflicting"] as const)("keeps STOP in progress for a separate %s answer", async answer => {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Still waiting", issuePrefix: answer.toUpperCase() });
    await refuse(companyId, answer);
    await refuse(companyId, "confirmed");
    await emergencyStopCompany(db, companyId, { actor });
    expect(await getCompanyStopStatus(db, companyId)).toMatchObject({ verifiedStopped: false, olderPendingCreationCount: 0 });
    expect(await states(companyId)).toEqual([{ state: "pending" }, { state: "resolved" }]);
  });
});
