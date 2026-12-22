// test-budget:allow-standalone-db: fork-only caught RED for a refused dial reported after its run's object log was closed; it needs the real store and the real event rows.
// Fork: a warm Runner's connection outlives the run that opened it. A dial the provider refuses while the Runner is idle
// is reported to that run after its object log was closed: the line is kept on the run, and is no storage failure.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createMaintenanceS3Boundary } from "../../__tests__/helpers/maintenance/s3-boundary.js";
import { createS3StorageProvider } from "../../storage/s3-provider.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { createAgentIdentityRedactor } from "../agent-identity-redaction.js";
import { createObjectRunLogStore } from "../object-run-log-store.js";
import { createHeartbeatRunOutput } from "./run-output.js";

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("a refused dial after the run's log was closed", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  const { server } = createMaintenanceS3Boundary();
  const saved = { id: process.env.AWS_ACCESS_KEY_ID, key: process.env.AWS_SECRET_ACCESS_KEY };
  beforeAll(async () => {
    process.env.AWS_ACCESS_KEY_ID = "owned-fixture"; process.env.AWS_SECRET_ACCESS_KEY = "owned-fixture";
    database = await startEmbeddedPostgresTestDatabase("run-output-refused-dial-");
    db = createDb(database.connectionString);
    await new Promise<void>(done => server.listen(0, "127.0.0.1", done));
  }, 60_000);
  afterAll(async () => {
    await new Promise<void>(done => { server.close(() => done()); server.closeAllConnections(); });
    await db?.$client.end();
    await database?.cleanup();
    for (const [name, value] of [["AWS_ACCESS_KEY_ID", saved.id], ["AWS_SECRET_ACCESS_KEY", saved.key]] as const) {
      if (value === undefined) delete process.env[name]; else process.env[name] = value;
    }
  });

  it.each([
    ["the execution driver's", "[paperclip-runner] transport mode=provider_ingress dial_refused http_status=429 refusals=1 redial_in_ms=2000"],
    ["the plug-in task's", "[paperclip-runner] transport mode=plugin_task dial_refused http_status=none refusals=3 redial_in_ms=none"],
  ])("keeps %s line on the run", async (_name, line) => {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: companyId.slice(0, 6).toUpperCase() });
    await db.insert(agents).values({ id: agentId, companyId, name: "Example agent", role: "engineer", adapterType: "paperclip_runner" });
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native" }).returning();
    const address = server.address();
    if (!address || typeof address === "string") throw new Error("Expected loopback object storage");
    const store = createObjectRunLogStore({ keyPrefix: "logs", assertWriterAuthority: async () => undefined,
      provider: createS3StorageProvider({ bucket: "maintenance-test", region: "us-east-1",
        endpoint: `http://127.0.0.1:${address.port}`, forcePathStyle: true }) });
    const output = createHeartbeatRunOutput(db, { run: run!, runId, issueId: null, runLogStore: store,
      identityRedactor: createAgentIdentityRedactor(), secretKeys: new Set(), runtimeLogSecretValues: [],
      appendRunEvent: (async (target: typeof heartbeatRuns.$inferSelect, event: Record<string, unknown>) =>
        appendHeartbeatRunEvent(db, { ...event, companyId: target.companyId, agentId: target.agentId, runId: target.id } as never)) as never,
      getCurrentUserRedactionOptions: async () => ({ enabled: false }) });
    const { onLog } = await output.begin(run!);
    await onLog("stderr", "[paperclip-runner] transport mode=provider_ingress state=authenticated\n");
    await store.finalize(output.handle!);
    await onLog("stderr", `${line}\n`);
    const events = await db.select({ message: heartbeatRunEvents.message, level: heartbeatRunEvents.level })
      .from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
    expect(events).toEqual([{ message: line, level: "info" }]);
  });
});
