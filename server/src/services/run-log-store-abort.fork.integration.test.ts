import { once } from "node:events";
import { agents, companies, createDb, heartbeatRuns, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS } from "@paperclipai/db";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createMaintenanceS3Boundary } from "../__tests__/helpers/maintenance/s3-boundary.js";
import { createAgentIdentityRedactor } from "./agent-identity-redaction.js";
import { createHeartbeatRunOutput } from "./heartbeat/run-output.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { instanceSettingsService } from "./instance-settings.js";
import { objectJournalUploadSlots } from "./object-byte-journal.js";
import { getRunLogStore } from "./run-log-store.js";

const event = (seq: number, chunk = `line ${seq}`) => ({ stream: "stdout" as const, chunk, ts: "2026-10-30T00:00:00Z", seq });
const authority = async () => undefined;

describe("the server's run-log store, execution handles and repairs", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let hold: (() => Promise<void>) | undefined;
  const bucket = createMaintenanceS3Boundary({ workspaceSnapshots: true, beforePut: async key => {
    if (key.includes("/objects/")) await hold?.();
  } });
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("run-log-stop-");
    db = createDb(database.connectionString);
    bucket.server.listen(0, "127.0.0.1");
    await once(bucket.server, "listening");
    const address = bucket.server.address();
    if (!address || typeof address === "string") throw new Error("Expected loopback bucket");
    vi.stubEnv("AWS_ACCESS_KEY_ID", "fixture");
    vi.stubEnv("AWS_SECRET_ACCESS_KEY", "fixture");
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", "maintenance-test");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_REGION", "us-east-1");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", `http://127.0.0.1:${address.port}`);
    vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    vi.unstubAllEnvs();
    await new Promise<void>(done => { bucket.server.close(() => done()); bucket.server.closeAllConnections(); });
    await db?.$client.end();
    await database?.cleanup();
    expect(bucket.snapshot().errors).toEqual([]);
  });

  it("keeps bytes admitted by heartbeat run output before Stop", async () => {
    const [company] = await db.insert(companies).values({ name: "Logs", issuePrefix: "LOG" }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Worker" }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, status: "running" }).returning();
    const stop = new AbortController();
    const store = getRunLogStore();
    const output = createHeartbeatRunOutput(db, {
      run, runId: run.id, issueId: null, runLogStore: store, signal: stop.signal, assertWriterAuthority: authority,
      identityRedactor: createAgentIdentityRedactor(), secretKeys: new Set(),
      appendRunEvent: async (target, event) => {
        await appendHeartbeatRunEvent(db, { ...event, companyId: target.companyId, agentId: target.agentId, runId: target.id });
      },
      getCurrentUserRedactionOptions: async () => ({ enabled: (await instanceSettingsService(db).getGeneral()).censorUsernameInLogs }),
    });
    await output.begin(run);
    const writer = output.handle!;
    expect(writer.store).toBe("s3_segments");
    const admitted = await store.enqueue!(writer, event(1, "before Stop"));
    stop.abort();
    await admitted.committed;
    await store.finalize(writer);
    expect((await store.read(writer)).content).toContain("before Stop");
  });

  it("an execution handle's admitted batches survive Stop, while a cancelled repair's queued batches do not and give their upload slots back", async () => {
    const s = getRunLogStore();
    const slots = objectJournalUploadSlots();
    const writers = slots + 6;
    const base = { companyId: "company", agentId: "agent", previousStore: "s3_segments" as const, assertWriterAuthority: authority };
    // A cancelled REPAIR: more writers than slots, no opt-in, every signal aborted while their uploads are held. None of it may be published, and none may keep a slot.
    let release!: () => void, held = 0;
    const gate = new Promise<void>(resolve => { release = resolve; });
    hold = () => { held++; return gate; };
    const repairStops = Array.from({ length: writers }, () => new AbortController());
    const repairs = await Promise.all(repairStops.map((stop, i) => s.begin({ ...base, runId: `repair-${i}`, signal: stop.signal })));
    const repairCommitted = (await Promise.all(repairs.map((handle, i) => s.enqueue!(handle, event(i + 1, `repair line ${i + 1}`)))))
      .map(item => item.committed.then(() => "committed", () => "lost"));
    try {
      await vi.waitFor(() => expect(held).toBe(slots), { timeout: 5_000 });
      for (const stop of repairStops) stop.abort(new Error("reader left"));
    } finally {
      hold = undefined;
      release();
    }
    const repairOutcomes = await Promise.all(repairCommitted);
    // Those whose upload was already in flight when the repair was cancelled may complete; the ones still waiting for a slot are cancelled.
    expect(repairOutcomes.filter(outcome => outcome === "lost").length).toBeGreaterThanOrEqual(writers - slots);
    // An execution handle begun after the repair's cancellation commits at once: the cancelled repairs left no waiter in front of it.
    const execStop = new AbortController();
    const exec = await s.begin({ ...base, runId: "execution", signal: execStop.signal, publishAdmittedBytesPastAbort: true });
    const execCommitted = (await s.enqueue!(exec, event(1, "execution line 1"))).committed.then(() => "committed", () => "lost");
    execStop.abort(new Error("Stop"));
    expect(await execCommitted).toBe("committed");
    const summary = await s.finalize(exec);
    expect(summary.bytes).toBeGreaterThan(0);
    expect((await s.read(exec)).content).toContain("execution line 1");
  }, 60_000);
});
