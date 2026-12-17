import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, assets, companies, createDb, heartbeatRuns, runnerApiResponseReservations } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { executeRunnerApi, type RunnerApiIo } from "./runner-api-client.js";
import { markRunnerApiCaptureEvictions, runnerApiCaptureNamespace, runnerApiCaptureRetained, runnerApiCaptureUsageBytes } from "./runner-api-capture-retention.js";
import { canActorReadAssetContent, isRunnerApiResponseAsset } from "../asset-content-access.js";

// A saved response to a request that CHANGES something, and an app tool's result, record an action that already happened: the capture retention never evicts them to make room.
// A saved GET read is still evicted. Real PostgreSQL for the eviction and the access test; the producer cases check what the client asks the storage to do.
const context = { companyId: "company-a", issueId: "issue-a", runId: "run-a", workMode: "standard" };
const big = Buffer.alloc(40_000, "x");
const ioWith = (saveResponse: RunnerApiIo["saveResponse"]): RunnerApiIo => ({
  apiUrl: "http://127.0.0.1:3100", token: "private-agent-token",
  fetch: (async () => new Response(big, { headers: { "content-type": "text/plain" } })) as unknown as typeof fetch,
  readFile: async () => { throw new Error("not an upload"); }, saveResponse,
  reserveResponseCapture: async () => async () => {},
});

describe("which saved responses the producer marks as retained", () => {
  it("a mutation's large response is saved with retain; a GET read is not", async () => {
    const saved = vi.fn<RunnerApiIo["saveResponse"]>(async () => ({ artifactId: "saved", byteSize: big.length }));
    await executeRunnerApi({ operationId: "GET /api/companies/{companyId}/projects", pathParams: { companyId: "company-a" } } as never, context, ioWith(saved));
    expect(saved).toHaveBeenCalledTimes(1);
    expect(saved.mock.calls[0]![2]).toBeUndefined();
    const savedMutation = vi.fn<RunnerApiIo["saveResponse"]>(async () => ({ artifactId: "saved", byteSize: big.length }));
    await executeRunnerApi({ operationId: "POST /api/companies/{companyId}/projects", pathParams: { companyId: "company-a" }, body: { name: "x" } } as never, context, ioWith(savedMutation));
    expect(savedMutation).toHaveBeenCalledTimes(1);
    expect(savedMutation.mock.calls[0]![2]).toEqual({ retain: true });
  });

  it("an app tool's saved result is always retained; a call_api response only when the client says so", () => {
    expect(runnerApiCaptureRetained("runner.assigned_tool")).toBe(true);
    expect(runnerApiCaptureRetained("runner.assigned_tool", { retain: false })).toBe(true);
    expect(runnerApiCaptureRetained("runner.call_api")).toBe(false);
    expect(runnerApiCaptureRetained("runner.call_api", { retain: true })).toBe(true);
  });

  it("a retained capture lives under keep/ inside the same namespace (a case's too); a plain one keeps the old key", () => {
    expect(runnerApiCaptureNamespace({})).toBe("runner-api");
    expect(runnerApiCaptureNamespace({ retain: true })).toBe("runner-api/keep");
    expect(runnerApiCaptureNamespace({ caseId: "c1" })).toBe("cases/c1/runner-api");
    expect(runnerApiCaptureNamespace({ retain: true, caseId: "c1" })).toBe("cases/c1/runner-api/keep");
  });
});

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("the capture eviction on a full company", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => { temporary = await startEmbeddedPostgresTestDatabase("capture-keep-"); db = createDb(temporary.connectionString); }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  /** One finished run's captures: each is an asset (created 2 h ago, well past the minimum age) tied to the run through its reservation. */
  async function company(keys: Array<{ namespace: string; bytes: number }>) {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Captures", issuePrefix: `K${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent", adapterType: "paperclip_runner", status: "active" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "succeeded", runtimeMode: "native", finishedAt: new Date() });
    const created = new Date(Date.now() - 2 * 3_600_000);
    const rows = [];
    for (const key of keys) {
      const [asset] = await db.insert(assets).values({ companyId, provider: "local_disk", objectKey: `${companyId}/${key.namespace}/2026/12/${randomUUID()}.json`, contentType: "application/json",
        byteSize: key.bytes, sha256: randomUUID().replace(/-/g, ""), createdAt: created }).returning();
      await db.insert(runnerApiResponseReservations).values({ companyId, runId, assetId: asset!.id, reservedBytes: key.bytes });
      rows.push(asset!);
    }
    return { companyId, rows };
  }

  it("evicts a saved GET read to make room, and never a mutation's retained response, whatever its age", async () => {
    const f = await company([{ namespace: "runner-api/keep", bytes: 1_000 }, { namespace: "runner-api", bytes: 1_000 }]);
    expect(await runnerApiCaptureUsageBytes(db, f.companyId)).toBe(2_000);
    await db.transaction(async tx => { await markRunnerApiCaptureEvictions(tx as never, f.companyId, 1_500); });
    const left = await db.select({ id: assets.id }).from(assets).where(eq(assets.companyId, f.companyId));
    expect(left.map(row => row.id)).toEqual([f.rows[0]!.id]);
  }, 60_000);

  it("with only retained captures left, nothing is evicted and the usage still counts them", async () => {
    const f = await company([{ namespace: "runner-api/keep", bytes: 1_000 }, { namespace: "cases/c1/runner-api/keep", bytes: 1_000 }]);
    const result = await db.transaction(async tx => markRunnerApiCaptureEvictions(tx as never, f.companyId, 1_500));
    expect(result.pendingBytes).toBe(0);
    expect((await db.select({ id: assets.id }).from(assets).where(eq(assets.companyId, f.companyId))).length).toBe(2);
    expect(await runnerApiCaptureUsageBytes(db, f.companyId)).toBe(2_000);
  }, 60_000);

  it("access is unchanged: a retained capture is a runner-API response asset, and without its reservation it fails closed like a plain one", async () => {
    const f = await company([{ namespace: "runner-api/keep", bytes: 10 }, { namespace: "runner-api", bytes: 10 }]);
    for (const asset of f.rows) expect(await isRunnerApiResponseAsset(db, asset)).toBe(true);
    await db.delete(runnerApiResponseReservations).where(eq(runnerApiResponseReservations.companyId, f.companyId));
    const actor = { type: "agent", agentId: randomUUID(), companyId: f.companyId, source: "agent_key" } as never;
    for (const asset of f.rows) expect(await canActorReadAssetContent(db, actor, asset)).toBe(false);
  }, 60_000);
});
