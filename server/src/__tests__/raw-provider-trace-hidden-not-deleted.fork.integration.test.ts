// Fork-only: a raw provider trace is hidden, never deleted.
// An instance admin's DELETE and the retention worker both write the metadata
// tombstone and stop. The native and rehydration channel bytes stay present,
// byte for byte, and the read path keeps refusing the hidden trace.
import { createHash } from "node:crypto";
import { promises as fs } from "node:fs";
import { Readable } from "node:stream";
import os from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import request from "supertest";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { agents, heartbeatRuns, providerTraceRecords } from "@paperclipai/db";
import { agentRoutes } from "../routes/agents.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { providerTraceStore } from "../services/provider-trace-store.js";
import { createProviderTraceObjectStore } from "../services/provider-trace-object-store.js";
import { idleWorkSnapshot } from "../services/task-admission.js";
import type { StorageProvider } from "../storage/types.js";
import { registerProviderTraceRetentionWork } from "../services/provider-trace-retention-work.js";
import {
  describeEmbeddedPostgres,
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

vi.hoisted(() => {
  process.env.PAPERCLIP_PROVIDER_TRACE_RETENTION_MS = "1";
});

const FIXED_NOW = Date.UTC(2026, 0, 1, 12, 0, 0);

function channelEntries(channel: string, frameId: number, payload: unknown) {
  const raw = Buffer.from(JSON.stringify(payload));
  return [
    {
      kind: "frame",
      schema: "paperclip.provider_trace_frame.v1",
      frameId,
      debugChannel: channel,
      debugSequence: 1,
      rawBase64: raw.toString("base64"),
      byteLength: raw.byteLength,
      digest: `sha256:${createHash("sha256").update(raw).digest("hex")}`,
    },
    {
      kind: "trace_status",
      debugChannel: channel,
      debugSequence: 2,
      acknowledgedDebugSequence: 1,
      status: "complete",
      reason: null,
    },
  ];
}

const nativeBytes = Buffer.from(
  `${channelEntries("rust_native", 1, { channel: "native", frame: 1 }).map((entry) => JSON.stringify(entry)).join("\n")}\n`,
);
const rehydrationBytes = Buffer.from(
  `${channelEntries("typescript_runnerd_rehydration", 2, { channel: "rehydration", frame: 2 }).map((entry) => JSON.stringify(entry)).join("\n")}\n`,
);

describeEmbeddedPostgres("a hidden provider trace keeps both raw channels", () => {
  const ctx = useEmbeddedPostgres("raw-provider-trace-hidden-");
  let directory: string;

  beforeEach(async () => {
    directory = await fs.mkdtemp(path.join(os.tmpdir(), "raw-provider-trace-hidden-"));
    vi.stubEnv("PAPERCLIP_CONFIG", path.join(directory, "config.json"));
    vi.stubEnv("PROVIDER_TRACE_BASE_PATH", directory);
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "local_disk");
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "f".repeat(64));
    vi.useFakeTimers({ toFake: ["Date"], now: FIXED_NOW });
  });

  afterEach(async () => {
    vi.useRealTimers();
    vi.unstubAllEnvs();
    await fs.rm(directory, { recursive: true, force: true });
  });

  async function capturedTrace() {
    const { companyId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Trace retention");
    const [agent] = await ctx.db
      .insert(agents)
      .values({
        companyId,
        name: "Worker",
        role: "engineer",
        status: "idle",
        adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" },
      })
      .returning();
    const [run] = await ctx.db
      .insert(heartbeatRuns)
      .values({
        companyId,
        agentId: agent!.id,
        status: "succeeded",
        invocationSource: "on_demand",
      })
      .returning();
    const store = providerTraceStore(ctx.db);
    const capture = await store.prepare({
      runId: run!.id,
      companyId,
      provider: "codex",
      requestedBy: "test",
    });
    expect(new Date(capture.metadata.expiresAt).getTime()).toBe(FIXED_NOW + 1);
    const rehydrationPath = `${capture.path}.rehydration`;
    await fs.writeFile(capture.path, nativeBytes);
    await fs.writeFile(rehydrationPath, rehydrationBytes);
    const finalized = await store.finalize(run!.id, companyId);
    expect(finalized).toMatchObject({ status: "complete" });
    return {
      companyId,
      actor: { ...actor, isInstanceAdmin: true },
      runId: run!.id,
      store,
      nativePath: capture.path,
      rehydrationPath,
    };
  }

  it("keeps both channel files when an instance admin deletes the trace", async () => {
    const f = await capturedTrace();
    const app = routeApp(ctx.db, f.actor, agentRoutes);

    const visible = await request(app).get(`/api/heartbeat-runs/${f.runId}/provider-trace`).expect(200);
    expect(visible.body.trace).not.toBeNull();

    const deleted = await request(app).delete(`/api/heartbeat-runs/${f.runId}/provider-trace`).expect(200);
    expect(deleted.body).toEqual({ ok: true });
    const [row] = await ctx.db
      .select()
      .from(providerTraceRecords)
      .where(eq(providerTraceRecords.runId, f.runId));
    expect(row).toMatchObject({ status: "deleted" });
    expect(row!.deletedAt).not.toBeNull();

    const hidden = await request(app).get(`/api/heartbeat-runs/${f.runId}/provider-trace`).expect(200);
    expect(hidden.body).toEqual({ trace: null, entries: [] });
    await request(app).get(`/api/heartbeat-runs/${f.runId}/provider-trace/download`).expect(404);

    expect(await fs.readFile(f.nativePath)).toEqual(nativeBytes);
    expect(await fs.readFile(f.rehydrationPath)).toEqual(rehydrationBytes);
  });

  it("releases capture ownership on hide between attempts without deleting trace bytes", async () => {
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", "hidden-trace-bucket");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", "http://127.0.0.1:1");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_REGION", "us-east-1");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_PREFIX", "");
    const objects = new Map<string, Buffer>();
    const etag = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex");
    const provider: StorageProvider = {
      id: "s3",
      async putObject() { throw new Error("unconditional"); },
      async putObjectConditional(input) {
        const old = objects.get(input.objectKey);
        if (input.ifNoneMatch ? old : !old || etag(old) !== input.ifMatch) {
          throw Object.assign(new Error("conflict"), { name: "PreconditionFailed" });
        }
        const chunks: Buffer[] = [];
        if (Buffer.isBuffer(input.body)) chunks.push(input.body);
        else for await (const bytes of input.body) chunks.push(Buffer.from(bytes));
        const body = Buffer.concat(chunks);
        objects.set(input.objectKey, body);
        return { etag: etag(body) };
      },
      async getObject(input) {
        const body = objects.get(input.objectKey);
        if (!body) throw Object.assign(new Error("missing"), { name: "NoSuchKey" });
        return { stream: Readable.from([body]), etag: etag(body) };
      },
      async headObject(input) { return { exists: objects.has(input.objectKey) }; },
      async deleteObject(input) { objects.delete(input.objectKey); },
      async listObjects(input) {
        return { keys: [...objects.keys()].filter((key) => key.startsWith(input.prefix)) };
      },
    };
    const objectStore = createProviderTraceObjectStore(provider);
    const store = providerTraceStore(ctx.db, { objectStore });
    const { companyId } = await seedCompanyWithBoardAccess(ctx.db, "Capture ownership");
    const [agent] = await ctx.db
      .insert(agents)
      .values({
        companyId,
        name: "Worker",
        role: "engineer",
        status: "idle",
        adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" },
      })
      .returning();
    const [run] = await ctx.db
      .insert(heartbeatRuns)
      .values({
        companyId,
        agentId: agent!.id,
        status: "running",
        invocationSource: "on_demand",
      })
      .returning();
    const baseline = idleWorkSnapshot().active;
    const capture = await store.prepare({
      runId: run!.id,
      companyId,
      provider: "codex",
      requestedBy: "test",
      assertWriterAuthority: async () => undefined,
    });
    expect(idleWorkSnapshot().active).toBe(baseline + 1);
    try {
      await fs.writeFile(capture.path, nativeBytes);
      await fs.writeFile(`${capture.path}.rehydration`, rehydrationBytes);
      const objectBytesBefore = [...objects.entries()].map(([key, bytes]) => [key, bytes.toString("base64")]);
      const hidden = await store.remove(run!.id, companyId);
      expect(hidden).toMatchObject({ status: "deleted", deletedAt: expect.any(Date) });
      expect(idleWorkSnapshot().active).toBe(baseline);
      expect(await fs.readFile(capture.path)).toEqual(nativeBytes);
      expect(await fs.readFile(`${capture.path}.rehydration`)).toEqual(rehydrationBytes);
      expect([...objects.entries()].map(([key, bytes]) => [key, bytes.toString("base64")]))
        .toEqual(objectBytesBefore);
      expect(await store.download(run!.id, companyId)).toBeNull();
    } finally {
      await objectStore.stopRun(companyId, run!.id).catch(() => undefined);
    }
  });

  it("keeps both channel files when the retention worker expires the trace", async () => {
    const f = await capturedTrace();
    const app = routeApp(ctx.db, f.actor, agentRoutes);
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({
      owner: ctx.db,
      canRun: () => true,
      onError: (error) => { errors.push(error); },
    });
    const worker = registerProviderTraceRetentionWork(ctx.db, coordinator, () => true);
    try {
      vi.setSystemTime(new Date(FIXED_NOW + 2));
      worker.wake();
      await vi.waitFor(async () => {
        const [row] = await ctx.db
          .select()
          .from(providerTraceRecords)
          .where(eq(providerTraceRecords.runId, f.runId));
        expect(row).toMatchObject({ status: "expired" });
        expect(row!.deletedAt).not.toBeNull();
      }, { timeout: 5_000 });
    } finally {
      await worker.stop();
      await coordinator.stop();
    }
    expect(errors).toEqual([]);

    const hidden = await request(app).get(`/api/heartbeat-runs/${f.runId}/provider-trace`).expect(200);
    expect(hidden.body).toEqual({ trace: null, entries: [] });
    expect(await fs.readFile(f.nativePath)).toEqual(nativeBytes);
    expect(await fs.readFile(f.rehydrationPath)).toEqual(rehydrationBytes);
  }, 60_000);
});
